#!/usr/bin/env python3
"""Deterministic Orchestrator/Scheduler Cross-Window Quota Engine (Order #22725 / Bid #110410).

Implements exact half-open cross-reset-window quota splitting, atomic admission
control with exact earliest_schedulable_ts, in-flight streaming accounting,
window-end cancellation, mid-flight resize crystallization, preempt/resume,
bounded carryover propagation with downstream protection, deterministic
integer-floor auto-preemption, idempotent event_id deduplication, late terminal
reconciliation, and strict per-group ledger isolation using Python 3.12 stdlib
exact integer arithmetic only.
"""
from __future__ import annotations

import bisect
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

EVENT_ALIASES: Dict[str, str] = {
    "schedule": "schedule",
    "submit": "submit",
    "start": "submit",
    "checkpoint": "checkpoint",
    "tick": "checkpoint",
    "resize": "resize",
    "preempt": "preempt",
    "resume": "resume",
    "complete": "complete",
    "cancel": "cancel",
    "query_window": "query_window",
    "query_group": "query_group",
    "query_tenant": "query_group",
}


@dataclass
class GroupConfig:
    group_id: str
    window_sec: int
    epoch_offset: int
    limit_units: int
    max_concurrent_units: Optional[int]
    carryover_cap: int
    carryover_start_window: int
    exhaustion_policy: str


@dataclass
class TaskRecord:
    task_id: str
    group_id: str
    kind: str  # "scheduled" or "streaming"
    state: str  # "scheduled", "running", "preempted", "completed", "cancelled"
    units: int
    priority: int
    submit_ts: int
    last_start_ts: int
    last_transition_ts: int
    active_start_ts: Optional[int]
    scheduled_end_ts: Optional[int] = None
    terminal_ts: Optional[int] = None
    segments: List[Tuple[int, int, int]] = field(default_factory=list)
    committed_by_window: Dict[int, int] = field(default_factory=dict)


@dataclass
class _SimStreamTask:
    task_id: str
    units: int
    priority: int
    last_start_ts: int


def _window_index(group: GroupConfig, ts: int) -> int:
    return (ts - group.epoch_offset) // group.window_sec


def _window_bounds(group: GroupConfig, window_idx: int) -> Tuple[int, int]:
    start = group.epoch_offset + window_idx * group.window_sec
    return start, start + group.window_sec


def _parse_groups(payload: Dict[str, Any]) -> Dict[str, GroupConfig]:
    raw = payload.get("groups")
    if raw is None:
        raw = payload.get("tenants", {})
    groups: Dict[str, GroupConfig] = {}
    if isinstance(raw, dict):
        items = sorted(raw.items(), key=lambda kv: kv[0])
    else:
        items = [(str(item.get("group_id", item.get("tenant_id", ""))), item) for item in (raw or [])]
        items.sort(key=lambda kv: kv[0])
    for gid, cfg in items:
        window_sec = int(cfg.get("window_sec", cfg.get("window_size")))
        if window_sec <= 0:
            raise ValueError(f"window_sec must be positive for group {gid}")
        limit_units = int(cfg.get("limit_units", cfg.get("hard_limit")))
        if limit_units < 0:
            raise ValueError(f"limit_units must be non-negative for group {gid}")
        max_conc = cfg.get("max_concurrent_units")
        groups[gid] = GroupConfig(
            group_id=gid,
            window_sec=window_sec,
            epoch_offset=int(cfg.get("epoch_offset", 0)),
            limit_units=limit_units,
            max_concurrent_units=None if max_conc is None else int(max_conc),
            carryover_cap=max(0, int(cfg.get("carryover_cap", 0))),
            carryover_start_window=int(cfg.get("carryover_start_window", 0)),
            exhaustion_policy=str(cfg.get("exhaustion_policy", "report")),
        )
    return groups


def _extract_group_id(ev: Dict[str, Any]) -> Optional[str]:
    gid = ev.get("group_id")
    if gid is None:
        gid = ev.get("tenant_id")
    return None if gid is None else str(gid)


def _record_event_result(
    results: List[Dict[str, Any]],
    ev: Dict[str, Any],
    ev_type: str,
    status: str,
    reason: Optional[str],
    group_id: Optional[str],
    ts: int,
    blocking_window: Optional[int] = None,
    earliest_schedulable_ts: Optional[int] = None,
) -> None:
    results.append(
        {
            "event_id": ev.get("event_id"),
            "type": ev_type,
            "status": status,
            "reason": reason,
            "blocking_window": blocking_window,
            "earliest_schedulable_ts": earliest_schedulable_ts,
            "task_id": ev.get("task_id"),
            "group_id": group_id,
            "ts": ts,
        }
    )


def _split_segment_usage(group: GroupConfig, seg_start: int, seg_end: int, units: int) -> Dict[int, int]:
    """Split half-open segment [seg_start, seg_end) at integer rate units across aligned windows."""
    if seg_end <= seg_start or units <= 0:
        return {}
    w_first = _window_index(group, seg_start)
    w_last = _window_index(group, seg_end - 1)
    usage: Dict[int, int] = {}
    for w in range(w_first, w_last + 1):
        w_start, w_end = _window_bounds(group, w)
        overlap = min(seg_end, w_end) - max(seg_start, w_start)
        if overlap > 0:
            usage[w] = overlap * units
    return usage


def _rebuild_committed(group: GroupConfig, task: TaskRecord) -> None:
    task.committed_by_window.clear()
    for s, e, u in task.segments:
        if e > s and u > 0:
            for w, val in _split_segment_usage(group, s, e, u).items():
                task.committed_by_window[w] = task.committed_by_window.get(w, 0) + val


def _commit_segment(group: GroupConfig, task: TaskRecord, start_ts: int, end_ts: int, units: int) -> None:
    if end_ts <= start_ts:
        return
    task.segments.append((start_ts, end_ts, units))
    if units > 0:
        for w, val in _split_segment_usage(group, start_ts, end_ts, units).items():
            task.committed_by_window[w] = task.committed_by_window.get(w, 0) + val


def _concurrent_at_ts(tasks: Dict[str, TaskRecord], group_id: str, ts: int) -> int:
    total = 0
    for task in tasks.values():
        if task.group_id != group_id:
            continue
        if task.state == "running" and task.active_start_ts is not None and ts >= task.active_start_ts:
            total += task.units
        for s, e, u in task.segments:
            if s <= ts < e:
                total += u
    return total


def _streaming_concurrent(tasks: Dict[str, TaskRecord], group_id: str) -> int:
    total = 0
    for task in tasks.values():
        if task.group_id == group_id and task.state == "running":
            total += task.units
    return total


def _active_task_ids_at_ts(tasks: Dict[str, TaskRecord], group_id: str, ts: int) -> List[str]:
    ids: List[str] = []
    for task in tasks.values():
        if task.group_id != group_id:
            continue
        if task.state == "running":
            ids.append(task.task_id)
        elif task.kind == "scheduled" and task.state in ("scheduled", "completed", "cancelled"):
            if any(s <= ts < e for s, e, _ in task.segments):
                ids.append(task.task_id)
    return sorted(ids)


def _group_total_used_by_window(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    as_of: int,
) -> Tuple[Dict[int, int], Dict[int, int], Dict[int, int]]:
    """Return (committed_by_w, inflight_by_w, total_by_w) for group at as_of."""
    committed: Dict[int, int] = {}
    inflight: Dict[int, int] = {}
    total: Dict[int, int] = {}
    for task in tasks.values():
        if task.group_id != group.group_id:
            continue
        for w, val in task.committed_by_window.items():
            if val > 0:
                committed[w] = committed.get(w, 0) + val
                total[w] = total.get(w, 0) + val
        if task.state == "running" and task.active_start_ts is not None and as_of > task.active_start_ts and task.units > 0:
            for w, val in _split_segment_usage(group, task.active_start_ts, as_of, task.units).items():
                inflight[w] = inflight.get(w, 0) + val
                total[w] = total.get(w, 0) + val
    return committed, inflight, total


def _advance_carry_empty(group: GroupConfig, cur_w: int, carry: int, target_w: int) -> int:
    """Propagate carryover across zero-usage windows [cur_w, target_w) in O(1)."""
    if target_w <= cur_w:
        return carry
    c_cap = group.carryover_cap
    w0 = group.carryover_start_window
    if c_cap == 0 or target_w <= w0:
        return 0
    if cur_w <= w0:
        gap = target_w - w0
        return min(c_cap, gap * group.limit_units)
    gap = target_w - cur_w
    return min(c_cap, carry + gap * group.limit_units)


def _step_carry_window(group: GroupConfig, w: int, carry: int, used: int) -> Tuple[int, int, int]:
    """Process one window w with incoming carry and usage; return (carry_in, eff_limit, next_carry)."""
    c_cap = group.carryover_cap
    w0 = group.carryover_start_window
    carry_in = 0 if (c_cap == 0 or w <= w0) else carry
    eff_limit = group.limit_units + carry_in
    if c_cap == 0 or w < w0:
        next_carry = 0
    else:
        next_carry = min(c_cap, max(0, eff_limit - used))
    return carry_in, eff_limit, next_carry


def _compute_carryover_in(group: GroupConfig, total_used_by_w: Dict[int, int], target_w: int) -> int:
    """Compute exact carryover_in(target_w) in O(number of non-zero windows in [W0, target_w))."""
    c_cap = group.carryover_cap
    w0 = group.carryover_start_window
    if c_cap == 0 or target_w <= w0:
        return 0
    cur_w = w0
    carry = 0
    busy = sorted(w for w, v in total_used_by_w.items() if v > 0 and w0 <= w < target_w)
    for w in busy:
        carry = _advance_carry_empty(group, cur_w, carry, w)
        _, _, carry = _step_carry_window(group, w, carry, total_used_by_w[w])
        cur_w = w + 1
    return _advance_carry_empty(group, cur_w, carry, target_w)


def _window_active_task_ids(group: GroupConfig, tasks: Dict[str, TaskRecord], window_idx: int, as_of: int) -> List[str]:
    cur_w = _window_index(group, as_of)
    active_ids: List[str] = []
    for task in tasks.values():
        if task.group_id != group.group_id:
            continue
        if task.state == "running" and task.active_start_ts is not None:
            w_start_idx = _window_index(group, task.active_start_ts)
            if w_start_idx <= window_idx <= cur_w:
                active_ids.append(task.task_id)
    return sorted(active_ids)


def _build_window_snapshot_dict(
    group: GroupConfig,
    window_idx: int,
    carry_in: int,
    committed: int,
    inflight: int,
    active_ids: List[str],
) -> Dict[str, Any]:
    w_start, w_end = _window_bounds(group, window_idx)
    total_used = committed + inflight
    eff_limit = group.limit_units + carry_in
    return {
        "window_index": window_idx,
        "window_start": w_start,
        "window_end": w_end,
        "limit_units": group.limit_units,
        "carryover_in": carry_in,
        "effective_limit": eff_limit,
        "committed_units": committed,
        "inflight_units": inflight,
        "total_used_units": total_used,
        "remaining_units": max(0, eff_limit - total_used),
        "overrun_units": max(0, total_used - eff_limit),
        "exhausted": total_used >= eff_limit,
        "active_task_ids": active_ids,
    }


def _window_snapshot(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    window_idx: int,
    as_of: int,
) -> Dict[str, Any]:
    committed_map, inflight_map, total_map = _group_total_used_by_window(group, tasks, as_of)
    carry_in = _compute_carryover_in(group, total_map, window_idx)
    active_ids = _window_active_task_ids(group, tasks, window_idx, as_of)
    return _build_window_snapshot_dict(
        group,
        window_idx,
        carry_in,
        committed_map.get(window_idx, 0),
        inflight_map.get(window_idx, 0),
        active_ids,
    )


def _build_concurrency_profile(
    tasks: Dict[str, TaskRecord],
    group_id: str,
    exclude_task_segments: Optional[Tuple[str, List[Tuple[int, int, int]]]] = None,
) -> Tuple[List[Tuple[int, Optional[int], int]], int]:
    """Build disjoint sorted concurrency intervals [(start, end_or_None, conc), ...] with conc > 0.

    Returns (intervals, running_streaming_units).
    """
    deltas: Dict[int, int] = {}
    running_units = 0
    for task in tasks.values():
        if task.group_id != group_id:
            continue
        segs = task.segments
        if exclude_task_segments is not None and task.task_id == exclude_task_segments[0]:
            segs = exclude_task_segments[1]
        for s, e, u in segs:
            if e > s and u > 0:
                deltas[s] = deltas.get(s, 0) + u
                deltas[e] = deltas.get(e, 0) - u
        if task.state == "running" and task.active_start_ts is not None and task.units > 0:
            deltas[task.active_start_ts] = deltas.get(task.active_start_ts, 0) + task.units
            running_units += task.units
    if not deltas:
        return [], 0
    pts = sorted(deltas)
    intervals: List[Tuple[int, Optional[int], int]] = []
    cur = 0
    for i, pt in enumerate(pts):
        cur += deltas[pt]
        nxt: Optional[int] = pts[i + 1] if i + 1 < len(pts) else None
        if cur > 0:
            if intervals and intervals[-1][1] == pt and intervals[-1][2] == cur:
                intervals[-1] = (intervals[-1][0], nxt, cur)
            else:
                intervals.append((pt, nxt, cur))
    return intervals, running_units


def _check_interval_concurrency(
    intervals: List[Tuple[int, Optional[int], int]],
    interval_starts: List[int],
    max_conc: int,
    t: int,
    end_t: int,
    add_units: int,
) -> Tuple[Optional[int], Optional[int]]:
    """Check concurrency over [t, end_t) adding add_units.

    Returns (first_bad_slot, jump_target_or_None).
    If valid, returns (None, None).
    If invalid and unschedulable for any t' >= t, returns (first_bad_slot, None).
    """
    if add_units > max_conc:
        return t, None
    if not intervals:
        return None, None
    idx = bisect.bisect_right(interval_starts, t) - 1
    if idx < 0:
        idx = 0
    first_bad: Optional[int] = None
    last_bad_end: Optional[int] = None
    unbounded_bad = False
    n = len(intervals)
    while idx < n:
        a, b, c = intervals[idx]
        if a >= end_t:
            break
        if b is None or b > t:
            if c + add_units > max_conc:
                if first_bad is None:
                    first_bad = max(t, a)
                if b is None:
                    unbounded_bad = True
                else:
                    last_bad_end = b
        idx += 1
    if first_bad is None:
        return None, None
    if unbounded_bad:
        return first_bad, None
    # Extend past contiguous bad intervals right after last_bad_end if any.
    assert last_bad_end is not None
    while idx < n:
        a, b, c = intervals[idx]
        if a > last_bad_end:
            break
        if c + add_units > max_conc:
            if b is None:
                return first_bad, None
            last_bad_end = b
            idx += 1
        else:
            break
    return first_bad, last_bad_end


def _validate_interval_quota(
    group: GroupConfig,
    total_used_by_w: Dict[int, int],
    sorted_busy_ws: List[int],
    t: int,
    end_t: int,
    units: int,
) -> Optional[Tuple[int, int, int, int, Optional[int]]]:
    """Validate adding [t, end_t) at rate units across spanned windows and downstream carryover.

    Returns None if valid, else (w_blk, deficit, ov_blk, rem_before_blk, w_last_cap).
    """
    if end_t <= t or units <= 0:
        return None
    w_first = _window_index(group, t)
    w_last = _window_index(group, end_t - 1)
    c_cap = group.carryover_cap
    w0 = group.carryover_start_window
    limit = group.limit_units
    w_sec = group.window_sec

    c_start = _compute_carryover_in(group, total_used_by_w, w_first)
    c_before = c_start
    c_after = c_start
    cur_w = w_first
    w_last_cap: Optional[int] = None

    crit_set: Set[int] = {w_first, w_last}
    lo_b = bisect.bisect_left(sorted_busy_ws, w_first)
    hi_b = bisect.bisect_right(sorted_busy_ws, w_last)
    for i in range(lo_b, hi_b):
        crit_set.add(sorted_busy_ws[i])
    if c_cap > 0:
        if w_first <= w0 <= w_last:
            crit_set.add(w0)
        if w_first <= w0 + 1 <= w_last:
            crit_set.add(w0 + 1)
    crit_ws = sorted(crit_set)

    full_need = w_sec * units

    for w_crit in crit_ws:
        if cur_w < w_crit:
            count = w_crit - cur_w
            if c_cap == 0 or w_crit <= w0:
                if full_need > limit:
                    c_b_blk = _advance_carry_empty(group, cur_w, c_before, cur_w)
                    rem_b = limit + (0 if (c_cap == 0 or cur_w <= w0) else c_b_blk)
                    return cur_w, full_need - limit, w_sec, rem_b, w_last_cap
                c_before = _advance_carry_empty(group, cur_w, c_before, w_crit)
                c_after = 0
            else:
                # All windows in [cur_w, w_crit) are strictly > w0 and have used_before == 0.
                if c_after == c_cap:
                    w_last_cap = cur_w
                if full_need <= limit:
                    gain = limit - full_need
                    if gain > 0 and c_after + (count - 1) * gain >= c_cap:
                        # Last window in the gap that enters with carry_in == c_cap.
                        w_last_cap = w_crit - 1
                    c_after = min(c_cap, c_after + count * gain)
                    c_before = _advance_carry_empty(group, cur_w, c_before, w_crit)
                else:
                    drain = full_need - limit
                    m_ok = c_after // drain
                    if m_ok < count:
                        w_blk = cur_w + m_ok
                        c_a_blk = c_after - m_ok * drain
                        eff_a_blk = limit + c_a_blk
                        c_b_blk = _advance_carry_empty(group, cur_w, c_before, w_blk)
                        rem_b_blk = limit + c_b_blk
                        return w_blk, full_need - eff_a_blk, w_sec, rem_b_blk, w_last_cap
                    c_after = c_after - count * drain
                    c_before = _advance_carry_empty(group, cur_w, c_before, w_crit)
            cur_w = w_crit

        # Process single critical window w_crit.
        if c_cap > 0 and w_crit > w0 and c_after == c_cap and w_crit > w_first:
            w_last_cap = w_crit
        w_s, w_e = _window_bounds(group, w_crit)
        ov = min(end_t, w_e) - max(t, w_s)
        used_b = total_used_by_w.get(w_crit, 0)
        used_a = used_b + ov * units
        _, eff_b, next_cb = _step_carry_window(group, w_crit, c_before, used_b)
        _, eff_a, next_ca = _step_carry_window(group, w_crit, c_after, used_a)
        if used_a > eff_a:
            rem_b = max(0, eff_b - used_b)
            return w_crit, used_a - eff_a, ov, rem_b, w_last_cap
        c_before = next_cb
        c_after = next_ca
        cur_w = w_crit + 1

    # Downstream carryover impact for w > w_last.
    if c_cap > 0 and c_after < c_before:
        idx = bisect.bisect_right(sorted_busy_ws, w_last)
        while idx < len(sorted_busy_ws):
            w = sorted_busy_ws[idx]
            c_before = _advance_carry_empty(group, cur_w, c_before, w)
            c_after = _advance_carry_empty(group, cur_w, c_after, w)
            if c_after >= c_before:
                break
            used_b = total_used_by_w[w]
            _, eff_b, next_cb = _step_carry_window(group, w, c_before, used_b)
            _, eff_a, next_ca = _step_carry_window(group, w, c_after, used_b)
            if eff_a < eff_b and used_b > eff_a:
                deficit = min(used_b - eff_a, eff_b - eff_a)
                rem_b = max(0, eff_b - used_b)
                return w, deficit, 0, rem_b, w_last_cap
            c_before = next_cb
            c_after = next_ca
            cur_w = w + 1
            idx += 1

    return None


def _is_feasible_in_empty_windows(group: GroupConfig, duration: int, units: int) -> bool:
    """Exact O(1) check whether (duration, units) can ever fit in empty future windows with carry_in = carryover_cap."""
    if duration <= 0 or units <= 0:
        return True
    limit = group.limit_units
    c_cap = group.carryover_cap
    w_sec = group.window_sec
    if limit == 0:
        return False
    if w_sec * units <= limit:
        return True

    drain = w_sec * units - limit

    def _fits(d0: int) -> bool:
        if d0 <= 0 or d0 > w_sec or d0 > duration:
            return False
        if d0 * units > limit + c_cap:
            return False
        c1 = min(c_cap, limit + c_cap - d0 * units)
        rem = duration - d0
        if rem == 0:
            return True
        m = rem // w_sec
        d_last = rem % w_sec
        if m > 0:
            if w_sec * units > limit + c_cap:
                return False
            if c1 < m * drain:
                return False
            c_after_m = c1 - m * drain
        else:
            c_after_m = c1
        if d_last == 0:
            return True
        return d_last * units <= limit + c_after_m

    cand_d0s: Set[int] = set()
    if duration <= w_sec:
        cand_d0s.add(duration)
    for m in (max(0, (duration - 1) // w_sec - 1), (duration - 1) // w_sec):
        rem_d = duration - m * w_sec
        if rem_d <= 0 or rem_d > 2 * w_sec:
            continue
        lo = max(1, rem_d - w_sec)
        hi = min(w_sec, rem_d)
        for v in (lo, hi, limit // units, limit // units + 1, (limit + c_cap) // units):
            cand_d0s.add(max(lo, min(hi, v)))
    return any(_fits(d0) for d0 in cand_d0s)


def _find_earliest_schedule_ts(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    start: int,
    duration: int,
    units: int,
    as_of: int,
    conc_intervals: List[Tuple[int, Optional[int], int]],
    conc_starts: List[int],
    total_used_by_w: Dict[int, int],
    sorted_busy_ws: List[int],
) -> Optional[int]:
    """Find exact minimum integer t >= start where [t, t + duration) at rate units is valid."""
    if duration <= 0 or units <= 0:
        return start
    max_conc = group.max_concurrent_units
    if max_conc is not None and units > max_conc:
        return None
    if not _is_feasible_in_empty_windows(group, duration, units):
        return None

    t = start
    c_cap = group.carryover_cap
    w0 = group.carryover_start_window
    limit = group.limit_units

    while True:
        if max_conc is not None:
            bad_slot, conc_jump = _check_interval_concurrency(
                conc_intervals, conc_starts, max_conc, t, t + duration, units
            )
            if bad_slot is not None:
                if conc_jump is None:
                    return None
                t = conc_jump
                continue

        fail = _validate_interval_quota(group, total_used_by_w, sorted_busy_ws, t, t + duration, units)
        if fail is None:
            return t

        w_blk, deficit, ov_blk, rem_before_blk, w_last_cap = fail
        _, w_blk_e = _window_bounds(group, w_blk)
        need_slots = (deficit + units - 1) // units
        raw_jump = max(t + need_slots, w_blk_e - duration + need_slots)
        if ov_blk * units > rem_before_blk:
            raw_jump = max(raw_jump, w_blk_e - (rem_before_blk // units))
        if w_last_cap is not None and t + duration >= w_blk_e:
            w_cap_s, _ = _window_bounds(group, w_last_cap)
            if w_cap_s > t:
                raw_jump = max(raw_jump, w_cap_s)
        t_next = min(w_blk_e, raw_jump)
        if t_next <= t:
            t_next = t + 1

        # Fast-forward empty carryover recharge windows if single-slot usage exceeds limit.
        if t_next == w_blk_e and c_cap > 0 and limit > 0 and units > limit:
            w_next = w_blk + 1
            if total_used_by_w.get(w_next, 0) == 0:
                c_in_next = _compute_carryover_in(group, total_used_by_w, w_next)
                if limit + (0 if w_next <= w0 else c_in_next) < units:
                    need_carry = units - limit
                    if need_carry <= c_cap:
                        if w_next < w0:
                            target_w = w0 + (need_carry + limit - 1) // limit
                        else:
                            cur_c = 0 if w_next <= w0 else c_in_next
                            skip_w = max(1, (need_carry - cur_c + limit - 1) // limit)
                            target_w = w_next + skip_w
                        idx_b = bisect.bisect_left(sorted_busy_ws, w_next)
                        if idx_b < len(sorted_busy_ws) and sorted_busy_ws[idx_b] < target_w:
                            target_w = sorted_busy_ws[idx_b]
                        if target_w > w_next:
                            t_next, _ = _window_bounds(group, target_w)
        t = t_next


def _check_schedule(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    start: int,
    end: int,
    units: int,
    as_of: int,
) -> Tuple[Optional[str], Optional[int], Optional[int]]:
    if end == start or units == 0:
        return None, None, start
    duration = end - start
    max_conc = group.max_concurrent_units
    conc_intervals: List[Tuple[int, Optional[int], int]] = []
    conc_starts: List[int] = []
    if max_conc is not None:
        conc_intervals, _ = _build_concurrency_profile(tasks, group.group_id)
        conc_starts = [iv[0] for iv in conc_intervals]

    _, _, total_used_by_w = _group_total_used_by_window(group, tasks, as_of)
    sorted_busy_ws = sorted(w for w, v in total_used_by_w.items() if v > 0)

    if max_conc is not None:
        bad_slot, _ = _check_interval_concurrency(conc_intervals, conc_starts, max_conc, start, end, units)
        if bad_slot is not None:
            blk_w = _window_index(group, bad_slot)
            earliest = _find_earliest_schedule_ts(
                group, tasks, start, duration, units, as_of, conc_intervals, conc_starts, total_used_by_w, sorted_busy_ws
            )
            return "concurrency_limit_exceeded", blk_w, earliest

    fail = _validate_interval_quota(group, total_used_by_w, sorted_busy_ws, start, end, units)
    if fail is not None:
        blk_w = fail[0]
        earliest = _find_earliest_schedule_ts(
            group, tasks, start, duration, units, as_of, conc_intervals, conc_starts, total_used_by_w, sorted_busy_ws
        )
        return "window_quota_exceeded", blk_w, earliest

    return None, None, start


def _check_scheduled_tail_scale_up(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    task: TaskRecord,
    eff_start: int,
    sched_end: int,
    delta: int,
    as_of: int,
) -> Tuple[Optional[str], Optional[int], Optional[int]]:
    """Validate adding delta units on [eff_start, sched_end) for a scheduled task resize."""
    if eff_start >= sched_end or delta <= 0:
        return None, None, eff_start
    max_conc = group.max_concurrent_units
    conc_intervals: List[Tuple[int, Optional[int], int]] = []
    conc_starts: List[int] = []
    if max_conc is not None:
        conc_intervals, _ = _build_concurrency_profile(tasks, group.group_id)
        conc_starts = [iv[0] for iv in conc_intervals]

    _, _, total_used_by_w = _group_total_used_by_window(group, tasks, as_of)
    sorted_busy_ws = sorted(w for w, v in total_used_by_w.items() if v > 0)

    reason: Optional[str] = None
    blk_w: Optional[int] = None
    if max_conc is not None:
        bad_slot, _ = _check_interval_concurrency(conc_intervals, conc_starts, max_conc, eff_start, sched_end, delta)
        if bad_slot is not None:
            reason = "concurrency_limit_exceeded"
            blk_w = _window_index(group, bad_slot)

    if reason is None:
        fail = _validate_interval_quota(group, total_used_by_w, sorted_busy_ws, eff_start, sched_end, delta)
        if fail is not None:
            reason = "window_quota_exceeded"
            blk_w = fail[0]

    if reason is None:
        return None, None, eff_start

    # Find exact earliest t in [eff_start, sched_end) where resizing [t, sched_end) by +delta succeeds.
    t = eff_start
    earliest: Optional[int] = None
    while t < sched_end:
        if max_conc is not None:
            bad_slot, conc_jump = _check_interval_concurrency(
                conc_intervals, conc_starts, max_conc, t, sched_end, delta
            )
            if bad_slot is not None:
                if conc_jump is None or conc_jump >= sched_end:
                    break
                t = conc_jump
                continue
        fail = _validate_interval_quota(group, total_used_by_w, sorted_busy_ws, t, sched_end, delta)
        if fail is None:
            earliest = t
            break
        w_blk, deficit, ov_blk, rem_before_blk, _ = fail
        _, w_blk_e = _window_bounds(group, w_blk)
        eff_w_end = min(sched_end, w_blk_e)
        need_slots = (deficit + delta - 1) // delta
        t_next = t + need_slots
        if ov_blk * delta > rem_before_blk:
            t_next = max(t_next, eff_w_end - (rem_before_blk // delta))
        t_next = min(w_blk_e, t_next)
        if t_next <= t:
            t_next = t + 1
        t = t_next
    return reason, blk_w, earliest


def _check_downstream_carryover_delta(
    group: GroupConfig,
    total_used_by_w: Dict[int, int],
    sorted_busy_ws: List[int],
    w: int,
    carry_in_w: int,
    used_w_before: int,
    delta_w: int,
) -> Optional[int]:
    """Check whether adding delta_w in window w violates any downstream window w' > w via carryover."""
    c_cap = group.carryover_cap
    if c_cap == 0 or delta_w <= 0:
        return None
    _, _, next_cb = _step_carry_window(group, w, carry_in_w, used_w_before)
    _, _, next_ca = _step_carry_window(group, w, carry_in_w, used_w_before + delta_w)
    if next_ca >= next_cb:
        return None
    c_before = next_cb
    c_after = next_ca
    cur_w = w + 1
    idx = bisect.bisect_right(sorted_busy_ws, w)
    while idx < len(sorted_busy_ws):
        w2 = sorted_busy_ws[idx]
        c_before = _advance_carry_empty(group, cur_w, c_before, w2)
        c_after = _advance_carry_empty(group, cur_w, c_after, w2)
        if c_after >= c_before:
            return None
        used_b = total_used_by_w[w2]
        _, eff_b, next_cb2 = _step_carry_window(group, w2, c_before, used_b)
        _, eff_a, next_ca2 = _step_carry_window(group, w2, c_after, used_b)
        if eff_a < eff_b and used_b > eff_a:
            return w2
        c_before = next_cb2
        c_after = next_ca2
        cur_w = w2 + 1
        idx += 1
    return None


def _max_carryover_safe_extra(
    group: GroupConfig,
    total_used_by_w: Dict[int, int],
    sorted_busy_ws: List[int],
    w: int,
    carry_in_w: int,
    used_w_before: int,
    rem_w: int,
) -> int:
    """Largest X in [0, rem_w] such that adding X to window w does not break downstream carryover."""
    if rem_w <= 0 or group.carryover_cap == 0:
        return max(0, rem_w)
    if bisect.bisect_right(sorted_busy_ws, w) >= len(sorted_busy_ws):
        return rem_w
    if _check_downstream_carryover_delta(group, total_used_by_w, sorted_busy_ws, w, carry_in_w, used_w_before, rem_w) is None:
        return rem_w
    lo = 0
    hi = rem_w
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if _check_downstream_carryover_delta(group, total_used_by_w, sorted_busy_ws, w, carry_in_w, used_w_before, mid) is None:
            lo = mid
        else:
            hi = mid - 1
    return lo


def _sort_preempt_victims_sim(tasks_list: List[_SimStreamTask]) -> None:
    tasks_list.sort(key=lambda tk: tk.task_id, reverse=True)
    tasks_list.sort(key=lambda tk: tk.last_start_ts, reverse=True)
    tasks_list.sort(key=lambda tk: tk.priority)


def _find_earliest_streaming_ts(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    ts: int,
    add_units: int,
    min_adm: int,
    resize_task_id: Optional[str] = None,
) -> Optional[int]:
    """Find exact minimum integer t >= ts where streaming admission (submit/resume/upward resize) succeeds."""
    if add_units <= 0:
        return ts
    max_conc = group.max_concurrent_units
    if max_conc is not None and add_units > max_conc:
        return None

    committed_by_w, _, total_at_ts = _group_total_used_by_window(group, tasks, ts)
    sorted_comm_ws = sorted(w for w, v in committed_by_w.items() if v > 0)
    last_busy_w = max(sorted_comm_ws[-1], group.carryover_start_window) if sorted_comm_ws else group.carryover_start_window

    # Scheduled-only concurrency profile for t >= ts (streaming committed segments all end <= ts).
    sched_deltas: Dict[int, int] = {}
    for task in tasks.values():
        if task.group_id != group.group_id or task.kind != "scheduled":
            continue
        for s, e, u in task.segments:
            if e > ts and u > 0:
                eff_s = max(s, ts)
                sched_deltas[eff_s] = sched_deltas.get(eff_s, 0) + u
                sched_deltas[e] = sched_deltas.get(e, 0) - u
    sched_pts = sorted(sched_deltas)
    sched_intervals: List[Tuple[int, int, int]] = []
    cur_c = 0
    for i, pt in enumerate(sched_pts):
        cur_c += sched_deltas[pt]
        if i + 1 < len(sched_pts) and cur_c > 0:
            sched_intervals.append((pt, sched_pts[i + 1], cur_c))
    sched_starts = [iv[0] for iv in sched_intervals]
    last_sched_end = sched_pts[-1] if sched_pts else ts

    def _sched_conc_and_next(t_val: int, limit_t: int) -> Tuple[int, int]:
        if not sched_intervals:
            return 0, limit_t
        idx = bisect.bisect_right(sched_starts, t_val) - 1
        if idx >= 0:
            a, b, c = sched_intervals[idx]
            if a <= t_val < b:
                return c, min(b, limit_t)
        nxt_idx = idx + 1
        if nxt_idx < len(sched_intervals):
            return 0, min(sched_intervals[nxt_idx][0], limit_t)
        return 0, limit_t

    stream_tasks: List[_SimStreamTask] = []
    for task in tasks.values():
        if task.group_id == group.group_id and task.state == "running" and task.units > 0:
            stream_tasks.append(
                _SimStreamTask(
                    task_id=task.task_id,
                    units=task.units,
                    priority=task.priority,
                    last_start_ts=task.last_start_ts,
                )
            )

    if group.exhaustion_policy == "report" and max_conc is not None:
        if sum(st.units for st in stream_tasks) + add_units > max_conc:
            return None

    w = _window_index(group, ts)
    carry_in = _compute_carryover_in(group, total_at_ts, w)
    used_in_w = total_at_ts.get(w, 0)
    t_start_win = ts
    limit = group.limit_units
    c_cap = group.carryover_cap
    w0 = group.carryover_start_window
    w_sec = group.window_sec

    def _solve_subinterval(
        a: int,
        b: int,
        w_e: int,
        conc_sched: int,
        conc_s: int,
        rem_quota_at_a: int,
        rem_carry_at_a: Optional[int],
    ) -> Optional[int]:
        conc = conc_sched + conc_s
        if max_conc is not None and conc + add_units > max_conc:
            return None
        split = max(a, min(b, w_e - min_adm))
        # Left piece [a, split): horizon = min_adm (constant); LHS non-increasing -> check t' = a.
        if a < split:
            req_l = (conc + add_units) * min_adm
            if rem_quota_at_a >= req_l:
                if rem_carry_at_a is None or (conc_s + add_units) * min_adm <= rem_carry_at_a:
                    return a
        # Right piece [split, b): horizon = w_e - t'.
        if split < b:
            dt_split = split - a
            rem_q_split = rem_quota_at_a - dt_split * conc_s
            rhs_split = (conc + add_units) * (w_e - split)
            slope = conc_sched + add_units  # strictly > 0
            if rem_q_split >= rhs_split:
                dx_q = 0
            else:
                dx_q = (rhs_split - rem_q_split + slope - 1) // slope
            t_cand = split + dx_q
            if rem_carry_at_a is not None:
                avail = rem_carry_at_a - (w_e - a) * conc_s
                if avail < add_units:
                    return None
                t_carry = w_e - (avail // add_units)
                if t_carry > t_cand:
                    t_cand = t_carry
            if t_cand < b:
                # Verify non-negative remaining at t_cand and exact inequalities.
                rem_at_cand = rem_quota_at_a - (t_cand - a) * conc_s
                h_cand = w_e - t_cand
                if rem_at_cand >= (conc + add_units) * h_cand:
                    if rem_carry_at_a is None or (t_cand - a) * conc_s + (conc_s + add_units) * h_cand <= rem_carry_at_a:
                        return t_cand
        return None

    while True:
        w_s, w_e = _window_bounds(group, w)
        t_cur = t_start_win
        carry_in_w = 0 if (c_cap == 0 or w <= w0) else carry_in
        eff_w = limit + carry_in_w
        conc_s = sum(st.units for st in stream_tasks)

        # Steady-state empty future fast paths and termination checks.
        in_empty_future = (t_cur == w_s and w > last_busy_w and w_s >= last_sched_end)
        if in_empty_future:
            if conc_s == 0:
                if max_conc is not None and add_units > max_conc:
                    return None
                if limit == 0 or limit + c_cap < add_units:
                    return None
                if eff_w < add_units:
                    need_carry = add_units - limit
                    if w < w0:
                        w = w0
                        carry_in = 0
                        t_start_win, _ = _window_bounds(group, w)
                        used_in_w = 0
                        continue
                    skip = max(1, (need_carry - carry_in_w + limit - 1) // limit)
                    w += skip
                    carry_in = min(c_cap, carry_in_w + skip * limit)
                    t_start_win, _ = _window_bounds(group, w)
                    used_in_w = 0
                    continue
                max_h = eff_w // add_units
                if max_h >= min(min_adm, w_sec):
                    return w_s
                return w_e - max_h
            else:
                # conc_s > 0 in empty future.
                if group.exhaustion_policy == "report" or conc_s * w_sec <= eff_w:
                    # No auto-preemptions occur in this window.
                    # Check if we can fast-forward carryover growth when conc_s * w_sec < limit.
                    if conc_s * w_sec < limit and c_cap > 0 and carry_in_w < c_cap and w >= w0:
                        cand_here = _solve_subinterval(w_s, w_e, w_e, 0, conc_s, eff_w, None)
                        if cand_here is not None:
                            return cand_here
                        # Minimum eff_w needed to satisfy at least t = w_e - 1 (smallest RHS = conc_s + add_units,
                        # with (w_sec - 1) * conc_s already burned -> need eff_w >= w_sec * conc_s + add_units;
                        # OR at t = w_s -> need eff_w >= (conc_s + add_units) * min(min_adm, w_sec)).
                        need_eff = min(
                            w_sec * conc_s + add_units,
                            (conc_s + add_units) * min(min_adm, w_sec),
                        )
                        if limit + c_cap < need_eff:
                            return None
                        gain = limit - conc_s * w_sec
                        need_carry = max(0, need_eff - limit)
                        if need_carry <= carry_in_w:
                            skip = 1
                        else:
                            skip = max(1, (need_carry - carry_in_w + gain - 1) // gain)
                        w += skip
                        carry_in = min(c_cap, carry_in_w + skip * gain)
                        t_start_win, _ = _window_bounds(group, w)
                        used_in_w = 0
                        continue
                    # Otherwise carry_in is at steady state (0 or c_cap, or w < w0 -> wait until w0+1).
                    cand_here = _solve_subinterval(w_s, w_e, w_e, 0, conc_s, eff_w, None)
                    if cand_here is not None:
                        return cand_here
                    if c_cap == 0 or w > w0:
                        if conc_s * w_sec >= limit and group.exhaustion_policy == "report":
                            return None
                        if conc_s * w_sec >= limit and carry_in_w == 0:
                            return None
                        if conc_s * w_sec <= limit and carry_in_w == c_cap:
                            return None
                        if conc_s * w_sec == limit:
                            return None
                        if conc_s * w_sec > limit and carry_in_w > 0:
                            # auto_preempt mode: fast-forward full windows until carry drains below drain.
                            drain = conc_s * w_sec - limit
                            m_drain = carry_in_w // drain
                            if m_drain >= 1:
                                w += m_drain
                                carry_in = carry_in_w - m_drain * drain
                                t_start_win, _ = _window_bounds(group, w)
                                used_in_w = 0
                                continue
                    # Otherwise advance one window (e.g., crossing w0).
                    used_in_w = conc_s * w_sec
                    _, _, carry_in = _step_carry_window(group, w, carry_in, used_in_w)
                    w += 1
                    t_start_win = w_e
                    used_in_w = 0
                    continue

        # General window scan on [t_cur, w_e).
        has_downstream_carry = (c_cap > 0 and bisect.bisect_right(sorted_comm_ws, w) < len(sorted_comm_ws))
        used_at_win_entry = used_in_w
        max_extra_carry: Optional[int] = None
        if has_downstream_carry:
            max_extra_carry = _max_carryover_safe_extra(
                group, committed_by_w, sorted_comm_ws, w, carry_in_w, used_at_win_entry, max(0, eff_w - used_at_win_entry)
            )
        safe_cap_w = eff_w if max_extra_carry is None else (used_at_win_entry + max_extra_carry)

        while t_cur < w_e:
            conc_s = sum(st.units for st in stream_tasks)
            conc_sched, next_sched_t = _sched_conc_and_next(t_cur, w_e)
            rem_now = max(0, eff_w - used_in_w)
            safe_rem_now = max(0, safe_cap_w - used_in_w)

            if group.exhaustion_policy == "auto_preempt" and conc_s > 0 and safe_rem_now < conc_s:
                # At t_cur, safe_rem_now < conc_s < (conc_s + add_units) * horizon, so t_cur itself cannot be admitted.
                # Advancing past t_cur triggers auto-preemption at t_cur.
                _sort_preempt_victims_sim(stream_tasks)
                while stream_tasks and sum(st.units for st in stream_tasks) > safe_rem_now:
                    victim = stream_tasks.pop(0)
                    if resize_task_id is not None and victim.task_id == resize_task_id:
                        return None
                conc_s_after = sum(st.units for st in stream_tasks)
                used_in_w += conc_s_after
                t_cur += 1
                continue

            if group.exhaustion_policy == "auto_preempt" and conc_s > 0:
                run_slots = safe_rem_now // conc_s
                next_evt_t = min(next_sched_t, t_cur + run_slots)
            else:
                next_evt_t = next_sched_t

            rem_carry_at_a: Optional[int] = None
            if max_extra_carry is not None:
                rem_carry_at_a = max_extra_carry - (used_in_w - used_at_win_entry)

            cand = _solve_subinterval(t_cur, next_evt_t, w_e, conc_sched, conc_s, rem_now, rem_carry_at_a)
            if cand is not None:
                return cand

            used_in_w += (next_evt_t - t_cur) * conc_s
            t_cur = next_evt_t

        _, _, carry_in = _step_carry_window(group, w, carry_in, used_in_w)
        w += 1
        t_start_win = w_e
        used_in_w = committed_by_w.get(w, 0)


def _check_streaming_admission(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    ts: int,
    add_units: int,
    min_admission_sec: int,
    resize_task_id: Optional[str] = None,
) -> Tuple[Optional[str], Optional[int], Optional[int]]:
    min_adm = max(1, min_admission_sec)
    conc = _concurrent_at_ts(tasks, group.group_id, ts)
    w = _window_index(group, ts)
    _, w_end = _window_bounds(group, w)
    if group.max_concurrent_units is not None and conc + add_units > group.max_concurrent_units:
        earliest = _find_earliest_streaming_ts(group, tasks, ts, add_units, min_adm, resize_task_id)
        return "concurrency_limit_exceeded", w, earliest
    if add_units > 0:
        committed_map, inflight_map, total_map = _group_total_used_by_window(group, tasks, ts)
        carry_in_w = _compute_carryover_in(group, total_map, w)
        used_w = total_map.get(w, 0)
        eff_w = group.limit_units + carry_in_w
        remaining = max(0, eff_w - used_w)
        horizon = min(min_adm, w_end - ts)
        required = (conc + add_units) * horizon
        if remaining < required:
            earliest = _find_earliest_streaming_ts(group, tasks, ts, add_units, min_adm, resize_task_id)
            return "window_quota_exceeded", w, earliest
        if group.carryover_cap > 0:
            conc_s = _streaming_concurrent(tasks, group.group_id)
            delta_w = (conc_s + add_units) * horizon
            sorted_busy_ws = sorted(k for k, v in total_map.items() if v > 0)
            down_blk = _check_downstream_carryover_delta(
                group, total_map, sorted_busy_ws, w, carry_in_w, used_w, delta_w
            )
            if down_blk is not None:
                earliest = _find_earliest_streaming_ts(group, tasks, ts, add_units, min_adm, resize_task_id)
                return "window_quota_exceeded", down_blk, earliest
    return None, None, ts


def _advance_group_auto_preempt(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    start_ts: int,
    target_ts: int,
) -> List[Dict[str, Any]]:
    """Advance clock for one auto_preempt group from start_ts to target_ts."""
    if target_ts <= start_ts:
        return []
    running = [
        tk for tk in tasks.values()
        if tk.group_id == group.group_id and tk.state == "running" and tk.units > 0
    ]
    if not running:
        return []

    committed_map, _, total_at_start = _group_total_used_by_window(group, tasks, start_ts)
    sorted_comm_ws = sorted(k for k, v in committed_map.items() if v > 0)
    w = _window_index(group, start_ts)
    carry_in = _compute_carryover_in(group, total_at_start, w)
    used_in_w = total_at_start.get(w, 0)
    t = start_ts
    events_out: List[Dict[str, Any]] = []

    while t < target_ts and running:
        _, w_e = _window_bounds(group, w)
        seg_limit = min(target_ts, w_e)
        carry_in_w = 0 if (group.carryover_cap == 0 or w <= group.carryover_start_window) else carry_in
        eff_w = group.limit_units + carry_in_w
        if group.carryover_cap > 0 and bisect.bisect_right(sorted_comm_ws, w) < len(sorted_comm_ws):
            max_extra = _max_carryover_safe_extra(
                group, committed_map, sorted_comm_ws, w, carry_in_w, used_in_w, max(0, eff_w - used_in_w)
            )
            safe_cap_w = used_in_w + max_extra
        else:
            safe_cap_w = eff_w

        while t < seg_limit and running:
            active_units = sum(tk.units for tk in running)
            remaining = max(0, safe_cap_w - used_in_w)
            if remaining < active_units:
                # Deterministic victim order: (priority ASC, last_start_ts DESC, task_id DESC).
                running.sort(key=lambda tk: tk.task_id, reverse=True)
                running.sort(key=lambda tk: tk.last_start_ts, reverse=True)
                running.sort(key=lambda tk: tk.priority)
                while running and sum(tk.units for tk in running) > remaining:
                    victim = running.pop(0)
                    assert victim.active_start_ts is not None
                    _commit_segment(group, victim, victim.active_start_ts, t, victim.units)
                    victim.state = "preempted"
                    victim.active_start_ts = None
                    victim.last_transition_ts = t
                    events_out.append(
                        {
                            "ts": t,
                            "group_id": group.group_id,
                            "task_id": victim.task_id,
                            "window_index": w,
                            "priority": victim.priority,
                            "units": victim.units,
                            "reason": "window_quota_exhausted",
                        }
                    )
                if not running:
                    break
            else:
                step = min(seg_limit - t, remaining // active_units)
                used_in_w += step * active_units
                t += step

        if not running or t >= target_ts:
            break
        _, _, carry_in = _step_carry_window(group, w, carry_in, used_in_w)
        w += 1
        used_in_w = committed_map.get(w, 0)

    return events_out


def _advance_clock(
    groups: Dict[str, GroupConfig],
    tasks: Dict[str, TaskRecord],
    old_clock: int,
    target_ts: int,
    auto_preemptions: List[Dict[str, Any]],
) -> None:
    if target_ts <= old_clock:
        return
    batch: List[Tuple[int, str, int, Dict[str, Any]]] = []
    for gid in sorted(groups):
        group = groups[gid]
        if group.exhaustion_policy != "auto_preempt":
            continue
        group_preempts = _advance_group_auto_preempt(group, tasks, old_clock, target_ts)
        for idx, rec in enumerate(group_preempts):
            batch.append((rec["ts"], gid, idx, rec))
    if batch:
        batch.sort(key=lambda item: (item[0], item[1], item[2]))
        for _, _, _, rec in batch:
            auto_preemptions.append(rec)


def _effective_task_state(task: TaskRecord, as_of: int) -> str:
    if task.kind == "scheduled" and task.state == "scheduled" and task.scheduled_end_ts is not None:
        if as_of >= task.scheduled_end_ts:
            return "completed"
    return task.state


def _build_task_output(group: GroupConfig, task: TaskRecord, final_ts: int) -> Dict[str, Any]:
    per_window: Dict[int, int] = dict(task.committed_by_window)
    committed_total = sum(per_window.values())
    active_sec = sum(e - s for s, e, _ in task.segments)
    inflight_total = 0
    if task.state == "running" and task.active_start_ts is not None and final_ts > task.active_start_ts:
        dur = final_ts - task.active_start_ts
        active_sec += dur
        inflight_total = dur * task.units
        if inflight_total > 0:
            for w, val in _split_segment_usage(group, task.active_start_ts, final_ts, task.units).items():
                per_window[w] = per_window.get(w, 0) + val
    per_window_str = {str(k): v for k, v in sorted(per_window.items()) if v > 0}
    state = _effective_task_state(task, final_ts)
    terminal_ts = task.terminal_ts
    if state == "completed" and terminal_ts is None and task.scheduled_end_ts is not None:
        terminal_ts = task.scheduled_end_ts
    return {
        "task_id": task.task_id,
        "group_id": task.group_id,
        "kind": task.kind,
        "state": state,
        "units": task.units,
        "priority": task.priority,
        "submit_ts": task.submit_ts,
        "active_start_ts": task.active_start_ts,
        "scheduled_end_ts": task.scheduled_end_ts,
        "terminal_ts": terminal_ts,
        "total_active_sec": active_sec,
        "total_usage_units": committed_total + inflight_total,
        "committed_units": committed_total,
        "inflight_units": inflight_total,
        "per_window_usage": per_window_str,
        "segments": [[s, e, u] for s, e, u in task.segments],
    }


def _build_group_output(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    as_of: int,
    include_current: bool = False,
) -> Dict[str, Any]:
    committed_map, inflight_map, total_map = _group_total_used_by_window(group, tasks, as_of)
    cur_w = _window_index(group, as_of)

    window_indices: Set[int] = set(total_map.keys())
    active_by_w: Dict[int, List[str]] = {}
    for task in tasks.values():
        if task.group_id != group.group_id:
            continue
        if task.state == "running" and task.active_start_ts is not None:
            w_first = _window_index(group, task.active_start_ts)
            for w in range(w_first, cur_w + 1):
                window_indices.add(w)
                active_by_w.setdefault(w, []).append(task.task_id)
    if include_current:
        window_indices.add(cur_w)

    sorted_ws = sorted(window_indices)
    windows_out: Dict[str, Dict[str, Any]] = {}
    total_comm = 0
    total_inf = 0

    if sorted_ws:
        # Incrementally propagate carryover across all windows in O(len(sorted_ws)).
        carry = _compute_carryover_in(group, total_map, sorted_ws[0])
        prev_w = sorted_ws[0]
        for w in sorted_ws:
            if w > prev_w:
                carry = _advance_carry_empty(group, prev_w, carry, w)
            used_w = total_map.get(w, 0)
            carry_in_w, _, next_carry = _step_carry_window(group, w, carry, used_w)
            active_ids = sorted(set(active_by_w.get(w, [])))
            snap = _build_window_snapshot_dict(
                group,
                w,
                carry_in_w,
                committed_map.get(w, 0),
                inflight_map.get(w, 0),
                active_ids,
            )
            if (include_current and w == cur_w) or snap["total_used_units"] > 0 or snap["active_task_ids"]:
                windows_out[str(w)] = snap
                total_comm += snap["committed_units"]
                total_inf += snap["inflight_units"]
            carry = next_carry
            prev_w = w + 1

    return {
        "window_sec": group.window_sec,
        "epoch_offset": group.epoch_offset,
        "limit_units": group.limit_units,
        "max_concurrent_units": group.max_concurrent_units,
        "carryover_cap": group.carryover_cap,
        "carryover_start_window": group.carryover_start_window,
        "exhaustion_policy": group.exhaustion_policy,
        "concurrent_units": _concurrent_at_ts(tasks, group.group_id, as_of),
        "running_task_ids": _active_task_ids_at_ts(tasks, group.group_id, as_of),
        "total_committed_units": total_comm,
        "total_inflight_units": total_inf,
        "total_used_units": total_comm + total_inf,
        "windows": windows_out,
    }


def run(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Run quota accounting simulation over group configs and scheduling/lifecycle event stream."""
    groups = _parse_groups(payload)
    tasks: Dict[str, TaskRecord] = {}
    event_results: List[Dict[str, Any]] = []
    auto_preemptions: List[Dict[str, Any]] = []
    queries: List[Dict[str, Any]] = []
    seen_event_ids: Set[str] = set()

    clock: Optional[int] = None
    initial_ts = int(payload.get("initial_ts", 0))

    for ev in payload.get("events", []):
        raw_type = str(ev.get("type", ""))
        ev_type = EVENT_ALIASES.get(raw_type, raw_type)
        if ev_type == "schedule":
            start_ts_val = int(ev.get("start", ev.get("start_ts", ev.get("ts", 0))))
            ts = int(ev.get("ts", start_ts_val))
        else:
            ts = int(ev["ts"]) if "ts" in ev else (initial_ts if clock is None else clock)

        # Strict idempotency check BEFORE any clock update or state mutation.
        ev_id = ev.get("event_id")
        if ev_id is not None:
            ev_id_key = str(ev_id)
            if ev_id_key in seen_event_ids:
                dup_gid = _extract_group_id(ev)
                if dup_gid is None and ev.get("task_id") is not None:
                    existing_t = tasks.get(str(ev["task_id"]))
                    if existing_t is not None:
                        dup_gid = existing_t.group_id
                _record_event_result(event_results, ev, ev_type, "duplicate", "duplicate_event_id", dup_gid, ts)
                continue
            seen_event_ids.add(ev_id_key)

        prev_clock = clock
        if clock is None:
            clock = ts
        elif ts > clock:
            _advance_clock(groups, tasks, clock, ts, auto_preemptions)
            clock = ts

        if ev_type == "schedule":
            gid = _extract_group_id(ev) or ""
            task_id = str(ev.get("task_id", ""))
            start = int(ev.get("start", ev.get("start_ts", ts)))
            end = int(ev.get("end", ev.get("end_ts", start)))
            units = int(ev.get("units", 1))
            priority = int(ev.get("priority", 0))
            if gid not in groups:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_group", gid, ts)
                continue
            if task_id in tasks:
                _record_event_result(event_results, ev, ev_type, "rejected", "duplicate_task_id", gid, ts)
                continue
            if units < 0:
                _record_event_result(event_results, ev, ev_type, "rejected", "invalid_units", gid, ts)
                continue
            if end < start:
                _record_event_result(event_results, ev, ev_type, "rejected", "invalid_interval", gid, ts)
                continue
            reason, blk_w, earliest = _check_schedule(groups[gid], tasks, start, end, units, clock)
            if reason is not None:
                _record_event_result(event_results, ev, ev_type, "rejected", reason, gid, ts, blk_w, earliest)
                continue
            rec = TaskRecord(
                task_id=task_id,
                group_id=gid,
                kind="scheduled",
                state="completed" if end == start else "scheduled",
                units=units,
                priority=priority,
                submit_ts=start,
                last_start_ts=start,
                last_transition_ts=start,
                active_start_ts=None,
                scheduled_end_ts=end,
                terminal_ts=start if end == start else None,
            )
            if end > start:
                _commit_segment(groups[gid], rec, start, end, units)
            tasks[task_id] = rec
            _record_event_result(event_results, ev, ev_type, "accepted", None, gid, ts, None, start)

        elif ev_type == "submit":
            gid = _extract_group_id(ev) or ""
            task_id = str(ev.get("task_id", ""))
            units = int(ev.get("units", 0))
            priority = int(ev.get("priority", 0))
            min_adm = int(ev.get("min_admission_sec", 1))
            if prev_clock is not None and ts < prev_clock:
                _record_event_result(event_results, ev, ev_type, "rejected", "out_of_order_event", gid, ts)
                continue
            if gid not in groups:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_group", gid, ts)
                continue
            if task_id in tasks:
                _record_event_result(event_results, ev, ev_type, "rejected", "duplicate_task_id", gid, ts)
                continue
            if units < 0:
                _record_event_result(event_results, ev, ev_type, "rejected", "invalid_units", gid, ts)
                continue
            reason, blk_w, earliest = _check_streaming_admission(groups[gid], tasks, ts, units, min_adm)
            if reason is not None:
                _record_event_result(event_results, ev, ev_type, "rejected", reason, gid, ts, blk_w, earliest)
                continue
            tasks[task_id] = TaskRecord(
                task_id=task_id,
                group_id=gid,
                kind="streaming",
                state="running",
                units=units,
                priority=priority,
                submit_ts=ts,
                last_start_ts=ts,
                last_transition_ts=ts,
                active_start_ts=ts,
            )
            _record_event_result(event_results, ev, ev_type, "accepted", None, gid, ts, None, ts)

        elif ev_type == "checkpoint":
            _record_event_result(event_results, ev, ev_type, "accepted", None, _extract_group_id(ev), ts)

        elif ev_type == "resize":
            task_id = str(ev.get("task_id", ""))
            new_units = int(ev.get("new_units", 0))
            task = tasks.get(task_id)
            if prev_clock is not None and ts < prev_clock:
                gid_out = task.group_id if task is not None else _extract_group_id(ev)
                _record_event_result(event_results, ev, ev_type, "rejected", "out_of_order_event", gid_out, ts)
                continue
            if task is None:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_task", _extract_group_id(ev), ts)
                continue
            if new_units < 0:
                _record_event_result(event_results, ev, ev_type, "rejected", "invalid_units", task.group_id, ts)
                continue
            if _effective_task_state(task, ts) in ("completed", "cancelled"):
                _record_event_result(event_results, ev, ev_type, "rejected", "already_terminal", task.group_id, ts)
                continue
            group = groups[task.group_id]
            if task.kind == "scheduled":
                assert task.scheduled_end_ts is not None
                eff_start = max(ts, task.submit_ts)
                delta = new_units - task.units
                if delta > 0:
                    reason, blk_w, earliest = _check_scheduled_tail_scale_up(
                        group, tasks, task, eff_start, task.scheduled_end_ts, delta, clock
                    )
                    if reason is not None:
                        _record_event_result(
                            event_results, ev, ev_type, "rejected", reason, task.group_id, ts, blk_w, earliest
                        )
                        continue
                new_segs: List[Tuple[int, int, int]] = []
                for s, e, u in task.segments:
                    if e <= ts:
                        new_segs.append((s, e, u))
                    elif s < ts < e:
                        new_segs.append((s, ts, u))
                        new_segs.append((ts, e, new_units))
                    else:
                        new_segs.append((s, e, new_units))
                task.segments = new_segs
                _rebuild_committed(group, task)
                task.units = new_units
                task.last_transition_ts = ts
                _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)
                continue

            if task.state == "running":
                delta = new_units - task.units
                if delta > 0:
                    reason, blk_w, earliest = _check_streaming_admission(
                        group, tasks, ts, delta, 1, resize_task_id=task.task_id
                    )
                    if reason is not None:
                        _record_event_result(
                            event_results, ev, ev_type, "rejected", reason, task.group_id, ts, blk_w, earliest
                        )
                        continue
                assert task.active_start_ts is not None
                _commit_segment(group, task, task.active_start_ts, ts, task.units)
                task.active_start_ts = ts
            task.units = new_units
            task.last_transition_ts = ts
            _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)

        elif ev_type == "preempt":
            task_id = str(ev.get("task_id", ""))
            task = tasks.get(task_id)
            if prev_clock is not None and ts < prev_clock:
                gid_out = task.group_id if task is not None else _extract_group_id(ev)
                _record_event_result(event_results, ev, ev_type, "rejected", "out_of_order_event", gid_out, ts)
                continue
            if task is None:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_task", _extract_group_id(ev), ts)
                continue
            if task.state != "running":
                _record_event_result(event_results, ev, ev_type, "rejected", "not_running", task.group_id, ts)
                continue
            assert task.active_start_ts is not None
            _commit_segment(groups[task.group_id], task, task.active_start_ts, ts, task.units)
            task.state = "preempted"
            task.active_start_ts = None
            task.last_transition_ts = ts
            _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)

        elif ev_type == "resume":
            task_id = str(ev.get("task_id", ""))
            min_adm = int(ev.get("min_admission_sec", 1))
            task = tasks.get(task_id)
            if prev_clock is not None and ts < prev_clock:
                gid_out = task.group_id if task is not None else _extract_group_id(ev)
                _record_event_result(event_results, ev, ev_type, "rejected", "out_of_order_event", gid_out, ts)
                continue
            if task is None:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_task", _extract_group_id(ev), ts)
                continue
            if task.state != "preempted":
                _record_event_result(event_results, ev, ev_type, "rejected", "not_preempted", task.group_id, ts)
                continue
            reason, blk_w, earliest = _check_streaming_admission(groups[task.group_id], tasks, ts, task.units, min_adm)
            if reason is not None:
                _record_event_result(
                    event_results, ev, ev_type, "rejected", reason, task.group_id, ts, blk_w, earliest
                )
                continue
            task.state = "running"
            task.active_start_ts = ts
            task.last_start_ts = ts
            task.last_transition_ts = ts
            _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts, None, ts)

        elif ev_type in ("complete", "cancel"):
            task_id = str(ev.get("task_id", ""))
            task = tasks.get(task_id)
            if task is None:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_task", _extract_group_id(ev), ts)
                continue
            if task.state in ("completed", "cancelled"):
                _record_event_result(event_results, ev, ev_type, "rejected", "already_terminal", task.group_id, ts)
                continue
            group = groups[task.group_id]
            if task.kind == "scheduled":
                assert task.scheduled_end_ts is not None
                if ts >= task.scheduled_end_ts:
                    _record_event_result(event_results, ev, ev_type, "rejected", "already_terminal", task.group_id, ts)
                    continue
                new_segs = []
                for s, e, u in task.segments:
                    if s < ts:
                        new_segs.append((s, min(e, ts), u))
                task.segments = new_segs
                _rebuild_committed(group, task)
                task.state = "completed" if ev_type == "complete" else "cancelled"
                task.terminal_ts = ts
                task.last_transition_ts = ts
                _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)
                continue

            # Streaming task: supports late/out-of-order terminal reconciliation at event ts.
            if task.state == "running":
                assert task.active_start_ts is not None
                if ts < task.active_start_ts:
                    _record_event_result(
                        event_results, ev, ev_type, "rejected", "timestamp_before_last_transition", task.group_id, ts
                    )
                    continue
                _commit_segment(group, task, task.active_start_ts, ts, task.units)
                task.active_start_ts = None
            else:
                # Preempted streaming task.
                if ts < task.last_transition_ts:
                    _record_event_result(
                        event_results, ev, ev_type, "rejected", "timestamp_before_last_transition", task.group_id, ts
                    )
                    continue
            task.state = "completed" if ev_type == "complete" else "cancelled"
            task.terminal_ts = ts
            task.last_transition_ts = ts
            _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)

        elif ev_type == "query_window":
            gid = _extract_group_id(ev) or ""
            if gid not in groups:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_group", gid, ts)
                continue
            group = groups[gid]
            win_idx = int(ev["window_index"]) if ev.get("window_index") is not None else _window_index(group, clock)
            snap = _window_snapshot(group, tasks, win_idx, clock)
            queries.append(
                {
                    "event_id": ev.get("event_id"),
                    "type": "query_window",
                    "group_id": gid,
                    "ts": clock,
                    **snap,
                }
            )
            _record_event_result(event_results, ev, ev_type, "accepted", None, gid, ts)

        elif ev_type == "query_group":
            gid = _extract_group_id(ev) or ""
            if gid not in groups:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_group", gid, ts)
                continue
            group = groups[gid]
            g_out = _build_group_output(group, tasks, clock, include_current=True)
            queries.append(
                {
                    "event_id": ev.get("event_id"),
                    "type": "query_group",
                    "group_id": gid,
                    "ts": clock,
                    "current_window": _window_index(group, clock),
                    "concurrent_units": g_out["concurrent_units"],
                    "running_task_ids": g_out["running_task_ids"],
                    "total_committed_units": g_out["total_committed_units"],
                    "total_inflight_units": g_out["total_inflight_units"],
                    "total_used_units": g_out["total_used_units"],
                    "windows": g_out["windows"],
                }
            )
            _record_event_result(event_results, ev, ev_type, "accepted", None, gid, ts)

        else:
            _record_event_result(
                event_results, ev, ev_type, "rejected", "unknown_event_type", _extract_group_id(ev), ts
            )

    final_ts = initial_ts if clock is None else clock
    groups_out = {
        gid: _build_group_output(groups[gid], tasks, final_ts, include_current=False)
        for gid in sorted(groups)
    }
    tasks_out = {
        task_id: _build_task_output(groups[tasks[task_id].group_id], tasks[task_id], final_ts)
        for task_id in sorted(tasks)
    }
    return {
        "status": "ok",
        "final_ts": final_ts,
        "event_results": event_results,
        "auto_preemptions": auto_preemptions,
        "queries": queries,
        "groups": groups_out,
        "tasks": tasks_out,
    }


def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: python3 engine.py <payload.json>", file=sys.stderr)
        raise SystemExit(2)
    payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    print(json.dumps(run(payload), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
