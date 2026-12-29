#!/usr/bin/env python3
"""Exact Piecewise Cross-Window Quota Ledger & Scheduler Engine (Order #22725 / Bid #110410).

Pure Python 3.12 stdlib implementation with exact integer unit-slot arithmetic
(zero floating-point drift). Supports aligned half-open reset windows [epoch+k*W, epoch+(k+1)*W),
bounded interval scheduling with hard cross-window quota admission and exact earliest_schedulable_ts,
window-end cancellation, concurrent multi-group isolation, streaming task lifecycle
(submit/start, checkpoint/tick, resize, preempt, resume, complete, cancel, query_window, query_group),
carryover caps, deterministic ceiling auto-preemption, event_id idempotency, and late terminal reconciliation.
"""
from __future__ import annotations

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


def _window_index(group: GroupConfig, ts: int) -> int:
    return (ts - group.epoch_offset) // group.window_sec


def _window_bounds(group: GroupConfig, window_idx: int) -> Tuple[int, int]:
    start = group.epoch_offset + window_idx * group.window_sec
    return start, start + group.window_sec


def _split_segment_across_windows(
    group: GroupConfig,
    start_ts: int,
    end_ts: int,
    units: int,
) -> Dict[int, int]:
    """Split half-open [start_ts, end_ts) at rate `units` across all aligned reset windows."""
    if end_ts <= start_ts or units <= 0:
        return {}
    k_start = _window_index(group, start_ts)
    k_end = _window_index(group, end_ts - 1)
    result: Dict[int, int] = {}
    for k in range(k_start, k_end + 1):
        w_start, w_end = _window_bounds(group, k)
        overlap = min(end_ts, w_end) - max(start_ts, w_start)
        if overlap > 0:
            result[k] = overlap * units
    return result


def _spanned_window_indices(group: GroupConfig, start_ts: int, end_ts: int) -> List[int]:
    if end_ts <= start_ts:
        return []
    k_start = _window_index(group, start_ts)
    k_end = _window_index(group, end_ts - 1)
    return list(range(k_start, k_end + 1))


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


def _resolve_event_group(ev: Dict[str, Any], tasks: Dict[str, TaskRecord]) -> Optional[str]:
    task_id = ev.get("task_id")
    if task_id is not None and str(task_id) in tasks:
        return tasks[str(task_id)].group_id
    return _extract_group_id(ev)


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


def _rebuild_committed(group: GroupConfig, task: TaskRecord) -> None:
    """Recompute exact per-window committed ledger for a task from its half-open segments."""
    task.committed_by_window.clear()
    for s, e, u in task.segments:
        for w, usage in _split_segment_across_windows(group, s, e, u).items():
            task.committed_by_window[w] = task.committed_by_window.get(w, 0) + usage


def _commit_segment(group: GroupConfig, task: TaskRecord, start_ts: int, end_ts: int, units: int) -> None:
    if end_ts <= start_ts:
        return
    task.segments.append((start_ts, end_ts, units))
    for w, usage in _split_segment_across_windows(group, start_ts, end_ts, units).items():
        task.committed_by_window[w] = task.committed_by_window.get(w, 0) + usage


def _concurrent_at_ts(
    tasks: Dict[str, TaskRecord],
    group_id: str,
    ts: int,
    exclude_task_id: Optional[str] = None,
) -> int:
    total = 0
    for task in tasks.values():
        if task.group_id != group_id or task.task_id == exclude_task_id:
            continue
        if task.state == "running":
            if task.active_start_ts is None or ts >= task.active_start_ts:
                total += task.units
        elif task.kind == "scheduled":
            for s, e, u in task.segments:
                if s <= ts < e:
                    total += u
    return total


def _active_task_ids_at_ts(tasks: Dict[str, TaskRecord], group_id: str, ts: int) -> List[str]:
    ids: List[str] = []
    for task in tasks.values():
        if task.group_id != group_id:
            continue
        if task.state == "running":
            ids.append(task.task_id)
        elif task.kind == "scheduled":
            if any(s <= ts < e for s, e, _ in task.segments):
                ids.append(task.task_id)
    return sorted(ids)


def _group_usage_maps(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    as_of: int,
    exclude_task_id: Optional[str] = None,
) -> Tuple[Dict[int, int], Dict[int, int], Dict[int, Set[str]]]:
    """Compute exact committed, in-flight, and active-task maps across all windows up to `as_of`."""
    committed: Dict[int, int] = {}
    inflight: Dict[int, int] = {}
    active_ids: Dict[int, Set[str]] = {}
    cur_w = _window_index(group, as_of)

    for task in tasks.values():
        if task.group_id != group.group_id or task.task_id == exclude_task_id:
            continue
        for w, val in task.committed_by_window.items():
            if val > 0:
                committed[w] = committed.get(w, 0) + val
        if task.state == "running" and task.active_start_ts is not None:
            if as_of > task.active_start_ts:
                if task.units > 0:
                    for w, val in _split_segment_across_windows(
                        group, task.active_start_ts, as_of, task.units
                    ).items():
                        inflight[w] = inflight.get(w, 0) + val
                for w in _spanned_window_indices(group, task.active_start_ts, as_of):
                    active_ids.setdefault(w, set()).add(task.task_id)
            active_ids.setdefault(cur_w, set()).add(task.task_id)

    return committed, inflight, active_ids


def _carryover_in_total(
    group: GroupConfig,
    total_by_w: Dict[int, int],
    target_window: int,
) -> int:
    """Compute bounded unused-quota carryover entering `target_window` in O(#nonempty_windows)."""
    cap = group.carryover_cap
    if cap <= 0 or target_window <= group.carryover_start_window:
        return 0
    limit = group.limit_units
    start_w = group.carryover_start_window

    carry = 0
    cursor = start_w
    for w in sorted(k for k, v in total_by_w.items() if start_w <= k < target_window and v > 0):
        if w > cursor:
            carry = min(cap, carry + (w - cursor) * limit)
        eff = limit + carry
        unused = max(0, eff - total_by_w[w])
        carry = min(cap, unused)
        cursor = w + 1
    if target_window > cursor:
        carry = min(cap, carry + (target_window - cursor) * limit)
    return carry


def _combine_usage_maps(committed: Dict[int, int], inflight: Dict[int, int]) -> Dict[int, int]:
    combined: Dict[int, int] = {}
    for w, v in committed.items():
        if v > 0:
            combined[w] = combined.get(w, 0) + v
    for w, v in inflight.items():
        if v > 0:
            combined[w] = combined.get(w, 0) + v
    return combined


def _window_snapshot_from_maps(
    group: GroupConfig,
    committed: Dict[int, int],
    inflight: Dict[int, int],
    active_ids: Dict[int, Set[str]],
    window_idx: int,
) -> Dict[str, Any]:
    w_start, w_end = _window_bounds(group, window_idx)
    comm = committed.get(window_idx, 0)
    inf = inflight.get(window_idx, 0)
    total_used = comm + inf
    combined = _combine_usage_maps(committed, inflight)
    carry = _carryover_in_total(group, combined, window_idx)
    eff_limit = group.limit_units + carry
    return {
        "window_index": window_idx,
        "window_start": w_start,
        "window_end": w_end,
        "limit_units": group.limit_units,
        "carryover_in": carry,
        "effective_limit": eff_limit,
        "committed_units": comm,
        "inflight_units": inf,
        "total_used_units": total_used,
        "remaining_units": max(0, eff_limit - total_used),
        "overrun_units": max(0, total_used - eff_limit),
        "exhausted": total_used >= eff_limit,
        "active_task_ids": sorted(active_ids.get(window_idx, set())),
    }


def _window_snapshot(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    window_idx: int,
    as_of: int,
) -> Dict[str, Any]:
    committed, inflight, active_ids = _group_usage_maps(group, tasks, as_of)
    return _window_snapshot_from_maps(group, committed, inflight, active_ids, window_idx)


def _first_concurrency_violation(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    start: int,
    end: int,
    add_units: int,
    exclude_task_id: Optional[str] = None,
    extra_segments: Optional[List[Tuple[int, int, int]]] = None,
) -> Optional[int]:
    """Return earliest slot t in [start, end) violating max_concurrent_units, else None."""
    if group.max_concurrent_units is None or add_units <= 0 or end <= start:
        return None
    cap = group.max_concurrent_units
    if add_units > cap:
        return start

    deltas: Dict[int, int] = {start: 0}
    for task in tasks.values():
        if task.group_id != group.group_id or task.task_id == exclude_task_id:
            continue
        if task.state == "running" and task.units > 0:
            a_s = start if task.active_start_ts is None else max(start, task.active_start_ts)
            if a_s < end:
                deltas[a_s] = deltas.get(a_s, 0) + task.units
                deltas[end] = deltas.get(end, 0) - task.units
        elif task.kind == "scheduled":
            for s, e, u in task.segments:
                if u > 0 and e > start and s < end:
                    cs = max(s, start)
                    ce = min(e, end)
                    deltas[cs] = deltas.get(cs, 0) + u
                    deltas[ce] = deltas.get(ce, 0) - u
    if extra_segments:
        for s, e, u in extra_segments:
            if u > 0 and e > start and s < end:
                cs = max(s, start)
                ce = min(e, end)
                deltas[cs] = deltas.get(cs, 0) + u
                deltas[ce] = deltas.get(ce, 0) - u

    running = 0
    for pos in sorted(deltas):
        if pos >= end:
            break
        running += deltas[pos]
        if running + add_units > cap:
            return pos
    return None


def _validate_interval_segments(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    new_segments: List[Tuple[int, int, int]],
    as_of: int,
    exclude_task_id: Optional[str] = None,
) -> Tuple[Optional[str], Optional[int], Optional[int]]:
    """Validate concurrency and hard cross-window quotas for candidate half-open segments."""
    if not new_segments:
        return None, None, None

    if group.max_concurrent_units is not None:
        for idx, (s, e, u) in enumerate(new_segments):
            prior = new_segments[:idx]
            bad_slot = _first_concurrency_violation(group, tasks, s, e, u, exclude_task_id, prior)
            if bad_slot is not None:
                return "concurrency_limit_exceeded", _window_index(group, bad_slot), bad_slot

    committed, inflight, _ = _group_usage_maps(group, tasks, as_of, exclude_task_id=exclude_task_id)
    existing = _combine_usage_maps(committed, inflight)
    delta: Dict[int, int] = {}
    for s, e, u in new_segments:
        for w, val in _split_segment_across_windows(group, s, e, u).items():
            delta[w] = delta.get(w, 0) + val
    if not delta:
        return None, None, None

    proposed = dict(existing)
    for w, val in delta.items():
        proposed[w] = proposed.get(w, 0) + val

    min_delta_w = min(delta.keys())
    check_windows = set(delta.keys())
    if group.carryover_cap > 0:
        for w, val in existing.items():
            if val > 0 and w > min_delta_w:
                check_windows.add(w)

    for w in sorted(check_windows):
        eff = group.limit_units + _carryover_in_total(group, proposed, w)
        if proposed.get(w, 0) > eff:
            return "window_quota_exceeded", w, None
    return None, None, None


def _find_earliest_schedulable_ts(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    start: int,
    dur: int,
    units: int,
    as_of: int,
) -> Optional[int]:
    """Compute exact earliest integer t >= start where [t, t + dur) at rate `units` is admissible."""
    if dur == 0 or units == 0:
        return start
    if group.max_concurrent_units is not None:
        open_running_u = sum(
            t.units for t in tasks.values() if t.group_id == group.group_id and t.state == "running"
        )
        if open_running_u + units > group.max_concurrent_units:
            return None

    if group.limit_units + group.carryover_cap < units:
        return None
    if group.carryover_cap == 0:
        if group.limit_units <= 0:
            return None
        max_slots_per_win = group.limit_units // units
        if max_slots_per_win < group.window_sec and dur > 2 * max_slots_per_win:
            return None

    committed, inflight, _ = _group_usage_maps(group, tasks, as_of)
    existing = _combine_usage_maps(committed, inflight)

    max_end = max(start, as_of)
    for t in tasks.values():
        if t.group_id != group.group_id:
            continue
        for _, e, _ in t.segments:
            if e > max_end:
                max_end = e

    k_after = _window_index(group, max_end) + 1
    sat_wins = ((group.carryover_cap // group.limit_units) + 2) if (
        group.carryover_cap > 0 and group.limit_units > 0
    ) else 0
    periodic_start, _ = _window_bounds(group, k_after + sat_wins)
    search_end = periodic_start + group.window_sec

    t_cand = start
    while t_cand <= search_end:
        reason, blk_w, blk_slot = _validate_interval_segments(group, tasks, [(t_cand, t_cand + dur, units)], as_of)
        if reason is None:
            return t_cand
        if reason == "concurrency_limit_exceeded":
            t_cand = max(t_cand + 1, (blk_slot + 1) if blk_slot is not None else t_cand + 1)
        else:
            assert blk_w is not None
            _, w_end = _window_bounds(group, blk_w)
            k_start = _window_index(group, t_cand)
            if group.carryover_cap == 0 or blk_w == k_start:
                eff_k = group.limit_units + _carryover_in_total(group, existing, blk_w)
                max_slots_k = max(0, (eff_k - existing.get(blk_w, 0)) // units)
                t_cand = max(t_cand + 1, w_end - max_slots_k)
            else:
                t_cand += 1
    return None


def _check_streaming_admission(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    ts: int,
    add_units: int,
    min_admission_sec: int,
) -> Tuple[Optional[str], Optional[int], Optional[int]]:
    """Check concurrency and cross-window-aware current-window quota headroom for streaming submit/resume."""
    conc = _concurrent_at_ts(tasks, group.group_id, ts)
    w = _window_index(group, ts)
    _, w_end = _window_bounds(group, w)
    if group.max_concurrent_units is not None and conc + add_units > group.max_concurrent_units:
        earliest = _find_earliest_streaming_ts(group, tasks, ts, add_units, min_admission_sec)
        return "concurrency_limit_exceeded", w, earliest
    if add_units > 0:
        committed, inflight, active_ids = _group_usage_maps(group, tasks, ts)
        snap = _window_snapshot_from_maps(group, committed, inflight, active_ids, w)
        horizon = min(max(1, min_admission_sec), w_end - ts)
        required = (conc + add_units) * horizon
        if snap["remaining_units"] < required:
            earliest = _find_earliest_streaming_ts(group, tasks, ts, add_units, min_admission_sec)
            return "window_quota_exceeded", w, earliest
    return None, None, ts


def _find_earliest_streaming_ts(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    ts: int,
    add_units: int,
    min_admission_sec: int,
) -> Optional[int]:
    """Find earliest integer t > ts where a streaming submit/resume passes admission under current ledger."""
    if add_units <= 0:
        return ts
    open_running_u = sum(
        t.units for t in tasks.values() if t.group_id == group.group_id and t.state == "running"
    )
    if group.max_concurrent_units is not None and open_running_u + add_units > group.max_concurrent_units:
        return None
    if group.limit_units + group.carryover_cap < (open_running_u + add_units):
        return None

    committed, inflight, active_ids = _group_usage_maps(group, tasks, ts)
    max_end = ts
    seg_ends: Set[int] = set()
    for t in tasks.values():
        if t.group_id != group.group_id:
            continue
        for _, e, _ in t.segments:
            if e > ts:
                seg_ends.add(e)
            if e > max_end:
                max_end = e

    k_after = _window_index(group, max_end) + 1
    sat_wins = ((group.carryover_cap // group.limit_units) + 2) if (
        group.carryover_cap > 0 and group.limit_units > 0
    ) else 0
    periodic_start, _ = _window_bounds(group, k_after + sat_wins)
    search_end = periodic_start + group.window_sec

    t_cand = ts + 1
    while t_cand <= search_end:
        w = _window_index(group, t_cand)
        _, w_end = _window_bounds(group, w)
        conc = _concurrent_at_ts(tasks, group.group_id, t_cand)
        if group.max_concurrent_units is not None and conc + add_units > group.max_concurrent_units:
            next_ends = [e for e in seg_ends if e > t_cand]
            if not next_ends:
                return None
            t_cand = min(next_ends)
            continue
        snap = _window_snapshot_from_maps(group, committed, inflight, active_ids, w)
        horizon = min(max(1, min_admission_sec), w_end - t_cand)
        rate = conc + add_units
        if snap["remaining_units"] >= rate * horizon:
            return t_cand
        max_h = snap["remaining_units"] // rate
        if max_h >= 1:
            t_jump = w_end - max_h
            if t_jump > t_cand:
                t_cand = t_jump
                continue
        next_ends = [e for e in seg_ends if t_cand < e < w_end]
        t_cand = min(next_ends) if next_ends else w_end
    return None


def _select_preemption_victim(running_pos: List[TaskRecord]) -> TaskRecord:
    """Deterministic victim order: lowest priority, then newest start/resume, then largest task_id."""
    ordered = list(running_pos)
    ordered.sort(key=lambda x: x.task_id, reverse=True)
    ordered.sort(key=lambda x: x.last_start_ts, reverse=True)
    ordered.sort(key=lambda x: x.priority)
    return ordered[0]


def _advance_clock(
    groups: Dict[str, GroupConfig],
    tasks: Dict[str, TaskRecord],
    clock: Optional[int],
    target_ts: int,
    auto_preemptions: List[Dict[str, Any]],
) -> int:
    """Advance monotonic simulation clock to target_ts, enforcing auto_preempt ceilings across windows."""
    if clock is None:
        return target_ts
    if target_ts <= clock:
        return clock

    step_preemptions: List[Dict[str, Any]] = []
    for gid in sorted(groups):
        group = groups[gid]
        if group.exhaustion_policy != "auto_preempt":
            continue
        k_from = _window_index(group, clock)
        k_to = _window_index(group, target_ts - 1)
        for k in range(k_from, k_to + 1):
            w_start, w_end = _window_bounds(group, k)
            t = max(clock, w_start)
            t_end = min(target_ts, w_end)
            while t < t_end:
                running_pos = [
                    task
                    for task in tasks.values()
                    if task.group_id == gid and task.state == "running" and task.units > 0
                ]
                if not running_pos:
                    break
                active_u = sum(task.units for task in running_pos)
                snap = _window_snapshot(group, tasks, k, t)
                rem = snap["remaining_units"]
                if rem < active_u:
                    victim = _select_preemption_victim(running_pos)
                    assert victim.active_start_ts is not None
                    _commit_segment(group, victim, victim.active_start_ts, t, victim.units)
                    victim.state = "preempted"
                    victim.active_start_ts = None
                    victim.last_transition_ts = t
                    step_preemptions.append(
                        {
                            "ts": t,
                            "group_id": gid,
                            "task_id": victim.task_id,
                            "window": k,
                            "reason": "quota_exhausted",
                        }
                    )
                else:
                    dt = min(t_end - t, rem // active_u)
                    t += dt

            remaining_u = sum(
                task.units
                for task in tasks.values()
                if task.group_id == gid and task.state == "running" and task.units > 0
            )
            has_future_scheduled = any(
                task.group_id == gid and task.kind == "scheduled" and any(e > w_end for _, e, _ in task.segments)
                for task in tasks.values()
            )
            if remaining_u == 0 or (
                not has_future_scheduled and remaining_u * group.window_sec <= group.limit_units
            ):
                break

    step_preemptions.sort(key=lambda p: (p["ts"], p["group_id"]))
    auto_preemptions.extend(step_preemptions)
    return target_ts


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
        if task.units > 0:
            splits = _split_segment_across_windows(group, task.active_start_ts, final_ts, task.units)
            for w, val in splits.items():
                per_window[w] = per_window.get(w, 0) + val
                inflight_total += val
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
    committed, inflight, active_ids = _group_usage_maps(group, tasks, as_of)
    window_indices = set(committed.keys()) | set(inflight.keys()) | set(active_ids.keys())
    if include_current:
        window_indices.add(_window_index(group, as_of))

    windows_out: Dict[str, Dict[str, Any]] = {}
    total_comm = 0
    total_inf = 0
    for w in sorted(window_indices):
        snap = _window_snapshot_from_maps(group, committed, inflight, active_ids, w)
        if include_current or snap["total_used_units"] > 0 or snap["active_task_ids"]:
            windows_out[str(w)] = snap
            total_comm += snap["committed_units"]
            total_inf += snap["inflight_units"]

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
    """Run exact piecewise cross-window quota accounting over group configs and event stream."""
    groups = _parse_groups(payload)
    tasks: Dict[str, TaskRecord] = {}
    seen_event_ids: Set[str] = set()
    event_results: List[Dict[str, Any]] = []
    auto_preemptions: List[Dict[str, Any]] = []
    queries: List[Dict[str, Any]] = []

    clock: Optional[int] = None
    initial_ts = int(payload.get("initial_ts", 0))

    for ev in payload.get("events", []):
        raw_type = str(ev.get("type", ""))
        ev_type = EVENT_ALIASES.get(raw_type, raw_type)
        if ev_type == "schedule":
            start = int(ev.get("start", ev.get("start_ts", ev.get("ts", 0))))
            ts = int(ev.get("ts", start))
        else:
            ts = int(ev["ts"])
        ev_id = ev.get("event_id")

        if isinstance(ev_id, str) and ev_id != "":
            if ev_id in seen_event_ids:
                _record_event_result(
                    event_results, ev, ev_type, "duplicate", "duplicate_event_id", _resolve_event_group(ev, tasks), ts
                )
                continue
            seen_event_ids.add(ev_id)

        if ev_type in ("submit", "resize", "preempt", "resume") and clock is not None and ts < clock:
            _record_event_result(
                event_results, ev, ev_type, "rejected", "out_of_order_event", _resolve_event_group(ev, tasks), ts
            )
            continue

        if clock is None or ts > clock:
            clock = _advance_clock(groups, tasks, clock, ts, auto_preemptions)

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
            group = groups[gid]
            if end > start and units > 0:
                reason, blk_w, _ = _validate_interval_segments(group, tasks, [(start, end, units)], clock)
                if reason is not None:
                    earliest = _find_earliest_schedulable_ts(group, tasks, start, end - start, units, clock)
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
                _commit_segment(group, rec, start, end, units)
            tasks[task_id] = rec
            _record_event_result(event_results, ev, ev_type, "accepted", None, gid, ts, None, start)

        elif ev_type == "submit":
            gid = _extract_group_id(ev) or ""
            task_id = str(ev.get("task_id", ""))
            units = int(ev.get("units", 0))
            priority = int(ev.get("priority", 0))
            min_adm = int(ev.get("min_admission_sec", 1))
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
            if task is None:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_task", _extract_group_id(ev), ts)
                continue
            if new_units < 0:
                _record_event_result(event_results, ev, ev_type, "rejected", "invalid_units", task.group_id, ts)
                continue
            if _effective_task_state(task, ts) in ("completed", "cancelled"):
                _record_event_result(event_results, ev, ev_type, "rejected", "already_terminal", task.group_id, ts)
                continue
            if ts < task.last_transition_ts:
                _record_event_result(
                    event_results, ev, ev_type, "rejected", "timestamp_before_last_transition", task.group_id, ts
                )
                continue
            group = groups[task.group_id]
            if task.kind == "scheduled":
                assert task.scheduled_end_ts is not None
                if ts >= task.scheduled_end_ts:
                    _record_event_result(event_results, ev, ev_type, "rejected", "already_terminal", task.group_id, ts)
                    continue
                proposed_segs: List[Tuple[int, int, int]] = []
                for s, e, u in task.segments:
                    if e <= ts:
                        proposed_segs.append((s, e, u))
                    elif s < ts < e:
                        proposed_segs.append((s, ts, u))
                        proposed_segs.append((ts, e, new_units))
                    else:
                        proposed_segs.append((s, e, new_units))
                if new_units > task.units:
                    reason, blk_w, _ = _validate_interval_segments(
                        group, tasks, proposed_segs, clock, exclude_task_id=task.task_id
                    )
                    if reason is not None:
                        _record_event_result(event_results, ev, ev_type, "rejected", reason, task.group_id, ts, blk_w)
                        continue
                task.segments = proposed_segs
                _rebuild_committed(group, task)
                task.units = new_units
                task.last_transition_ts = ts
                _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)
                continue

            if task.state == "running":
                delta = new_units - task.units
                if delta > 0:
                    reason, blk_w, earliest = _check_streaming_admission(group, tasks, ts, delta, 1)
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
            if task is None:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_task", _extract_group_id(ev), ts)
                continue
            if task.state != "running":
                _record_event_result(event_results, ev, ev_type, "rejected", "not_running", task.group_id, ts)
                continue
            assert task.active_start_ts is not None
            if ts < task.active_start_ts:
                _record_event_result(
                    event_results, ev, ev_type, "rejected", "timestamp_before_last_transition", task.group_id, ts
                )
                continue
            _commit_segment(groups[task.group_id], task, task.active_start_ts, ts, task.units)
            task.state = "preempted"
            task.active_start_ts = None
            task.last_transition_ts = ts
            _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)

        elif ev_type == "resume":
            task_id = str(ev.get("task_id", ""))
            min_adm = int(ev.get("min_admission_sec", 1))
            task = tasks.get(task_id)
            if task is None:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_task", _extract_group_id(ev), ts)
                continue
            if task.state != "preempted":
                _record_event_result(event_results, ev, ev_type, "rejected", "not_preempted", task.group_id, ts)
                continue
            if ts < task.last_transition_ts:
                _record_event_result(
                    event_results, ev, ev_type, "rejected", "timestamp_before_last_transition", task.group_id, ts
                )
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
                if ev_type == "complete" and ts < task.submit_ts:
                    _record_event_result(
                        event_results, ev, ev_type, "rejected", "timestamp_before_last_transition", task.group_id, ts
                    )
                    continue
                new_segs: List[Tuple[int, int, int]] = []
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

            if task.state == "running":
                assert task.active_start_ts is not None
                if ts < task.active_start_ts:
                    _record_event_result(
                        event_results, ev, ev_type, "rejected", "timestamp_before_last_transition", task.group_id, ts
                    )
                    continue
                _commit_segment(group, task, task.active_start_ts, ts, task.units)
                task.active_start_ts = None
            elif ts < task.last_transition_ts:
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
