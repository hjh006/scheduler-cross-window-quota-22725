#!/usr/bin/env python3
"""Starter Orchestrator/Scheduler Cross-Window Quota Engine (Order #22725 / Bid #110410).

WARNING: Passes 8 single-window baseline tests, but contains cross-reset-window
quota accounting defects (notably charging a cross-window job's entire usage to
its start window -> cross-window undercounting / 跨窗漏记). See ../task.md.
"""
from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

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


def _rebuild_committed_buggy(group: GroupConfig, task: TaskRecord) -> None:
    """BUGGY: attributes each entire segment to window_index(seg_start) (跨窗漏记!)."""
    task.committed_by_window.clear()
    for s, e, u in task.segments:
        if e > s and u > 0:
            w = _window_index(group, s)
            task.committed_by_window[w] = task.committed_by_window.get(w, 0) + (e - s) * u


def _commit_segment_buggy(group: GroupConfig, task: TaskRecord, start_ts: int, end_ts: int, units: int) -> None:
    if end_ts <= start_ts:
        return
    task.segments.append((start_ts, end_ts, units))
    _rebuild_committed_buggy(group, task)


def _concurrent_at_ts(tasks: Dict[str, TaskRecord], group_id: str, ts: int) -> int:
    total = 0
    for task in tasks.values():
        if task.group_id != group_id:
            continue
        if task.state == "running":
            total += task.units
        elif task.kind == "scheduled" and task.state in ("scheduled", "completed", "cancelled"):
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
        elif task.kind == "scheduled" and task.state in ("scheduled", "completed", "cancelled"):
            if any(s <= ts < e for s, e, _ in task.segments):
                ids.append(task.task_id)
    return sorted(ids)


def _window_snapshot_buggy(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    window_idx: int,
    as_of: int,
) -> Dict[str, Any]:
    """BUGGY: charges running in-flight usage solely to start window and ignores carryover."""
    w_start, w_end = _window_bounds(group, window_idx)
    committed = 0
    inflight = 0
    active_ids: List[str] = []
    cur_w = _window_index(group, as_of)
    for task in tasks.values():
        if task.group_id != group.group_id:
            continue
        committed += task.committed_by_window.get(window_idx, 0)
        if task.state == "running" and task.active_start_ts is not None:
            if _window_index(group, task.active_start_ts) == window_idx:
                if as_of > task.active_start_ts and task.units > 0:
                    inflight += (as_of - task.active_start_ts) * task.units
                active_ids.append(task.task_id)
            elif window_idx == cur_w:
                active_ids.append(task.task_id)
    total_used = committed + inflight
    eff_limit = group.limit_units
    return {
        "window_index": window_idx,
        "window_start": w_start,
        "window_end": w_end,
        "limit_units": group.limit_units,
        "carryover_in": 0,
        "effective_limit": eff_limit,
        "committed_units": committed,
        "inflight_units": inflight,
        "total_used_units": total_used,
        "remaining_units": max(0, eff_limit - total_used),
        "overrun_units": max(0, total_used - eff_limit),
        "exhausted": total_used >= eff_limit,
        "active_task_ids": sorted(set(active_ids)),
    }


def _check_streaming_admission_buggy(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    ts: int,
    add_units: int,
    min_admission_sec: int,
) -> Tuple[Optional[str], Optional[int], Optional[int]]:
    conc = _concurrent_at_ts(tasks, group.group_id, ts)
    w = _window_index(group, ts)
    _, w_end = _window_bounds(group, w)
    if group.max_concurrent_units is not None and conc + add_units > group.max_concurrent_units:
        return "concurrency_limit_exceeded", w, None
    if add_units > 0:
        snap = _window_snapshot_buggy(group, tasks, w, ts)
        horizon = min(max(1, min_admission_sec), w_end - ts)
        required = (conc + add_units) * horizon
        if snap["remaining_units"] < required:
            return "window_quota_exceeded", w, w_end
    return None, None, ts


def _check_schedule_buggy(
    group: GroupConfig,
    tasks: Dict[str, TaskRecord],
    start: int,
    end: int,
    units: int,
    as_of: int,
) -> Tuple[Optional[str], Optional[int], Optional[int]]:
    """BUGGY: checks entire interval usage only against start window (跨窗漏记!)."""
    if end == start or units == 0:
        return None, None, start
    w = _window_index(group, start)
    _, w_end = _window_bounds(group, w)
    if group.max_concurrent_units is not None:
        for slot in range(start, end):
            if _concurrent_at_ts(tasks, group.group_id, slot) + units > group.max_concurrent_units:
                return "concurrency_limit_exceeded", _window_index(group, slot), None
    snap = _window_snapshot_buggy(group, tasks, w, as_of)
    need = (end - start) * units
    if snap["total_used_units"] + need > snap["effective_limit"]:
        # BUGGY: naively returns next window start w_end instead of exact earliest_schedulable_ts
        return "window_quota_exceeded", w, w_end
    return None, None, start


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
            w = _window_index(group, task.active_start_ts)
            per_window[w] = per_window.get(w, 0) + inflight_total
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
    window_indices = set()
    for task in tasks.values():
        if task.group_id != group.group_id:
            continue
        for w, val in task.committed_by_window.items():
            if val > 0:
                window_indices.add(w)
        if task.state == "running" and task.active_start_ts is not None:
            window_indices.add(_window_index(group, task.active_start_ts))
            window_indices.add(_window_index(group, as_of))
    if include_current:
        window_indices.add(_window_index(group, as_of))

    windows_out: Dict[str, Dict[str, Any]] = {}
    total_comm = 0
    total_inf = 0
    for w in sorted(window_indices):
        snap = _window_snapshot_buggy(group, tasks, w, as_of)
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
    """Run quota accounting simulation over group configs and scheduling/lifecycle event stream."""
    groups = _parse_groups(payload)
    tasks: Dict[str, TaskRecord] = {}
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
        if clock is None or ts > clock:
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
            reason, blk_w, earliest = _check_schedule_buggy(groups[gid], tasks, start, end, units, clock)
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
                _commit_segment_buggy(groups[gid], rec, start, end, units)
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
            reason, blk_w, earliest = _check_streaming_admission_buggy(groups[gid], tasks, ts, units, min_adm)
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
            group = groups[task.group_id]
            if task.state == "running":
                delta = new_units - task.units
                if delta > 0:
                    reason, blk_w, earliest = _check_streaming_admission_buggy(group, tasks, ts, delta, 1)
                    if reason is not None:
                        _record_event_result(
                            event_results, ev, ev_type, "rejected", reason, task.group_id, ts, blk_w, earliest
                        )
                        continue
                assert task.active_start_ts is not None
                _commit_segment_buggy(group, task, task.active_start_ts, ts, task.units)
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
            _commit_segment_buggy(groups[task.group_id], task, task.active_start_ts, ts, task.units)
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
            reason, blk_w, earliest = _check_streaming_admission_buggy(groups[task.group_id], tasks, ts, task.units, min_adm)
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
                new_segs: List[Tuple[int, int, int]] = []
                for s, e, u in task.segments:
                    if s < ts:
                        new_segs.append((s, min(e, ts), u))
                task.segments = new_segs
                _rebuild_committed_buggy(group, task)
                task.state = "completed" if ev_type == "complete" else "cancelled"
                task.terminal_ts = ts
                task.last_transition_ts = ts
                _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)
                continue
            # BUGGY: closes running streaming task at global clock instead of event ts
            end_ts = clock
            if task.state == "running" and task.active_start_ts is not None:
                _commit_segment_buggy(group, task, task.active_start_ts, end_ts, task.units)
                task.active_start_ts = None
            task.state = "completed" if ev_type == "complete" else "cancelled"
            task.terminal_ts = end_ts
            task.last_transition_ts = end_ts
            _record_event_result(event_results, ev, ev_type, "accepted", None, task.group_id, ts)

        elif ev_type == "query_window":
            gid = _extract_group_id(ev) or ""
            if gid not in groups:
                _record_event_result(event_results, ev, ev_type, "rejected", "unknown_group", gid, ts)
                continue
            group = groups[gid]
            win_idx = int(ev["window_index"]) if ev.get("window_index") is not None else _window_index(group, clock)
            snap = _window_snapshot_buggy(group, tasks, win_idx, clock)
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
