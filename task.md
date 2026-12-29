# 修复周期配额在跨界运行时漏记与长任务跨重置周期配额核算（Order #22725 / Bid #110410）

## Overview

You are given a deterministic Python 3.12 orchestrator/scheduler quota engine (`starter/engine.py`) that passes all 8 single-window baseline tests in `starter/test_base.py`, but fails when scheduled intervals or long-running tasks cross quota reset window boundaries (**周期配额在跨界运行时漏记**).

Specifically, `starter/engine.py` attributes a cross-window job's entire usage to its start window (`window_index(start)`), leaking/undercounting consumption in all subsequent windows, failing to reject new tasks in the second window, miscomputing earliest schedulable times, ignoring carryover caps and ceiling auto-preemption, failing `event_id` deduplication, and closing late terminal reports at the global clock instead of event `ts`.

Fix all defects in **`engine.py`** (Python 3.12 standard library only, exact integer arithmetic, zero float drift) while preserving the `run(payload: dict) -> dict` entrypoint, CLI (`python3 engine.py sample.json`), output schema, and all 8 baseline tests.

---

## Mandatory Canonical Acceptance Example (Bid #110410)

For a group (`每工位组`) with `window_sec = 10`, `epoch_offset = 0`, `limit_units = 4` (hard quota limit per window), and `units = 1`:
1. **`schedule` `[8, 12)`**: Spans window `0` (`[0, 10)`) and window `1` (`[10, 20)`).
   - MUST charge **`2`** to window `0` (`[8, 10)`) and **`2`** to window `1` (`[10, 12)`).
   - Remaining quota: window `0` has `2`, window `1` has `2`.
2. **`schedule` `[12, 15)`**: Needs `3` in window `1`, where only `2` remains.
   - MUST be **rejected by window `1`** (`第二窗阻止`):
     - `status = "rejected"`
     - `reason = "window_quota_exceeded"`
     - `blocking_window = 1`
     - `earliest_schedulable_ts = 18` (`可调度时刻`: `[18, 21)` puts `2` in W1 and `1` in W2!)
   - MUST consume **zero** quota (`拒绝后仍占额度` = hard blocker!).
3. **`schedule` `[12, 14)`**: Needs `2` in window `1`, where exactly `2` remains.
   - MUST be **accepted (`刚好允许`)**:
     - `status = "accepted"`, `earliest_schedulable_ts = 12`
     - Final consumption: window `0` = `2`, window `1` = `4` (`remaining = 0`, `exhausted = true`).
4. **Window-End Cancellation (`窗口末端取消`)**: If `[8, 12)` is cancelled at `ts = 10`, `[8, 10)` (`2` in W0) is retained while `[10, 12)` (`2` in W1) is released, freeing W1 so `[12, 15)` is accepted!

---

## Input / Output Contract

`run(payload: dict) -> dict` accepts:
- `initial_ts: int` (optional, default `0`): fallback `final_ts` when `events` is empty.
- `groups` (alias `tenants`): dict `{group_id: config}` or list of `{group_id, ...}`. Each group has:
  - `window_sec: int` (alias `window_size`, `> 0`): fixed reset window width in discrete integer slots/seconds.
  - `epoch_offset: int` (default `0`): window alignment origin. Window `k = (ts - epoch_offset) // window_sec` covers the half-open interval `[epoch_offset + k * window_sec, epoch_offset + (k + 1) * window_sec)`.
  - `limit_units: int` (alias `hard_limit`, `>= 0`): base per-window quota budget in integer unit-slots.
  - `max_concurrent_units: int | None` (default `None`): optional max simultaneous active units at any discrete slot `t`.
  - `carryover_cap: int` (default `0`, `>= 0`): optional unused-quota carryover cap entering window `k > carryover_start_window` (default `carryover_start_window = 0`):
    - For `k <= carryover_start_window` or `carryover_cap == 0`: `carryover_in(k) = 0`.
    - For `k > carryover_start_window`: `carryover_in(k) = min(carryover_cap, max(0, effective_limit(k - 1) - total_used(k - 1)))`, and `effective_limit(k) = limit_units + carryover_in(k)`.
  - `exhaustion_policy: str` (default `"report"`, or `"auto_preempt"`):
    - `"report"`: running streaming tasks are not auto-killed; `overrun_units = max(0, total_used - effective_limit)` is reported and new admissions/upward resizes are blocked once headroom is exhausted.
    - `"auto_preempt"`: when advancing clock from `clock` to `target_ts`, at every discrete slot/window boundary where `remaining_units < active_units` for running streaming tasks (`units > 0`), preempt victims one by one in deterministic order **`(priority ASC, last_start_ts DESC, task_id DESC)`** until `active_units == 0` or `active_units <= remaining_units`, guaranteeing `overrun_units == 0` in every window. Tasks completing right when `remaining == 0` or reaching a window reset boundary right when `remaining == 0` are NOT falsely preempted.
- `events: list[dict]`: processed sequentially in list order. Optional `event_id: str` enforces strict idempotency: once an `event_id` is seen, any duplicate delivery returns `status = "duplicate", reason = "duplicate_event_id"` with zero state mutation. Supported event types:
  - `schedule`: bounded half-open interval reservation `{event_id?, type: "schedule", group_id, task_id, start, end, units=1, priority=0, ts=start}`. Atomically checks concurrency across every slot in `[start, end)` (first) and hard quota across every overlapped window plus downstream carryover impact (second). On rejection, consumes zero quota and returns `reason`, `blocking_window`, and exact `earliest_schedulable_ts` (`None` if no valid start `t >= start` can ever exist).
  - `submit` (alias `start`): open-ended streaming task `{event_id?, type: "submit", group_id, task_id, ts, units, priority=0, min_admission_sec=1}`. Rejects `ts < clock` (`out_of_order_event`). Checks `concurrent_units + units <= max_concurrent_units`, then current-window headroom `remaining_units >= (concurrent_units + units) * min(max(1, min_admission_sec), w_end - ts)` after accounting for BOTH committed and cross-window in-flight usage up to `ts`. On rejection, returns `reason`, `blocking_window`, and exact `earliest_schedulable_ts`.
  - `checkpoint` (alias `tick`): advances global clock to `max(clock, ts)` and triggers any `auto_preempt` checks up to `ts`.
  - `resize`: `{event_id?, type: "resize", task_id, ts, new_units}`. Rejects `ts < clock` (`out_of_order_event`). For running streaming tasks, upward resize checks admission (`delta = new_units - old_units`); on acceptance crystallizes `[active_start_ts, ts)` at `old_units` and starts new segment at `ts` with `new_units`. Downward resize is always accepted. For `scheduled` tasks (`ts < scheduled_end_ts`), splits tail `[ts, scheduled_end_ts)` at `new_units`, validating hard quota & concurrency atomically on scale-up.
  - `preempt` / `resume`: pauses a running streaming task at `ts` (committing `[active_start_ts, ts)` cleanly; paused gap incurs `0` usage) and resumes a preempted task at `ts` subject to full admission checks (`min_admission_sec = 1` default).
  - `complete` / `cancel`: terminates a task at `ts`.
    - For `scheduled` tasks (`ts < scheduled_end_ts`): truncates intervals to `min(e, ts)` for `s < ts` (cancelling before `start` yields `0` usage; window-end cancellation retains executed prefix and frees future windows). `ts >= scheduled_end_ts` rejects as `already_terminal`.
    - For streaming tasks: supports **late/out-of-order terminal reporting** (`ts < clock` while `ts >= active_start_ts` for running tasks, or `ts >= last_transition_ts` for preempted tasks)! Closes running segment at event `ts` (NOT `clock`), cleanly retracting all provisional usage in `[ts, clock)` across every affected window without moving global `clock` backward. Rejects `ts < active_start_ts` as `timestamp_before_last_transition`.
  - `query_window`: `{event_id?, type: "query_window", group_id, ts, window_index?}` — appends exact window ledger snapshot at `as_of = max(clock, ts)` to `output["queries"]`.
  - `query_group` (alias `query_tenant`): `{event_id?, type: "query_group", group_id, ts}` — appends full group ledger snapshot (including `current_window`) to `output["queries"]`.

### Output Schema

Returns exact-integer JSON `dict`:
```json
{
  "status": "ok",
  "final_ts": 14,
  "event_results": [
    {
      "event_id": "e1",
      "type": "schedule",
      "status": "accepted",
      "reason": null,
      "blocking_window": null,
      "earliest_schedulable_ts": 8,
      "task_id": "j1",
      "group_id": "g1",
      "ts": 8
    }
  ],
  "auto_preemptions": [],
  "queries": [],
  "groups": {
    "g1": {
      "window_sec": 10,
      "epoch_offset": 0,
      "limit_units": 4,
      "max_concurrent_units": null,
      "carryover_cap": 0,
      "carryover_start_window": 0,
      "exhaustion_policy": "report",
      "concurrent_units": 0,
      "running_task_ids": [],
      "total_committed_units": 6,
      "total_inflight_units": 0,
      "total_used_units": 6,
      "windows": {
        "0": {
          "window_index": 0,
          "window_start": 0,
          "window_end": 10,
          "limit_units": 4,
          "carryover_in": 0,
          "effective_limit": 4,
          "committed_units": 2,
          "inflight_units": 0,
          "total_used_units": 2,
          "remaining_units": 2,
          "overrun_units": 0,
          "exhausted": false,
          "active_task_ids": []
        }
      }
    }
  },
  "tasks": {
    "j1": {
      "task_id": "j1",
      "group_id": "g1",
      "kind": "scheduled",
      "state": "completed",
      "units": 1,
      "priority": 0,
      "submit_ts": 8,
      "active_start_ts": null,
      "scheduled_end_ts": 12,
      "terminal_ts": 12,
      "total_active_sec": 4,
      "total_usage_units": 4,
      "committed_units": 4,
      "inflight_units": 0,
      "per_window_usage": {"0": 2, "1": 2},
      "segments": [[8, 12, 1]]
    }
  }
}
```

## Conservation Invariants
- Exact integers only (`int`, never `float`).
- For every task: `sum(per_window_usage.values()) == total_usage_units == committed_units + inflight_units == sum((e - s) * u)`.
- For every group & window: `committed_units + inflight_units == total_used_units == sum(task.per_window_usage.get(w, 0))`.
- Zero quota leak on rejected requests; zero cross-group contamination across concurrent groups; 100% deterministic.

## Constraints
- Python 3.12 standard library only (`from __future__ import annotations`, zero third-party imports).
- Edit only `engine.py`.
