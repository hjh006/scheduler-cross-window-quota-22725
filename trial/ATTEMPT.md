# Isolated Blind Model Trial — Order #22725 / Bid #110410

- **Model / Runner**: Antigravity Isolated Blind Subagent (Gemini series, `TypeName=self`, `Model=inherit`)
- **Subagent Session ID**: `9b537ceecf6132783210392796439c8d`
- **Isolation Boundary**: Executed exclusively inside `/tmp/blind_trial_22725` containing ONLY `instruction.md`, `task.md`, and `starter/*` (zero access to `solution/`, `answer/`, `tests/`, `verify/`, `RUBRIC.md`, or `verify.py`).
- **Scoring Integrity**: Unedited candidate `trial/engine.py` evaluated verbatim via offline `--network=none` Docker image `b6-22725:latest` and host verifier.

---

# Engineering Notes — Order #22725 (`scheduler-cross-window-quota-22725`)

## Root Causes Fixed in `starter/engine.py`

1. **Exact Half-Open Cross-Window Splitting (`_split_segment_usage`, `_rebuild_committed`, `_commit_segment`, `_build_task_output`, `_build_group_output`)**:
   - Replaced start-window-only attribution with exact half-open overlap splitting across every window `k ∈ [window_index(seg_start), window_index(seg_end - 1)]`: `overlap = min(seg_end, w_end) - max(seg_start, w_start)`, integer usage `overlap * units` (zero floating-point division anywhere in the module).
   - Applied the same cross-window split to in-flight running streaming segments `[active_start_ts, as_of)` so `query_window`, `query_group`/`query_tenant`, final `groups`, and final `tasks` satisfy every conservation invariant.

2. **Atomic Admission, Carryover Propagation & Exact `earliest_schedulable_ts`**:
   - **Carryover**: Implemented `O(num_busy_windows)` carryover propagation (`_advance_carry_empty`, `_step_carry_window`, `_compute_carryover_in`) using closed-form empty-window jumps `min(C, carry + gap * L)` while respecting `carryover_start_window`.
   - **Schedule & Scheduled Resize**: Implemented sweep-line concurrency checking (`_build_concurrency_profile`, `_check_interval_concurrency`) followed by full spanned-window + downstream carryover validation (`_validate_interval_quota`) with zero state mutation on rejection. Exact `earliest_schedulable_ts` combines an `O(1)` empty-window global feasibility check (`_is_feasible_in_empty_windows`) with mathematically proved monotone jump bounds (concurrency interval exits, direct window-overlap reduction, carryover deficit jumps, and capped-carryover window jumps).
   - **Streaming Admission (`submit`, `resume`, upward `resize`)**: Enforces concurrency, current-window headroom `remaining_units >= (concurrent_units + add_units) * min(max(1, min_admission_sec), w_end - ts)` after cross-window in-flight accounting, and downstream carryover protection. Exact `earliest_schedulable_ts` (`_find_earliest_streaming_ts`) solves piecewise-linear admission inequalities in closed form over each concurrency/auto-preemption sub-interval with steady-state termination detection.

3. **Window-End Cancellation, Mid-Flight Resize, Preempt/Resume & Deterministic Auto-Preemption**:
   - Scheduled `cancel`/`complete` truncates segments to `min(e, ts)` for `s < ts` and rebuilds per-window usage, releasing future windows cleanly (including window-end cancellation).
   - Scheduled `resize` splits tail segments `[ts, scheduled_end_ts)` and validates scale-up atomically across concurrency, spanned windows, and downstream carryover; streaming `resize` crystallizes `[active_start_ts, ts)` at old units before switching to `new_units`.
   - `exhaustion_policy = "auto_preempt"` (`_advance_group_auto_preempt`) advances time window-by-window using integer-floor step sizes `remaining // active_units`, capping usable headroom by `_max_carryover_safe_extra` when future committed reservations rely on carryover so `overrun_units == 0` holds in every window. Victims (`units > 0`) are preempted in exact order `(priority ASC, last_start_ts DESC, task_id DESC)` without falsely preempting tasks completing or crossing a window reset right at `remaining == 0`.

4. **Idempotent `event_id` Deduplication, Late Terminal Reconciliation & Multi-Group Isolation**:
   - `seen_event_ids` is checked before clock updates or any state mutation, returning `status = "duplicate", reason = "duplicate_event_id"`.
   - Out-of-order `submit`/`resize`/`preempt`/`resume` (`ts < clock`) reject with `out_of_order_event`.
   - Late `complete`/`cancel` for streaming tasks (`ts < clock`) closes at event `ts` (when `ts >= active_start_ts` for running or `ts >= last_transition_ts` for preempted, else `timestamp_before_last_transition`), retracting provisional future-window usage without moving `clock` backward.
   - All ledgers, concurrency profiles, carryover chains, and auto-preemption runs are strictly scoped per `group_id`.

## Verification

- Verified zero `ast.Div` nodes and stdlib-only imports (`__future__`, `bisect`, `dataclasses`, `json`, `pathlib`, `sys`, `typing`).
- Baseline suite (`starter/test_base.py`, untouched): 8/8 PASS; CLI `python3 engine.py sample.json` matches API output.
- Self-test suite (`test_self.py`): 30/30 PASS, including canonical Bid #110410 tests, window-end cancellation, large-timestamp performance, carryover/auto-preempt/late-terminal/idempotency/isolation unit tests, and 480 randomized brute-force replay & slot-by-slot oracle fuzz trials catching and verifying edge cases (such as zero-concurrency-gap `add_units > max_conc` checks and downstream carryover protection under `auto_preempt`).
