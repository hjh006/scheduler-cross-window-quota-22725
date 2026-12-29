# Reference Fix Notes — Order #22725 / Bid #110410 (`scheduler-cross-window-quota-22725`)

## Root Causes Fixed

1. **Cross-Reset-Window Piecewise Half-Open Splitting (`跨窗漏记`)**:
   - Replaced starter's single start-window lump-sum attribution (`window_index(seg_start)`) with exact half-open interval splitting `_split_segment_across_windows(group, start_ts, end_ts, units)` over every aligned window `k in [window_index(start_ts), window_index(end_ts - 1)]`, charging exact integer `overlap * units` where `overlap = min(end_ts, w_end) - max(start_ts, w_start)`.
   - Resolves the canonical Bid #110410 acceptance case (`W=10, limit=4`: `[8, 12)` -> `2` in W0 and `2` in W1; `[12, 15)` rejected by W1 with `earliest_schedulable_ts=18`; `[12, 14)` accepted with `W1=4/4`).
2. **Atomic Rejection (Zero Quota Leak) & Exact `earliest_schedulable_ts` (`可调度时刻`)**:
   - Validated concurrency via exact sweep-line across `[start, end)` and hard cross-window quotas (including downstream carryover protection when `carryover_cap > 0`) BEFORE mutating any group ledger (`拒绝后仍占额度 = 0`).
   - Replaced starter's naive `w_end` jump with exact partial-window bridge search (`w_end - max_slots_k` + periodic saturation bound), returning `earliest_schedulable_ts = 18` for `[12, 15)` and `None` when mathematically unschedulable (e.g., `dur > 2 * (limit // units)` with `carryover_cap == 0`).
3. **Cross-Window In-Flight Accounting & Streaming Admission Control**:
   - Split every running task's open segment `[active_start_ts, as_of)` across all spanned windows so `query_window`, `query_group`, `submit`, `resume`, and upward `resize` accurately reflect quota already consumed in the new window by cross-window tasks (`remaining_units >= (conc + add_units) * min(min_admission_sec, w_end - ts)`).
4. **Window-End Cancellation (`窗口末端取消`), Lifecycle Operations & Carryover Caps**:
   - Truncated scheduled reservations cleanly at `cancel_ts` (releasing future-window quota while retaining executed prefix), crystallized prior segments on mid-flight `resize` / `preempt`, ensured zero usage during paused gaps, enforced O(#nonempty_windows) bounded `carryover_cap` propagation, and added deterministic integer-floor `auto_preempt` stepping with `(priority ASC, last_start_ts DESC, task_id DESC)` victim order.
5. **Event Idempotency, Late Terminal Reconciliation & Multi-Group Isolation**:
   - Enforced `event_id` deduplication (`status = "duplicate"`), reconciled late-reported terminal events (`complete`/`cancel` with `active_start_ts <= ts < clock`) by closing at `ts` instead of `clock` (retracting phantom future-window usage), guarded zero-duration/zero-unit edge cases, and isolated per-group ledgers with zero cross-group contamination (`不同组串账 = 0`).
