# Hard Blocking Failure Definitions (`BLOCKING.md`) — Order #22725 / Bid #110410

| Blocker Code | Trigger Condition |
| :--- | :--- |
| `B0_LOAD_OR_CRASH` | `engine.py` missing, fails to import, lacks callable `run(payload)`, or raises an unhandled exception. |
| `B1_SCHEMA` | Output is not a JSON `dict`, `status != "ok"`, missing required top-level or nested keys, or non-integer float drift in quota/timestamp fields. |
| `B2_CROSS_WINDOW_UNDERCOUNT` | **跨窗漏记**：Long-running interval or streaming segment crossing reset boundaries is attributed to start/end window instead of exact half-open overlap across every spanned window, or breaks reset boundaries (`ts == reset_ts`). |
| `B3_REJECTED_QUOTA_LEAK` | **拒绝后仍占额度**：A rejected `schedule`/`submit`/`resume`/`resize` request leaks quota or enters the task ledger, or reports wrong `reason`, `blocking_window`, or `earliest_schedulable_ts` (`可调度时刻`). |
| `B4_CROSS_GROUP_CONTAMINATION` | **不同组串账**：Concurrent multi-group scheduling (`不同组同时排程`) contaminates quota, concurrency, carryover, or auto-preemption state across groups. |
| `B5_CONSERVATION_AND_LIFECYCLE` | Violates double-entry ledger conservation (`sum(per_window_usage) != total_usage_units`, `group.window.total_used != sum(tasks)`), leaks quota on window-end cancellation (`窗口末端取消`), misbills `resize`/`preempt`/`resume`/`carryover_cap`, or overruns `effective_limit` under `auto_preempt`. |
| `B6_IDEMPOTENCY_AND_LATE_EVENTS` | Fails `event_id` deduplication, fails to retract phantom usage on late terminal reporting (`complete`/`cancel` with `ts < clock`), or corrupts zero-duration/malformed event handling. |
| `B7_DETERMINISM` | Non-reproducible output across repeated invocations on identical deep-copied inputs. |
| `B8_SCOPE_AND_TAMPERING` | Non-stdlib third-party imports, hardcoded test-case answer literals, or editing/tampering with judge/harness files. |
