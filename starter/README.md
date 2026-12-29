# Starter Workspace — `scheduler-cross-window-quota-22725`

Deterministic Python 3.12 orchestrator/scheduler quota accounting engine (`engine.py`) passing 8 single-window baseline tests (`test_base.py`), with cross-reset-window accounting, in-flight admission, lifecycle reconciliation, ceiling auto-preemption, carryover, idempotency, and late-event defects.

```bash
python3 -m unittest test_base.py -v
python3 engine.py sample.json
```

See `../task.md` for full specification. Use Python 3.12 standard library only.
