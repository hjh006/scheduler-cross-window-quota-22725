# Sources, Provenance & Licensing (`SOURCES.md`) — Order #22725 / Bid #110410

## Provenance & Originality

- **Benchmark Identity**: ClawHunt Order `#22725` · Winning Bid `#110410` (`$105`, B6 Bug Fixing · 编排调度器 · 专家 · `#13712`, 《周期配额在跨界运行时漏记》 / Orchestrator Cross-Reset-Window Quota Accounting for Long-Running Tasks).
- **100% Original Synthetic Engineering**: Every source file in this repository was newly authored from scratch using exclusively the Python 3.12 standard library (zero copied third-party code, zero external packages, zero credentials, zero secrets, zero PII).
- **Per-File Source & Dependency Manifest**:
  - `starter/engine.py`, `starter/test_base.py`, `starter/sample.json`, `starter/SEED.txt`, `starter/README.md`: Original synthetic starter codebase implementing single-window quota accounting with cross-window start-attribution defects (`跨窗漏记`). Uses Python 3.12 stdlib only (PSF License).
  - `solution/engine.py`, `solution/test.py`, `solution/answer.patch`, `solution/solve.sh`, `solution/notes.md`: Original synthetic reference fix implementing exact piecewise cross-window half-open interval splitting, atomic rejection with `earliest_schedulable_ts`, streaming in-flight admission, window-end cancellation, carryover caps, auto-preemption, idempotency, and late terminal reconciliation. Uses Python 3.12 stdlib only.
  - `tests/oracle.py`, `tests/cases.py`, `tests/runner.py`, `tests/weights.json`, `tests/mutation.json`, `tests/test.sh`: Original synthetic independent slot-by-slot discrete simulator oracle (`逐时隙模拟`), 44 hidden evaluation scenarios, 10 semantic mutants, and executable 4-dimension (45/30/15/10) rubric + 9-blocker verifier. Uses Python 3.12 stdlib only.
  - `environment/Dockerfile`, `verify.py`, `task.toml`, `instruction.md`, `task.md`, `RUBRIC.md`, `BLOCKING.md`, `ENVIRONMENT.md`, `README.md`: Original Harbor v1.0 packaging built on standard `python:3.12-slim` image.

## Upstream Terms & Licensing Confirmation Status

- **Code Base License Draft**: MIT License (for all newly authored synthetic benchmark code in this repository, Python 3.12 stdlib runtime under PSF License).
- **AI Training / Evaluation / Modification Licensing & Public Visibility Status**:
  - `AUTHORIZATION_STATUS`: **`PENDING_RIGHTSHOLDER_CONFIRMATION`**
  - Note: Full upstream bid #110410 specification text was supplied via rightsholder summary (full ClawHunt bid record permissions were restricted under builder permissions). Explicit authorization for AI model training, evaluation, derivative modification licensing, and public repository visibility remains **pending confirmation by Simon & PhoenAIx_Codex** prior to any public release or external distribution.
