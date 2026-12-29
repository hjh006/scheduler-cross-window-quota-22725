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

- **AUTHORIZATION_STATUS**: `CONFIRMED`
- **Rightsholder confirmation (2026-12-29)**: Simon Huang / PhoenAIx Studio explicitly confirmed publication of this repository and authorized MIT licensing of the original materials they own or have authority to license, including AI training, evaluation, benchmarking and derivative modification. The MIT license is recorded in `LICENSE`. This grant applies only to the independently produced original materials covered by that authority; it does not relicense third-party components or override upstream contractual restrictions. Python 3.12 stdlib and the base container retain their respective original licenses.
- **Blind trial evidence**: The independently produced candidate and its original replay evidence are preserved under `trial/` (see `trial/ATTEMPT.md`, `trial/engine.py`, and `trial/review.json`). The recorded blind-trial result is 39/44 cases, rubric 88.01/100, 2 blockers; this is distinct from the reference solution and is not a new rerun by the submitting agent.
- The builder used the coordinator-supplied original bid specification; upstream requirements and any restrictions remain distinct from this original-material grant.


The complete immutable file inventory and current SHA-256 digests are in `SHA256SUMS`; original trial records are retained without editing.
