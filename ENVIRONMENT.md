# Environment & Reproducibility (`ENVIRONMENT.md`) — Order #22725 / Bid #110410

- **Runtime**: Python `3.12` (verified on Ubuntu 24.04 host Python `3.12.16` and offline `python:3.12-slim` Docker container).
- **Dependencies**: Python 3.12 standard library only (`stdlib_only = true`, `network = false`). Zero third-party packages.
- **Offline Harbor Docker Verification**:
  ```bash
  docker build -f environment/Dockerfile -t b6-22725:latest .
  docker run --rm --network=none -v "$PWD:/bench:ro" b6-22725:latest \
    bash -c "mkdir -p /logs/verifier && bash /bench/tests/test.sh /workspace"
  docker run --rm --network=none -v "$PWD:/bench:ro" b6-22725:latest \
    bash -c "mkdir -p /logs/verifier && bash /bench/solution/solve.sh && bash /bench/tests/test.sh /workspace && cat /logs/verifier/reward.txt"
  ```
- **Direct Linux Host Verification (Clean Offline Run)**:
  ```bash
  python3 verify.py --all --report-out evidence/report.json > evidence/verify.stdout 2> evidence/verify.stderr
  sha256sum -c SHA256SUMS
  ```
