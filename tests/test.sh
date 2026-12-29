#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CANDIDATE_DIR="${1:-/workspace}"

if [[ ! -f "${CANDIDATE_DIR}/engine.py" ]]; then
  if [[ -f "${BENCH_ROOT}/solution/engine.py" && "${CANDIDATE_DIR}" == "/workspace" ]]; then
    CANDIDATE_DIR="${BENCH_ROOT}/solution"
  else
    echo "ERROR: engine.py not found in ${CANDIDATE_DIR}" >&2
    [[ -d "/logs/verifier" ]] && echo "0" > /logs/verifier/reward.txt
    exit 1
  fi
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT
cp "${CANDIDATE_DIR}/engine.py" "${TMP_DIR}/engine.py"
cp "${BENCH_ROOT}/starter/sample.json" "${TMP_DIR}/sample.json"
cp "${BENCH_ROOT}/starter/test_base.py" "${TMP_DIR}/test_base.py"

BASE_OK=0
if python3 -m unittest discover -s "${TMP_DIR}" -p "test_base.py" -v; then
  BASE_OK=1
fi

HIDDEN_OK=0
if python3 "${BENCH_ROOT}/tests/runner.py" --candidate "${CANDIDATE_DIR}"; then
  HIDDEN_OK=1
fi

if [[ "${BASE_OK}" -eq 1 && "${HIDDEN_OK}" -eq 1 ]]; then
  [[ -d "/logs/verifier" ]] && echo "1" > /logs/verifier/reward.txt
  exit 0
else
  [[ -d "/logs/verifier" ]] && echo "0" > /logs/verifier/reward.txt
  exit 1
fi
