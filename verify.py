#!/usr/bin/env python3
"""Self-contained offline verifier for scheduler-cross-window-quota-22725 (Order #22725 / Bid #110410)."""
from __future__ import annotations

import argparse
import hashlib
import json
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Tuple

BENCH_ROOT = Path(__file__).resolve().parent
if str(BENCH_ROOT) not in sys.path:
    sys.path.insert(0, str(BENCH_ROOT))

from tests.runner import evaluate_candidate  # noqa: E402


def run_unittest(engine_dir: Path, test_file: Path) -> Tuple[bool, str]:
    with tempfile.TemporaryDirectory(prefix="v22725q_") as td:
        tmp = Path(td)
        shutil.copy2(engine_dir / "engine.py", tmp / "engine.py")
        shutil.copy2(BENCH_ROOT / "starter" / "sample.json", tmp / "sample.json")
        shutil.copy2(test_file, tmp / test_file.name)
        proc = subprocess.run(
            [sys.executable, "-m", "unittest", test_file.name, "-v"],
            cwd=str(tmp),
            capture_output=True,
            text=True,
        )
        return proc.returncode == 0, proc.stdout + proc.stderr


def run_mutations() -> Dict[str, Any]:
    spec = json.loads((BENCH_ROOT / "tests" / "mutation.json").read_text(encoding="utf-8"))
    ref_src = (BENCH_ROOT / "solution" / "engine.py").read_text(encoding="utf-8")
    killed = 0
    results: List[Dict[str, Any]] = []
    for m in spec["mutants"]:
        mid = m["id"]
        assert m["find"] in ref_src, f"Mutant pattern missing: {mid}"
        mutated = ref_src.replace(m["find"], m["replace"], 1)
        with tempfile.TemporaryDirectory(prefix=f"mut_{mid}_") as td:
            tdp = Path(td)
            (tdp / "engine.py").write_text(mutated, encoding="utf-8")
            ev = evaluate_candidate(tdp)
            is_killed = not ev["passed"]
            if is_killed:
                killed += 1
            results.append(
                {
                    "id": mid,
                    "killed": is_killed,
                    "cases_passed": ev.get("cases_passed"),
                    "blocker_count": ev.get("blocker_count"),
                }
            )
    total = len(spec["mutants"])
    return {"killed": killed, "total": total, "kill_rate": round(killed / total, 4), "mutants": results}


def write_sha256sums() -> int:
    entries: List[str] = []
    for p in sorted(BENCH_ROOT.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(BENCH_ROOT).as_posix()
        if rel == "SHA256SUMS" or "/__pycache__/" in f"/{rel}" or rel.startswith(".git/"):
            continue
        entries.append(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {rel}")
    (BENCH_ROOT / "SHA256SUMS").write_text("\n".join(entries) + "\n", encoding="utf-8")
    return len(entries)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--candidate", default="")
    ap.add_argument("--write-sums", action="store_true")
    ap.add_argument("--report-out", default="")
    args = ap.parse_args()

    if args.candidate:
        cand_dir = Path(args.candidate).resolve()
        base_ok, _ = run_unittest(cand_dir, BENCH_ROOT / "starter" / "test_base.py")
        ev = evaluate_candidate(cand_dir)
        print(json.dumps({"candidate": str(cand_dir), "baseline_passed": base_ok, "evaluation": ev}, indent=2, ensure_ascii=False))
        raise SystemExit(0 if (base_ok and ev["passed"]) else 1)

    if args.all or not args.write_sums:
        st_base_ok, _ = run_unittest(BENCH_ROOT / "starter", BENCH_ROOT / "starter" / "test_base.py")
        st_ev = evaluate_candidate(BENCH_ROOT / "starter")

        ref_base_ok, _ = run_unittest(BENCH_ROOT / "solution", BENCH_ROOT / "starter" / "test_base.py")
        ref_self_ok, ref_self_log = run_unittest(BENCH_ROOT / "solution", BENCH_ROOT / "solution" / "test.py")
        ref_ev = evaluate_candidate(BENCH_ROOT / "solution")
        mut_res = run_mutations()

        trial_info: Dict[str, Any] = {"status": "PENDING_REAL_MODEL_RUN"}
        trial_engine = BENCH_ROOT / "trial" / "engine.py"
        if trial_engine.exists():
            t_base_ok, _ = run_unittest(BENCH_ROOT / "trial", BENCH_ROOT / "starter" / "test_base.py")
            t_ev = evaluate_candidate(BENCH_ROOT / "trial")
            trial_info = {
                "status": "COMPLETED",
                "baseline_8_passed": t_base_ok,
                "hidden_passed": t_ev["passed"],
                "cases_passed": t_ev["cases_passed"],
                "cases_total": t_ev["cases_total"],
                "blocker_count": t_ev["blocker_count"],
                "rubric": t_ev["rubric"],
            }

        overall = (
            st_base_ok
            and (not st_ev["passed"])
            and ref_base_ok
            and ref_self_ok
            and ref_ev["passed"]
            and (mut_res["killed"] == mut_res["total"])
        )
        report = {
            "task_id": "scheduler-cross-window-quota-22725",
            "order_id": 22725,
            "bid_id": 110410,
            "environment": {
                "python_version": sys.version.split()[0],
                "platform": platform.platform(),
                "command": " ".join(sys.argv),
            },
            "overall_passed": overall,
            "starter_control": {
                "baseline_8_passed": st_base_ok,
                "hidden_passed": st_ev["passed"],
                "cases_passed": st_ev["cases_passed"],
                "cases_total": st_ev["cases_total"],
                "blocker_count": st_ev["blocker_count"],
                "rubric_100": st_ev["rubric"]["weighted_total_100"],
            },
            "reference_control": {
                "baseline_8_passed": ref_base_ok,
                "solution_self_tests_passed": ref_self_ok,
                "hidden_passed": ref_ev["passed"],
                "cases_passed": ref_ev["cases_passed"],
                "cases_total": ref_ev["cases_total"],
                "by_category": ref_ev["by_category"],
                "blocker_count": ref_ev["blocker_count"],
                "rubric": ref_ev["rubric"],
            },
            "mutation_testing": mut_res,
            "blind_trial": trial_info,
        }
        if args.report_out:
            Path(args.report_out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.report_out).write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        print(json.dumps(report, indent=2, ensure_ascii=False))
        if not overall:
            if not ref_self_ok:
                print("SELF TEST FAILURE:\n", ref_self_log, file=sys.stderr)
            raise SystemExit(1)

    if args.write_sums:
        n = write_sha256sums()
        print(f"Wrote SHA256SUMS with {n} entries.")


if __name__ == "__main__":
    main()
