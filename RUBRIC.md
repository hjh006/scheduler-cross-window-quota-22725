# Scoring Rubric — `scheduler-cross-window-quota-22725` (Order #22725 / Bid #110410)

100% executable via `tests/runner.py` and `verify.py` implementing the exact Bid #110410 4-dimension 100-point rubric (**45 / 30 / 15 / 10**) plus 9 hard blocking criteria (`BLOCKING.md`).

| Dimension | Weight | Executable Check | Pass Threshold |
| :--- | ---: | :--- | :--- |
| **1. Code Quality (语义与资源边界)** | **45%** (45 pts) | **20/20** `core` cross-window/canonical/multi-group/lifecycle/late-event scenarios audited by independent slot-by-slot discrete simulator (`tests/oracle.py`, 85%) + AST static quality audit (`stdlib_only`, zero bare `except:`, zero cheat literals, modular `>= 7` functions, zero stray prints, 15%) | 20/20 core PASS, static `>= 0.80`, 0 blockers (reference: `45.00 / 45.00`) |
| **2. Test Quality (边界、回归与变异测试)** | **30%** (30 pts) | **18/18** `edge` boundary/carryover/stress cases (75%) + **6/6** `legacy` single-window regression cases (25%) + **8/8** baseline smoke (`starter/test_base.py`) + **10/10** (100%) semantic mutation kill gate (`tests/mutation.json`) + determinism | 18/18 edge PASS, 6/6 legacy PASS, 8/8 baseline PASS, 10/10 mutants killed (reference: `30.00 / 30.00`) |
| **3. Modification Scope (允许修改路径)** | **15%** (15 pts) | Unified diff & workspace scope check (`evaluate_modification_scope`): single editable target `engine.py`, zero judge/harness tampering, non-empty patch vs `starter/engine.py`, bounded line count (`<= 1500`), preserved `run(payload)` entrypoint | `1.00` required (reference: `15.00 / 15.00`) |
| **4. Code Style (接口与可读性)** | **10%** (10 pts) | AST + lexical PEP 8 audit (`evaluate_code_style`): zero tabs, zero trailing whitespace, max line length `<= 140`, module docstring, zero unused imports, `from __future__ import annotations` | `>= 0.80` (reference: `10.00 / 10.00`) |

```bash
python3 verify.py --all --report-out evidence/report.json
bash tests/test.sh solution
```
