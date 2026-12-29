# `scheduler-cross-window-quota-22725` (ClawHunt Order #22725 · Bid #110410)

**选题**：《周期配额在跨界运行时漏记 — 长任务跨重置周期配额核算》（B6 Bug Fixing · 编排调度器 · 专家 · `#13712`）  
**运行环境**：Python 3.12 纯标准库离线 Harbor v1.0 工程（`network = false`），Linux 宿主机 & Docker 离线复验。

## 核心问题与标准验收样例（Bid #110410）
- 起始工程 `starter/engine.py` 在单窗口内通过全部 8 项基线测试，但跨重置周期运行时将长任务整段消耗错记到起始窗（**跨窗漏记**）。
- **标准验收样例**：窗口大小 `10` 时隙，单窗硬上限 `4`。已排程 `[8, 12)` 必须严格计为窗口 `0` 占 `2`、窗口 `1` 占 `2`；随后请求 `[12, 15)`（需在窗口 `1` 占 `3`）必须被窗口 `1` 拒绝（`reason = "window_quota_exceeded"`，`blocking_window = 1`，可调度时刻 `earliest_schedulable_ts = 18` 且拒绝后零额度泄漏），请求 `[12, 14)` 必须刚好允许（窗口 `1` 实耗 `4/4`）。
- 同时覆盖**窗口末端取消**（`[8, 12)` 于 `ts = 10` 取消后释放窗口 `1` 额度）、**不同组同时排程**（多工位组异构窗口与偏移量零串账）、流式长任务在途跨窗准入、运行中 `resize`、`preempt`/`resume`、结转上限 `carryover_cap`、确定性上限自动抢占 `auto_preempt`、`event_id` 幂等去重与迟到终态回撤。

## 仓库结构
- `task.toml`, `instruction.md`, `task.md`: 完整任务规范与输入/输出契约
- `environment/Dockerfile`, `ENVIRONMENT.md`: 离线 `python:3.12-slim` 容器定义
- `starter/`: 含跨窗漏记等缺陷的起始工程 `engine.py`、`sample.json`、`SEED.txt` 与 8 项单窗基线测试 `test_base.py`
- `solution/`: 精确分段跨窗账本参考解 `engine.py`、20 项自测 `test.py`、`answer.patch`、`solve.sh`、`notes.md`
- `tests/`: 独立逐时隙离散模拟 Oracle (`oracle.py`，零复用 `solution/engine.py`)、44 项隐藏评测场景 (`cases.py`)、10 项语义变异体 (`mutation.json`)、45/30/15/10 四维可执行 Rubric 与 9 项阻断评测器 (`runner.py`)、Harbor 入口 (`test.sh`)
- `RUBRIC.md`, `BLOCKING.md`, `SOURCES.md`, `verify.py`, `SHA256SUMS`
- `evidence/`: 宿主机 + 离线 Docker 容器双对照及变异测试实跑证据

## 一键离线复验命令
```bash
python3 verify.py --all --report-out evidence/report.json
bash tests/test.sh solution
sha256sum -c SHA256SUMS
```
