# MiniTxn — 简化分布式事务系统

中山大学《分布式系统》课程设计第九题。目标是实现带持久化、崩溃恢复、幂等和阻塞演示的两阶段提交（2PC）系统。

**当前里程碑 M5。** 三个独立 gRPC 进程支持 2PC 提交、中止、重启恢复和请求重试。协调者只向缺少匹配 ACK 的参与者重发已持久化的决定，收齐 ACK 后才返回事务完成。M5 复验了决定投递途中崩溃，并与两次独立 SQLite 写入做了故障对照。

## 环境与启动

Python 3.12（推荐 WSL2 Ubuntu 24.04），本机回环网络，无需 GPU。

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install -e .
bash scripts/gen_proto.sh
export PYTHONPATH="$PWD/src"
bash scripts/start_cluster.sh
```

启动脚本在前台管理 3 个独立进程。看到三个 READY JSON 日志后，在另一个终端激活同一虚拟环境，执行：

```bash
export PYTHONPATH="$PWD/src"
python -m minitxn.cli health
python -m minitxn.cli account --id alice
python -m minitxn.cli account --id bob
```

使用新数据目录启动集群后，可以在第二个终端验证一笔转账。沿用相同请求 ID 和转账金额重试会返回原事务。

```bash
python -m minitxn.cli transfer --request-id demo-001 --from alice --to bob --amount 200
python -m minitxn.cli txn --request-id demo-001
python -m minitxn.cli account --id alice
python -m minitxn.cli account --id bob
```

按 Ctrl+C 停止前台集群。重新启动时沿用同一数据目录。可用 `--data-dir runs/experiment1` 启动独立实验，先确保端口空闲。单独运行某个节点的命令如下。

```bash
python -m minitxn.server --node participant-a --data-dir runs/default
```

| 进程 | 端口 | 数据库 | 初始余额 |
|---|---|---|---|
| coordinator | 50051 | coordinator.db | 无 |
| participant-a | 50052 | participant-a.db | alice=1000 |
| participant-b | 50053 | participant-b.db | bob=500 |

全部数据库位于 runs/default/，使用 SQLite WAL + FULL synchronous。各节点只读写自身文件，客户端只通过 RPC 查询。不允许测试期间人工篡改实际实验目录。

## 自动化测试

```bash
bash scripts/run_tests.sh -v
```

测试使用临时数据目录、动态分配回环端口、真实子进程；不依赖已经运行的演示集群。
重启存储测试中的 SQL 修改仅作为隔离测试的持久状态夹具，不代表 2PC 业务提交。
T01 和 T02 覆盖正常提交和中止。T03–T09 覆盖真实进程退出与重启、阻塞、ACK 重发、客户端安全重试和单活跃事务准入。可单独复验 M3。

```bash
.venv/bin/python -m pytest -v tests/integration/test_recovery.py
```

## 独立场景验收

在项目根目录、同一虚拟环境中运行：

```bash
python scripts/verify_m4_scenarios.py
python scripts/verify_m5_scenarios.py
```

M4 验证四个基础场景。M5 的 T10、T11 验证协调者在首个 ACK 落盘后崩溃，T12 比较相同故障窗口下的两次本地写入与 2PC 恢复。脚本各自重建 `runs/m4-verify/` 或 `runs/m5-verify/` 内的场景目录。封存的原始汇总与关键日志摘录随源码提供。

- [测试矩阵](docs/test_matrix.md)和[实测记录](docs/experiment_log.md)列出条件、结果和复现入口。
- [M4 汇总](docs/evidence/m4/summary.json)与[M4 日志摘录](docs/evidence/m4/key-logs.txt)保留四个基础场景的证据。
- [M5 汇总](docs/evidence/m5/summary.json)与[M5 日志摘录](docs/evidence/m5/key-logs.txt)保留加分项对照证据。
- [协议说明](docs/protocol.md)、[项目计划](docs/PROJECT_PLAN.md)和 [AI 使用记录](docs/ai_usage.md)记录设计与分工。

协调者启动扫描期间和已有事务未完成时，新事务返回 gRPC `RESOURCE_EXHAUSTED`，详情为 `BUSY`。此时仍可查询或使用原 `request_id` 重试。参与者恢复时若查不到最终决定，会保留预留并记录 `BLOCKED`。
