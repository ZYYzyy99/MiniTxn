# MiniTxn — 简化分布式事务系统

中山大学《分布式系统》课程设计第九题。目标是实现带持久化、崩溃恢复、幂等和阻塞演示的两阶段提交（2PC）系统。

**当前里程碑：M1 项目骨架。** 三个独立进程、gRPC、独立 SQLite 数据库、账户诊断读取、启动与测试脚本已实现。Prepare/Commit/Abort、转账、决定查询与恢复协议尚未实现；这些 RPC 明确返回 UNIMPLEMENTED，不能将本阶段视为完成课程项目。

## 环境与启动

Python 3.12（推荐 WSL2 Ubuntu 24.04），本机回环网络，无需 GPU。

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m pip install -e . --no-build-isolation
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

Ctrl+C 停止前台集群（不删除数据库）；重新启动沿用同一数据目录。可用 `--data-dir runs/experiment1` 启动独立实验，不要同时占用相同端口。如想单独运行某个节点：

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
完整 T01–T14 仍待后续实现，依据 docs/PROJECT_PLAN.md 由学生推导确认。

## 项目推进

- docs/PROJECT_PLAN.md：完整设计与调整后的里程碑计划。
- docs/protocol.md：当前协议契约与后续边界。
- docs/test_matrix.md：M1 验收与待批准的核心测试。
- docs/ai_usage.md：实际 AI 协作记录，学生后续补充审查与修改。
- docs/experiment_log.md：真实运行证据。
- AGENTS.md：Codex 约束。

下一阶段 M2：实现正常 Prepare/YES/NO/Commit/Abort，从第一版就遵循持久化先于发消息、参与者终态不可变和幂等约束；不提前扩张到 P1。
