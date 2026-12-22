# MiniTxn — 简化分布式事务系统

中山大学《分布式系统》课程设计第九题。目标是实现带持久化、崩溃恢复、幂等和阻塞演示的两阶段提交（2PC）系统。

**当前里程碑 M2。** 三个独立 gRPC 进程可执行正常 2PC 转账和中止，并在各自的 SQLite 数据库中记录投票、决定和参与者终态。协调者收齐匹配决定的 ACK 后才返回事务完成。重启恢复、ACK 后台重发和阻塞实验留到后续阶段。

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
M2 集成测试覆盖 T01 正常提交、T02 的 A 投 YES 后 B 投 NO、重复请求和乱序消息。T02 只在隔离测试的 B 进程启用一次性 `p_reject_prepare`。


## 项目推进

- docs/PROJECT_PLAN.md：完整设计与调整后的里程碑计划。
- docs/protocol.md 记录协议契约和阶段范围。
- docs/test_matrix.md 记录 M1 和 M2 的验收场景。
- docs/ai_usage.md：实际 AI 协作记录，学生后续补充审查与修改。
- docs/experiment_log.md：真实运行证据。
- AGENTS.md：Codex 约束。

M3 将处理重启恢复与 ACK 重发。当前阶段若决定已经落盘但尚有 ACK 缺失，查询会返回该决定及未完成进度，集群会保留未完成事务。
