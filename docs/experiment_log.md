# 实验记录

## M3 实测

在 WSL Ubuntu 24.04 的项目虚拟环境执行 `.venv/bin/python -m pytest -v -p no:cacheprovider`，结果为 `20 passed in 11.43s`。M2 的 8 项用例和新增的 12 项 M3 用例全部通过。各用例使用独立端口、数据目录和真实服务进程。

- T03 分别验证 A 在投票前退出与 YES 持久化后退出。前者收敛到 ABORT，后者在双方 YES 时收敛到 COMMIT。
- T04 验证重启的参与者保留 PREPARED 和预留，持久日志分别记录 `UNAVAILABLE`、`DECISION_PENDING`、`DECISION_UNKNOWN`。协调者在决定落盘前退出的场景最终中止，余额为 (1000, 500)。
- T05 验证已经持久化的 COMMIT 和 ABORT 在重启后继续投递。T06 在 B 离线时依靠其已有 ACK 完成事务，A 重启后回 ACK，应用记录仍为一次。
- T07 验证响应丢失后相同请求返回原事务，余额只更新一次。T08 验证重启后终态仍可幂等确认且拒绝冲突消息。
- T09 在启动扫描持有 `BEGIN IMMEDIATE` 时收到旧请求的查询和重试响应，同时新请求返回 `RESOURCE_EXHAUSTED` 和 `BUSY`。并发场景中只登记了一笔活跃事务。

## M2 实测

在 WSL Ubuntu 24.04、Python 3.12.3 的项目虚拟环境执行：

```bash
.venv/bin/python -m pytest -v -p no:cacheprovider
```

结果为 `8 passed in 3.33s`。T01 和 T02 使用三个独立服务进程、临时目录及独立端口。T02 在 B 进程启动时显式传入 `--test-failpoint p_reject_prepare`。测试确认 A 的 `PREPARED` 事件早于 `ABORTED`，协调者记录了 A/YES 和 B/NO，双方均未应用本次转账，且当前事务无预留。后续一笔新转账正常提交，验证了拒绝点只触发一次。另用转账 1200 验证 A 余额不足时 A 投 NO，B 直接接收 Abort 并持久化墓碑，余额保持 (1000, 500)。

另以实际 CLI 执行 `transfer`、`txn` 和两次 `account` 查询。两条路径使用各自的临时数据目录，初始余额均为 (1000, 500)。

| 场景 | 实际投票 | 实际决定及完成状态 | 最终余额 |
|---|---|---|---|
| T01 | A YES，B YES | COMMIT，双 ACK，completed=true | (800, 700) |
| T02 | A YES，B NO，原因含 p_reject_prepare | ABORT，双 ACK，completed=true | (1000, 500) |

这些实验覆盖正常提交和中止。重启后的协议恢复和 ACK 后台重发尚待 M3。

## M1 历史记录

用户当地日期 2026-12-22；运行环境 Linux、Python 3.12.16、gRPC 1.76.0、pytest 8.4.2。
本记录只证明 M1 基础设施验收，不是 2PC 事务正确性实验。

## 1. 依赖与自动化测试

实际命令：
```bash
python -m pip check
bash scripts/gen_proto.sh
bash scripts/run_tests.sh -v --durations=5
```

pip check: No broken requirements found.

最终测试运行输出摘录：
```text
tests/integration/test_cluster.py::test_real_processes_rpc_and_node_ownership PASSED [ 20%]
tests/integration/test_cluster.py::test_crash_restart_preserves_local_state PASSED [ 40%]
tests/integration/test_cluster.py::test_no_false_success_for_unimplemented_protocol PASSED [ 60%]
tests/unit/test_storage.py::test_initialize_distinct_schema_and_wal PASSED [ 80%]
tests/unit/test_storage.py::test_restart_never_reseeds_existing_balance PASSED [100%]
5 passed in 1.89s
```

第一、二轮均为 5 passed in 50.81s。第二轮 --durations 显示每个启动等待约 5 秒，主要集中在 setup，不是进程关闭；每次轮询改为新 gRPC channel 后第三轮 1.89s，断言不变。信号退出路径同时调整为通知主线程后执行 gRPC stop。上述耗时仅是当前基础设施测试，不是事务性能指标。

## 2. 默认端口启动和 CLI 查询

独立烟雾测试调用 scripts/start_cluster.sh --data-dir runs/m1-smoke，然后使用 CLI health/account 查询，观察到真实输出：

```text
{"event":"READY","node_id":"coordinator","pid":10,"address":"127.0.0.1:50051"}
{"event":"READY","node_id":"participant-a","pid":11,"address":"127.0.0.1:50052"}
{"event":"READY","node_id":"participant-b","pid":12,"address":"127.0.0.1:50053"}
{"accountId": "alice", "balance": "1000"}
{"accountId": "bob", "balance": "500"}
{"nodeId": "coordinator", "role": "coordinator", "pid": "10", "ready": true}
{"nodeId": "participant-a", "role": "participant", "pid": "11", "ready": true}
{"nodeId": "participant-b", "role": "participant", "pid": "12", "ready": true}
```

READY 日志省略 db 路径，PID 仅为此运行的进程编号，再次启动会变化。测试结束停止集群。

## 3. 尚未完成

M2–M6 的 T01–T14、实际转账、状态机、故障注入、PREPARED 阻塞、重试和恢复均待实现。禁止将 SQLite 持久化夹具测试解释成分布式事务恢复。学生还需独立确认并解释正式协议状态机与实验测试预期。
