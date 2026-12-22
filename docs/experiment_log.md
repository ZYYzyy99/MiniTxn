# 实验记录

## M4 基础场景独立实测

学生在 WSL 执行 `.venv/bin/python scripts/verify_m4_scenarios.py`，四个基础场景通过。独立复验使用临时输出目录，原始事务 ID 和证据保留。

| 场景 | 原始 tx_id | 实测结果 |
|---|---|---|
| S1 双方 YES | `1918c76d68e4414b8b528e6b1014ff4a` | COMMIT，双 ACK，余额 (800, 700)。 |
| S2 B 投 NO | `691a1fa1cb6a4ee2af2b483184a766ba` | A 先 PREPARED，B 明确拒绝。ABORT，余额 (1000, 500)。 |
| S3 A 在投票前退出 | `5d9a0d0894d6474c9ff837740c189613` | PREPARED 和预留已持久化。A 重启后收敛到 ABORT，余额 (1000, 500)。 |
| S4 协调者在决定前退出 | `edd1aa4d843b407da179e3f6f3356f5d` | 双方保持 PREPARED。A 记录 BLOCKED，协调者恢复后 ABORT，余额 (1000, 500)。 |

[M4 原始汇总](evidence/m4/summary.json)和[关键日志摘录](evidence/m4/key-logs.txt)来自本次验收。数据库中的事务事件保留在汇总中。

## M5 加分项独立实测

学生在 WSL 执行 `.venv/bin/python scripts/verify_m5_scenarios.py`，T10–T12 全部通过。Codex 对原始汇总、节点崩溃日志和 SQLite 记录进行了只读核对，并在临时输出目录复跑通过。

| 用例 | 原始 tx_id | 实测结果 |
|---|---|---|
| T10 · 加分项 7 | `f6c4e134a534419e8c626da79ad35240` | COMMIT 与 A 的 ACK 持久化后崩溃。停机窗口内余额 (800, 500)。A 离线时补齐 B，最终 (800, 700) 且两侧各应用一次。 |
| T11 · 加分项 7 | `8d8703a610d449ba9318f939082e8333` | 两次崩溃对应同一事务。第二次崩溃后 A 已中止，B 保留预留。恢复后两侧中止，余额 (1000, 500)，应用次数均为零。 |
| T12 · 加分项 6 | `a21c0b1f5692401cb98565d13a856bcb`（2PC 组） | 两组故障窗口均可读到 (800, 500)。本地写入组重启后仍残留 200 的余额缺口，程序没有自动补偿机制。2PC 组按持久 COMMIT 自动收敛到 (800, 700)，`completed=true`。 |

[M5 原始汇总](evidence/m5/summary.json)保留两组 T12 的观察值和本地写入组的崩溃输出，[关键日志摘录](evidence/m5/key-logs.txt)保留协调者启动、故障和重启事件。汇总中的绝对路径是原始运行环境的记录。复现入口见 README。

封版预检使用 M5 暂存区导出的源码 ZIP，在新的 WSL 临时目录解包并重建虚拟环境。依赖安装、`pip check` 和 proto 再生通过，pytest 为 `20 passed in 10.93s`，M4 四项及 M5 三项复验全部通过。此次预检覆盖源码包。正式提交包还需加入最终实验报告后再次解包检查。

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

## 3. M1 当时的阶段边界

M1 验收范围是独立进程、RPC 和持久化骨架。实际转账、协议状态机、故障注入、阻塞、重试和恢复的后续结果见前面的里程碑记录。
