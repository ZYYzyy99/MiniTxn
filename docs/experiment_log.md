# 实验记录（M1 实测）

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
