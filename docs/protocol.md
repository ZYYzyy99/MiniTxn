# M0/M1 协议契约说明（设计审查版）

完整设计见 PROJECT_PLAN.md 第 2–6 节。proto/txn.proto 是 M1 当前 RPC 消息契约。
协调者持久登记事务后才允许发送 Prepare；所有 YES 是 COMMIT 的必要条件。参与者必须先原子持久化 PREPARED 和资源预留才返回 YES。协调者必须先持久唯一的最终决定再发 Commit/Abort；参与者必须先原子持久化余额变更、应用记录、状态和资源释放再 ACK。

M1 数据模型保留 ABORTED 墓碑所需的可空 payload/account/delta；M2 必须保证 PREPARED 的必要数据完整并验证重复 Prepare 的载荷匹配。COMMIT/ABORT 不能逆转。M3 恢复时未知决定不能解释为 ABORT，协调者仅可对自身未持久化决定的事务形成 ABORT；已经持久化的决定必须重发。

当前 M1 仅开放 Health 和 GetAccount。其他 RPC 由 gRPC 生成的基类返回 UNIMPLEMENTED。尚未提供协议恢复、事务隔离、并发转账或任何加分项。正式实现之前，学生需自行演绎两类状态机与故障场景，并记录自己的理解和通过标准。
