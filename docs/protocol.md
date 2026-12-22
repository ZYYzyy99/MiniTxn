# M2 协议契约

完整设计见 PROJECT_PLAN.md 第 2–6 节。proto/txn.proto 是 M1 当前 RPC 消息契约。
协调者持久登记事务后才允许发送 Prepare；所有 YES 是 COMMIT 的必要条件。参与者必须先原子持久化 PREPARED 和资源预留才返回 YES。协调者必须先持久唯一的最终决定再发 Commit/Abort；参与者必须先原子持久化余额变更、应用记录、状态和资源释放再 ACK。

M1 数据模型保留 ABORTED 墓碑所需的可空 payload/account/delta；M2 必须保证 PREPARED 的必要数据完整并验证重复 Prepare 的载荷匹配。COMMIT/ABORT 不能逆转。M3 恢复时未知决定不能解释为 ABORT，协调者仅可对自身未持久化决定的事务形成 ABORT；已经持久化的决定必须重发。

M2 支持普通提交和中止，使用一个全局活跃事务。相同请求 ID 和载荷返回原事务，冲突的载荷被拒绝。协调者按转出、转入的顺序请求 Prepare。重复 Prepare 比对已保存载荷，重复决定仅确认原有终态，提前到达的 Abort 持久化中止墓碑。

T02 在隔离数据目录中显式启用 B 的 `p_reject_prepare`。该拒绝点在第一个通过业务检查的新 Prepare 上触发，并将消费记录写进参与者事件日志。工作路径默认关闭该拒绝点。

M2 尝试发送一轮带期限的最终决定。匹配持久决定的 ACK 才计入完成。缺少 ACK 时保留已决定、未完成的状态，后续由 M3 实现重发和重启恢复。
