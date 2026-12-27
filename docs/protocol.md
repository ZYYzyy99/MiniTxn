# MiniTxn 协议契约

设计见 PROJECT_PLAN.md 第 2–6 节，RPC 消息见 proto/txn.proto。协调者持久登记事务后发 Prepare。参与者持久化 PREPARED 和预留后回 YES。协调者持久化唯一全局决定后发送决定。参与者把终态、业务变更和预留释放写入同一个本地事务，提交 SQLite 事务后回 ACK。

## 协调者恢复与准入

- 启动扫描将无持久决定的活跃事务裁为 ABORT，并在投递前记录 `DECIDED_ABORT`。
- 已持久化的 COMMIT 或 ABORT 沿原决定重发。每轮读取已落盘的 ACK，只向缺少匹配 ACK 的参与者发 RPC。每次 RPC 有期限，后台重试的退避有上限。所有匹配 ACK 齐全后持久化 `completed=true`。
- 扫描期间，`Health.ready=false`。`GetTxn`、`GetDecision` 和已登记请求的幂等重试可以通过 WAL 读取快照。相同 ID 的不同请求内容返回 `ALREADY_EXISTS`。
- 新请求在扫描完成前或已有 `completed=0` 事务时返回 `RESOURCE_EXHAUSTED`，详情为 `BUSY`。查找活跃事务与登记事务使用同一个 `BEGIN IMMEDIATE`。

## 参与者恢复

- 参与者启动时读取本地 PREPARED 事务，保留其预留并周期调用 `GetDecision`。不可达、PENDING 或 UNKNOWN 时记录 `BLOCKED`，继续等待并保持预留。
- 收到 COMMIT 或 ABORT 时复用正常的本地状态转换。协调者重发与参与者主动查询可能并发，SQLite 写事务串行化终态写入。终态幂等确认，冲突决定被拒绝。
- 重复 Prepare 按持久化载荷匹配。提前到达的 Abort 创建持久化中止墓碑，用于拒绝迟到的 Prepare。

## 测试故障点

T02 只在隔离测试数据目录启用 B 的一次性 `p_reject_prepare`。M3 测试在指定的持久化边界触发硬退出，先向标准输出写入并刷新 `TEST_CRASH`，再调用 `os._exit(86)`。测试重启节点时自动省略对应故障点。测试暂停点用于验证启动扫描和并发准入，正常启动时均关闭。
