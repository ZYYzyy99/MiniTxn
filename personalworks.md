# MiniTxn 阶段性任务记录与自主设计（任务一～任务四）

---

## 任务一：本地部署项目

### 部署说明
- 项目路径：WSL（Ubuntu 24.04）原生目录 `/home/yuanyuzheng/projects/MiniTxn`
- 虚拟环境：项目内独立 `.venv`（Python 3.12.3），已安装 `requirements.txt`（`grpcio==1.76.0`、`grpcio-tools==1.76.0`、`protobuf==6.33.6`、`pytest==8.4.2`）并以 editable 模式安装 `minitxn==0.1.0`。

### 验收终端输出
```text
$ pwd
/home/yuanyuzheng/projects/MiniTxn

$ python --version
Python 3.12.3

$ git log -1 --oneline
f3a65ea M0/M1: bootstrap independent gRPC nodes and durable local schemas

$ git status -sb
## main...origin/main
```

---

## 任务二：亲自启动分布式系统

### 验收终端输出
```text
(.venv) (base) yuanyuzheng@LAPTOP-0DCD81OP:~/projects/MiniTxn$ python -m minitxn.cli health
{"nodeId": "coordinator", "role": "coordinator", "pid": "5086", "ready": true}
{"nodeId": "participant-a", "role": "participant", "pid": "5087", "ready": true}
{"nodeId": "participant-b", "role": "participant", "pid": "5088", "ready": true}
(.venv) (base) yuanyuzheng@LAPTOP-0DCD81OP:~/projects/MiniTxn$ python -m minitxn.cli account --id alice
{"accountId": "alice", "balance": "1000"}
(.venv) (base) yuanyuzheng@LAPTOP-0DCD81OP:~/projects/MiniTxn$ python -m minitxn.cli account --id bob
{"accountId": "bob", "balance": "500"}
```

### 验收核对结论
- **三个独立进程 PID**：`coordinator`（5086）、`participant-a`（5087）、`participant-b`（5088），均为独立 OS 进程且 `ready: true`。
- **RPC 通信正常**：CLI 通过 gRPC 成功访问三个节点并获取健康状态与账户信息。
- **账户分片存储**：`alice`（1000）由 `participant-a` 管理，`bob`（500）由 `participant-b` 管理。

---

## 任务三：阅读四个关键文件笔记

### 1. `config/cluster.json`（节点、端口与账户分配）
- 定义了固定的 3 节点本地拓扑：
  - `coordinator`：角色 `coordinator`，监听 `127.0.0.1:50051`，不直接持有任何业务账户。
  - `participant-a`：角色 `participant`，监听 `127.0.0.1:50052`，管理账户 `alice`（初始余额 `1000`）。
  - `participant-b`：角色 `participant`，监听 `127.0.0.1:50053`，管理账户 `bob`（初始余额 `500`）。
- 配合 `src/minitxn/config.py` 做静态校验：确保 1 个协调者 + 2 个参与者、地址仅限本机且不重复、每个账户仅归属于唯一参与者且余额为非负整数。

### 2. `proto/txn.proto`（RPC 接口与消息格式）
- 使用 `proto3`（包名 `minitxn.v1`）定义了三类枚举与两大 gRPC 服务：
  - **核心枚举**：`Decision`（`PENDING`/`COMMIT`/`ABORT`/`UNKNOWN`）、`LocalState`（`PREPARED`/`COMMITTED`/`ABORTED`/`UNKNOWN`）、`Vote`（`YES`/`NO`）。
  - **`Coordinator` 服务**：
    - `Health(Empty) -> HealthReply`：健康检查，返回节点 ID、角色、PID、就绪状态。
    - `SubmitTransfer(TransferRequest) -> TxnReply`：客户端提交转账（携带 `request_id`、`from_account`、`to_account`、`amount`）。
    - `GetTxn(TxnQuery) -> TxnReply`：按 `tx_id` 或 `request_id` 查询全局状态、投票和 ACK 进度。
    - `GetDecision(TxnId) -> DecisionReply`：供参与者恢复/阻塞时查询全局最终决定。
  - **`Participant` 服务**：
    - `Health`、`Prepare(PrepareRequest) -> PrepareReply`、`Commit(TxnId) -> PhaseReply`、`Abort(TxnId) -> PhaseReply`、`GetAccount(AccountQuery) -> AccountReply`、`GetTxnState(TxnId) -> LocalTxnReply`。

### 3. `src/minitxn/server.py`（单节点如何启动 RPC 服务）
- 每个 OS 进程严格只运行一个节点（通过 `--node`、`--config`、`--data-dir` 指定）。
- 为该节点分配独立 SQLite 文件：`<data-dir>/<node_id>.db`。
- 创建 8 线程 `grpc.server`，显式关闭 `grpc.so_reuseport`（防止两个实例静默共享同一端口）。
- 按节点角色注册 `CoordinatorServicer` 或 `ParticipantServicer`，绑定端口后先调用 `storage.initialize(...)` 初始化本地数据库，再注册 `SIGTERM`/`SIGINT` 优雅退出信号并启动服务，打印包含 `READY`、`pid`、`address`、`db` 的 JSON 日志。

### 4. `src/minitxn/storage.py`（各节点如何建立独立数据库）
- **持久化配置**：每次连接启用 `foreign_keys=ON`、`synchronous=FULL`、`busy_timeout=5000`，初始化时开启 `journal_mode=WAL`，并用 `BEGIN IMMEDIATE` 保护初始化写入，避免并发写冲突。
- **节点防误用校验**：`node_metadata` 表记录 `node_id` 与 `role`，重启时会校验数据库归属，防止不同节点误用同一个 `.db` 文件。
- **通用表**：`node_metadata`（节点身份）、`events`（节点内自增 `seq` 的事件日志）。
- **协调者表**：
  - `transactions`（`tx_id` 主键、`request_id` 唯一约束、`payload_hash`、`decision`、`completed`，且有约束“若 `completed=1` 则 `decision` 不能为空”）；
  - `votes`（各参与者投票）；
  - `acknowledgements`（各参与者第二阶段确认）。
- **参与者表**：
  - `accounts`（余额 `CHECK(balance >= 0)`）；
  - `local_transactions`（本地事务状态 `PREPARED`/`COMMITTED`/`ABORTED` 与投票）；
  - `reservations`（账户级资源预留，`account_id` 主键、`tx_id` 唯一外键）；
  - `applied_transactions`（已应用的 `tx_id`，用于防重复扣款/入账的幂等审计）。

---

## 任务四：自主设计事务流程

> 场景假设：Alice 余额为 `1000`，Bob 余额为 `500`，Alice 向 Bob 转账 `200`。

### 1. Coordinator、Participant A 和 Participant B 分别需要完成哪些操作？

- **Coordinator（协调者）**：
  1. 收到客户端转账请求后，先校验参数（金额为正整数、源/目标账户不同、`request_id` 幂等与内容冲突检查），生成 `tx_id`，先将事务记录与 `PREPARING` 状态持久化写入自己的数据库。
  2. **第一阶段（Prepare）**：按顺序分别向 Participant A 发送 `Prepare(tx_id, alice, -200, payload_hash)`、向 Participant B 发送 `Prepare(tx_id, bob, +200, payload_hash)`，并持久化双方返回的投票结果。
  3. **形成并持久化决定**：如果 A 和 B 都返回 `YES`，先将全局决定 `COMMIT` 落盘；只要有一方返回 `NO` 或超时，先将全局决定 `ABORT` 落盘。
  4. **第二阶段（Commit / Abort）**：按照已经落盘的决定向 A 和 B 发送 `Commit(tx_id)` 或 `Abort(tx_id)`，记录双方的 `ACK`；收齐全部 `ACK` 后将事务标记为 `completed=true`（同时保留原 `decision` 不覆盖），最后把最终结果返回给客户端。

- **Participant A（管理 Alice，扣款 -200）**：
  1. **Prepare 阶段**：检查 `alice` 是否存在、未被其他事务预留、余额是否足够（`1000 >= 200`）。通过后，在一个本地数据库事务中记录该笔本地事务为 `PREPARED` 并锁定/预留 `-200`（**此时不修改已提交余额**），落盘后再回复 `YES`；若不满足则记录 `ABORTED/NO` 并回复 `NO`。
  2. **Commit / Abort 阶段**：
     - 收到 `Commit`：在一个本地事务中原子完成“Alice 余额 `1000 -> 800` + 写入 `applied_transactions` + 状态改为 `COMMITTED` + 释放预留”，落盘后回复 `ACK`。
     - 收到 `Abort`：在一个本地事务中清除预留、状态改为 `ABORTED`，余额维持 `1000` 不变，落盘后回复 `ACK`。

- **Participant B（管理 Bob，入账 +200）**：
  1. **Prepare 阶段**：检查 `bob` 是否存在且未被其他事务预留。通过后，在一个本地事务中记录 `PREPARED` 状态并登记 `+200` 预留（**此时不修改已提交余额**），落盘后再回复 `YES`；否则记录 `ABORTED/NO` 并回复 `NO`。
  2. **Commit / Abort 阶段**：
     - 收到 `Commit`：在一个本地事务中原子完成“Bob 余额 `500 -> 700` + 写入 `applied_transactions` + 状态改为 `COMMITTED` + 释放预留”，落盘后回复 `ACK`。
     - 收到 `Abort`：清除预留、状态改为 `ABORTED`，余额维持 `500` 不变，落盘后回复 `ACK`。

---

### 2. Participant A 在 Prepare 阶段应该检查和记录什么？（含重复与乱序消息处理）

- **正常 Prepare 检查项**：
  1. **账户与增量合法性**：`alice` 账户存在且操作参数合法。
  2. **资源独占性**：`alice` 当前没有被其他未完成事务预留。
  3. **余额充足性**：`balance - 200 >= 0`（`1000 >= 200`），确保一旦投出 `YES`，后续收到 `Commit` 一定能够无条件成功执行。

- **需要持久化记录的内容（必须先在单个本地事务中原子落盘，再返回 `YES`）**：
  1. `local_transactions`：记录 `tx_id`、`payload_hash`、`account_id=alice`、`delta=-200`、状态 `PREPARED`、投票 `YES`。
  2. `reservations`：记录 `alice` 被该 `tx_id` 预留 `-200`（不直接修改 `accounts` 表的已提交余额）。
  3. `events`：记录 `PREPARED` / `VOTE_YES` 持久化事件日志，供重启恢复和追踪。

- **重复与乱序消息处理规则**：
  1. **重复 `Prepare`（`tx_id` 已处于 `PREPARED`）**：必须严格校验本次请求的 `account_id`、`delta` 和 `payload_hash` 是否与已持久记录完全一致；**只有三者全部一致时，才幂等重发 `YES`（且不重复预留）**；若任一字段不一致，判定为协议/参数冲突，直接拒绝并返回错误，不得静默返回 `YES`。
  2. **乱序 `Abort` 先于 `Prepare` 到达**：当参与者本地尚不存在该 `tx_id` 却先收到 `Abort(tx_id)` 时，必须**先在 `local_transactions` 中持久化写入一条 `state = ABORTED` 的墓碑记录**（并记事件日志），落盘后再回复 `ACK`。此后若迟到的 `Prepare(tx_id)` 到达，查到该 `tx_id` 已有 `ABORTED` 墓碑，必须**直接拒绝（返回 `NO` / `LOCAL_ABORTED`）**，绝不能重新创建预留。
  3. **已进入终态后的重复/乱序消息**：
     - `COMMITTED` 收到重复 `Commit`：幂等返回 `ACK`，不重复扣款/入账；收到迟到 `Prepare` 不开启新操作，仅返回终态信息；收到矛盾的 `Abort` 则拒绝并记录协议错误，绝不反转终态。
     - `ABORTED` 收到重复 `Abort`：幂等返回 `ACK`；收到矛盾的 `Commit` 则拒绝并记录协议错误，绝不反转终态。

---

### 3. 如果 Participant A 同意，但 Participant B 拒绝，协调者应该怎么办？

1. **裁定全局中止**：2PC 要求全体参与者同意才能提交，只要 B 返回 `NO`，全局决定必为 `ABORT`。
2. **先持久化全局决定**：在发送第二阶段任何消息前，协调者必须先将 `decision = ABORT` 持久化到数据库，后续不得再反转为 `COMMIT`。
3. **向参与者发送 `Abort` 并等待确认**：
   - **必须向 A 发送 `Abort(tx_id)`**，让处于 `PREPARED` 状态的 A 释放对 `alice` 的资源预留并转为 `ABORTED`；
   - **同时向 B 发送 `Abort(tx_id)`**（或确认 B 已处于 `ABORTED` 状态）以保持协议一致并收集 `ACK`；
   - 如果发送 `Abort` 时遇到超时或节点暂时不可达，协调者必须持续重试直到收齐双方 `ACK`。
4. **标记完成并返回客户端**：收到全部 `ACK` 后持久化 `completed = true`（保留 `decision = ABORT`），告知客户端本次转账已中止，最终余额保持 `Alice = 1000, Bob = 500`。

---

### 4. 协调者崩溃的两种情况推演与 2PC 阻塞原因

对比以下两种协调者崩溃场景（初始 `Alice = 1000, Bob = 500`，转账 `200`）：

| 维度 | 情况一：双方已投 `YES`，协调者**落盘决定前**崩溃 | 情况二：协调者**已落盘 `COMMIT`**，通知任何一方前崩溃 |
| :--- | :--- | :--- |
| **协调者离线时，参与者保留什么** | A、B 均处于 `PREPARED`；各自保留 `reservations` 预留（`alice: -200`、`bob: +200`）；已提交余额仍为 `(1000, 500)`；周期调用 `GetDecision(tx_id)` 不可达，持续记录阻塞等待，**不改变状态也不释放预留**。 | **与情况一完全相同**：A、B 同样处于 `PREPARED`；保留预留；已提交余额仍为 `(1000, 500)`；调用 `GetDecision(tx_id)` 不可达，持续阻塞等待。 |
| **协调者重启后应该下发什么** | 恢复扫描发现事务仍为 `PREPARING` 且 `decision IS NULL`（未持久全局决定），按保守恢复策略先持久化 `decision = ABORT`，随后向 A、B 下发 **`Abort(tx_id)`**，收齐 `ACK` 后标记 `completed = true`。 | 恢复扫描发现事务已有持久 `decision = COMMIT` 且 `completed = false`，禁止重新表决或反转，必须沿原决定向 A、B 下发 **`Commit(tx_id)`**，收齐 `ACK` 后标记 `completed = true`。 |
| **最终收敛结果** | `decision = ABORT, completed = true`，双方 `ABORTED`，余额 `(1000, 500)`，预留清空。 | `decision = COMMIT, completed = true`，双方 `COMMITTED`，余额 `(800, 700)`，预留清空。 |

- **为什么参与者不能凭超时自行中止？**
  在协调者离线期间，A 和 B 仅凭各自本地的 `PREPARED` 状态，**完全无法区分**协调者此刻处于“情况一（尚未落盘决定，重启后将 `ABORT`）”还是“情况二（已经落盘 `COMMIT`，重启后必须推进 `COMMIT`）”。
  如果参与者在情况二中因超时单方面自行 `Abort` 并释放预留，随后协调者重启并按已落盘日志向各方下发 `Commit`（或另一参与者收到了 `Commit`），就会造成**一侧提交、一侧中止的原子性破坏**。因此，处于 `PREPARED` 状态的参与者只能保持预留并阻塞等待协调者恢复给出权威决定，这就是 2PC 在协调者故障时必然发生阻塞的根本原因。

---

### 5. 如何通过测试证明上述转账满足原子性？（可直接断言的预期）

#### 5.1 “A 已投 `YES`、B 投 `NO`”的明确触发与观测方法
- **明确触发条件（定案）**：
  协调者按 `participant-a -> participant-b` 顺序发送 `Prepare`。在发送转账 `(alice -> bob, 200)` 前，在测试专用模式下给 `participant-b` 启用**一次性 `Prepare` 拒绝点（如 `p_reject_prepare`）**，使 A 正常完成预留并返回 `VOTE_YES`，而 B 在 `Prepare` 阶段返回 `VOTE_NO`。
  - *说明*：定案采用一次性拒绝点而非“预先给 `bob` 写入另一笔事务的占用预留”，是因为后者属于其他事务的合法预留、本事务中止时应当保留（此时只能断言本次 `tx_id` 在 `reservations` 中记录数为 `0`，不能断言 `bob.reserved_by == ""`）；采用一次性拒绝点后，两侧终态均可统一且精确地断言 `reserved_by == ""`。
- **如何观察 A 曾处于 `PREPARED`**：
  - 查询 `participant-a.db` 的 `events` 表，断言存在该 `tx_id` 对应的 `PREPARED` / `VOTE_YES` 持久事件记录（按 `seq` 严格早于后续的 `ABORTED` 事件）；
  - 查询 `coordinator.db` 的 `votes` 表（及 `GetTxn` 返回的 `votes` 映射），断言同时记录了 `participant-a -> YES` 与 `participant-b -> NO`；
  - 若在 A 回复 `YES` 后、B 拒绝前插入观察窗口，调用 `ParticipantA.GetTxnState(tx_id)` 可观测到 `state == LOCAL_PREPARED`，调用 `ParticipantA.GetAccount("alice")` 可观测到 `reserved_by == tx_id` 且 `balance == 1000`。
- **如何观察最终预留已释放**：
  - 事务收敛后，调用 `ParticipantA.GetAccount("alice")` 断言 `reserved_by == ""` 且 `balance == 1000`；
  - 直接检查 `participant-a.db` 与 `participant-b.db` 的 `reservations` 表，断言关于该 `tx_id` 的行数为 `0`。

#### 5.2 覆盖场景与终态强断言
除正常提交与上述“A `YES` + B `NO`”外，测试还需覆盖关键故障点真实崩溃重启（A `PREPARED` 后崩、协调者落盘决定前崩、协调者落盘 `COMMIT` 后发消息前崩、协调者发出第一个 `Commit` 后崩、A 本地 `Commit` 后回 `ACK` 前崩）以及客户端 `request_id` 幂等重试与乱序 `Abort/Prepare`。

无论哪一条测试路径，系统恢复收敛后都必须满足以下**二选一的精确终态断言**（且两种路径都强制要求 `completed == true`）：

- **提交路径（Commit）断言**：
  1. `Coordinator.GetTxn(tx_id)`：`decision == DECISION_COMMIT` **且** `completed == true`；
  2. `ParticipantA.GetTxnState(tx_id)` 与 `ParticipantB.GetTxnState(tx_id)`：**两侧均为 `state == LOCAL_COMMITTED` 且 `applied == true`**；
  3. 账户余额与预留：`alice.balance == 800`、`bob.balance == 700`（总额 `1500`），且两侧 `reserved_by == ""`；
  4. 幂等应用计数：两侧 `applied_transactions` 中该 `tx_id` 记录数**均为 `1`**。

- **中止路径（Abort）断言**：
  1. `Coordinator.GetTxn(tx_id)`：`decision == DECISION_ABORT` **且** `completed == true`；
  2. `ParticipantA.GetTxnState(tx_id)` 与 `ParticipantB.GetTxnState(tx_id)`：**两侧均为 `state == LOCAL_ABORTED` 且 `applied == false`**；
  3. 账户余额与预留：`alice.balance == 1000`、`bob.balance == 500`（总额 `1500`），且两侧 `reserved_by == ""`；
  4. 幂等应用计数：两侧 `applied_transactions` 中该 `tx_id` 记录数**均为 `0`**。
---

## M2 阶段验收：T01 / T02 复验与 T02 链路解释

### 1. WSL 实际运行命令与终端输出
```text
$ .venv/bin/python -m pytest -v tests/integration/test_cluster.py -k transfer_reaches_expected_terminal_state
============================= test session starts ==============================
platform linux -- Python 3.12.3, pytest-8.4.2, pluggy-1.7.0 -- /home/yuanyuzheng/projects/MiniTxn/.venv/bin/python
cachedir: .pytest_cache
rootdir: /home/yuanyuzheng/projects/MiniTxn
configfile: pyproject.toml
collecting ... collected 6 items / 4 deselected / 2 selected

tests/integration/test_cluster.py::test_transfer_reaches_expected_terminal_state[T01-commit] PASSED [ 50%]
tests/integration/test_cluster.py::test_transfer_reaches_expected_terminal_state[T02-b-rejects] PASSED [100%]

======================= 2 passed, 4 deselected in 1.02s ========================
```

### 2. 沿 T02 同一个 `tx_id` 解释：为什么 A 投过 `YES`，Alice 的余额最后仍是 `1000`？

围绕 T02 的同一个 `tx_id`，整个协议按严格的**投票—落盘顺序—预留释放**链路执行：

1. **协调者先登记事务**：Coordinator 收到 `(alice -> bob, 200)` 请求后，先在 `coordinator.db` 中持久化 `transactions`（`decision=NULL, completed=0`）并记录 `PREPARING` 事件，然后按 `participant-a -> participant-b` 顺序发起第一阶段。
2. **A 投 `YES` 时只做预留、不扣已提交余额**：
   - `participant-a` 收到该 `tx_id` 的 `Prepare(alice, -200)` 后，在单个 SQLite 本地事务（`write_transaction`）中校验余额充足（`1000 - 200 >= 0`）且未被占用；
   - 随后仅写入 `local_transactions(state='PREPARED', vote='YES')`、`reservations(account_id='alice', tx_id, delta=-200)` 以及 `events('PREPARED')`；
   - **此时并未执行 `UPDATE accounts`，也没有写入 `applied_transactions`**，落盘后才返回 `VOTE_YES`。`PREPARED` 只是“锁住资源并承诺可执行提交”，并不等于已经扣款。
   - Coordinator 收到后落盘 `votes(tx_id, 'participant-a', 'YES')` 与 `VOTE_YES` 事件。
3. **B 命中一次性拒绝点投 `NO`**：
   - Coordinator 向 `participant-b` 发送同一 `tx_id` 的 `Prepare(bob, +200)`；
   - `participant-b` 命中 `--test-failpoint p_reject_prepare`，在本地事务中写入 `local_transactions(state='ABORTED', vote='NO')` 与 `VOTE_NO` / `ABORTED` 事件，不创建预留，返回 `VOTE_NO`；
   - Coordinator 落盘 `votes(tx_id, 'participant-b', 'NO')` 与 `VOTE_NO` 事件。
4. **协调者先落盘 `ABORT` 决定，再下发 `Abort`**：
   - 2PC 要求全体同意才能提交，只要 B 投了 `NO`，Coordinator **先**将 `transactions.decision = 'ABORT'` 与 `DECIDED_ABORT` 事件落盘，**然后**再分别向 A、B 发送 `Abort(tx_id)`。
5. **A 收到 `Abort` 后释放预留并跳过扣款**：
   - `participant-a` 在 `_finish(tx_id, "ABORTED")` 的本地事务中查到该 `tx_id` 处于 `PREPARED`，因为目标是 `ABORTED` 而非 `COMMITTED`，**直接跳过** `UPDATE accounts` 和 `INSERT INTO applied_transactions`；
   - 只原子执行三步：`DELETE FROM reservations WHERE tx_id = ?`（释放 `alice` 预留）、`UPDATE local_transactions SET state = 'ABORTED'`、写入 `ABORTED` 事件，落盘后回 `ACK`（因此 `participant-a.db` 中该 `tx_id` 的事件顺序严格为 `["PREPARED", "ABORTED"]`）。
   - `participant-b` 收到 `Abort(tx_id)` 时因已是 `ABORTED`，幂等返回 `ACK`。
6. **协调者收齐双 `ACK` 落盘 `DONE`**：
   - `coordinator.db` 中该 `tx_id` 的完整事件序列严格为 `["PREPARING", "VOTE_YES", "VOTE_NO", "DECIDED_ABORT", "ACK", "ACK", "DONE"]`，最终 `decision = ABORT`、`completed = true`。

**结论**：对于同一个 `tx_id`，A 投 `YES` 仅在 `Prepare` 阶段写入了 `PREPARED` 状态与 `reservations` 预留、并未改动 `accounts.balance`；随后 B 投 `NO` 触发协调者先落盘 `DECIDED_ABORT` 并下发 `Abort`，A 在收到 `Abort` 后释放了预留、转为 `ABORTED` 且从未触发 `Commit` 的余额更新路径，因此最终 Alice 的余额保持 `1000`、`applied_transactions` 计数为 `0`、`reservations` 为空。
---

## M3 阶段验收：恢复、阻塞与准入复验（T03–T09）

### 1. WSL 实际运行命令与终端输出
```text
$ cd /home/yuanyuzheng/projects/MiniTxn
$ .venv/bin/python -m pytest -v -p no:cacheprovider
============================= test session starts ==============================
platform linux -- Python 3.12.3, pytest-8.4.2, pluggy-1.7.0 -- /home/yuanyuzheng/projects/MiniTxn/.venv/bin/python
rootdir: /home/yuanyuzheng/projects/MiniTxn
configfile: pyproject.toml
testpaths: tests
collecting ... collected 20 items

tests/integration/test_cluster.py::test_real_processes_rpc_and_node_ownership PASSED [  5%]
tests/integration/test_cluster.py::test_crash_restart_preserves_local_state PASSED [ 10%]
tests/integration/test_cluster.py::test_transfer_reaches_expected_terminal_state[T01-commit] PASSED [ 15%]
tests/integration/test_cluster.py::test_transfer_reaches_expected_terminal_state[T02-b-rejects] PASSED [ 20%]
tests/integration/test_cluster.py::test_insufficient_funds_aborts_before_second_prepare PASSED [ 25%]
tests/integration/test_cluster.py::test_reordered_and_conflicting_participant_messages PASSED [ 30%]
tests/integration/test_recovery.py::test_T03_participant_exits_before_yes PASSED [ 35%]
tests/integration/test_recovery.py::test_T03_participant_exits_after_yes PASSED [ 40%]
tests/integration/test_recovery.py::test_T04_coordinator_exits_before_decision PASSED [ 45%]
tests/integration/test_recovery.py::test_T04_restarted_participant_waits_on_pending_decision PASSED [ 50%]
tests/integration/test_recovery.py::test_T04_restarted_participant_waits_on_unknown_decision PASSED [ 55%]
tests/integration/test_recovery.py::test_T05_coordinator_preserves_durable_decision[commit] PASSED [ 60%]
tests/integration/test_recovery.py::test_T05_coordinator_preserves_durable_decision[abort] PASSED [ 65%]
tests/integration/test_recovery.py::test_T06_resends_only_to_participant_missing_ack PASSED [ 70%]
tests/integration/test_recovery.py::test_T07_lost_response_replays_original_transaction PASSED [ 75%]
tests/integration/test_recovery.py::test_T08_durable_terminal_states_reject_conflicting_messages PASSED [ 80%]
tests/integration/test_recovery.py::test_T09_admission_during_scan_and_recovery PASSED [ 85%]
tests/integration/test_recovery.py::test_T09_concurrent_new_requests_register_only_one_active PASSED [ 90%]
tests/unit/test_storage.py::test_initialize_distinct_schema_and_wal PASSED [ 95%]
tests/unit/test_storage.py::test_restart_never_reseeds_existing_balance PASSED [100%]

============================= 20 passed in 11.02s ==============================
```

### 2. T04 中参与者为什么必须保留预留？

在 T04 的协调者崩溃用例中，A、B 均已持久记录 `PREPARED` 与 `reservations` 预留并投出 `YES`。协调者在落盘全局决定前于 `c_after_all_yes_before_decision` 退出，A 重启后查询得到 `UNAVAILABLE`。另外两个用例独立验证 A 查询到 `DECISION_PENDING` 和 `DECISION_UNKNOWN` 时的行为。三种情况下 A 都记录 `BLOCKED`，继续保持 `PREPARED` 并保留资源预留，原因有两点。

1. **参与者无法区分协调者的真实状态**：仅凭本地 `PREPARED` 状态以及协调者不可达/未知响应，参与者无法判断协调者究竟是“还没落盘决定（T04，重启后会按保守策略走 `ABORT`）”，还是“已经把 `COMMIT` 落盘、只是发消息前崩了（T05，重启后必须沿原决定走 `COMMIT`）”。
2. **投 `YES` 是不可违约的持久化承诺**：一旦投出 `YES`，参与者就必须保证在收到 `COMMIT` 时一定能完成扣款/入账。如果参与者在决定未知时擅自超时释放 `reservations` 预留（甚至自行 `ABORT`），一方面可能导致其他操作动用已被承诺的资源，另一方面若全局决定实际为 `COMMIT`，就会造成单边中止、破坏 2PC 原子性。因此，必须持续锁定预留并等待协调者恢复给出权威决定，直到收到明确的 `COMMIT` 或 `ABORT` 后才释放预留。

### 3. T06 中 B 离线时事务为什么仍能完成？

对照 `test_T06_resends_only_to_participant_missing_ack` 与 `Coordinator._deliver(tx_id)` 的实现逻辑，B 离线时事务依然能够收敛为 `completed = true`，原因如下：

1. **B 的确认在离线前已经持久化落盘**：第一轮下发 `Commit` 时，A 在本地事务原子提交扣款、写入 `applied_transactions` 和 `COMMITTED` 后，于回 `ACK` 前触发 `p_after_commit_before_ack` 退出；而 B 正常完成了 `Commit` 并返回 `ACK`，协调者随即将 `(tx_id, 'participant-b', 'COMMIT')` 持久化写入了 `coordinator.db` 的 `acknowledgements` 表（此时 `result.acknowledgements == ['participant-b']`）。
2. **协调者重启恢复时复用已落盘的 `ACK`，直接跳过 B**：随后协调者和 B 先后停止，协调者重启执行 `_deliver(tx_id)` 时，会先从 `acknowledgements` 表读取已确认集合 `confirmed`（其中已包含 `participant-b`）。遍历参与者时对 `node_id in confirmed` 直接 `continue` 跳过，**不会再向离线的 B 发送任何 RPC**（协调者 `events` 中也不会出现针对 B 的 `ACK_PENDING`）。
3. **仅向缺 `ACK` 的 A 幂等重发即可收齐全部确认**：A 重启后，协调者只向 A 重发 `Commit(tx_id)`；A 查到本地该 `tx_id` 已处于 `COMMITTED`，按幂等路径直接返回 `ack=True, state=LOCAL_COMMITTED`，不重复扣款、`applied_transactions` 计数保持为 `1`（A 的事件序列仍为 `[("PREPARED", "alice"), ("COMMITTED", "")]`）。协调者落盘 A 的 `ACK` 后，所有参与者的确认均已齐全，随即持久化 `transactions.completed = 1` 并记录 `DONE`，因此 B 离线期间事务也能正确完成。
---

## M4 基础场景复验

本轮验收的原始证据归档在 `runs/m4-archive/4b8b3a8-1918c76d/`。归档保留 `summary.json`、四个原始 `tx_id` 和各场景的三份节点日志，目录结构与下文的 `runs/m4-verify/` 一致。验证脚本再次运行时写入 `runs/m4-verify/`。

### 场景 1：所有参与者同意（正常提交）

#### 运行前的设计
- **本场景要验证的机制**：完整两阶段提交（2PC）正常提交路径——协调者先落盘 `PREPARING`、顺序收集双侧 `YES`、先落盘 `DECIDED_COMMIT` 再发送 `Commit`、双侧在本地单事务中原子更新余额/写 `applied_transactions`/释放预留/改 `COMMITTED` 并回 `ACK`，协调者收齐双 `ACK` 后落盘 `DONE`。
- **初始数据、配置和请求输入**：独立临时配置 `runs/m4-verify/s1_all_yes/cluster.json`（3 个随机空闲本机端口，1 协调者 + 2 参与者）；初始余额 `alice = 1000`（`participant-a`）、`bob = 500`（`participant-b`）；转账请求 `request_id = m4-s1-all-yes`、`from = alice`、`to = bob`、`amount = 200`。
- **触发操作**：启动三个独立进程并通过 `minitxn.cli health` 验证就绪，调用 `minitxn.cli transfer` 提交转账，再调用 `minitxn.cli txn`、`minitxn.cli account`、gRPC `GetTxnState` 与各节点 SQLite 数据库核验结果。
- **故障节点和精确时机（无故障则填无）**：无。
- **如何确认实际触发到了预定位置**：检查 `coordinator.db` 的 `votes` 表同时存在 `participant-a = YES` 与 `participant-b = YES`，且 `coordinator.db` 的 `events` 序列严格为 `PREPARING -> VOTE_YES -> VOTE_YES -> DECIDED_COMMIT -> ACK -> ACK -> DONE`；双侧 `events` 均为 `PREPARED -> COMMITTED`。
- **故障观察与重启步骤（如适用）**：无。
- **我的预期结果及推导理由**：因 `alice` 余额 `1000 >= 200` 且两侧均无占用预留，两阶段无故障，A/B 均投 `YES`，协调者必落盘 `COMMIT` 并收齐双 `ACK` 完成提交；最终 `alice = 800, bob = 700`。
- **我要验证的一致性不变量**：
  1. 决定唯一且终态一致：`Coordinator.GetTxn` 为 `DECISION_COMMIT` 且 `completed = true`，A/B 均为 `LOCAL_COMMITTED` 且 `applied = true`；
  2. 金额守恒且合法：`alice == 800, bob == 700`，总和 `1500`；
  3. 至多一次且双侧一致应用：A/B 的 `applied_transactions` 中该 `tx_id` 计数均为 `1`；
  4. 无残留预留：A/B 的 `reserved_by == ""` 且 `reservations` 中该 `tx_id` 行数为 `0`。

#### 我写的验证脚本
- **脚本路径及运行命令**：`scripts/verify_m4_scenarios.py`，运行命令：`.venv/bin/python scripts/verify_m4_scenarios.py`
- **复用的项目工具**：`minitxn.server`（启动 3 个独立进程）、`minitxn.cli`（`health`/`transfer`/`txn`/`account`）、`minitxn.storage.connection`（只读核查各节点 SQLite 数据库）、gRPC `ParticipantStub.GetTxnState`。
- **我自行编写的检查逻辑位置及其作用**：
  - `verify_s1_all_yes()`：编排独立端口集群、提交请求，并校验协调者 `votes`、`coord_events`、双侧 `events` 序列；
  - `assert_terminal_invariants()`：统一跨协调者与双参与者断言 `decision`、`completed`、`acknowledgements`、余额总和、`reserved_by`、`reservations` 行数及 `applied_transactions` 计数。

#### 实际运行与验收
- **运行环境及 Git 提交**：WSL2 Ubuntu 24.04、Python 3.12.3（`.venv`）、Git 提交 `4b8b3a8 M3: recover durable decisions and verify crash behavior`。
- **本次 request_id / tx_id**：`m4-s1-all-yes` / `1918c76d68e4414b8b528e6b1014ff4a`（节点 PID：`coordinator=65165`, `participant-a=65205`, `participant-b=65227`）。
- **原始日志、终端输出或截图的位置**：
  - 节点原始日志：`runs/m4-verify/s1_all_yes/logs/{coordinator,participant-a,participant-b}.log`
  - 结构化汇总证据：`runs/m4-verify/summary.json`（`scenario == "S1"`）
- **关键观测值及对应证据**：
  - `coord_votes`：`{"participant-a": "YES", "participant-b": "YES"}`
  - `coord_acks`：`{"participant-a": "COMMIT", "participant-b": "COMMIT"}`
  - `coord_events`：`[("PREPARING",""), ("VOTE_YES","participant-a"), ("VOTE_YES","participant-b"), ("DECIDED_COMMIT",""), ("ACK","participant-a"), ("ACK","participant-b"), ("DONE","")]`
  - `a_events`：`[("PREPARED","alice"), ("COMMITTED","")]`；`b_events`：`[("PREPARED","bob"), ("COMMITTED","")]`
  - 最终状态：`decision = DECISION_COMMIT, completed = true`，`balances = {"alice": 800, "bob": 700}`，两侧 `applied = true`、`reservations = 0`。
- **预期与实际的逐项对照**：投票、事件落盘顺序、终态、余额、应用次数和预留释放全部与运行前预期逐项一致。
- **是否通过及判断依据**：**通过**（脚本退出码 `0`，`[PASS] S1_all_yes`，所有断言均通过）。
- **若有偏差，排查过程和复跑结果**：无偏差，一次通过。

---

### 场景 2：至少一方拒绝（A 投 YES、B 投 NO，区分业务拒绝与 RPC 失败）

#### 运行前的设计
- **本场景要验证的机制**：2PC 一票否决与预留回滚机制——A 先完成 `PREPARED` 并投 `YES`，B 在 `Prepare` 阶段明确拒绝投 `NO`，协调者先落盘 `DECIDED_ABORT` 再向双方下发 `Abort`，A 释放预留且绝不扣款；同时能够从持久化数据上明确区分“预期中的业务/Prepare 拒绝”与“RPC 调用失败”。
- **初始数据、配置和请求输入**：独立临时配置 `runs/m4-verify/s2_b_rejects/cluster.json`；初始余额 `alice = 1000`、`bob = 500`；请求 `request_id = m4-s2-b-rejects`、`from = alice`、`to = bob`、`amount = 200`。
- **触发操作**：启动集群时仅给 `participant-b` 传入一次性测试拒绝开关 `--test-failpoint p_reject_prepare`，随后通过 `minitxn.cli transfer` 发起转账并核查三节点数据库与 RPC 状态。
- **故障节点和精确时机（无故障则填无）**：无进程崩溃；仅在 `participant-b` 的 `Prepare` 校验处触发一次性拒绝点 `p_reject_prepare`（协调者按 `participant-a -> participant-b` 顺序发 `Prepare`，因此 B 拒绝时 A 已完成 `PREPARED`）。
- **如何确认实际触发到了预定位置（并区分业务拒绝与 RPC 失败）**：
  1. **区分业务/Prepare 拒绝 vs RPC 失败**：
     - 业务拒绝时，`coordinator.db` 的 `votes` 表明确记录 `participant-b = NO`，`coord_events` 包含 `("VOTE_NO", "participant-b")` 且 `DECIDED_ABORT` 详情含 `p_reject_prepare`（而非 `UNAVAILABLE` / `DEADLINE_EXCEEDED` 等传输错误），且 `participant-b.db` 记录 `("VOTE_NO", "p_reject_prepare")`；
     - 相比之下，若为 RPC 失败（如场景 3），协调者 `votes` 表不会有该参与者的投票记录，且 `DECIDED_ABORT` 详情会记录 `Prepare RPC: UNAVAILABLE`。
  2. **确认 A 在 B 拒绝前曾进入 `PREPARED`**：检查 `participant-a.db` 的 `events` 顺序严格为 `PREPARED -> ABORTED`。
- **故障观察与重启步骤（如适用）**：无进程崩溃与重启。
- **我的预期结果及推导理由**：A 先预留并投 `YES`，B 投 `NO` 后协调者必先落盘 `ABORT` 再通知双侧；A 收到 `Abort` 后删除 `reservations`、跳过 `UPDATE accounts` 并转为 `ABORTED`；最终余额保持 `(1000, 500)`、双侧 `reserved_by == ""`。
- **我要验证的一致性不变量**：
  1. `Coordinator.GetTxn` 为 `DECISION_ABORT` 且 `completed = true`，双侧 `LOCAL_ABORTED` 且 `applied = false`；
  2. 余额保持 `alice == 1000, bob == 500`（总和 `1500`）；
  3. 两侧 `applied_transactions` 中该 `tx_id` 计数均为 `0`；
  4. 两侧 `reserved_by == ""` 且 `reservations` 中该 `tx_id` 记录数为 `0`。

#### 我写的验证脚本
- **脚本路径及运行命令**：`scripts/verify_m4_scenarios.py`，运行命令：`.venv/bin/python scripts/verify_m4_scenarios.py`
- **复用的项目工具**：`minitxn.server`（含 `--test-failpoint p_reject_prepare`）、`minitxn.cli`、`minitxn.storage.connection`、`ParticipantStub.GetTxnState`。
- **我自行编写的检查逻辑位置及其作用**：
  - `verify_s2_b_rejects()`：断言 `coord_votes == {"participant-a": "YES", "participant-b": "NO"}`、`DECIDED_ABORT` 详情含 `p_reject_prepare`、`participant-b` 事件含 `("VOTE_NO", "p_reject_prepare")`（区分业务拒绝与 RPC 失败），以及 `participant-a` 事件严格为 `["PREPARED", "ABORTED"]`；
  - `assert_terminal_invariants()`：验证终态一致、余额守恒、应用计数为 `0` 及预留彻底释放。

#### 实际运行与验收
- **运行环境及 Git 提交**：WSL2 Ubuntu 24.04、Python 3.12.3（`.venv`）、Git 提交 `4b8b3a8`。
- **本次 request_id / tx_id**：`m4-s2-b-rejects` / `691a1fa1cb6a4ee2af2b483184a766ba`（节点 PID：`coordinator=65352`, `participant-a=65374`, `participant-b=65396`）。
- **原始日志、终端输出或截图的位置**：
  - 节点原始日志：`runs/m4-verify/s2_b_rejects/logs/{coordinator,participant-a,participant-b}.log`
  - 结构化汇总证据：`runs/m4-verify/summary.json`（`scenario == "S2"`）
- **关键观测值及对应证据**：
  - `coord_votes`：`{"participant-a": "YES", "participant-b": "NO"}`
  - `coord_events`：`[("PREPARING",""), ("VOTE_YES","participant-a"), ("VOTE_NO","participant-b"), ("DECIDED_ABORT","participant-b: p_reject_prepare"), ("ACK","participant-a"), ("ACK","participant-b"), ("DONE","")]`
  - `a_events`：`[("PREPARED","alice"), ("ABORTED","")]`
  - `b_events`：`[("VOTE_NO","p_reject_prepare"), ("ABORTED","")]`
  - 最终状态：`decision = DECISION_ABORT, completed = true`，`balances = {"alice": 1000, "bob": 500}`，两侧 `applied = false`、`reservations = 0`。
- **预期与实际的逐项对照**：A 先 `PREPARED` 投 `YES`、B 业务拒绝投 `NO`（明确区别于 RPC 失败）、协调者先落盘 `ABORT` 再收齐双 `ACK`、A 释放预留不扣款，全部与预期完全一致。
- **是否通过及判断依据**：**通过**（脚本退出码 `0`，`[PASS] S2_b_rejects`）。
- **若有偏差，排查过程和复跑结果**：无偏差，一次通过。

---

### 场景 3：参与者在 Prepare 后、收到最终决定前故障（A 落盘 PREPARED 后、发 YES 前崩溃）

#### 运行前的设计
- **本场景要验证的机制**：参与者在本地持久化 `PREPARED` 与预留之后、投票响应到达协调者之前发生进程崩溃，协调者因 `Prepare` RPC 失败而落盘 `ABORT` 并先完成 B 的 `Abort`（写墓碑），待 A 重启后通过恢复/重发机制接收 `Abort`、释放预留并收敛到全局 `ABORTED`。
- **初始数据、配置和请求输入**：独立临时配置 `runs/m4-verify/s3_a_crash_before_yes/cluster.json`；初始余额 `alice = 1000`、`bob = 500`；请求 `request_id = m4-s3-a-crash-before-yes`、`from = alice`、`to = bob`、`amount = 200`。
- **触发操作**：启动集群时给 `participant-a` 启用 `--test-failpoint p_after_prepared_before_vote`，通过 `minitxn.cli transfer` 提交转账，待 A 崩溃后检查各节点落盘状态，再不带故障点重启 `participant-a` 观察收敛。
- **故障节点和精确时机（无故障则填无）**：`participant-a`，精确时机为**本地持久化 `PREPARED` 与 `reservations` 之后、向协调者返回 `YES` 响应之前**（`p_after_prepared_before_vote`）。
- **如何确认实际触发到了预定位置**：
  1. `participant-a` 进程以确定性崩溃码 `86` 退出，且 `participant-a.log` 中存在 `{"event": "TEST_CRASH", "node_id": "participant-a", "point": "p_after_prepared_before_vote", "tx_id": ...}`；
  2. 宕机瞬间检查 `participant-a.db`：`events == [("PREPARED", "alice")]` 且 `reservations` 中该 `tx_id` 行数为 `1`（证明崩溃在 `PREPARED` 落盘之后）；
  3. 检查 `coordinator.db`：`votes` 中**没有 `participant-a`**（证明崩溃在 `YES` 送达协调者之前），`coord_events` 记录 `DECIDED_ABORT`（原因 `participant-a Prepare RPC: UNAVAILABLE`）与 `ACK_PENDING`（针对 A）。
- **故障观察与重启步骤（如适用）**：
  1. 确认 `SubmitTransfer` 返回 `decision = DECISION_ABORT, completed = false`；
  2. 在 A 离线状态下核查 `participant-a.db` 保留着 `PREPARED` 与预留、`coordinator.db` 记录了 B 的 `ACK` 和 A 的 `ACK_PENDING`；
  3. 去掉 `--test-failpoint` 重新启动 `participant-a`（获得新 PID），轮询 `minitxn.cli txn` 直至 `completed == true`，再核查全量不变量。
- **我的预期结果及推导理由**：因协调者未收到 A 的 `YES`（遇到 `UNAVAILABLE`），协调者必落盘 `ABORT` 并通知 B 写入 `ABORTED` 墓碑；A 重启后仍带 `PREPARED` 状态，通过协调者后台重发或 A 查询 `GetDecision` 收到 `ABORT`，释放预留并回 `ACK`，最终双方均为 `ABORTED`、余额 `(1000, 500)`。
- **我要验证的一致性不变量**：
  1. `Coordinator.GetTxn` 为 `DECISION_ABORT` 且 `completed = true`，双侧 `LOCAL_ABORTED` 且 `applied = false`；
  2. 余额保持 `alice == 1000, bob == 500`（总和 `1500`）；
  3. 两侧 `applied_transactions` 中该 `tx_id` 计数均为 `0`；
  4. 两侧 `reserved_by == ""` 且 `reservations` 中该 `tx_id` 记录数为 `0`。

#### 我写的验证脚本
- **脚本路径及运行命令**：`scripts/verify_m4_scenarios.py`，运行命令：`.venv/bin/python scripts/verify_m4_scenarios.py`
- **复用的项目工具**：`minitxn.server`（含 `--test-failpoint p_after_prepared_before_vote`）、`minitxn.cli`、`minitxn.storage.connection`、`fault_injection.CRASH_EXIT_CODE`。
- **我自行编写的检查逻辑位置及其作用**：
  - `ScenarioCluster.read_crash_event()`：验证进程退出码为 `86` 并从原始节点日志解析出同 `tx_id` 的 `TEST_CRASH` 诊断记录；
  - `verify_s3_participant_crash_before_yes()`：在 A 离线期间检查 `participant-a.db` 的 `PREPARED`/预留与 `coordinator.db` 无 A 投票；重启 A 后轮询收敛并调用 `assert_terminal_invariants()` 校验全部终态不变量。

#### 实际运行与验收
- **运行环境及 Git 提交**：WSL2 Ubuntu 24.04、Python 3.12.3（`.venv`）、Git 提交 `4b8b3a8`。
- **本次 request_id / tx_id**：`m4-s3-a-crash-before-yes` / `5d9a0d0894d6474c9ff837740c189613`（初始 PID：`coordinator=65501`, `participant-a=65529`, `participant-b=65551`；A 重启后新 PID：`65593`）。
- **原始日志、终端输出或截图的位置**：
  - 节点原始日志：`runs/m4-verify/s3_a_crash_before_yes/logs/{coordinator,participant-a,participant-b}.log`
  - 结构化汇总证据：`runs/m4-verify/summary.json`（`scenario == "S3"`）
- **关键观测值及对应证据**：
  - 崩溃诊断：`{"event": "TEST_CRASH", "node_id": "participant-a", "point": "p_after_prepared_before_vote", "tx_id": "5d9a0d0894d6474c9ff837740c189613"}`（退出码 `86`）
  - 崩溃期间观测：`a_events_while_crashed = [("PREPARED", "alice")]`（预留行数 `1`）、`votes_while_crashed = {}`、`coord_events_while_crashed = [("PREPARING",""), ("DECIDED_ABORT","participant-a Prepare RPC: UNAVAILABLE"), ("ACK_PENDING","participant-a: UNAVAILABLE"), ("ACK","participant-b")]`
  - 重启收敛后观测：`coord_events` 追加 `("ACK","participant-a"), ("DONE","")`；`a_events = [("PREPARED","alice"), ("ABORTED","")]`；`b_events = [("ABORTED","tombstone")]`；`decision = DECISION_ABORT, completed = true`，`balances = {"alice": 1000, "bob": 500}`，`reservations = 0`，`applied = false`。
- **预期与实际的逐项对照**：崩溃边界、A 离线期间的状态、B 写墓碑以及 A 重启后补齐 `ACK` 释放预留收敛为 `ABORTED`，均与运行前预期完全一致。
- **是否通过及判断依据**：**通过**（脚本退出码 `0`，`[PASS] S3_a_crash_before_yes`）。
- **若有偏差，排查过程和复跑结果**：无偏差，一次通过。

---

### 场景 4：协调者在发出最终决定前故障（决定未落盘前崩溃 + 2PC 阻塞复现）

#### 运行前的设计
- **本场景要验证的机制**：2PC 在“协调者收到全员 `YES`、但全局决定尚未落盘前崩溃”时的**固有阻塞现象**与**协调者重启后的保守恢复（`ABORT`）**。
- **初始数据、配置和请求输入**：独立临时配置 `runs/m4-verify/s4_c_crash_before_decision/cluster.json`；初始余额 `alice = 1000`、`bob = 500`；请求 `request_id = m4-s4-c-crash-before-decision`、`from = alice`、`to = bob`、`amount = 200`。
- **触发操作**：启动集群时给 `coordinator` 启用 `--test-failpoint c_after_all_yes_before_decision`，通过 `minitxn.cli transfer` 提交转账触发协调者硬退出。
- **故障节点和精确时机（无故障则填无）**：`coordinator`，精确时机为**已持久化收到双侧 `YES` 投票之后、全局决定（`decision`）落盘之前**（`c_after_all_yes_before_decision`，此时全局决定**尚未落盘**）。
- **如何确认实际触发到了预定位置**：
  1. `minitxn.cli transfer` 返回非零且 stderr 含 `UNAVAILABLE`；
  2. `coordinator` 以退出码 `86` 退出，`coordinator.log` 含 `TEST_CRASH`（`c_after_all_yes_before_decision`）及对应 `tx_id`；
  3. 检查 `coordinator.db`：`transactions` 中该 `tx_id` 的 `decision IS NULL` 且 `completed == 0`，`events` 严格为 `[("PREPARING",""), ("VOTE_YES","participant-a"), ("VOTE_YES","participant-b")]`（尚无任何 `DECIDED_*` 事件）。
- **故障观察与重启步骤（如适用）**：
  1. **故障期间阻塞观察**：在协调者保持离线时，重启 `participant-a` 促使其恢复线程主动周期调用 `GetDecision(tx_id)`，等待 `participant-a.db` 写入 `("BLOCKED", "UNAVAILABLE")` 事件；随后继续观察 `0.5s`，通过 RPC 确认 A 和 B 均保持 `LOCAL_PREPARED`、`reserved_by == tx_id`、余额仍为 `(1000, 500)`，证明参与者没有因超时自行中止；
  2. **协调者重启与结束等待**：不带故障点重启 `coordinator`（获得新 PID），轮询 `minitxn.cli txn` 直至 `completed == true`，确认协调者按保守恢复策略先落盘 `DECIDED_ABORT` 并通知双侧结束阻塞。
- **我的预期结果及推导理由**：
  - 协调者离线期间，A/B 仅凭本地 `PREPARED` 无法区分协调者是否已落盘 `COMMIT`，因此必须保持预留并记录 `BLOCKED(UNAVAILABLE)`；
  - 协调者重启后发现 `decision IS NULL`，按保守策略先落盘 `DECIDED_ABORT` 并下发 `Abort`，双侧释放预留转为 `ABORTED` 并回 `ACK`，A 的事件日志完整呈现 `PREPARED -> BLOCKED(UNAVAILABLE) -> ABORTED`（清晰记录为何阻塞及何时结束等待），最终余额 `(1000, 500)`。
- **我要验证的一致性不变量**：
  1. 故障期间：双侧保持 `LOCAL_PREPARED`、预留持续锁定、无单边提交或单边超时中止；
  2. 恢复终态：`Coordinator.GetTxn` 为 `DECISION_ABORT` 且 `completed = true`，双侧 `LOCAL_ABORTED` 且 `applied = false`；
  3. 余额保持 `alice == 1000, bob == 500`（总和 `1500`），两侧 `applied_transactions` 为 `0`、`reservations` 为 `0`。

#### 我写的验证脚本
- **脚本路径及运行命令**：`scripts/verify_m4_scenarios.py`，运行命令：`.venv/bin/python scripts/verify_m4_scenarios.py`
- **复用的项目工具**：`minitxn.server`（含 `--test-failpoint c_after_all_yes_before_decision`）、`minitxn.cli`、`minitxn.storage.connection`、`ParticipantStub.GetTxnState` / `GetAccount`。
- **我自行编写的检查逻辑位置及其作用**：
  - `verify_s4_coordinator_crash_before_decision()`：先验证协调者崩溃在 `decision IS NULL` 的精确边界；再在协调者离线期间重启 A、等待 `("BLOCKED", "UNAVAILABLE")` 落盘并保持观察窗口断言双侧仍为 `LOCAL_PREPARED` 与预留锁定；最后重启协调者并调用 `assert_terminal_invariants()` 校验保守 `ABORT` 收敛与 `PREPARED -> BLOCKED -> ABORTED` 完整事件链。

#### 实际运行与验收
- **运行环境及 Git 提交**：WSL2 Ubuntu 24.04、Python 3.12.3（`.venv`）、Git 提交 `4b8b3a8`。
- **本次 request_id / tx_id**：`m4-s4-c-crash-before-decision` / `edd1aa4d843b407da179e3f6f3356f5d`（初始 PID：`coordinator=65698`, `participant-a=65720`, `participant-b=65742`；故障期间 A 重启 PID：`65785`；恢复时协调者重启 PID：`65807`）。
- **原始日志、终端输出或截图的位置**：
  - 节点原始日志：`runs/m4-verify/s4_c_crash_before_decision/logs/{coordinator,participant-a,participant-b}.log`
  - 结构化汇总证据：`runs/m4-verify/summary.json`（`scenario == "S4"`）
- **关键观测值及对应证据**：
  - 崩溃诊断：`{"event": "TEST_CRASH", "node_id": "coordinator", "point": "c_after_all_yes_before_decision", "tx_id": "edd1aa4d843b407da179e3f6f3356f5d"}`（退出码 `86`）
  - 崩溃瞬间协调者表：`decision = null, completed = 0`，`coord_events_while_crashed = [("PREPARING",""), ("VOTE_YES","participant-a"), ("VOTE_YES","participant-b")]`
  - 阻塞期间观测：`a_events_while_blocked = [("PREPARED","alice"), ("BLOCKED","UNAVAILABLE")]`，A/B 均保持 `LOCAL_PREPARED`、`reserved_by = edd1aa4d843b407da179e3f6f3356f5d`、余额 `(1000, 500)`（持续观察 `0.5s` 未自行中止）
  - 重启收敛后观测：`coord_events` 追加 `("DECIDED_ABORT","coordinator restarted before recording a decision"), ("ACK","participant-a"), ("ACK","participant-b"), ("DONE","")`；`a_events = [("PREPARED","alice"), ("BLOCKED","UNAVAILABLE"), ("ABORTED","")]`；`b_events = [("PREPARED","bob"), ("ABORTED","")]`；`decision = DECISION_ABORT, completed = true`，`balances = {"alice": 1000, "bob": 500}`，`reservations = 0`，`applied = false`。
- **预期与实际的逐项对照**：未落盘决定前崩溃边界、阻塞期间双侧持续持有预留并记录 `BLOCKED(UNAVAILABLE)`、以及协调者重启后落盘 `DECIDED_ABORT` 结束等待，全部与运行前预期逐项吻合。
- **是否通过及判断依据**：**通过**（脚本退出码 `0`，`[PASS] S4_c_crash_before_decision`）。
- **若有偏差，排查过程和复跑结果**：无偏差，一次通过。
---

## M5 加分项独立验证（T10 / T11 / T12）

> 对应作业第九题 **加分项 7**（协调者在发送 `Commit`/`Abort` 过程中故障的细分场景：T10、T11）与 **加分项 6**（比较 2PC 与本地多次写操作在故障情况下的差异：T12）。
> 验证脚本：`scripts/verify_m5_scenarios.py`；运行命令：`.venv/bin/python scripts/verify_m5_scenarios.py`；证据归档：`runs/m5-verify/summary.json` 及各场景独立 `logs/`、`data/`。

### 终端一键运行实测输出
```text
$ .venv/bin/python scripts/verify_m5_scenarios.py
[PASS] T10_commit_midway | request_id=m5-t10-commit-midway | tx_id=f6c4e134a534419e8c626da79ad35240 | mid={'alice': 800, 'bob': 500} -> final={'alice': 800, 'bob': 700} | completed=True
[PASS] T11_abort_midway  | request_id=m5-t11-abort-midway | tx_id=8d8703a610d449ba9318f939082e8333 | mid_B=LOCAL_PREPARED -> final={'alice': 1000, 'bob': 500} | completed=True
[PASS] T12_compare       | local_after={'alice': 800, 'bob': 500} (sum=1300) vs 2pc_mid={'alice': 800, 'bob': 500} -> 2pc_after={'alice': 800, 'bob': 700} (sum=1500)

All 3 M5 scenarios (T10-T12) passed. Detailed evidence saved to: /home/yuanyuzheng/projects/MiniTxn/runs/m5-verify/summary.json
```

---

### T10：协调者发送 `Commit` 途中崩溃（加分项 7）

#### 运行前的设计
- **触发条件与崩溃时序**：初始余额 `(1000, 500)`、转账 `200`（`request_id = m5-t10-commit-midway`）；给 `coordinator` 启用 `--test-failpoint c_after_first_commit_ack`，使协调者在持久化 `DECIDED_COMMIT` 并收到落盘 `participant-a` 的 `ACK` 之后、向 `participant-b` 发送 `Commit` 之前以退出码 `86` 硬退出。
- **预期检查三要素**：
  1. **崩溃前落盘内容**：`coordinator.db` 中 `decision = COMMIT, completed = 0`，`acknowledgements` 仅含 `participant-a`，`events` 停在 `[PREPARING, VOTE_YES(A), VOTE_YES(B), DECIDED_COMMIT, ACK(A)]`。
  2. **停机窗口两侧状态**：A 已原子提交（`LOCAL_COMMITTED`、`alice = 800`、`reserved_by = ""`、`applied = true`）；B 仍处于 `LOCAL_PREPARED`（`bob = 500`、`reserved_by = tx_id`、`applied = false`）；此时局部可见余额短暂为 `(800, 500)`，但全局事务 `completed = 0`（尚未完成）。
  3. **重启后仅向 B 补发**：在重启协调者前先**主动停止 `participant-a`**，验证协调者在 A 离线时依然直接复用 A 已落盘的 `ACK`、只向 B 补发 `Commit` 并推进至 `completed = true`（协调者 `events` 中无针对 A 的 `ACK_PENDING`）；再拉起 A 核验全量终态不变量（`decision = COMMIT, completed = true`，双侧 `LOCAL_COMMITTED`，余额 `(800, 700)`，应用计数均为 `1`，预留均为 `0`）。

#### 实际运行与验收
- **运行环境与基准提交**：WSL2 Ubuntu 24.04、Python 3.12.3，基于 `60ed48c` + M5 工作区改动。
- **本次 `request_id` / `tx_id`**：`m5-t10-commit-midway` / `f6c4e134a534419e8c626da79ad35240`（初始 PID：`C=74294, A=74334, B=74356`；恢复 PID：`C=74399, A=74441`）。
- **关键观测证据**（详见 `runs/m5-verify/summary.json` 中 `scenario == "T10"` 及 `runs/m5-verify/t10_commit_midway/logs/`）：
  - 崩溃诊断：`TEST_CRASH` at `c_after_first_commit_ack`（退出码 `86`）。
  - 崩溃前落盘：`coord_row_mid = {decision: "COMMIT", completed: 0}`，`acks_mid = {"participant-a": "COMMIT"}`，`coord_events_mid = [PREPARING, VOTE_YES(A), VOTE_YES(B), DECIDED_COMMIT, ACK(A)]`。
  - 停机窗口：`mid_states = {A: LOCAL_COMMITTED / reserved_by="", B: LOCAL_PREPARED / reserved_by=tx_id}`，`mid_balances = {alice: 800, bob: 500}`。
  - 恢复结果：A 离线期间协调者仅向 B 发送 `Commit` 并收到 `ACK(B)` 后落盘 `DONE`（无任何 `ACK_PENDING` 记录给 A）；重启 A 后三节点核验：`decision = DECISION_COMMIT, completed = true`，`balances = {alice: 800, bob: 700}`，两侧 `applied = 1`、`reservations = 0`，`a_events = b_events = [PREPARED, COMMITTED]`。
- **结论**：**通过**，预期与实测逐项完全一致。

---

### T11：协调者发送 `Abort` 途中崩溃（加分项 7，发 `Abort` 前双侧均处于 `PREPARED`）

#### 运行前的设计
- **触发条件与两步崩溃时序**：初始余额 `(1000, 500)`、转账 `200`（`request_id = m5-t11-abort-midway`）。为保证发出 `Abort` 前**双侧都真实处于 `PREPARED` 并持有预留**，采用两步串联：
  1. 先给 `coordinator` 启用 `c_after_all_yes_before_decision`，触发双方均 `PREPARED` 且持有预留后协调者于落盘决定前退出；
  2. 再给 `coordinator` 启用 `c_after_first_abort_ack` 重启（恢复路径在 `READY` 前即执行保守 `ABORT` 并落盘 `DECIDED_ABORT`、收到并落盘 A 的 `ACK` 后、通知 B 前以退出码 `86` 硬退出）。
- **预期检查三要素**：
  1. **崩溃前落盘内容**：`coordinator.db` 中 `decision = ABORT, completed = 0`，`acknowledgements` 仅含 `participant-a`，`events` 为 `[PREPARING, VOTE_YES(A), VOTE_YES(B), DECIDED_ABORT, ACK(A)]`。
  2. **停机窗口两侧状态**：A 已释放预留转为 `LOCAL_ABORTED`（`alice = 1000, reserved_by = ""`）；**B 仍保持 `LOCAL_PREPARED`（`bob = 500, reserved_by = tx_id`）**，证明 B 的预留确实跨过崩溃保留下来。
  3. **重启后仅向 B 补发**：停止 `participant-a` 后再次无故障重启 `coordinator`，确认协调者复用 A 的 `ACK`、只向 B 补发 `Abort` 并落盘 `DONE`；再拉起 A 核验终态不变量（`decision = ABORT, completed = true`，双侧 `LOCAL_ABORTED`，余额 `(1000, 500)`，应用计数均为 `0`，预留均为 `0`）。

#### 实际运行与验收
- **本次 `request_id` / `tx_id`**：`m5-t11-abort-midway` / `8d8703a610d449ba9318f939082e8333`（初始 PID：`C=74526, A=74548, B=74570`；二步恢复崩溃 `C=74612`；最终恢复 `C=74640, A=74682`）。
- **关键观测证据**（详见 `runs/m5-verify/summary.json` 中 `scenario == "T11"` 及 `runs/m5-verify/t11_abort_midway/logs/`）：
  - 两次崩溃诊断：`crash1 = c_after_all_yes_before_decision`、`crash2 = c_after_first_abort_ack`（均为同一 `tx_id`，退出码均 `86`）。
  - 第二次崩溃前落盘：`coord_row_mid = {decision: "ABORT", completed: 0}`，`acks_mid = {"participant-a": "ABORT"}`。
  - 停机窗口：`mid_states = {A: LOCAL_ABORTED / balance=1000 / reserved_by="", B: LOCAL_PREPARED / balance=500 / reserved_by=tx_id}`（B 预留跨崩溃完整保留）。
  - 恢复结果：A 离线期间协调者仅向 B 补发 `Abort` 并完成 `DONE`（无针对 A 的 `ACK_PENDING`）；最终 `decision = DECISION_ABORT, completed = true`，`balances = {alice: 1000, bob: 500}`，两侧 `applied = 0`、`reservations = 0`，`a_events = b_events = [PREPARED, ABORTED]`。
- **结论**：**通过**，预期与实测逐项完全一致。

---

### T12：对照 2PC 与两次独立本地写入在故障下的差异（加分项 6）

#### 运行前的设计
- **可比对照条件**：
  - 初始余额均为 `alice = 1000, bob = 500`（总额 `1500`），转账金额均为 `200`，使用完全隔离的数据目录（`runs/m5-verify/t12_local_writes` vs `runs/m5-verify/t12_2pc`）。
  - **可比崩溃边界**：均在“第一侧（Alice 扣款 `-200`）已持久化提交、第二侧（Bob 入账 `+200`）尚未提交”的瞬间以退出码 `86` 硬退出（对照组使用 `scripts/m5_local_writes_demo.py --crash-after-debit`；2PC 组复用 `c_after_first_commit_ack`）。

#### 两组实测数据对比

| 阶段 / 指标 | 对照组：两次独立本地写入（无 2PC） | 实验组：MiniTxn 2PC（`tx_id = a21c0b1f5692401cb98565d13a856bcb`） |
| :--- | :--- | :--- |
| **初始余额** | `(1000, 500)`，总和 `1500` | `(1000, 500)`，总和 `1500` |
| **崩溃点与退出码** | `after_debit_commit_before_credit`（退出码 `86`） | `c_after_first_commit_ack`（退出码 `86`） |
| **故障窗口内可见余额** | `(800, 500)`，总和 `1300` | `(800, 500)`，总和 `1300`（**但 `completed = false`**） |
| **重启 / 恢复后读数** | **`(800, 500)`，总和 `1300`（重启后仍残留 200 的余额缺口，对照程序没有自动补偿机制）** | **`(800, 700)`，总和 `1500`（`completed = true`，完全收敛）** |
| **原子性结论** | **破坏原子性**（重启后仍残留部分更新） | **满足原子性**（依据持久 `COMMIT` 决定自动补齐第二侧） |

#### 为什么两组在中间窗口都可能读到 `(800, 500)`，最终结果却不同？
1. **为何中间窗口都能看到 `(800, 500)`**：2PC 保证的是**全局决定一致与最终收敛的原子性**，并不保证两个物理节点在同一纳秒同时落盘。当协调者先通知 A 提交并收到 `ACK` 后崩溃时，A 已提交为 `800`，B 仍处于 `PREPARED` 为 `500`，直接读各节点本地诊断余额确实会短暂看到 `(800, 500)`。
2. **为何最终结果截然不同**：
   - **两次独立本地写入**缺少跨节点的协议协调者、预提交状态和持久化全局决定：第一笔扣款一提交就成了既定事实，进程崩溃后没有任何持久记录表明“还有一笔关联的 Bob `+200` 未执行”，重启后仍停留在 `(800, 500)`，残留 200 单位的余额缺口，且对照程序没有自动补偿或恢复机制；
   - **MiniTxn 2PC**在崩溃前已经把 `decision = COMMIT, completed = 0` 和 `ACK(A)` 持久化在 `coordinator.db`，同时 B 仍持有该 `tx_id` 的 `PREPARED` 与预留（对外不会把事务报为已完成）。协调者重启后依据持久化决策日志继续向未确认的 B 投递 `Commit`，必然将系统收敛到 `(800, 700)`、总和 `1500`。