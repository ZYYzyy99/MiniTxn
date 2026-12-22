# 简化分布式事务系统（2PC）项目推进方案

- 课程：2026 年秋《分布式系统》课程设计，第九题（高难度）
- 项目代号：MiniTxn（暂定）
- 开发模式：个人独立开发 + Codex 协作
- 计划日期：2026-12-22 至 2027-01-10
- 建议内部完成日期：2027-01-07，预留 3 天提交缓冲
- 建议环境：WSL2 Ubuntu 24.04、Python 3.12、gRPC、SQLite、pytest、Git
- 预计投入：约 70–80 小时（含理解、设计、开发、测试、报告；非完成时间保证）

> 本文是实施与验收计划，不是已完成的实现或实验报告。依据教师《2026年秋〈分布式系统〉课程设计作业描述》总体要求、提交与评分标准、附录第（九）题编制。技术选型、内部截止日期、测试建议和可选扩展均为项目建议，最终由开发者确认。尤其是测试用例、故障点、预期结果及一致性不变量，必须由学生自己推导、确认并记录，不可直接把本计划或 AI 生成的测试当成自己的实验结果。

## 1. 项目目标与交付范围

### 1.1 项目目标

构建一个本机多进程分布式事务系统，模拟跨两个独立资源节点的账户转账。使用两阶段提交协议（Two-Phase Commit, 2PC）协调多个参与者，使一次事务只能形成一个全局最终决定：全部提交或全部中止。在进程崩溃、RPC 超时、消息重复及重启恢复的情况下保持该性质；允许协调者不可用时出现 2PC 固有阻塞。

例如，A 节点账户 alice 有 1000 单位，B 节点账户 bob 有 500 单位，转账 200 单位：

- 正常提交：alice = 800，bob = 700。
- 正常中止：alice = 1000，bob = 500。
- 故障期间：事务可以尚未结束；重启并恢复通信后，必须收敛到上述两种合法结果之一。
- 重复提交同一事务：只能产生一次业务效果。

所有金额使用整数最小货币单位，不使用浮点数。本项目仅是模拟，不连接真实支付服务。

### 1.2 作业要求追踪表

| 编号 | 教师要求（第九题） | 计划交付/验证 |
|---|---|---|
| R01 | 语言不限，推荐 Python 或 Java | Python 3.12 |
| R02 | 至少 1 协调者、2 参与者独立进程 | coordinator、participant-a、participant-b；另有 CLI 客户端 |
| R03 | RPC 通信 | localhost gRPC；各节点不得直接读写其他节点的数据文件 |
| R04 | 完整 Prepare、Yes/No、Commit/Abort | 两类状态机及 RPC 流程 |
| R05 | 协调者和参与者持久化事务日志 | 独立 SQLite 数据库，事务状态、投票、事件日志 |
| R06 | 全部 Yes、至少一个 No、参与者 Prepare 后故障、协调者最终决定前故障 | 必做集成测试 T01–T06 |
| R07 | 节点重启恢复 | 启动恢复、决定查询、重试投递 |
| R08 | 客户端安全重试 | 稳定请求 ID、请求内容校验、持久化幂等 |
| R09 | 自动化验证原子性 | 终态检查、余额检查、单事务应用次数检查 |
| R10 | 事务执行过程与故障点行为日志 | JSONL 运行日志 + DB 内持久化事件 |
| R11 | 关键实验结果截图 | 从真实终端演示、测试结果与日志中截取 |
| R12 | 复现并解释 2PC 阻塞 | 专用 T04 实验、PREPARED 状态证据、恢复前后对照 |

### 1.3 范围分层

**P0：必做（先全部完成）**

- 命令行转账、状态查询、节点独立启动与重启。
- 正常提交/中止、日志持久化、故障注入、恢复与客户端幂等。
- 单笔活跃事务的串行执行；参与者保留资源锁定/预留能力。
- 自动化测试、日志证据、截图、README、实验报告。

**P1：建议加分项（核心正确后再做）**

1. 细分协调者在发送 Commit/Abort 过程中的故障（教师加分项 7）。
2. 比较 2PC 与无协议的两个本地写操作在故障下的差异（加分项 6）。对照实现仅在独立实验数据库运行。
3. 有余力时支持多个不同账户的并发事务（加分项 5）；先明确隔离性与冲突策略，再决定是否实现。

**P2：本期不默认实现**

3PC、Raft/Paxos 复制协调者、完整分布式两阶段锁、分布式死锁检测、GUI、跨机器部署。它们属于可选扩展，不应挤占核心功能与报告时间。

## 2. 基础概念与系统边界

- **事务原子性（Atomicity）**：一组业务修改在逻辑上形成不可分割的最终结果，要么全提交，要么全中止。2PC 解决分布式原子提交问题，不自动保证完整 ACID 或任意跨节点读取的隔离性。
- **协调者（Coordinator）**：负责登记事务、收集投票、形成唯一全局决定，并向参与者可靠地传递决定。
- **参与者（Participant）**：独立管理本地数据和事务状态，检查并锁定所需资源，投票后根据协调者决定执行本地提交或回滚。
- **Prepared**：参与者已持久保存足以提交的预留信息，并承诺能够按最终决定完成操作。它不等于已经扣款。
- **WAL（Write-Ahead Logging）**：先持久保存足以恢复的日志，再让相关状态变化对外生效。项目使用 SQLite 的本地事务保证业务数据和协议状态原子更新；另行实现应用层 2PC 日志/状态机，不能用 SQLite 代替分布式协议。
- **幂等性（Idempotency）**：同一逻辑请求重复执行时，其业务效果和执行一次相同。网络可能丢失响应，因此重试必须依赖持久化的事务/请求标识。
- **阻塞（Blocking）**：Prepared 参与者在无法获知决定时必须继续等待并保留预留资源，不能因超时自行 Abort。

故障模型：非拜占庭进程崩溃与重启（crash-recovery）、RPC 延迟/超时/重复/不可达；假设各节点的本地持久化存储未损坏，最终能重启且网络恢复。固定成员与端口、协调者唯一实例。永久丢盘、恶意节点、无限网络分区不属于保证范围。

**重要边界：** 2PC 的决定一致，不意味着两个节点同一纳秒更新余额。协调者可能先通知 A 再通知 B，短时间内观察到物理执行进度不同。系统不能把中间状态报告为全局成功；业务终态查询以协调者完成状态为准，诊断接口明确注明可能是局部状态。基础版不承诺全局快照读、线性一致读或完整分布式隔离性。

## 3. 技术架构

### 3.1 进程关系

```mermaid
flowchart TD
    CLI[CLI Client] -->|SubmitTransfer / GetTxn| C[Coordinator :50051]
    C -->|Prepare / Commit / Abort| A[Participant A :50052]
    C -->|Prepare / Commit / Abort| B[Participant B :50053]
    A -->|GetDecision| C
    B -->|GetDecision| C
    C --- CD[(coordinator.db)]
    A --- AD[(participant_a.db)]
    B --- BD[(participant_b.db)]
```

各服务用真实独立 OS 进程启动，拥有独立 PID、端口、数据库及日志目录。CLI 和测试程序使用 RPC 发起操作，不共享 Python 对象模拟节点。参与者只能访问自己的 SQLite 数据库。

| 组件 | 职责 | 建议端口 |
|---|---|---|
| Coordinator | 请求登记、投票、决定、重发、查询 | 50051 |
| Participant A | 管理 alice 等 A 分片账户 | 50052 |
| Participant B | 管理 bob 等 B 分片账户 | 50053 |
| Client CLI | 转账、查询、使用原 request_id 重试 | 无固定监听端口 |
| Test harness | 启停进程、设置故障点、收集日志、断言 | 无固定监听端口 |

### 3.2 技术选型

| 层 | 选择 | 理由 |
|---|---|---|
| RPC | grpcio + protobuf | 消息契约清楚；支持 deadline |
| 本地存储 | Python sqlite3 | 每个节点的状态、事件和余额可在同一事务中原子持久化 |
| SQLite 配置 | journal_mode=WAL；synchronous=FULL；busy_timeout | 提供本地持久事务与崩溃恢复；不声称可应对磁盘永久损坏 |
| 日志 | DB 内 durable events + Python logging JSONL | 前者为恢复依据，后者便于演示；JSONL 不作为唯一真相源 |
| 并发 | gRPC 线程池；节点内写操作加锁或使用正确的 SQLite 事务 | 防止重复 RPC 竞争导致二次应用 |
| 测试 | pytest + subprocess + RPC | 单元测试和真实多进程故障测试分离 |
| 开发 | Git、venv、requirements.txt | 固定经过实际验证的依赖版本 |

建议以 WSL2 Linux 环境开发，这与现有开发环境一致；无需 GPU、Docker 或额外服务器。不要直接调用 Seata 或其他完整 2PC 框架。RPC 和本地数据库作为基础设施允许使用，但 2PC 状态转移、重试与恢复必须自行实现。

## 4. 2PC 协议详细设计

### 4.1 正常提交时序

```mermaid
sequenceDiagram
    participant U as Client
    participant C as Coordinator
    participant A as Participant A
    participant B as Participant B
    U->>C: SubmitTransfer(req1, alice, bob, 200)
    Note over C: durable PREPARING + transaction payload
    C->>A: Prepare(tx1, alice, -200)
    Note over A: reserve + durable PREPARED
    A-->>C: YES
    C->>B: Prepare(tx1, bob, +200)
    Note over B: reserve + durable PREPARED
    B-->>C: YES
    Note over C: durable COMMIT decision
    C->>A: Commit(tx1)
    Note over A: balance update + COMMITTED atomically
    A-->>C: ACK
    C->>B: Commit(tx1)
    Note over B: balance update + COMMITTED atomically
    B-->>C: ACK
    Note over C: durable all-ACK / DONE
    C-->>U: COMMITTED
```

可先串行发送 Prepare 和最终决定，便于单步观察和精确注入故障；并行 RPC 不是基础要求。

### 4.2 协调者状态机

| 当前状态 | 触发事件 | 持久化新状态与动作 |
|---|---|---|
| 不存在 | 合法新请求且系统空闲 | 登记 request_id、tx_id、完整操作及参与者列表；PREPARING |
| PREPARING | 收到两个 YES | 持久化 DECIDED_COMMIT 后才允许发送 Commit |
| PREPARING | 任一 NO 或 Prepare 超时 | 持久化 DECIDED_ABORT 后才允许发送 Abort |
| PREPARING | 协调者重启，未发现持久最终决定 | 在恢复阶段持久化 DECIDED_ABORT，通知全部参与者 |
| DECIDED_COMMIT | 任一 ACK 丢失/参与者不可用 | 保留 COMMIT；持续重试，不得反转为 ABORT |
| DECIDED_ABORT | 任一 ACK 丢失/参与者不可用 | 保留 ABORT；持续重试，不得反转为 COMMIT |
| 已决定 | 所有参与者持久状态已确认 | 持久化 DONE，保存原全局决定和全部 ACK |
| 任意已登记状态 | 相同 request_id、相同内容重试 | 返回已有事务进度，不创建新事务 |
| 任意已登记状态 | 相同 request_id、不同内容 | 拒绝 ID 冲突 |

终态决定字段与完成字段分离：decision = COMMIT/ABORT；completed = true/false。DONE 不能覆盖或清空原决定。恢复时必须先完成决策日志扫描，再允许新请求进入；重发任务可以后台运行。

### 4.3 参与者状态机

| 当前状态 | RPC / 事件 | 行为 |
|---|---|---|
| 不存在 | Prepare，资源合法且未预留 | 持久保存操作与资源预留，状态 PREPARED，返回 YES |
| 不存在 | Prepare，余额不足或资源非法 | 持久记录 ABORTED/NO，返回 NO |
| 不存在 | Abort | 记录 ABORTED 墓碑（防迟到 Prepare），返回 ACK |
| 不存在 | Commit | 拒绝协议异常，不直接修改余额 |
| PREPARED | 相同 Prepare | 返回已有 YES，不重复预留 |
| PREPARED | Commit | 在一个本地 SQLite 事务中更新余额、标记 COMMITTED、释放预留、记录事件 |
| PREPARED | Abort | 在一个本地 SQLite 事务中清理预留、标记 ABORTED、记录事件 |
| PREPARED | 超时/重启 | 保持预留，向协调者查询决定，未知则继续等待 |
| COMMITTED | 重复 Commit | ACK，不再次扣款/入账 |
| ABORTED | 重复 Abort / 迟到 Prepare | ACK / NO 或已中止状态，不重新预留 |
| 任一最终状态 | 矛盾最终决定 | 拒绝、记录协议错误，不反转终态 |

迟到或重复的 Prepare 在 COMMITTED 状态只返回最终状态（原投票可另存）；不得开启新操作。协调者将最终 ACK 的合法性与其已持久决定进行匹配。

### 4.4 账户预留与并发策略

基础版使用**全局单活跃事务准入**：协调者只允许一个尚未 DONE 的事务进行，其他新请求返回 BUSY；同 request_id 重试始终可查询。这样简化多事务冲突和死锁，同时依然是真实跨节点事务。

参与者在 Prepare 阶段检查账户存在、方向和余额，持久化账户预留与操作增量，但暂不修改已提交余额。预留、状态和投票事件同一个本地事务提交。Commit 阶段无需重新进行可能导致拒绝的业务校验；正常情况下，Prepare 时已获得足够资源保证完成。Abort 仅释放预留，不反向修改已提交余额。

注意：
- 禁止在 RPC 等待期间一直持有 SQLite 数据库事务；应用层持久预留用于跨 RPC 阶段保护资源。
- 禁止外部直接修改账户文件，禁止在未完成事务期间 reset 数据库。
- 参与者 RPC 线程与恢复线程对同一 tx_id 的更新必须序列化/用数据库事务保护。
- P1 并发若实现，应明确资源级锁、冲突处理、等待与死锁策略；未实现前不宣传支持并发事务隔离。

## 5. 持久化与数据模型

### 5.1 建议数据表（设计草案）

协调者数据库：

| 表 | 关键字段 |
|---|---|
| transactions | tx_id PK, request_id UNIQUE, payload_hash, payload_json, decision, completed, created_at |
| votes | tx_id, participant_id, vote；联合主键 |
| acknowledgements | tx_id, participant_id, decision；联合主键 |
| events | seq PK, tx_id, event_type, detail, timestamp |

参与者数据库（每节点独立）：

| 表 | 关键字段 |
|---|---|
| accounts | account_id PK, balance INTEGER CHECK(balance >= 0) |
| local_transactions | tx_id PK, payload_hash, account_id, delta, state, vote |
| reservations | account_id PK, tx_id, delta |
| applied_transactions | tx_id PK, delta（审计/幂等双重检查） |
| events | seq PK, tx_id, event_type, detail, timestamp |

所有关键日志与相应状态更新放在同一个 SQLite 事务内；协调者投票或 ACK 的更新不得覆盖已经记录的不可变决定。Commit 本地余额更新、应用记录、终态和预留释放必须同一事务提交。不要将 JSONL 追加与余额 SQL 更新分成仅靠顺序约束的两套不可原子提交的存储。

### 5.2 持久化顺序（硬约束）

1. Coordinator 持久保存事务与参与者列表 → 发送 Prepare。
2. Participant 持久 PREPARED + 预留 → 返回 YES。
3. Coordinator 确认全部 YES 后持久 COMMIT，或持久 ABORT → 发送最终决定。
4. Participant 原子地持久本地终态与业务修改/释放预留 → 回 ACK。
5. Coordinator 持久所有正确 ACK 与完成标记 → 对客户端返回最终完成。

安全重试要求 request_id 在首次提交前已生成，由客户端重试时复用；不同内容不能复用同一 ID。建议使用 UUID，并对规范化后的请求内容计算摘要。因响应超时而生成新 ID 是一个新事务，不能自动视为重试。

### 5.3 恢复算法

**协调者启动：**
- PREPARING 且无持久决定：持久 ABORT（即使日志已含全部 YES，也可采用此保守策略；尚未发出持久 COMMIT）。
- 已有 COMMIT/ABORT：沿原决定向未确认参与者重发，禁止重新表决。
- 已 DONE：直接提供已保存结果。
- 在恢复事务仍未完成时，不接受新事务；相同请求的查询/重试不受限。

**参与者启动：**
- PREPARED：保留持久预留，周期调用 GetDecision(tx_id)；收到已持久决定后按原流程处理。
- COMMITTED/ABORTED：无需重做已生效的修改，重复消息按幂等逻辑返回。
- 协调者不可达、返回 PENDING 或 UNKNOWN 时：不得将其解释为 ABORT，保持 PREPARED 并记录 BLOCKED。

重试设置有限 RPC deadline 和适当退避（如 0.5s 后开始、上限 3s，实测调整）。超时只表示通信结果未知，不代表对方没有执行。测试要使用轮询条件与总超时，不能只靠固定 sleep 假定状态已经发生。

## 6. RPC 与命令行契约

### 6.1 RPC 草案（实现前先冻结）

| 服务 / 方法 | 输入要点 | 输出要点 |
|---|---|---|
| Coordinator.SubmitTransfer | request_id, from_account, to_account, amount | tx_id, decision, completed, status, reason |
| Coordinator.GetTxn | tx_id 或 request_id | 全局状态、投票、ACK 进度 |
| Coordinator.GetDecision | tx_id | COMMIT / ABORT / PENDING / UNKNOWN |
| Participant.Prepare | tx_id, account_id, delta, payload_hash | YES / NO / 已终态 / ERROR |
| Participant.Commit | tx_id | ACK + COMMITTED 或协议错误 |
| Participant.Abort | tx_id | ACK + ABORTED 或协议错误 |
| Participant.GetAccount | account_id | 本地诊断余额、预留标记 |
| Participant.GetTxnState | tx_id | 本地状态、应用记录 |
| 各节点.Health | 无 | 节点 ID、是否就绪 |

故障注入控制只允许本地测试环境启用，不作为业务 API。输入校验：正整数金额、不同源/目标账户、合法账户映射与请求 ID；越界拒绝。明确区分业务 NO、RPC 失败和协议错误；协调者不因 RPC 错误宣称全局最终成功。

### 6.2 CLI 示例（拟定命令，尚未实现）

```bash
# 创建并激活环境
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
bash scripts/gen_proto.sh
bash scripts/start_cluster.sh

# 创建本地测试账户（只能在空集群初始化/经确认后重置）
python -m minitxn.cli transfer --request-id demo-001 --from alice --to bob --amount 200
python -m minitxn.cli txn --request-id demo-001
python -m minitxn.cli account --id alice
python -m minitxn.cli account --id bob

bash scripts/run_tests.sh
bash scripts/stop_cluster.sh
```

客户端打印 COMMIT_DECIDED_PENDING_ACK / ABORT_DECIDED_PENDING_ACK 或 IN_PROGRESS 等中间状态，而不是把未完成事务报成最终成功。若已持久 COMMIT 但暂缺 ACK，可告知“已决定提交，正在完成”，用户可以用原 ID 查询。

## 7. 仓库结构

```text
minitxn/
├── AGENTS.md                   # Codex 工作规范
├── README.md                   # 可复现启动、端口、测试、演示、限制
├── pyproject.toml
├── requirements.txt
├── .gitignore
├── proto/txn.proto
├── config/cluster.json
├── src/minitxn/
│   ├── __init__.py
│   ├── coordinator.py          # 协调者状态机及 RPC
│   ├── participant.py          # 参与者状态机及 RPC
│   ├── storage.py              # 独立数据库和原子更新
│   ├── recovery.py             # 决定查询/重发
│   ├── cli.py
│   ├── fault_injection.py
│   ├── logging_utils.py
│   └── generated/              # protobuf 生成模块
├── tests/
│   ├── unit/
│   ├── integration/
│   └── conftest.py             # 进程生命周期管理
├── scripts/
│   ├── gen_proto.sh
│   ├── start_cluster.sh
│   ├── stop_cluster.sh
│   ├── run_tests.sh
│   └── demo_blocking.sh
├── docs/
│   ├── PROJECT_PLAN.md
│   ├── protocol.md
│   ├── test_matrix.md
│   ├── experiment_log.md
│   ├── ai_usage.md
│   └── report/
└── runs/                       # 临时独立数据目录，不提交数据库/WAL
```

代码放在 Git 仓库，实际实验日志和截图保留精选版本用于提交。测试每次建立独立临时目录和隔离端口，不能污染演示集群的数据库。

## 8. 开发路线图与工期

从 12 月 22 日到 1 月 10 日（含首尾）共 20 个日历日。老师给出的高难度 AI 辅助估算约 70–80 小时；以下计划共 74 小时，内部完成前平均约 4.4 小时/天。结合期末复习，应把精力优先投入核心功能与必做测试，不等待最后几天整理证据。

| 阶段 | 日期 | 工时 | 核心产出 | 进入下一阶段的门槛 |
|---|---|---:|---|---|
| M0 需求与协议设计 | 12/22–12/23 | 6h | 状态图、RPC 草案、不变量、测试草案 | 自己讲清阻塞及持久化时序，确认测试预期 |
| M1 骨架与本地事务 | 12/24 | 7h | 独立进程、proto、数据库、CLI、启动脚本 | RPC 健康检查、账户初始化、重启数据保留 |
| M2 正常 2PC | 12/25–12/26 | 10h | Prepare、Yes/No、Commit/Abort、余额验证 | T01/T02，正常提交中止通过 |
| M3 持久化/恢复/幂等 | 12/27–12/30 | 15h | durable decision、恢复扫描、ACK 重发、幂等请求 | T03–T07，恢复与安全重试通过 |
| M4 故障注入与系统测试 | 12/31–1/2 | 16h | 阻塞证据、精细故障场景、全套自动化测试 | P0 测试全通过，人工核对日志 |
| M5 可选加分和完善 | 1/3–1/4 | 6h | 决定发送途中故障、2PC 对照实验 | 必做始终稳定；可选有真实证据 |
| M6 报告与封版 | 1/5–1/7 | 14h | 报告、README、截图、干净环境复跑、ZIP | 提交检查清单全部通过 |
| 缓冲 | 1/8–1/10 | 机动 | 修复/提交 | 1/10 截止前成功上传 |
| **合计** | | **74h** | | |

每一阶段提交独立 Git commit，必要时打 tag，例如 m2-basic-2pc，便于回滚及核对 AI 改动。

### M0–M1：先设计，再写骨架

- [ ] 创建 Git 仓库、设置虚拟环境、固定依赖。
- [ ] 通读第九题及总体要求；手推正常提交、NO 中止、协调者崩溃三个序列。
- [ ] 自行确认本计划中的不变量、RPC 接口和测试预期；记录修改理由。
- [ ] 创建各节点独立 DB schema、初始化账户、健康检查与启动脚本。
- [ ] 通过不同 PID 和端口证明多进程 RPC 实际发生。

### M2：只跑通正常的协议，但从第一版就保持正确写盘顺序

- [ ] 协调者登记请求和参与者，完成两阶段状态转换。
- [ ] 参与者 Prepare 只预留，Commit 才修改余额，Abort 清除预留。
- [ ] 正常路径写入持久日志并测试重复 Commit/Abort。
- [ ] 输出一次正常转账和余额不足回滚的完整时序日志。

### M3：实现恢复与幂等

- [ ] 协调者重启恢复未决定事务与已决定事务。
- [ ] Prepared 节点恢复预留和查询决定。
- [ ] 处理 ACK 丢失、客户端重试、同 ID 不同内容、迟到 Prepare。
- [ ] 所有最终状态不可反转；决定写入与新请求准入受并发保护。

### M4：故障注入

- [ ] 实现指定代码位置触发崩溃的 failpoint。
- [ ] 测试工具以 subprocess 管理独立进程，观察故障点日志后自动重启。
- [ ] 必做测试逐个独立运行，再一键运行。
- [ ] 保存真实原始日志，在报告中挑选能体现机制的片段。

### M5–M6：实验与提交

- [ ] 对照实验优先于复杂扩展；关键 P0 未通过则取消 P1。
- [ ] 撰写报告，逐段解释实际代码行和测试证据。
- [ ] 完成 AI 使用披露与反思，记录真实的 AI 错误或验证过程。
- [ ] 用干净目录从 ZIP 解包，重新安装、启动、测试；确认无绝对路径依赖。
- [ ] 提前提交，保留成功提交凭证。

## 9. 验证计划：原子性不变量和故障注入

此处是供学生复核与重新设计的测试草案。报告中的正式用例、故障位置、预期和不变量需在编写测试前由学生亲自确认，并说明推导理由。

### 9.1 候选不变量

- I1 决定唯一且不可变：同一事务不会有两个冲突的全局最终决定；只有全部参与者投 YES 才可持久 COMMIT。
- I2 终态一致：不存在一个参与者 COMMITTED、另一个 ABORTED 的同一事务；恢复收敛后，两者拥有一致的最终状态。
- I3 金额正确：对于初始 (1000,500)、金额 200 的单笔事务，全部 DONE 后余额只可能为 (800,700) 或 (1000,500)，总和仍为 1500；恢复中间态不能用这一瞬时总和断言替代终态检查。
- I4 至多一次业务应用：每个参与者对同 tx_id 的 applied_transactions 计数至多 1，重复请求不改变结果。
- I5 恢复可继续：在存储完好且进程及 RPC 最终恢复的前提下，未完事务可收敛；Prepared 且决定未知时必须保持等待和预留。
- I6 持久化在先：没有 durable decision 就不能发送最终决定；没有 durable PREPARED 就不能返回 YES；没有本地持久终态就不能 ACK。

### 9.2 测试矩阵（待学生审核）

每个测试用干净数据 (1000,500)，除特别说明外转账 200。

| ID | 优先级 | 触发场景 / 操作 | 预期与断言 |
|---|---|---|---|
| T01 | P0 | 双方 YES，正常转账 | COMMIT + 双方 COMMITTED + DONE；(800,700)，每节点应用一次 |
| T02 | P0 | 转账 1200，A 余额不足；或让已 Prepare 的 A 之后 B 投 NO | ABORT + 双方 ABORTED；(1000,500)，无应用、无预留 |
| T03 | P0 | A 在持久 PREPARED 后、最终决定前崩溃；建议分别测 YES 未发出 / 已收到 YES | 未收到 YES 可决定 ABORT，已收 YES 且全 Yes 可决定 COMMIT；恢复后按实际已持久决定收敛 |
| T04 | P0 | 全部 YES 后、全局决定写入前让 Coordinator 崩溃 | 两参与者 PREPARED，查询不可达、保留预留、余额不变；观察阻塞；C 重启后按保守恢复策略 ABORT |
| T05 | P0 | Coordinator 持久 COMMIT 后、发送前崩溃 | 参与者保持 Prepared；恢复后只能 COMMIT，最终 (800,700) |
| T06 | P0 | A 本地 Commit 后、返回 ACK 前崩溃 | 重启重发 Commit 幂等，最终 (800,700)，A 应用次数 1 |
| T07 | P0 | Client 响应丢失；使用同 request_id 和内容再次提交 | 返回原 tx_id；不重复扣款；同 ID 不同内容拒绝 |
| T08 | P0 | 已 ABORT 后发送迟到 Prepare；重复 Abort/Commit | 墓碑有效，不重新预留；重复合法决定幂等；冲突决定拒绝 |
| T09 | P0 | 一个事务未 DONE 时提交另一新 ID | 返回 BUSY 或明确拒绝；原事务可查询和恢复 |
| T10 | P1 | C 已通知 A Commit 并收到 ACK、还未通知 B 时崩溃 | A 已提交、B Prepared；恢复后只能推进 B 提交；最终一致 |
| T11 | P1 | C 正在向部分参与者发送 Abort 时崩溃 | 重启后继续 Abort；不能转为 Commit；预留最终清理 |
| T12 | P1 | 独立对照程序先扣 A 再给 B 入账，中间崩溃 | 对照产生部分更新；同类 2PC 故障在恢复后收敛 |
| T13 | P1 | 已完成后重启所有节点 | 原事务查询仍成功，账户与应用计数不变 |
| T14 | P1 | 并发提交同一个 request_id | 只有一个 tx_id、每节点只应用一次 |

T02 第二种场景可使用 B 不存在的账户或测试专用拒绝点，使 A 确实处于 PREPARED 后再验证中止释放预留。T03 应明确选择并记录崩溃在 YES 响应前还是后，不应根据偶然结果修改期待。T10 的短暂物理执行差异应如实显示，不将其伪装为全部完成。

### 9.3 确定性故障点

| Failpoint | 位置 |
|---|---|
| p_after_prepared_before_vote | 参与者持久 PREPARED 后、返回 YES 前 |
| c_after_all_yes_before_decision | 协调者收到并记录全部 YES 后、持久决定前 |
| c_after_commit_decision_before_send | COMMIT 已持久后、发出第一条 Commit 前 |
| c_after_first_commit_ack | 第一个 Commit ACK 已记录，第二个 Commit 未发送 |
| c_after_first_abort_ack | 第一个 Abort ACK 已记录，第二个 Abort 未发送 |
| p_after_commit_before_ack | 本地业务与 COMMITTED 已原子提交、ACK 前 |
| c_after_done_before_client_reply | 全部 ACK 与 DONE 已持久、客户端响应前 |

使用单次故障触发，先写明确的诊断事件，再用真实进程退出或测试 harness 发信号终止；重启时关闭该次注入，防止无限崩溃。不能通过捕获异常继续执行来冒充宕机。测试环境与业务目录分离。

### 9.4 最重要的演示：2PC 为什么阻塞？

1. 初始化 A=1000、B=500。
2. 启动三个服务进程；启用 c_after_all_yes_before_decision。
3. 发送转账 200 的请求。协调者收到全部 YES 后，在持久化决定前真实退出。
4. 等待测试程序观察到退出与两个 Prepared 状态。
5. 查询参与者本地状态：余额仍是 1000 和 500；预留仍在；决定查询失败/阻塞日志持续出现。不要让参与者等几秒就自行回滚。
6. 在故障观察时间内验证无终态反转，日志体现为何不能自主决定。
7. 关闭注入并重启协调者。恢复策略检测到未记录决定，先持久 ABORT，再通知双方。
8. 查询两个节点已 ABORTED、预留为空、余额不变、协调者 DONE。
9. 将这项实验与 T05（已持久 COMMIT 再崩溃）对照：参与者单凭自身 Prepared 无法区分这两种世界，这正是阻塞的原因。

### 9.5 证据采集形式

每条运行日志建议包含 run_id、node_id、pid、tx_id、event、state_from、state_to、decision、timestamp、details。DB 内 events 采用节点内单调 seq；多个进程时间戳只辅助观察，不把不同节点的墙钟当作严格因果时钟。

保留正常提交、正常中止、阻塞、重启恢复、重复请求及发送决定中崩溃的日志。每个实验写清：

- 运行命令、版本/commit、初始数据、故障点、预期结果。
- 真实实际结果、状态转换、最终余额、断言输出、耗时（可选）。
- 是否通过与失败原因；不伪造测试结果、截图或性能值。

## 10. Codex 协作与操作规范

### 10.1 分工原则

| 你负责 | Codex 协助 |
|---|---|
| 选择题目、协议推导、定义状态和不变量 | 审查边界、提出反例、整理文档 |
| 确认故障点、预期和可接受的恢复行为 | 生成脚本框架和断言实现 |
| 判断协议语义是否正确、审查源码 | 实现 RPC、数据层和状态机的指定任务 |
| 实际运行和分析实验、解释核心代码 | 定位 bug、整理真实日志、辅助润色 |
| 确认报告真实、记录自己修改内容 | 提供结构、检查报告与代码一致性 |

### 10.2 可直接放置在项目根目录的 AGENTS.md 草案

将下列规则经你确认后写入 AGENTS.md：

```markdown
# MiniTxn 开发规范

- 项目为分布式系统课程设计第九题，学生独立设计，Codex 仅辅助。
- 优先实现 docs/PROJECT_PLAN.md 的 P0；不擅自加入 3PC、Raft、GUI。
- 一个协调者和至少两个参与者必须是真实独立进程，使用 gRPC。
- 每个节点有自己的 SQLite DB；禁止通过共享 DB 代替 RPC。
- 核心 2PC、日志状态机、恢复及重试不能调用现成完整协议库。
- 不得在 PREPARED 持久化前返回 YES，不得在全局决定持久化前发送决定。
- PREPARED 参与者在决定未知时不得超时自主 Abort；任何终态不可反转。
- COMMIT 的余额更新、应用记录、状态变化和预留释放须单个本地事务原子提交。
- 客户端请求使用稳定 request_id，重复内容返回原事务，不同内容拒绝。
- 先阅读设计，再修改代码；发现设计冲突应提出并说明，不能默默更改协议。
- 每次任务只处理明确阶段，列出修改文件、测试命令、实际结果和剩余风险。
- 未经学生确认不得修改测试的预期行为或降低断言强度来使测试通过。
- 测试必须使用真实独立进程与隔离数据目录；不得伪造日志、截图、通过状态。
- 将实际 AI 生成、人工修改、错误修正及验证记录到 docs/ai_usage.md。
```

### 10.3 推荐交互节奏

1. 你提交一个范围明确的任务（如实现 Participant Prepare/Abort）。
2. Codex 先给出计划与受影响文件，不盲目大规模重构。
3. 确认后让 Codex 修改代码，并执行已有测试。
4. 你阅读核心 diff、解释协议状态，并根据确认的预期核对日志。
5. 修复后提交 Git commit，更新进度和 AI 使用记录。

### 10.4 启动项目用的第一条 Codex 指令

```text
阅读 AGENTS.md 与 docs/PROJECT_PLAN.md，现阶段只执行 M0 和 M1。
先提出项目骨架、RPC 契约、各节点独立 SQLite schema、持久化顺序及测试框架。
先不要实现完整事务协议或任何加分项。列出拟创建文件和你发现的协议设计疑问，
等我确认后实现 M1。M1 验收仅包括独立进程、gRPC 连通、账户初始化、重启持久化、
README 启动命令、基础自动化测试。最后报告真实测试结果和未完成项目。
```

### 10.5 每日推进记录模板

```markdown
## YYYY-MM-DD
- 当前阶段 / 实际投入：
- 今天的目标：
- 自己确认的协议约束 / 预期：
- Codex 完成及修改的文件：
- 人工审查及修改：
- 实际测试命令与结果：
- 发现的错误 / 风险：
- 下一步：
```

## 11. 报告设计与评分策略

老师建议高难度项目报告正文 16–20 页且不超过 20 页。建议正文约 18 页（具体排版时调整）；以下页数为预算，不是强制目录。

| 章节 | 建议页数 | 关键内容 |
|---|---:|---|
| 问题分析与系统设计 | 3 | 目标、架构、故障模型、RPC、范围边界 |
| 实现细节 | 4 | 双状态机、DB schema、日志顺序、恢复、幂等 |
| 关键代码解释 | 3 | 持久 PREPARED、决定落盘、原子本地 Commit、恢复与去重 |
| 自动化测试和结果 | 4 | 测试矩阵、故障注入点、日志截图、实际断言 |
| AI 使用说明和反思 | 2 | 工具、模块、生成修改情况、真实问题与验证 |
| 结果分析与心得 | 2 | 阻塞理论、限制、扩展、对分布式事务的理解 |
| 合计 | 18 | |

评分：基础功能 35%，自动化测试及故障注入 20%，关键代码解释与机制正确性 20%，AI 使用说明与反思 10%，报告分析与结论 15%；加分项最多 20 分，高难度难度分 20 分，总分封顶 100。不能将难度分视为实验质量的替代品或满分保证。

报告需如实说明未实现内容、故障模型和短暂局部可见性。参考资料优先使用老师所列的原子提交教材/综述、两阶段提交优化材料以及 Spanner 论文中 2PC 相关部分；Seata 仅看设计。阅读后再核实正式参考文献与引用，不把未读资料声称为已经核对。

## 12. 提交验收清单（Definition of Done）

- [ ] 真实三个服务进程 + CLI，可按 README 一键启动；端口配置明确。
- [ ] 正常提交、至少一个 NO、参与者故障、协调者故障全部可复现。
- [ ] 两类节点各自持久化协议日志，每个关键写入/消息顺序正确。
- [ ] 重启恢复与重复请求不会导致重复扣款/入账。
- [ ] 协调者崩溃导致的 Prepared 阻塞可观察并解释。
- [ ] 基础用例真实通过，并能用脚本验证不变量。
- [ ] 可选加分项单独注明，具备真实实验依据。
- [ ] README 和脚本在干净环境可复现。
- [ ] 报告 16–20 页正文内，含关键代码解释、真实截图、测试证据、AI 说明和反思。
- [ ] 源代码、配置、测试、报告打包为 学号_姓名.zip；不包含虚拟环境、缓存及无关大文件。
- [ ] 解包复验；2027-01-10 前提交至超算习堂并确认成功。

## 13. 风险管理与缩减策略

| 风险 | 预警信号 | 处理措施 |
|---|---|---|
| Codex 状态机设计错误 | 能运行但重启后改变决定 | 回到状态表与不变量，添加回归测试 |
| SQLite 双写不一致 | 余额已变、状态未更新或反之 | 统一事务边界；验证崩溃前后 |
| 测试不稳定 | 固定 sleep 偶发失败 | 确定性 failpoint、状态轮询、隔离端口与目录 |
| 协议范围膨胀 | 提前加入 Raft/3PC/GUI | 冻结 P0；只在核心通过后考虑 P1 |
| 期末复习冲突 | 到 12/30 尚未通过核心恢复 | 删除所有可选扩展，集中恢复与幂等 |
| 报告时间不足 | 1/4 仍未成体系收集证据 | 立即冻结功能，以现有真实结果撰写报告 |

**最小成功标准：** 不是代码规模最大，而是每个基本要求都有实现、可重复运行的测试、清楚的协议解释和真实日志证据。

## 14. 今天就开始：首个 2 小时行动

- 0–30 min：核对第九题原文，确认技术栈与不做的内容。
- 30–70 min：自行手画两张状态机，推演协调者决定前、决定后崩溃有什么差别。
- 70–100 min：建立项目 Git 仓库，将本文置于 docs/PROJECT_PLAN.md，整理 AGENTS.md。
- 100–120 min：用第 10.4 节提示启动 Codex 的 M0/M1 设计审查，明确下一次验收任务。

本计划的核心路线：**协议设计 → 多进程 RPC → 正常两阶段提交 → 持久化与恢复 → 故障验证 → 报告及交付。**
