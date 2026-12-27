# MiniTxn — 简化分布式事务系统（2PC）

2026 年秋《分布式系统》课程设计题目（九）实现。本项目构建了一个基于两阶段提交协议（Two-Phase Commit, 2PC）的多进程分布式事务系统，支持跨节点账户转账的原子提交、预写日志持久化、故障崩溃与重启恢复、客户端安全重试幂等、2PC 固有阻塞复现，以及加分项 7（发送 Commit/Abort 途中崩溃）与加分项 6（2PC 与两次独立本地写入对照实验）。

## 目录结构

```text
MiniTxn/
├── README.md                 # 环境、启动、端口与一键测试说明
├── pyproject.toml            # Python 包与 pytest 配置
├── requirements.txt          # 固定版本依赖清单
├── config/
│   └── cluster.json          # 节点拓扑、端口与初始账户配置
├── proto/
│   └── txn.proto             # gRPC 服务与消息契约定义
├── src/minitxn/
│   ├── coordinator.py        # 协调者状态机、持久化决策、恢复扫描与定向重发
│   ├── participant.py        # 参与者状态机、资源预留、本地原子提交/回滚与阻塞恢复
│   ├── storage.py            # 节点独立 SQLite（WAL + FULL）建表与显式写事务封装
│   ├── server.py             # 单节点独立 gRPC 服务进程入口
│   ├── cluster.py            # 多进程集群前台启动管理器
│   ├── cli.py                # 命令行 gRPC 客户端
│   ├── fault_injection.py    # 测试专用硬退出（os._exit）与暂停点开关
│   └── generated/            # 由 proto/txn.proto 生成的 gRPC/Protobuf 模块
├── tests/
│   ├── unit/                 # 本地存储与重启不覆写单元测试
│   └── integration/          # 真实三进程 2PC 正常、拒绝、崩溃、阻塞、幂等与准入测试
├── scripts/
│   ├── gen_proto.sh          # 重新生成 Protobuf / gRPC 代码
│   ├── start_cluster.sh      # 一键启动三节点集群
│   ├── run_tests.sh          # 一键运行全部 20 项 pytest 回归测试
│   ├── verify_m4_scenarios.py # 四个必做基础场景独立验证脚本
│   ├── verify_m5_scenarios.py # 加分项 7（T10/T11）与加分项 6（T12）独立验证脚本
│   └── m5_local_writes_demo.py # 加分项 6 两次独立本地写入对照程序
└── docs/
    ├── protocol.md           # 协议状态机与持久化契约
    ├── test_matrix.md        # 测试场景矩阵与断言说明
    ├── evidence/             # 归档的原始测试汇总与关键日志摘录
    └── report/               # 实验报告源码及原生态终端截图
```

## 进程角色与端口分配

系统默认在单机回环地址启动 3 个独立操作系统进程，各节点维护独立的 SQLite 数据库（启用 `journal_mode=WAL` 与 `synchronous=FULL`），节点间及客户端全部通过 gRPC 通信：

| 进程节点 | 角色 | 默认监听地址 | 独立数据库文件 | 初始账户与余额 |
| :--- | :--- | :---: | :--- | :--- |
| `coordinator` | 事务协调者 | `127.0.0.1:50051` | `coordinator.db` | 无 |
| `participant-a` | 资源参与者 A | `127.0.0.1:50052` | `participant-a.db` | `alice = 1000` |
| `participant-b` | 资源参与者 B | `127.0.0.1:50053` | `participant-b.db` | `bob = 500` |

## 环境依赖与安装

- **运行环境**：Linux / WSL2（Ubuntu 24.04）、Python 3.12+，无需公网或 GPU。
- **核心依赖**：`grpcio==1.76.0`、`grpcio-tools==1.76.0`、`protobuf==6.33.6`、`pytest==8.4.2`。

在 `MiniTxn/` 项目根目录下执行：

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install -e . --no-build-isolation
bash scripts/gen_proto.sh
```

## 一键启动与基本操作演示

**1. 终端一：一键启动三节点集群**

```bash
source .venv/bin/activate
bash scripts/start_cluster.sh --data-dir runs/demo
```

等待终端输出三个节点的 `READY` JSON 日志（分别对应三个独立进程 PID）。

**2. 终端二：执行健康检查、账户查询、转账与安全重试**

```bash
source .venv/bin/activate

# 查看三节点健康状态与独立 PID
python -m minitxn.cli health

# 查询初始余额（alice=1000, bob=500）
python -m minitxn.cli account --id alice
python -m minitxn.cli account --id bob

# 发起跨节点转账（alice -> bob 转账 200）
python -m minitxn.cli transfer --request-id demo-001 --from alice --to bob --amount 200

# 查询全局事务终态与更新后余额（alice=800, bob=700）
python -m minitxn.cli txn --request-id demo-001
python -m minitxn.cli account --id alice
python -m minitxn.cli account --id bob

# 复用同一 request-id 与相同内容安全重试（返回原事务，不重复扣款）
python -m minitxn.cli transfer --request-id demo-001 --from alice --to bob --amount 200
```

**3. 验证重启持久化**

在终端一按 `Ctrl+C` 停止集群，随后使用同一个 `--data-dir runs/demo` 重新启动集群；在终端二再次执行 `health`、`txn --request-id demo-001` 与 `account` 查询，可观察到三个进程获得新 PID，且历史事务终态与账户余额 `(800, 700)` 完整保留。

如需单独启动某一节点进程，可执行：

```bash
python -m minitxn.server --node participant-a --data-dir runs/demo
```

## 一键自动化测试与故障注入验收

所有自动化测试均自动分配独立空闲端口与独立数据目录，不依赖前台演示集群。激活虚拟环境后在项目根目录执行：

```bash
# 1. 运行全部 20 项单元与集成回归测试（覆盖基础设施、正常提交/拒绝、T03–T09 崩溃恢复、阻塞、幂等与单活跃事务准入）
bash scripts/run_tests.sh -v

# 2. 运行四个必做基础场景独立验证（正常提交、业务拒绝、参与者准备后崩溃、协调者决定前崩溃与 2PC 阻塞）
python scripts/verify_m4_scenarios.py

# 3. 运行加分项独立验证（T10/T11 发送 Commit/Abort 途中崩溃、T12 2PC 与两次独立本地写入故障对照）
python scripts/verify_m5_scenarios.py
```

**预期验收结果**：
- `scripts/run_tests.sh -v`：**`20 passed`**；
- `scripts/verify_m4_scenarios.py`：**4 项全部 `[PASS]`**（本次运行日志输出至 `runs/m4-verify/`）；
- `scripts/verify_m5_scenarios.py`：**3 项全部 `[PASS]`**（本次运行日志输出至 `runs/m5-verify/`）。

## 文档与归档证据索引

- 协议状态机与持久化约束：[docs/protocol.md](docs/protocol.md)
- 测试矩阵与场景定义：[docs/test_matrix.md](docs/test_matrix.md)
- 封存的原始实验汇总与日志摘录：[docs/evidence/m4/](docs/evidence/m4/)、[docs/evidence/m5/](docs/evidence/m5/)
