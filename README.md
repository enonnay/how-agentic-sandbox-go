# how-agentic-sandbox-go

[![CI](https://github.com/enonnay/how-agentic-sandbox-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/enonnay/how-agentic-sandbox-go/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

一个基于 Go + Docker 的 Agent 执行沙盒。用同一套 SQLite 迁移任务复现 How-Agentic 第 10 章的四个实验：工作空间隔离、中断恢复、并发调度和预算停止。

项目把执行面拆成常驻的 Go 服务 `sandboxd`。给同一个迁移任务注入两种中断，就能看到 Agent 和执行服务各自重启时的行为。

- **Agent 退出、`sandboxd` 仍在运行**：命令继续在容器内完成，Agent 重启后按原 `Idempotency-Key` 取回退出码与输出，不重复派发，直接进入验收。
- **`sandboxd` 在落盘终态前崩溃**：重启后把未闭合的 `dispatching` 记录标为 `interrupted_unknown`，冻结该工作区并拒绝继续派发，Agent 自动生成 `handoff.json` 暂停等待人工核对。

```text
+-----------------------+       HTTP (127.0.0.1)       +------------------------+
|     migrate-agent     |  POST /executions (Key=id)   |        sandboxd        |
|                       | ---------------------------> |                        |
|  - 本地 agent.db 账本 |  GET  /executions/{id}       |  - 本地 sandbox.db     |
|  - 工具循环 & 恢复    | <--------------------------- |  - 队列 / 幂等 / 锁    |
|  - 独立 SQLite 验收   |  GET  /attempts/{id}/backup  |  - 可配置执行槽位     |
+-----------------------+                              +-----------+------------+
                                                                   | Docker Engine API
                                                                   v
                                                       +------------------------+
                                                       |  Alpine + SQLite 容器  |
                                                       |  --network none / RO   |
                                                       |  /source (ro)          |
                                                       |  /workspace (rw)       |
                                                       +------------------------+
```

### 与 How-Agentic 第 10 章实验的对照

| 实验 | Go 版观察点 | 复现入口 |
| --- | --- | --- |
| [10-1 工作空间隔离](https://github.com/datawhalechina/how-agentic/tree/main/code/chapter10/10-1_execution_environment) | 两份同名数据库各自交付，交叉核对标记、只读来源和网络边界 | `TestDockerIsolationAndBackup` |
| [10-2 中断恢复](https://github.com/datawhalechina/how-agentic/tree/main/code/chapter10/10-2_durable_execution) | Agent 退出后接回原结果。执行服务在结果落盘前退出时生成交接记录 | `TestFaultWindows` |
| [10-3 任务调度](https://github.com/datawhalechina/how-agentic/tree/main/code/chapter10/10-3_task_scheduling) | 同一批三项任务对比 1、2 个执行槽位，并验证满队列背压 | `TestSchedulingComparison` |
| [10-4 运行预算](https://github.com/datawhalechina/how-agentic/tree/main/code/chapter10/10-4_runtime_budget) | 两次模型请求后停止，保存已产生的草稿。重启后核对预算和截止时间 | `TestBudgetHandoff` |

---

## 快速开始

### 1. 零 Docker、零 API Key 快速验证（推荐先跑）

只需 **Go 1.26+** 和 `PATH` 中可用的 `sqlite3` CLI（Windows / Linux / WSL 均可）：

```sh
# 单元测试 + 竞态检测（Linux / WSL 建议加 -race）
go test ./... -count=1
go test -race ./... -count=1

# 复现故障恢复、调度和预算，产物输出到 demo-output/component
go test ./integration -run '^(TestFaultWindows|TestSchedulingComparison|TestBudgetHandoff)$' -count=1 -v \
  -args -evidence-dir "$PWD/demo-output/component"
```

Windows PowerShell 下将路径参数替换为：

```powershell
go test ./integration -run '^(TestFaultWindows|TestSchedulingComparison|TestBudgetHandoff)$' -count=1 -v `
  -args -evidence-dir (Join-Path $PWD 'demo-output/component')
```

### 2. 使用本地 Linux Docker Engine 完整运行

真实容器模式需要 Linux 或 WSL 中可连接的 Docker Engine。`Dockerfile` 基于 Alpine 3.23.3，构建阶段会按官方校验和拉取并编译 SQLite 3.55.0 CLI。

```sh
# 构建沙盒镜像和两个二进制
docker build -t go-agent-sandbox:0.1 .
go build -o bin/sandboxd ./cmd/sandboxd
go build -o bin/migrate-agent ./cmd/migrate-agent

# 终端 1：启动沙盒服务（仅监听回环地址）
./bin/sandboxd -data run/sandbox -listen 127.0.0.1:8090 -image go-agent-sandbox:0.1
```

也可以用 `go install` 安装两个命令。运行 `sandboxd` 时仍需构建上面的沙盒镜像。

```sh
go install github.com/enonnay/how-agentic-sandbox-go/cmd/sandboxd@latest
go install github.com/enonnay/how-agentic-sandbox-go/cmd/migrate-agent@latest
```

另开一个终端，跑一次固定 SQL 迁移、接续并独立验收：

```sh
# 终端 2：运行、接续与离线复验
./bin/migrate-agent run -data run/agent -task fixed-01 -mode fixed
./bin/migrate-agent resume -data run/agent -task fixed-01
./bin/migrate-agent verify -task-dir run/agent/fixed-01
```

成功后可在 `run/agent/fixed-01/delivery/` 下看到三个交付物：
- `migrated.db`：经 SQLite 在线备份合并 WAL 后的单文件数据库快照
- `migrate.sql`：本次执行实际被服务端冻结并接受的 SQL
- `report.json`：包含执行时间戳、退出码、独立验收结果和源库/目标库/SQL 的 SHA-256 摘要

验收通过后，可按 `report.json` 中的 `execution.workspace_id` 手动清理容器与卷：

```sh
curl -X DELETE http://127.0.0.1:8090/v1/workspaces/<workspace-id>
```

---

## 故障复验场景

集成测试由父进程拉起独立的 `sandboxd` 和 `migrate-agent` 子进程，通过显式屏障卡在目标故障点再杀进程（不依赖 `sleep` 猜时机）：

| 场景 | 注入点与验证方式 | 关键产物 / 样例 |
| --- | --- | --- |
| `agent_exit` | 确认 `sandboxd` 已保存终态、Agent 账本仍处于未决状态后终止 Agent；重启后按原 ID 查回退出码并完成验收 | [report.json](docs/samples/agent-recovery-report.json) · [evidence.json](docs/samples/agent-recovery-evidence.json) |
| `scripted_agent_exit` | 通过本地 OpenAI 兼容假模型复验完整多轮对话与断线接续 | `demo-output/.../scripted-agent-exit/` |
| `service_exit` | 命令处于 `dispatching` 且候选库已确认提交至版本 2 时终止 `sandboxd`；重启后返回 `interrupted_unknown`，同键沿用未知态，新键返回 `409` | [handoff.json](docs/samples/sandbox-restart-handoff.json) · [evidence.json](docs/samples/sandbox-restart-evidence.json) |
| `TestDockerIsolationAndBackup` | 双工作区处理同名源库与同请求 ID，在真实容器内反向验证非 root、`/source` 只读卷与独立工作卷，再导出备份并验收 | `demo-output/docker/docker-isolation/` |

每个退出场景都会输出 `evidence.json`：组件模式由父进程直接计数 SQLite CLI 启动次数；Docker 模式通过监听 Engine 的 `exec_start` 事件并比对持久化 `exec_id` 独立核对派发次数。

在具备本地 Linux Docker Engine 的环境可直接运行全套容器集成测试：

```sh
go test ./integration -run '^(TestFixedNormalMigration|TestFaultWindows|TestDockerIsolationAndBackup|TestSchedulingComparison|TestBudgetHandoff)$' -count=1 -v \
  -args -docker -evidence-dir "$PWD/demo-output/docker"
```

仓库的 [CI 工作流](.github/workflows/ci.yml) 也会在 Ubuntu runner 上自动执行 `go vet`、`-race` 测试、镜像构建及上述 Docker 集成用例。环境实测记录见 [VERIFICATION.md](VERIFICATION.md)。

---

## 调度与停止后的文件

启动 `sandboxd` 时可设 `-slots 1` 到 `-slots 16`，默认 4。用 `-max-queued` 限制等待中的请求数，默认 16。队列满时，新请求返回 `429`，原幂等键仍按已有记录处理。Agent 退避后沿用原键。冻结工作区的排队记录可查询，容量计算跳过这些记录。

`TestSchedulingComparison` 生成 `schedule/comparison.json`。从服务受理到认领是 `queue_wait_ms`，从认领到观测到命令启动是 `setup_ms`，从启动到终态落盘是 `exec_to_commit_ms`。缺少边界的耗时为 `null`。报告单列独立验收耗时，整批耗时从第一项提交起算，工作区已提前创建。两组结果用来读时间线。

新任务在创建时写入 `-max-calls`（默认 8）和 `-deadline-seconds`（默认 600）。每次模型请求先持久化预占额度，请求失败也占一次。预算耗尽禁止新模型请求。到达截止后只查询已有待确认执行，查到 `404` 时结束该次恢复。旧模型账本只能从已保存的助手消息回填可证实的调用次数，额外的模型请求需另开新任务。

停止时查看 `handoff.json`。如果执行已知成功，Agent 尝试在 15 秒内为该尝试保存 `draft/<request-id>/migrated.db` 和 `migrate.sql`。通过独立验收才生成 `delivery/`。交接列出实际文件、摘要、检查状态和下一步。归档超时或失败时仍写交接，并保留已准备的 SQL。预算示例生成 `budget/agent/migration/handoff.json`。

## 接入真实模型

`migrate-agent` 支持三种模式：`-mode fixed`（固定 SQL）、`-mode scripted`（内置脚本化工具调用）和 `-mode model`（OpenAI 兼容 Chat Completions 接口）。

使用 `-mode model` 前配置以下环境变量：

- `SANDBOX_MODEL_BASE_URL`：API 基地址（远程需 HTTPS，如 `https://.../v1`；本地兼容服务允许回环 HTTP）
- `SANDBOX_MODEL_NAME`：支持原生 tool calling 的模型 ID
- `SANDBOX_MODEL_API_KEY`：API Key（仅留在控制端进程内存，绝不传入沙盒或写入交付物）

```sh
./bin/migrate-agent run -data run/agent -task model-01 -mode model
./bin/migrate-agent resume -data run/agent -task model-01

# 真实 Docker + 真实模型的 Agent 退出恢复测试
go test ./integration -run '^TestFaultWindows$/^agent_exit$' -count=1 -v \
  -args -docker -live-model -evidence-dir "$PWD/demo-output/live-model"
```

Agent 向模型开放 3 个工具：`probe_source` 聚合查看源库状态，`apply_sql` 在新副本上执行迁移 SQL，`verify_delivery` 导出并独立验收。触发交接时，命令输出 `handoff.json` 的路径并以退出码 `2` 结束。

---

## HTTP API 与运行约束

`sandboxd` 默认仅监听数字回环地址（如 `127.0.0.1:8090`），服务启动时独占数据目录的 `sandboxd.lock`。

| 方法与路由 | 说明 |
| --- | --- |
| `POST /v1/workspaces` | 上传源库 `{"name":"source.db","data":"<base64>","sha256":"<hex>"}`，返回 `201` 和工作区 ID |
| `POST /v1/workspaces/{ws}/executions` | 需带 `Idempotency-Key`。新提交或复用进行中记录返回 `202`，命中终态返回 `200`，同键异参返回 `409` |
| `GET /v1/workspaces/{ws}/executions/{id}` | 按请求 ID 轮询状态与输出；未见记录返回 `404`（客户端重试仍沿用原 ID，由服务端唯一键防重） |
| `GET /v1/workspaces/{ws}/attempts/{id}/backup` | 仅限成功迁移尝试：停止业务容器后通过独立只读辅助容器执行 SQLite 备份并返回单文件 |
| `POST /v1/workspaces/{ws}/stop` | 工作区空闲时停止容器并保留卷 |
| `DELETE /v1/workspaces/{ws}` | 无活跃/排队/未知状态任务时回收该工作区的容器与卷（保留历史命令账本） |

提交执行请求示例（`stdin` 字节会被冻结并计入载荷哈希，避免同 ID 改写 SQL 穿透校验）：

```json
{
  "argv": ["/usr/local/bin/apply-migration", "task-request-id"],
  "workdir": ".",
  "timeout_ms": 30000,
  "stdin": "<base64>"
}
```

**隔离参数与默认上限：**
- **容器隔离**：`--network none`、只读根文件系统、UID/GID `10001`、`CapDrop=ALL`、`no-new-privileges`、1 CPU / 256 MiB 内存 / 64 PIDs；源库通过独立只读命名卷挂载到 `/source`，初始化与导出走独立辅助容器。
- **配额与截断**：`timeout_ms` 范围 `1–120000`（默认 `30000`）；`stdin` 上限 `64 KiB`；保留 `stdout` 前 `16 KiB`、`stderr` 前 `8 KiB` 并附截断与流完整标记；源文件上限 `2 MiB`，备份上限 `32 MiB`。
- **并发度**：单工作区同时最多 1 个活跃作业。服务全局并发与队列上限由 `-slots` 和 `-max-queued` 配置。

---

## 目录结构

```text
.
├── cmd/
│   ├── sandboxd/          # 沙盒守护进程入口
│   └── migrate-agent/     # SQLite 迁移 Agent CLI（run / resume / verify）
├── internal/
│   ├── state/             # SQLite WAL 状态机、文件锁、幂等校验与重启恢复
│   ├── server/            # HTTP 路由、后台 worker 调度与工作区生命周期
│   ├── daemon/            # 服务启停与优雅退出封装
│   ├── dockerexec/        # Docker Engine 适配器、HTTP 101 exec 观察与超时判定
│   ├── migration/         # 合成源库夹具、SQLite 在线备份与独立验收器
│   └── agent/             # Agent Harness、本地事务账本、模型客户端与报告/交接生成
├── docker/                # 容器内辅助脚本（apply-migration / export-backup / run-in-workdir）
├── integration/           # 多进程故障注入、假模型修复与 Docker 隔离集成测试
├── docs/samples/          # 典型恢复报告、交接记录与派发证据样例
├── Dockerfile             # Alpine 3.23.3 + 源码编译 SQLite 3.55.0 轻量镜像
└── VERIFICATION.md        # 本地与 CI 实测版本与验收记录
```

---

## 当前边界

- **仅限单机回环可信调用**：不内置账号鉴权、多租户配额或公网 TLS 接入，不要直接暴露到公网。
- **单实例数据目录**：依赖 `sandboxd.lock` 禁止多实例接管同一目录；同时假设没有外部进程并发篡改本服务创建的同名 Docker 容器或卷。
- **恢复范围**：命令级恢复针对“已被 `sandboxd` 受理”的执行；工作区创建回执丢失发生在执行账本建立之前，需先检查状态目录。
- **关于 `interrupted_unknown`**：该状态下的工作区会被冻结并拒绝 `DELETE` 清理，直到人工核对完证据；已知终态的工作区可正常回收。

---

## 致谢与参考

- 灵感与对照基线：[Datawhale / how-agentic（第 10 章 Agent Infra）](https://github.com/datawhalechina/how-agentic)
- 本地实测明细：[VERIFICATION.md](VERIFICATION.md)
