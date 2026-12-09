# how-agentic-sandbox-go 验收记录

日期为 2026-12-09，使用 Asia/Shanghai。报告和账本中的机器时间使用 UTC。

## v0.2.0

[`v0.2.0`](https://github.com/enonnay/how-agentic-sandbox-go/tree/v0.2.0) 指向 `013fa35`。该提交在 Ubuntu 24.04、Go 1.26.0、Docker Engine 28.0.4 上通过 `go vet`、竞态测试、镜像构建和真实容器集成。容器镜像使用 SQLite CLI 3.55.0。以下数字来自该次 CI。[CI Run](https://github.com/enonnay/how-agentic-sandbox-go/actions/runs/48260595111)

| 实验 | 测试 | 结果 |
| --- | --- | --- |
| 10-1 工作空间隔离 | `TestDockerIsolationAndBackup` | 两个工作区收到同名、内容不同的源库，各自通过 10 行独立验收。双向标记隔离、来源卷只读、非 root 和 loopback 网络断言均通过。 |
| 10-2 中断恢复 | `TestFaultWindows` | Agent 退出后接回原结果并通过验收。执行服务退出后返回 `interrupted_unknown` 并生成交接。两个故障窗口均观测到一次业务容器的 `exec_start`。 |
| 10-3 任务调度 | `TestSchedulingComparison` | 两组均通过 3 项任务验收，观测峰值分别为 1 和 2 个槽位。 |
| 10-4 运行预算 | `TestBudgetHandoff`、`TestFailedModelAttemptConsumesBudget` | 两次模型请求用尽后保留 SQL、草稿库和交接，重启后计数与绝对截止时间一致。HTTP 失败也消耗一次额度，尚无产物时报告 `no_artifact`。 |

固定 SQL 的正常交付另由 `TestFixedNormalMigration` 验证。10-2 的脚本化接续和 10-4 的预算复验使用本地 HTTP 假模型。

### 调度批次

| 指标 | 1 个槽位 | 2 个槽位 |
| --- | ---: | ---: |
| 观测到的峰值 | 1 | 2 |
| 通过独立验收 | 3/3 | 3/3 |
| 第 1、2、3 项排队耗时 | 0 / 27 / 53 ms | 0 / 0 / 28 ms |
| 整批耗时（含验收） | 536 ms | 470 ms |

两组使用相同的输入、提交顺序和验收规则。工作区提前创建，整批从第一项提交起计时。这组数据用于观察本次排队变化，耗时受 runner 当时负载影响。

### 查阅与复验

- CI 页面提供本次运行状态。登录 GitHub 后可下载该页的 `chapter10-reports`，其中有 `schedule/comparison.json`、恢复报告和 `handoff.json`。[CI Run](https://github.com/enonnay/how-agentic-sandbox-go/actions/runs/48260595111)
- 使用 README 的真实 Docker 集成命令可重新生成整套报告。两个命令也已在仓库外通过 `go install ...@v0.2.0` 安装。[复验命令](README.md#故障复验场景)

## v0.1 基线

### 工具与运行环境

| 项目 | 实测版本或可用性 |
| --- | --- |
| Windows Go | Go 1.27.3，windows/amd64。两个入口完成本机构建。 |
| Windows SQLite CLI | MSYS2 SQLite 3.53.4，组件测试以真实子进程执行 SQL。 |
| Linux / WSL | Ubuntu 22.04.5 LTS，WSL 2 内核 6.18.33.2-microsoft-standard-WSL2。两个入口完成 linux/amd64 构建。 |
| WSL 竞态环境 | Go 1.27.3，GCC 11.4.0，SQLite CLI 3.55.0。Go 和 SQLite 放在本次工作目录的临时工具目录。 |
| Go 模块 | `go 1.26.0`，Docker SDK 28.5.2，modernc.org/sqlite 1.39.1，gofrs/flock 0.12.1。 |
| Docker 目标镜像 | `go-agent-sandbox:0.1`，Alpine 3.23.3，SQLite CLI 3.55.0。GitHub Actions 从 SQLite 官方源码归档编译并校验 SHA-256，镜像构建通过。 |
| 本机 Docker Engine | Windows 无 CLI 和默认 `docker_engine` 命名管道，WSL 无可连接的 `/var/run/docker.sock`。 |
| GitHub Actions | `ubuntu-24.04`，Go 1.26.0（linux/amd64），宿主 SQLite CLI 3.45.1，Docker Engine 28.0.4。 |
| 真实模型 | 当前环境缺少 `SANDBOX_MODEL_BASE_URL`、`SANDBOX_MODEL_NAME`、`SANDBOX_MODEL_API_KEY`。入口预检拒绝启动，未出现供应商调用。 |

### 实际运行

| 命令 | 结果 |
| --- | --- |
| `go build -o bin/sandboxd.exe ./cmd/sandboxd` 和 `go build -o bin/migrate-agent.exe ./cmd/migrate-agent` | 通过。使用 `GOOS=linux GOARCH=amd64 CGO_ENABLED=0` 构建两个 Linux 入口也通过。 |
| `go test ./... -count=1`、`go vet ./...` | Windows 通过。覆盖真实 HTTP 路由、响应丢失后原键复用、stdin 冲突、排队恢复、数据目录锁、Engine 协议替身、截止证据判定、WAL 备份与验收反例。 |
| `go test -race ./... -count=1 -v` | WSL 通过，包括两个进程故障窗口和假模型。Windows 原生命令尝试时 GCC 外部链接以状态码 1 结束。 |
| `go test ./integration -run '^(TestFaultWindows\|TestScriptedModelRepair)$' -count=1 -v -args -evidence-dir <项目内绝对路径>` | 三个故障复验子场景和已知失败后新副本修复均通过。样例留在 `demo-output/component/`。 |
| `go test ./integration -run '^TestFixedNormalMigration$' -count=1 -v -args -evidence-dir <项目内绝对路径>` | 无故障固定迁移通过，一次 SQLite CLI 启动，10 行任务通过独立验收。 |
| `migrate-agent verify -task-dir <案例的 agent/migration 目录>` | 对固定接续、假模型接续、假模型修复的交付分别运行，三份均通过，共 10 行任务和 4 种状态。 |
| `docker build -t go-agent-sandbox:0.1 .` | GitHub Actions 通过。Windows 本机缺少 Docker CLI。 |
| `go test ./integration -run '^(TestFixedNormalMigration\|TestFaultWindows\|TestDockerIsolationAndBackup)$' -count=1 -v -args -docker` | GitHub Actions 上三个测试均通过。Windows 与 WSL 的本机尝试均停在连接 Engine 阶段。 |
| `migrate-agent run -data run/preflight -task live-check -mode model` | 真实模型配置预检失败。授权配置就绪后的真实 Docker 和模型接续测试命令见 README。 |

发布前复验增加了隔离夹具的文件头检查和任务目录内的 `migrate-agent verify -task-dir .`。两项回归通过，Windows 和 WSL 全量测试也通过。用官方源码在 WSL 编译 SQLite CLI 3.55.0 后，非 root 用户在只读目录内无法打开缺少 sidecar 的 WAL 库，能够直接读取使用回滚日志的夹具。已核对构建源码摘要、CI 的 YAML 语法和文档中的样例链接。

### GitHub Actions 真容器复验

2026-12-09，`main` 上的提交 `92ac4eb` 在 Run #1 通过 `go vet ./...`、`go test -race ./... -count=1`、沙盒镜像构建及真实 Docker 集成测试。[构建记录](https://github.com/enonnay/how-agentic-sandbox-go/actions/runs/48241944850) · [测试日志](https://github.com/enonnay/how-agentic-sandbox-go/actions/runs/48241944850/job/148090889443)

| 用例 | 实测结果 |
| --- | --- |
| `TestFixedNormalMigration` | 固定 SQL 迁移通过独立验收，共 10 行任务、4 种状态。业务容器记录了 1 次 `exec_start`。 |
| `TestFaultWindows/agent_exit` | Agent 退出后用原请求 ID 取回已提交的结果，交付验收通过。业务容器记录了 1 次 `exec_start`。 |
| `TestFaultWindows/scripted_agent_exit` | 使用本地 HTTP 假模型，在真实 Docker 上复验同一接续路径。业务容器记录了 1 次 `exec_start`。 |
| `TestFaultWindows/service_exit` | 在迁移效果发生后、终态保存前终止服务。重启后得到 `interrupted_unknown`，生成 `handoff.json`。业务容器记录了 1 次 `exec_start`。 |
| `TestDockerIsolationAndBackup` | 两个真实工作区通过来源卷只读、工作卷隔离、同键复用、跨工作区拒绝及备份验收检查。 |

### 样例与证据

以下 JSON 样例来自 Windows 的组件复验，使用宿主 SQLite CLI。完整的数据库、账本和测试报告由复验命令在本地生成。

- **固定 SQL。** 无故障运行完成迁移，正常报告路径为 `demo-output/component/fixed-normal/agent/migration/delivery/report.json`。另一次运行中，Agent 退出前服务已持久化原请求的退出码和输出。恢复后按同一 ID 读取，账本只接续一次。父进程在各案例中观察到一次 SQLite CLI 启动。源库和迁移脚本的摘要与交付匹配。[接续报告](docs/samples/agent-recovery-report.json) · [接续派发证据](docs/samples/agent-recovery-evidence.json)
- **服务退出。** 父进程确认服务记录仍为 `dispatching`，独立读取候选库确认版本 2 和已提交数据，再终止服务。重启后状态为 `interrupted_unknown`，同键沿用原记录，新键提交返回 409，父进程总共观察到一次 SQLite CLI 启动。Agent 保留未决工具调用，退出码和执行时长保持未知，验收未执行。[交接记录](docs/samples/sandbox-restart-handoff.json) · [派发证据](docs/samples/sandbox-restart-evidence.json)
- **脚本化假模型。** 本地 OpenAI 兼容 HTTP 替身分别验证了 Agent 接续，以及 SQL 已提交后报错、用新请求和新候选库修复。两例经模型消息账本、同一执行 HTTP 接口和同一 Go 验收器。本地报告位于 `demo-output/component/scripted-agent-exit/agent/migration/delivery/report.json` 和 `demo-output/component/scripted-repair/agent/migration/delivery/report.json`。
- **真实 Docker。** Run #1 的测试日志记录了镜像构建、隔离断言和业务容器的 Engine 事件计数。[测试日志](https://github.com/enonnay/how-agentic-sandbox-go/actions/runs/48241944850/job/148090889443)
- **真实模型。** 入口及预检已构建。实际供应商调用和真实 Docker 上的模型恢复仍待实测。

### 交付检查表

| 规范项 | 状态 |
| --- | --- |
| 两个 Go 入口、执行存储、Agent 账本、Docker 适配器及独立验收器 | 已实现，Windows 与 Linux 目标构建通过。 |
| 无模型密钥的成功、恢复、服务退出复验，以及项目资源清理说明 | README 已给出命令。组件复验和 GitHub Actions 的真实 Docker 复验均通过。 |
| 可脚本化模型和真实模型共享执行、账本和验收 | 已实现，HTTP 假模型验证通过，真实模型缺少凭据。 |
| 实际测试与集成命令有记录 | 已记录 Windows 普通测试、WSL 竞态测试、GitHub Actions 真实 Docker 集成和模型配置预检。 |
| 成功和未知链路有独立证据并说明验证层级 | 已生成组件测试的成功与交接样例。GitHub Actions 日志提供真实 Docker 的 `exec_start` 计数。实际供应商模型结果待实测。 |

从空目录创建了独立模块。规范未固定派发并行度，本实现采用最多四个工作区并行。备份路由对成功的迁移请求短暂独占工作区，在业务容器停止后由只读挂载的辅助容器生成快照。完成导出后可继续提交新尝试。交付复验使用本地账本中的实际 stdin 摘要，无需运行服务。
