<p align="center">
  <img src="web/public/favicon.svg" width="64" height="64" alt="cordloom logo" />
</p>

<h1 align="center">cordloom</h1>

<p align="center">
  <a href="https://github.com/XTxiaoting14332/cordloom/actions/workflows/ci.yml"><img src="https://github.com/XTxiaoting14332/cordloom/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="https://github.com/XTxiaoting14332/cordloom/releases"><img src="https://img.shields.io/github/v/release/XTxiaoting14332/cordloom?include_prereleases" alt="Release" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-GPL--3.0-blue.svg" alt="License: GPL-3.0" /></a>
  <img src="https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white" alt="Go 1.26+" />
  <img src="https://img.shields.io/badge/WebUI-React-61DAFB?logo=react&logoColor=black" alt="React WebUI" />
</p>

[English README](README.md)

`cordloom` 是一个用于将 Discord 频道与 Thread 接入本地或远程编程 Agent 的 Go 守护进程。单二进制部署，内置 WebUI 与 SQLite 存储，针对 1GB 内存的 Linux 主机进行了内存控制优化。

## 功能概览

- **频道与工作区映射**：在已绑定的 Discord 频道中发送消息后，自动创建 Thread、初始化独立的 git worktree，并调度指定 Agent 执行任务。
- **多 Agent 协作**：支持在同一服务器内配置多个角色（如 Planner、Reviewer、Executor），通过 Webhook 使用独立名称与头像回复，并支持自动同步 Discord `@身份组`。
- **多机 Hub + Worker 架构**：由一台 Hub 节点连接 Discord，其余主机运行 `cordloom worker` 接入，支持按频道绑定到 `local` 或任意远程节点执行。
- **多 Runtime 支持**：支持接入常见编程 CLI（`agy acp`、`codex`、`claude`、`devin`、`opencode`、`kimi acp`、`pi --mode rpc`），以及直连 OpenAI、Anthropic、Gemini API 并挂载 MCP 工具服务（`stdio` 与 Streamable HTTP）。
- **执行进度与审批机制**：在 Discord 中实时展示工具调用记录、耗时及最新输出尾部，工具连续 2 分钟无新输出时自动告警；敏感操作通过 Discord 与 WebUI 审批确认。
- **`plan` 模式强制只读**：在运行时与审批层拦截文件修改及写入类 shell/git 命令，即使开启 `!bypass on` 也不会突破只读限制。

## 多机架构

```text
Discord
   │
   ▼
cordloom (Hub) ── 本机工作区与 CLI ("local")
   │
   ├── ws(s)://.../api/worker/ws ──► cordloom worker (例如 gpu-box)
   └── ws(s)://.../api/worker/ws ──► cordloom worker (例如 mac-mini)
```

每个 Discord 频道绑定一个执行节点（`local` 或指定 Worker ID）。Thread 创建后会固定到该节点，后续的 worktree、git diff、附件传输与会话恢复均在同一主机上完成。

## 编译与测试

环境要求：Go 1.26+、Node.js 20+。

```bash
npm --prefix web ci
make build   # 构建 web/ 至 internal/webui/static，并编译 bin/cordloom
make test    # 执行 typecheck、vitest、go vet 与 go test -race
```

WebUI 静态资源通过 `internal/webui/server.go` 中的 `//go:embed all:static` 嵌入二进制。修改前端代码后，请使用 `make build`（或先执行 `npm --prefix web run build`）再重新编译 Go 程序。

## Discord Bot 配置与关联

### 1. 创建应用并获取 `bot_token`

1. 访问 [Discord Developer Portal](https://discord.com/developers/applications)，点击 **New Application** 创建应用。
2. 进入左侧 **Bot** 页面。
3. 点击 **Reset Token** 获取并复制 Token，填入 `config.toml` 的 `[discord].bot_token`。
4. 关闭 **Public Bot**，避免被其他服务器邀请。
5. 在 **Privileged Gateway Intents** 中启用 **Message Content Intent**（必需项，用于读取消息正文）并保存。

### 2. 将 Bot 邀请至服务器

1. 进入左侧 **OAuth2 -> URL Generator**（URL 生成器）。
2. 在 **Scopes**（范围）中勾选 `bot`。
3. 在下方的 **机器人权限（Bot Permissions）** 中按栏勾选：

   | 所属栏目 | 中文名称 | 英文名称 | 说明 |
   | --- | --- | --- | --- |
   | 通用权限 | `查看频道` | `View Channels` | 必需 |
   | 通用权限 | `管理 Webhook` | `Manage Webhooks` | 必需（用于各 Agent 独立头像与名称发言） |
   | 通用权限 | `管理身份组` | `Manage Roles` | 可选（启用 `@Agent` 身份组自动同步时需要） |
   | 文本权限 | `发送消息` | `Send Messages` | 必需 |
   | 文本权限 | `创建公共子区` | `Create Public Threads` | 必需 |
   | 文本权限 | `在子区内发送消息` | `Send Messages in Threads` | 必需 |
   | 文本权限 | `阅读消息历史记录` | `Read Message History` | 必需 |
   | 文本权限 | `添加反应` | `Add Reactions` | 必需（用于状态与审批回应） |
   | 文本权限 | `管理消息` | `Manage Messages` | 可选 |

4. 在浏览器中打开底部生成的邀请链接，选择目标服务器并完成授权。

### 3. 获取 `human_user_id` 与 `discord_channel_id`

1. 在 Discord 客户端进入 **用户设置 -> 高级**，开启 **开发者模式**。
2. 右键点击个人头像或用户名，选择 **复制用户 ID**，填入 `[discord].human_user_id`。系统仅响应此用户的任务触发与审批操作。
3. 右键点击目标文字频道（例如 `#dev-agents`），选择 **复制频道 ID**，填入 `[[seed_channels]].discord_channel_id`。
   - 若为私密频道，需在 **编辑频道 -> 权限** 中将 Bot 或其身份组加入允许列表。

### 4. 调整身份组层级（可选）

若启用了 `Manage Roles` 以使用 `@Agent` 身份组同步，请进入 **服务器设置 -> 身份组**，将 Bot 自身的身份组拖至其管理的 Agent 身份组之上。

### 5. 绑定更多频道

Hub 启动后，可随时在 WebUI 的 **频道配置** 页面新增或修改频道绑定，为不同频道分别设置代码仓库路径与目标执行节点。在已绑定频道发送消息或 `@` 指定 Agent 即可创建 Thread 开始执行。

## 启动 Hub

请先在运行守护进程的同一系统用户下完成所需 CLI 的登录认证（如 `agy`、`codex`、`claude`、`kimi`、`pi` 等）。

```bash
cp config.example.toml config.toml
chmod 600 config.toml
# 填写 bot_token、human_user_id、webui_token 及 app_root

./bin/cordloom -config config.toml
```

### 主要配置项说明

| 配置项 | 说明 |
| --- | --- |
| `[discord].bot_token` | Discord Developer Portal 中生成的 Bot Token。 |
| `[discord].human_user_id` | 你的 Discord 用户 ID，仅该用户可触发 Agent 与批准敏感操作。 |
| `[server].webui_addr` | WebUI 监听地址（默认 `127.0.0.1:8787`，生产建议绑定内网或 Tailscale IP）。 |
| `[server].webui_token` | WebUI 登录访问口令。 |
| `[server].app_root` | 应用数据根目录（默认 `./data`）。启动后自动在目录下维护 `workspaces/`（各 Thread 的 git worktree）、`db/cordloom.db`（SQLite 数据库）和 `logs/`（单次运行日志）；如需拆开存放，仍可分别用 `workspace_root`、`db_path`、`log_dir` 单独覆盖。 |
| `[server.worker_tokens]` | 可选，为各远程 `cordloom worker` 节点分配独立认证 Token。 |

### Linux systemd 一键安装

无需克隆仓库即可直接安装（自动按 CPU 架构从 GitHub Releases 下载对应二进制并校验 SHA256）：

```bash
# 方式一：安装为系统服务（默认安装至 /opt/cordloom，以当前 sudo 用户身份运行以复用 CLI 登录态）
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash

# 方式二：安装为当前用户的 systemd 服务（无需 root，默认安装至 ~/.local/share/cordloom）
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | bash -s -- --user

# 方式三：安装为远程 Worker 节点（自动生成 [[workers]] 配置模板）
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash -s -- --worker

# 卸载服务（保留数据目录）
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash -s -- --uninstall
```

如果已本地克隆仓库并编译出 `bin/cordloom`，也可以直接运行 `sudo ./deploy/install.sh`。

部署建议：
- 将 `config.toml`（权限 `0600`）与数据库目录存放在 `workspaces/` 之外。
- 1GB 内存 Linux 主机下，系统服务模板（[`deploy/cordloom.service`](./deploy/cordloom.service)）已内置 `MemoryHigh=768M`、`MemoryMax=950M` 与 `OOMPolicy=continue`，建议配合 1-2GB Swap 使用。
- unit 的主进程是 `cordloom __supervise`：systemd 只负责监督进程存活（`Restart=always`），版本切换、启动崩溃回滚、挂起杀死与健康提交均由监督进程在服务账户内完成，无需 `systemctl` 权限。已有安装迁移：重新运行 `install.sh`（会重写 unit），或手动将 `ExecStart` 改为 `__supervise --root=<安装目录> -- <原参数>` 并设 `Restart=always`，然后 `systemctl daemon-reload` 并重启服务。

## 接入远程 Worker

在 Hub 的 `config.toml` 中为每个远程节点配置独立 Token：

```toml
[server.worker_tokens]
gpu-box = "replace-with-a-random-secret"
```

在远程主机上使用同一二进制启动 Worker，支持**配置文件**或**命令行参数**两种方式：

**方式一：通过配置文件启动（推荐，支持写多个 `[[workers]]` 同时连多台 Hub，也可直接配合 `deploy/install.sh --config worker.toml` 安装为 systemd 服务）**

```bash
cp worker.example.toml worker.toml
chmod 600 worker.toml
# 填写一个或多个 [[workers]] 块中的 hub、token、node、name 与 workspace_root

./bin/cordloom -config worker.toml
# 或显式指定子命令（单 Hub 配置时可用命令行参数覆盖任意字段）：
./bin/cordloom worker -config worker.toml
```

**方式二：直接通过命令行参数启动**

```bash
CORDLOOM_WORKER_TOKEN="replace-with-a-random-secret" \
./bin/cordloom worker \
  --hub ws://100.64.0.1:8787/api/worker/ws \
  --node gpu-box \
  --name "GPU Workstation" \
  --workspace-root /opt/cordloom/workspaces
```

Worker 连接后会自动上报本机已安装的 CLI Runtime、协议版本与能力声明（工作区任务 RPC、验证执行、`max_concurrent`）。随后可在 WebUI 的 **频道配置** 中为频道指定该节点，或在 **Agent 配置** 中按节点探测可用模型列表。可通过 `[[workers]]` 的 `max_concurrent` 或 `--max-concurrent` 限制 Worker 自身执行槽位——节点实际上限取该值与 Hub 全局 `max_concurrent_runs` 的较小者。

## 权限模式

| 模式 | 行为说明 |
| --- | --- |
| `plan` | 强制只读。即使启用 `!bypass on`，仍会拦截文件修改及写入类 shell/git 命令。直连 API + MCP 仅暴露 `readonly_tools` 中声明的工具。 |
| `accept-edits` | 允许修改工作区内的文件，shell 及其他敏感操作需经审批（`pi` 对应 `--tools read,write,edit,grep,find,ls`）。 |
| `auto` | Runtime 操作无需逐项审批（`pi` 使用默认工具集）。非只读 MCP 工具在所有模式下均需人工审批。 |

## MCP 工具服务（直连 API Runtime）

`openai`/`anthropic`/`gemini` Agent 可挂载 `config.toml` 中声明的 MCP 服务（`[mcp.servers]`，`stdio` 或 Streamable HTTP）。连接与工具发现结果在回合间池化复用；服务按 `connect_parallelism` 有界并行连接，单个服务失败不影响其他服务。

```toml
[mcp]
connect_parallelism = 4   # 每回合最大并发连接数
idle_timeout_sec = 300    # 空闲连接回收时间；负数关闭复用
max_connections = 32      # 连接池上限

[[mcp.servers]]
name = "filesystem"
transport = "stdio"
command = "npx"
args = ["-y", "@modelcontextprotocol/server-filesystem", "/var/lib/cordloom/workspaces"]
# no_reuse = true        # 有状态服务可关闭复用
```

池语义：条目按有效连接配置（端点、参数、已解析凭证——凭证轮换即失效）加隔离作用域区分。默认 `scope = "agent"` 按逻辑会话（Agent+工作区+权限模式+Thread+运行时会话）分池，服务端会话状态不会跨 Agent、工作区、Thread、权限上下文或会话重建泄漏（`!reset` 获得新的隔离边界，同一会话的各回合继续复用）；`scope = "global"` 共享单条连接，仅限声明为无状态的服务；`no_reuse = true` 强制每回合新建连接。空闲连接在 `idle_timeout_sec` 后回收；连接上限驱逐最久空闲条目，超限条目在租约释放时立即回收；`tools/list_changed` 通知在原连接上刷新工具发现；传输层故障驱逐条目，下一回合自动重连（失败的调用绝不重试）。回合取消不会断开池化连接；守护进程关闭时排空连接池。

## 进程预热与常驻会话（CLI Runtime）

`agy acp`/`devin`/`opencode`/`kimi acp`/`pi --mode rpc` 会话本身已跨回合保留常驻子进程。除此之外，每个 Runtime 在所有作用域合计最多保留 `max_warm_procs`（缺省为 1，显式 `0` 关闭，经 `max_warm_procs` 设置项管理）个已拉起但未绑定会话的进程——ACP 按工作区、Pi 按工作区+模式+系统提示词（这些参数在启动时写入 argv）划分键。下一次 `EnsureSession`/会话恢复直接复用预热进程，跳过 exec 与协议初始化，把冷启动成本移出回合关键路径。预热进程不会发送提示词、不会执行工具、不产生模型费用；超过 `acp_idle_timeout_min` 未使用即回收，关闭时全部清理。

`claude` 采用完全常驻模式：每个会话一个 `claude -p --input-format stream-json` 进程，通过 stdin JSONL 顺序处理多回合（即 Agent SDK 传输协议），首回合之后不再支付 CLI 启动成本。会话在空闲回收、取消及权限/模型变更后通过 `--resume <session_id>` 重建进程而保持连续；`--permission-mode` 启动参数使审批语义与之前完全一致。`codex` 刻意保留逐回合 `codex exec`：其仅有的常驻传输（`app-server`、`exec-server`）均为实验性协议，无稳定的第三方接入约定（见 `internal/runtime/codex.go`）。

## 自动化验证（Workflow Runner）

频道可配置验证任务（测试、构建、静态检查）：当执行者交棒给审查/规划角色时代码有变更时，启用的任务会与只读审查**并行**自动执行，不占用 Agent 回合，不增加审查延迟；结果按工作区版本持久化，并以系统消息汇总回 Thread，不消耗模型回合。

可在 **WebUI → 频道绑定 → 自动化验证任务** 中按频道配置，或通过 `config.toml` 预置：

```toml
[[seed_channels.verify_tasks]]
name = "tests"
command = "go test ./..."
enabled = true
timeout_sec = 300        # 0 = 默认 300 秒
trigger = "handoff"      # "handoff"（默认）| "always"
required = false         # true：当前工作区版本通过前阻止自动推送
max_concurrent = 0       # 0 = 运行器上限（verify_max_concurrent，默认 4）
```

行为说明：

- 命令仅来自可信管理配置（配置文件或 WebUI 频道设置），Agent 回复与仓库内容无法注入可执行命令；`plan` 角色保持只读。
- 验证在 Thread 绑定的执行节点上运行（本机 Hub 或远程 Worker）；不支持 `workspace.exec` 的旧版 Worker 会明确报错，而不会错误地在 Hub 上执行。
- 结果按「工作区版本 + 任务配置」去重：同一代码树重复交棒复用已有成功结果；工作区变更产生新版本并重新验证。
- 状态：`success` / `failed` / `timeout` / `cancelled` / `interrupted` / `error`。运行记录（状态、耗时、退出码、脱敏输出尾部）可在 **WebUI → Thread → 执行记录 → 自动化验证** 查看，批次汇总会发布到 Discord Thread。
- `required` 任务会把关自动推送与最终验收：所有必需任务在当前版本通过前推送会被跳过并附说明，最终决策权仍在人类。

## 并行任务图（DAG 派发）

Agent 可以在单回合内通过结构化 `dispatch` 动作把工作拆分为带依赖的任务图——原有 `handoff` 串行交棒保持不变且仍是默认方式。只有显式、格式合法的 dispatch 动作才会生效；非法或含糊的图在任何任务运行前被整体拒绝。

```action
{"action":"dispatch","summary":"三路并行","dispatch":{"tasks":[
  {"id":"analyze","agent":"规划者","goal":"分析影响面","deps":[]},
  {"id":"tests","agent":"审查者","goal":"设计测试方案","deps":[]},
  {"id":"implement","agent":"执行者","goal":"实现方案","deps":["analyze","tests"]}
]}}
```

语义说明：

- **整体校验**：任务 id 唯一且非空、目标非空、`agent` 必须能解析为已启用且在任一在线节点具备 Runtime 的 Agent（线程绑定任务仍要求在本节点可用，`node` 字段可指定 `auto` 或显式节点）、`deps` 只能引用图内其他任务、自依赖与循环依赖被拒绝、单图上限 16 个任务。任何一项不合法都会整体拒绝并附系统消息说明原因。
- **访问级别由能力推导、不可自声明**：分配给 `plan` 模式 Agent 的任务为只读，可与其他只读任务并行；其余任务为写级别。
- **隔离 Worktree（Git 工作区）**：当 Thread 工作区是 Git 仓库时，每个任务——包括只读任务——都在受管的 `git worktree` 中运行，位于以父工作区已提交 HEAD 为固定基准的自动生成 `dag-*` 分支上（不重新克隆、不使用模型提供的路径）。无依赖的写任务因此真正并行；有依赖的任务启动时会按拓扑序合并其写依赖的分支，因此能看到前置任务的真实成果。非 Git 工作区与旧版 Worker 会明确降级到共享父工作区，此时仍适用 P2-1 的读写互斥。
- **成果**：每个成功的写任务在自己的分支上提交变更；基准 SHA、任务分支、工作区路径、成果 SHA 与有界变更摘要均按任务持久化。
- **集成**：图完成后，成功的写任务分支在独立的受管集成 worktree 中按确定性拓扑序合并（共同祖先提交不会被重复引入）。频道的启用验证任务会在合并后的版本上重新执行——绝不复用版本不匹配的成功结果——随后才将父工作区快进，且仅在父工作区干净且 HEAD 未漂移时进行。冲突、父工作区脏、HEAD 漂移、崩溃与验证失败都会停止自动集成：集成 worktree 与任务分支全部保留供人工处理，绝不强推或自动选择冲突一方；每个任务的 `integration_status` 与冲突/文件清单会反馈给协调者。daemon 重启时仅清理确认干净的孤儿 worktree，脏或冲突的保留。
- **调度**：任务仅在全部前置依赖成功后启动；失败或取消的任务会把其下游标记为 `skipped`，独立分支继续执行；所有任务结束后图只汇聚一次，协调者以普通回合收到有界摘要（各任务状态、执行者、耗时、结果摘要、错误、集成报告）。
- **隔离**：每个任务拥有独立的 Runtime 会话作用域与消息游标——同一 Agent 的多个任务绝不共享会话——每次模型调用计入 Thread 轮次预算。子任务不会关闭 Thread、结束批次或触发最终推送。
- **资源**：任务回合与串行回合共用节点执行槽（`max_concurrent_runs`，并受各节点上报的 `max_concurrent` 进一步约束），上限为 1 时自动退化为串行而不会死锁；图运行期间协调回合不占用执行槽。
- **跨节点分配**：每个任务在启动前记录节点决策——`assigned_node`、可读的 `assign_reason`、能力快照、分配时间与租约。默认任务固定在 Thread 绑定节点（工作区、审批与验证都在该节点）；任务可在 dispatch 规格中声明 `"node":"auto"` 交由调度器选择，或显式指定节点 id。`auto` 优先选择具备能力的工作区所在节点，否则在候选节点中按（活动槽位 → 在途 DAG 任务数 → 稳定节点 ID）确定性地选择负载最低者。只有在线且上报了目标 Runtime 与工作区任务 RPC 的节点才可入选——缺少能力握手的旧版 Worker 会被排除而不会被错误降级到 Hub。写任务始终固定在工作区所在节点，因为其成果分支由图集成在该节点消费。分配失败（节点离线、Runtime 缺失、Worker 能力不足、写任务指向外部节点）会以明确原因使任务失败并反馈给协调者。
- **节点失联**：Worker 断开时，其 `running` 任务进入 `outcome_unknown`（回合可能已产生副作用——绝不自动迁移或重放），`assigned` 但尚未开始的只读任务可重新排队改派，迁移尝试上限 3 次后进入 `awaiting_human`；写任务绝不自动迁移。daemon 重启遵循同一规则：运行中的任务恢复为 `outcome_unknown`，未开始的任务为 `cancelled`。恢复为人工流程：先核实远端状态，再发送 `!confirm` 将未知回合标记为已处理并重新派发任务图——`!retry` 不支持将 DAG 子任务作为普通串行回合重放（其目标、依赖与隔离工作区无法完整还原，执行 Agent 也可能只在外节点存在），`!reset` 本身不会解除 `outcome_unknown` 保护。WebUI 展示同样的逐任务详情。
- **控制**：`!stop`/`!reset`/关停会取消整个任务图及其在途回合；daemon 重启时孤儿图被取消（运行中的任务不会被盲目重放）。执行期间收到的人类消息会被记录并在汇聚后由协调者优先处理——命令仍可立即生效。
- **可见性**：任务图、各任务状态/依赖/耗时/结果持久化在 SQLite 中，并显示在 **WebUI → Thread → 任务图**；每个任务同时记录为普通 Run。

## 自动更新

Cordloom 会持续关注 GitHub 官方 **Stable Releases** 并自动升级自身——先滚动升级各 Worker，再切换 Hub 二进制。安装 v0.4.0+ 版本后无需任何人工步骤。在 **WebUI → 系统设置 → 版本与更新** 中配置（左侧边栏同时常驻显示当前版本与「更新中」标记）。

### 升级流程

1. **检查**：每 `check_interval_min`（默认 30 分钟，WebUI 可调 5–1440，持久化于 SQLite）查询最新稳定版。`cordloom --version` 输出注入的版本、commit、平台与构建时间。
2. **校验与暂存**：候选版本必须匹配当前平台资产名、`SHA256SUMS.txt` 校验通过，且清单需通过项目内嵌 ed25519 发布密钥验签。无签名、被篡改、预发布或降级候选一律拒绝；失败按指数退避（最长 24 小时）。校验通过的安装包暂存于 `<db目录>/updates/`（Hub）或 Worker 的 `state_dir`。
3. **空闲门**：Hub 仅在活动探针连续 **60 秒**（默认）报告零在途工作（回合、执行、审批、远程 RPC、未消费的人类消息）后才安装。任何活动都会重置窗口；排空期间到达的新工作会中止本次切换并正常恢复。
4. **先滚动 Worker**：具备能力的 Worker 先于 Hub 升级，舰队不会处于半升级状态：每个节点被暂停、排空，经 `update_coord` 获得授权后通过自身流水线下载/校验/安装、重启、重连并证明就绪（版本匹配 + 空闲应答 + 无保护）。离线、旧版、已禁用或忙碌的 Worker 只会被推迟、绝不强制；任一 Worker 升级失败会中止 Hub 自身切换。Worker 在安装器最终换包前的守卫中重新证明授权（开关、pending 身份、截止时间、协调连接存活、无 release 墓碑），备份/暂存期间的取消仍会在二进制变更前中止。
5. **Hub 切换**：安装锁内重新哈希负载并复核签名清单；SQLite 数据库先做一致性备份，稳定启动入口（`<root>/cordloom`）原子切换，进程随后移交给重生监管进程——systemd 下为 `cordloom __supervise`，裸二进制则为独立监管进程。
6. **健康窗口与提交**：新版本须在健康窗口（**45 秒**，最多观察 3 次启动）内完成启动、绑定并保持健康。提交后清除升级日志并解除写入冻结；冻结期间暂存的 Discord 入站消息会自动重放、排队工作自动恢复。
7. **回滚**：目标版本若在就绪前崩溃、超过启动超时挂起或健康窗口失败，会自动回滚：失败版本被加入抑制列表（在更新版本发布前不再自动重试），上一版本二进制重新链接，审计日志记录 `rolled_back` 事件（见系统设置）。

### WebUI

**系统设置 → 版本与更新** 展示开关、检查间隔、上次/下次检查时间、待装目标版本、实时空闲倒计时、逐节点更新状态（Hub 与每个 Worker：版本、目标、能力、协调相位、阻塞原因）以及审计历史——检查、下载、切换、失败与回滚。

升级期间顶部横幅实时展示流水线（检查 → 下载校验 → 空闲窗口 → 逐节点滚动 → Hub 重启 → 重连）。后端重启后页面自动重连；当后端版本或前端构建标识变化时仅刷新一次，并从 `sessionStorage` 恢复标签页、频道、Thread、子标签与未发送草稿（不持久化任何凭证）。即使升级在两次轮询之间全部完成，版本比对也能捕获并刷新。

### 配置

`config.toml` 的 `[update]` 段为冷启动默认值，WebUI 设置可在运行时覆盖：

```toml
[update]
enabled = true              # 默认开启；WebUI 可运行时覆盖
check_interval_min = 30     # 限制在 5–1440
channel = "stable"          # 目前仅支持 "stable"
```

- **开关**：默认开启；关闭后自动检查与已下载版本的自动安装均停止——包括滚动升级进行中（Hub 中止剩余节点，Worker 撤销授权）。手动「立即检查」仍可使用。
- **取消**：取消待装更新会丢弃暂存负载；安装进行中收到的取消会在二进制换包前撤销授权。

Worker 配置（`worker.toml` 的 `[[workers]]`）支持两个更新键：

- `auto_update`（默认 true）：Worker 本地的协调升级授权。设为 `false` 后该 Worker 仅检测不安装——Hub 会推迟它而不会强制升级。
- `state_dir`：Worker 更新状态目录（已验证负载、抑制列表）。默认为用户级 cordloom 目录，绝不在 `workspace_root` 内。

### 部署形态

- **systemd 系统服务**：`deploy/cordloom.service` 以 `cordloom __supervise --root=/opt/cordloom -- -config /opt/cordloom/config.toml` 运行——systemd 负责监管进程存活（`Restart=always`），监管进程负责跨版本切换、启动崩溃回滚、挂起杀死与健康提交，全部在服务账户内完成、无需 `systemctl` 权限。`deploy/install.sh` 会生成该 unit。
- **systemd 用户服务**：`install.sh --user` 安装到 `~/.local/share/cordloom`，同样使用受监管入口。
- **裸二进制**：直接运行 `cordloom -config config.toml` 时，升级需要会自动拉起独立重生监管进程。
- **Worker**：`cordloom worker` / `cordloom -config worker.toml` 在 Hub 协调滚动升级时通过同一套校验流水线自我升级；无 Hub 时保持仅检测。

### 首次迁移（v0.3.x → v0.4.0）

自动更新无法升级不含该功能的旧版本——到 v0.4.0+ 的**第一步必须手动**，仅一次：

- Hub：重新运行 `deploy/install.sh`（自动下载发布版、校验校验和并重写 unit），或替换二进制后重启服务。
- v0.3.x 的 Worker 没有更新能力：Hub 会将其报告为推迟并继续在旧版本上服务——节点协议为加法兼容，混合版本舰队照常工作。各 Worker 可按需用 `install.sh --worker` 手动升级。

自 v0.4.0 起所有节点均可自我更新。

### 数据安全与恢复

- 换包前 daemon 会做一致性 SQLite 备份；新版本启动时若无法打开升级后的数据库会按条件恢复。
- 写入冻结期间到达的 Discord 入站消息会持久化暂存并在重启后重放——不丢消息、不重复处理。
- 升级日志（`<root>/upgrades/`）是跨重启的唯一事实来源：无论哪个版本下次启动，都会提交健康目标、回滚失败目标或中止半成品安装。被抑制（崩溃循环）的版本在更新版本发布前保持阻断。
- 手动恢复：在 **系统设置 → 版本与更新 → 最近事件** 查看审计轨迹；`<root>/suppressed.json` 列出升级失败后被阻断的版本（删除条目可重新允许）；`<root>/upgrade.json` 显示在途事务。

### 边界说明

- 仅跟踪 `stable` GitHub 发布版；预发布版与降级一律拒绝。
- 发布版必须由项目发布密钥签名（公钥内嵌于二进制——没有面向用户的「信任此密钥」选项）；未签名产物属于开发构建，绝不参与自动更新。维护者使用 `deploy/signmanifest` 对 `SHA256SUMS.txt` 签名。
- 自动更新只替换二进制——不迁移 `config.toml`、不改写用户数据、不触碰 `workspace_root`。
- 普通 `go build` 的 `cordloom --version` 显示 `dev`，不参与自动更新；仅正式发布二进制生效。

## 运维说明

- **日志管理**：通过 `[log]` 段配置（`format`：`text`/`json`/`logfmt`，`level`：`debug`/`info`/`warn`/`error`），daemon 日志会自动脱敏常见凭证；单次 Run 的完整日志位于 `log_dir/<run_id>.log`（支持 `GET /api/runs/{id}/log?tail=N`）。
- **异常恢复**：进程非正常终止后重启时，未完成的 Run 会标记为 `interrupted`，待处理审批会标记为 `cancelled`，并在 Discord 中提示重启前未消费的消息。
- **Worktree 清理**：手动清理过期 git worktree 时，请执行 `git worktree remove --force <path>` 及 `git worktree prune`，避免直接删除目录导致 git 元数据残留。

## 开源协议

本项目采用 [GNU General Public License v3.0](./LICENSE) 开源。
