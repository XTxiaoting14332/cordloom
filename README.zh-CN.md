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

`cordloom` 是一个将 Discord 频道与 Thread 接入本地或远程编程 Agent 的 Go 守护进程。单二进制部署，内置 WebUI 与 SQLite 存储，针对 1GB 内存的 Linux 主机进行了内存控制优化。

## 功能概览

- **频道与工作区映射**：在已绑定的 Discord 频道发消息后，自动创建 Thread、初始化独立 git worktree，并调度指定 Agent 执行任务。
- **多 Agent 协作与并行任务图**：支持配置多个角色（如 Planner、Reviewer、Executor），以独立 Webhook 头像/名称发言并同步 `@身份组`；支持串行 `handoff` 与基于独立 worktree 的并行 DAG `dispatch`。
- **多机 Hub + Worker 架构**：一台 Hub 连接 Discord，其余主机运行 `cordloom worker` 接入，按频道绑定到 `local` 或远程节点。
- **多 Runtime 支持**：接入主流编程 CLI（`agy acp`、`codex`、`claude`、`devin`、`opencode`、`kimi acp`、`pi --mode rpc`），或直连 OpenAI、Anthropic、Gemini API 并挂载 MCP 工具服务。
- **实时进度、审批与自动化验证**：在 Discord 实时展示工具调用与耗时；敏感操作经 Discord/WebUI 审批；`plan` 模式强制只读；可配置自动化测试/构建验证任务把关交付。
- **无感自动更新**：跟踪 GitHub Stable Releases，校验 ed25519 签名与 SHA256，在空闲窗口内自动滚动升级 Worker 与 Hub，启动异常自动回滚。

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

每个 Discord 频道绑定一个执行节点（`local` 或指定 Worker ID）。Thread 创建后固定在该节点运行，工作区、git diff、附件传输与会话恢复均在同一主机完成。

## 快速安装（Linux systemd）

无需克隆仓库即可直接安装（自动按架构下载 GitHub Releases 二进制并校验 SHA256）：

```bash
# 系统服务（默认安装至 /opt/cordloom，以当前 sudo 用户运行以复用 CLI 登录态）
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash

# 用户级服务（无需 root，默认安装至 ~/.local/share/cordloom）
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | bash -s -- --user

# 远程 Worker 节点（自动生成 [[workers]] 配置模板）
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash -s -- --worker

# 卸载服务（保留数据目录）
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash -s -- --uninstall
```

本地克隆仓库后也可直接运行 `sudo ./deploy/install.sh`。

部署建议：
- 将 `config.toml`（权限 `0600`）与数据库目录放在 `workspaces/` 之外。
- 1GB 内存主机下，[`deploy/cordloom.service`](./deploy/cordloom.service) 已内置内存限额（`MemoryHigh=768M`、`MemoryMax=950M`），建议配合 1–2GB Swap 使用。
- 服务默认通过内置托管入口 `cordloom __supervise` 启动以支持无感切换与自动回滚。

## 从源码编译

环境要求：Go 1.26+、Node.js 20+。

```bash
npm --prefix web ci
make build   # 构建 WebUI 静态资源并编译 bin/cordloom
make test    # 执行 typecheck、vitest、go vet 与 go test -race
```

WebUI 通过 `//go:embed all:static` 嵌入二进制，修改前端后使用 `make build` 重新打包即可。

## Discord Bot 配置

### 1. 创建应用并获取 `bot_token`

1. 在 [Discord Developer Portal](https://discord.com/developers/applications) 创建 **New Application**。
2. 进入 **Bot** 页面，点击 **Reset Token** 获取 Token，填入 `config.toml` 的 `[discord].bot_token`。
3. 关闭 **Public Bot**，并在 **Privileged Gateway Intents** 中启用 **Message Content Intent**。

### 2. 邀请 Bot 至服务器

1. 进入 **OAuth2 -> URL Generator**，在 **Scopes** 勾选 `bot`。
2. 在 **Bot Permissions** 中勾选：

   | 所属栏目 | 中文名称 | 英文名称 | 说明 |
   | --- | --- | --- | --- |
   | 通用权限 | `查看频道` | `View Channels` | 必需 |
   | 通用权限 | `管理 Webhook` | `Manage Webhooks` | 必需（Agent 独立头像与名称发言） |
   | 通用权限 | `管理身份组` | `Manage Roles` | 可选（`@Agent` 身份组自动同步） |
   | 文本权限 | `发送消息` | `Send Messages` | 必需 |
   | 文本权限 | `创建公共子区` | `Create Public Threads` | 必需 |
   | 文本权限 | `在子区内发送消息` | `Send Messages in Threads` | 必需 |
   | 文本权限 | `阅读消息历史记录` | `Read Message History` | 必需 |
   | 文本权限 | `添加反应` | `Add Reactions` | 必需（状态与审批回应） |
   | 文本权限 | `管理消息` | `Manage Messages` | 可选 |

3. 打开底部生成的邀请链接完成授权。若启用了 `Manage Roles`，请在 **服务器设置 -> 身份组** 中将 Bot 身份组拖到其管理的 Agent 身份组之上。

### 3. 获取用户 ID 与频道 ID

在 Discord **用户设置 -> 高级** 中开启 **开发者模式**，分别右键复制个人用户 ID（填入 `[discord].human_user_id`，仅该用户可触发与审批）和目标频道 ID（填入 `[[seed_channels]].discord_channel_id`）。Hub 启动后可在 WebUI 的 **频道配置** 页面随时增改频道绑定。

## 启动 Hub

请先在运行守护进程的同一系统用户下完成所需 CLI 的登录认证（如 `agy`、`codex`、`claude`、`kimi`、`pi` 等）：

```bash
cp config.example.toml config.toml
chmod 600 config.toml
# 填写 bot_token、human_user_id、webui_token 及 app_root
./bin/cordloom -config config.toml
```

| 主要配置项 | 说明 |
| --- | --- |
| `[discord].bot_token` | Discord Bot Token。 |
| `[discord].human_user_id` | 你的 Discord 用户 ID，仅该用户可触发任务与审批操作。 |
| `[server].webui_addr` | WebUI 监听地址（默认 `127.0.0.1:8787`，生产建议绑定内网或 Tailscale IP）。 |
| `[server].webui_token` | WebUI 登录访问口令。 |
| `[server].app_root` | 应用数据根目录（默认 `./data`，自动维护 `workspaces/`、`db/cordloom.db` 与 `logs/`；也可单独覆盖）。 |
| `[server.worker_tokens]` | 可选，为各远程 `cordloom worker` 分配独立认证 Token。 |

## 接入远程 Worker

在 Hub 的 `config.toml` 中为节点配置 Token：

```toml
[server.worker_tokens]
gpu-box = "replace-with-a-random-secret"
```

在远程主机上通过配置文件（推荐，支持写多个 `[[workers]]` 同时连接多台 Hub）或命令行启动：

```bash
# 方式一：配置文件（推荐）
cp worker.example.toml worker.toml
chmod 600 worker.toml
./bin/cordloom -config worker.toml

# 方式二：命令行参数
CORDLOOM_WORKER_TOKEN="replace-with-a-random-secret" \
./bin/cordloom worker \
  --hub ws://100.64.0.1:8787/api/worker/ws \
  --node gpu-box \
  --name "GPU Workstation" \
  --workspace-root /opt/cordloom/workspaces
```

Worker 上线后会自动上报本机可用 Runtime 与并发上限，之后即可在 WebUI 中为频道指定该节点或探测模型列表。

## 权限模式

| 模式 | 行为说明 |
| --- | --- |
| `plan` | 强制只读。即使开启 `!bypass on` 仍拦截文件修改与写入类命令；直连 API + MCP 仅暴露 `readonly_tools`。 |
| `accept-edits` | 允许修改工作区内文件，shell 与其他敏感操作需人工审批。 |
| `auto` | Runtime 操作自动放行；非只读 MCP 工具仍需人工审批。 |

## MCP 工具服务（直连 API Runtime）

`openai`/`anthropic`/`gemini` Agent 可通过 `config.toml` 挂载 `stdio` 或 Streamable HTTP MCP 服务：

```toml
[mcp]
connect_parallelism = 4   # 每回合最大并发连接数
idle_timeout_sec = 300    # 空闲连接回收时间（负数关闭复用）
max_connections = 32      # 连接池上限

[[mcp.servers]]
name = "filesystem"
transport = "stdio"
command = "npx"
args = ["-y", "@modelcontextprotocol/server-filesystem", "/var/lib/cordloom/workspaces"]
# scope = "agent"        # 默认按会话隔离；无状态服务可设 "global"
# no_reuse = true        # 有状态服务可关闭连接复用
```

## 并行任务图与自动化验证

### 并行任务图（DAG 派发）

除默认串行 `handoff` 外，Agent 可通过结构化 `dispatch` 动作将多模块任务拆分为并行依赖图：

```action
{"action":"dispatch","summary":"前后端并行","dispatch":{"auto_report":true,"tasks":[
  {"id":"backend","agent":"执行者","goal":"实现后端接口与单测","deps":[]},
  {"id":"frontend","agent":"执行者","goal":"实现前端视图与单测","deps":[]},
  {"id":"review","agent":"审查者","goal":"综合审查并核对验收项","deps":["backend","frontend"]}
]}}
```

- 每个子任务自动分配独立 git worktree（并复用被 `.gitignore` 忽略的 `node_modules`/`.venv` 依赖目录）与独立会话，完成后按拓扑顺序自动合并。
- 任务图运行期间，cordloom 会在原 Discord Thread 内维护并原地更新**单条动态进度看板**（无需额外配置或命令）：
  - **任务状态与依赖等待**：展示各子任务当前状态——等待前置依赖、排队中、执行中、审查中、已完成、失败、已跳过或已取消，并按状态汇总数量（仅反映任务级状态进度，不承诺精确完成百分比）。
  - **运行活动**：展示执行中子任务的近期活动与已用时间，便于判断各任务是否在正常推进。
  - **审查与返工**：开启单任务审查后，看板会同步显示审查阶段，并在审查要求返工时反映返工重试轮次。
  - **结束清理**：任务图完成、失败或取消后，临时动态进度看板会自动清理，避免刷屏，Thread 内仅保留最终汇总或交回结果。
- 设置 `"auto_report": true` 时，全部节点通过且必需验证满足后自动结单汇报；任意任务失败、审查首行输出 `TASK_FAILED: <原因>` 或合并冲突时，均会保留工作区并交回规划者处理。
- 可通过 `!stop` / `!reset` 随时取消整个任务图。如需查看完整依赖关系、节点详情与运行日志，请前往 **WebUI → Thread → 执行记录**，在**分配树**与**任务板**视图中查看。

### 自动化验证

可在 **WebUI → 频道配置** 或 `config.toml` 中为频道配置测试/构建验证命令（仅管理员可配置，Agent 无法注入命令）：

```toml
[[seed_channels.verify_tasks]]
name = "tests"
command = "go test ./..."
enabled = true
timeout_sec = 300
trigger = "handoff"   # "handoff"（默认）| "always"
required = false      # true：当前版本通过前阻止自动推送与最终结单
```

代码变更交棒或 DAG 合并集成时会自动执行并按工作区版本去重，结果汇总到 Discord 与 WebUI。

## 本地托管隔离与存储管理

### 本地托管隔离模式（默认关闭）

对于已有提交记录的本地仓库，系统默认使用独立工作树；对于普通本地目录和尚无提交的空仓库，默认继续采用目录直连模式。

如需保护原目录并支持多线程并行修改，可在 **WebUI → 频道配置** 中显式开启「启用本地托管工作树隔离」（或在 `config.toml` 的 `[[seed_channels]]` 中设置 `local_worktree_enabled = true`）：

- 每个会话会在独立的托管工作树中运行并共享本地对象库，不会直接改动原目录或其原有版本库。
- 默认忽略依赖、缓存、构建产物与常见敏感文件；托管隔离模式不会配置远端地址，也不会自动推送分支。
- 如需将已完成并提交的修改应用回原目录，请前往 **WebUI → 存储管理** 点击「回源预览」，检查变更与冲突提示后显式确认执行。原目录的外部修改会受到保护，发生冲突时拒绝覆盖。
- 若频道绑定的远程节点版本较旧、不支持托管隔离，系统会明确拒绝并提示升级节点，不会静默降级为目录直连。

### 存储管理与安全依赖清理

在 **WebUI → 存储管理** 页面可查看本机与在线远程节点的磁盘容量、分类占用及各会话的可释放空间：

- 第一阶段清理仅针对干净受管工作树中可重建、已忽略且未跟踪的独立依赖目录。
- 共享依赖链接、原项目目录、运行中或排队中的会话、活跃任务图、待处理审批、存在未提交改动的工作区以及无法可靠判断状态的会话均会自动受保护。
- 清理与回源均采用「预览 + 显式确认」两步流程，并在执行阶段重新校验最新状态与指纹，避免检查后出现竞态。

## 自动更新

Cordloom 默认监控 GitHub 官方 **Stable Releases**，可在 **WebUI → 系统设置 → 版本与更新** 管理，或在 `config.toml` 设置冷启动默认值：

```toml
[update]
enabled = true
check_interval_min = 30   # 5–1440 分钟
channel = "stable"
```

- **安全校验**：仅接受由官方发布密钥签名的 `SHA256SUMS.txt` 与平台二进制，拒绝预发布、降级或未签名产物。
- **空闲切换与滚动升级**：等待全局空闲窗口后，先逐个排空并升级在线 Worker，再原子切换 Hub；切换冻结期的 Discord 消息会暂存并在重启后自动重放。
- **自动回滚**：新版本若未通过启动健康检查，自动回滚至上一版本并按需还原升级前 SQLite 备份。
- **Worker 选项**：可在 `worker.toml` 的 `[[workers]]` 中设置 `auto_update = false`（仅检测不安装）或自定义 `state_dir`。
- **从 v0.3.x 首次迁移**：重新运行一次 `install.sh` 手动升级至 v0.4.0+（旧版 Worker 会自动推迟不影响混跑），此后所有节点即可全自动升级。

## 运维说明

- **日志管理**：通过 `[log]` 配置 `format`（`text`/`json`/`logfmt`）与 `level`，敏感凭证自动脱敏；单次运行日志位于 `log_dir/<run_id>.log`。
- **异常恢复**：进程异常重启后，未完成的运行会标记为 `interrupted`，待处理审批标记为 `cancelled`，并在 Discord 提示未消费消息。
- **Worktree 清理**：手动清理过期 worktree 请使用 `git worktree remove --force <path>` 与 `git worktree prune`，避免直接删除目录。
- **上下文管理**：可在 **WebUI → 系统设置 → 上下文管理** 调整会话上下文预算与重建窗口（`session_context_budget_chars` 默认 120000，填 0 关闭主动滚动；`session_rebuild_history_chars` 默认 8000、`session_rebuild_history_msgs` 默认 20），并可选启用 AI 摘要压缩（`session_summary_*`）。字符预算均按字符数估算而非精确 token；改动在后续回合生效。
  - 重建窗口同时受历史字符与条数上限约束；未读人类指令按顺序分批投递，只有单条指令放不下才阻塞回合，避免截断指令。
  - AI 摘要只在会话重建时检查，只累计已读且已退出原文窗口的历史；达到触发阈值后按批次压缩。失败时保留已有摘要并继续普通滚动重建；无旧摘要时本次重建仅使用原文窗口，窗口外历史对 Agent 不可见。摘要会把待压缩历史发送给所选后端，产生额外费用且内容离开本机；凭据由该后端运行时配置解析。
  - **摘要后端**（`session_summary_source`）：`api`（默认）将历史发送给付费服务商运行时（`session_summary_provider` = openai/anthropic/gemini，可选 `session_summary_model`）。`runtime` 改为在执行节点上运行无状态、无工具的摘要器：`session_summary_runtime` 选择已安装的 CLI 运行时（claude/codex/pi/acp/devin/opencode/kimi —— 仅当 CLI 二进制存在且工具隔离已确认时才会被节点声明支持），`session_summary_node` 选择目标节点（`thread` = 跟随子区绑定节点，`local` = Hub 本机，或指定 Worker 节点 ID），`session_summary_model` 可选固定节点声明的模型。节点通过 `/api/nodes` 的 `summary_runtimes` 声明各运行时的输入预算；无法保证隔离时该运行时不会被声明，目标不可用、离线或为旧版 Worker 时仅跳过本次摘要，绝不自动切换到其他节点、运行时或付费 API 路径。每个节点同时只运行一个摘要任务；繁忙或失败均保留旧摘要与覆盖游标。
  - `!reset` 会取消活动批次、清空会话和摘要状态、忽略重置前的消息。
- **Git 提交署名**：可在 **WebUI → 系统设置 → Git 提交署名** 中开关「将 Cordloom 添加为共同作者」（默认关闭，通过设置项 `git_co_author_enabled` 保存为 `"1"` / `"0"`）。开启后仅影响新提交，保留原作者信息，并在提交说明末尾附加固定署名 `Co-Authored-By: Cordloom <371207117+Cordloom-Bot@users.noreply.github.com>`；无需填写邮箱或 Token，不承诺 Contributors 统计。

## 开源协议

本项目采用 [GNU General Public License v3.0](./LICENSE) 开源。
