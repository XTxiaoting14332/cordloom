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

[中文 README](README.zh-CN.md)

`cordloom` is a Go daemon that connects Discord channels and threads to local or remote coding agents. It ships as a single binary with an embedded WebUI and SQLite storage, tuned to run comfortably on 1 GB RAM Linux hosts.

## Overview

- **Channel-to-workspace mapping**: Messages in a bound Discord channel automatically create a thread, initialize an isolated git worktree, and dispatch the configured agent.
- **Multi-agent collaboration & parallel DAGs**: Run multiple roles (e.g. Planner, Reviewer, Executor) with distinct webhook identities and optional `@Role` sync; supports both serial `handoff` and isolated-worktree parallel DAG `dispatch`.
- **Multi-machine Hub + Worker mode**: Run one Hub connected to Discord and attach `cordloom worker` nodes on additional hosts, binding channels to `local` or any remote node.
- **Runtime support**: Works with CLI agents (`agy acp`, `codex`, `claude`, `devin`, `opencode`, `kimi acp`, `pi --mode rpc`) as well as direct OpenAI, Anthropic, and Gemini APIs with MCP tool servers.
- **Live progress, approvals & automated verification**: Streams tool calls and timings into Discord, routes sensitive actions through Discord/WebUI approvals, enforces read-only `plan` mode, and runs channel verification tasks.
- **Signed auto-update**: Tracks GitHub Stable Releases with ed25519 manifest signing and SHA256 verification, rolling Workers before the Hub during idle windows with automatic rollback on boot failure.

## Architecture

```text
Discord
   │
   ▼
cordloom (Hub) ── local workspaces & CLIs ("local")
   │
   ├── ws(s)://.../api/worker/ws ──► cordloom worker (e.g. gpu-box)
   └── ws(s)://.../api/worker/ws ──► cordloom worker (e.g. mac-mini)
```

Each Discord channel binds to an execution node (`local` or a worker ID). Threads stay pinned to that node so their worktree, git diff, attachments, and runtime sessions remain on the same host.

## Quick Install (Linux systemd)

Install directly without cloning (downloads the matching GitHub Release binary and verifies its SHA256 checksum):

```bash
# System service under /opt/cordloom (runs as your sudo user to reuse CLI auth)
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash

# Non-root user service under ~/.local/share/cordloom
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | bash -s -- --user

# Remote Worker node (generates a [[workers]] template)
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash -s -- --worker

# Uninstall service (keeps data directory)
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash -s -- --uninstall
```

From a local clone, you can also run `sudo ./deploy/install.sh` directly.

Deployment notes:
- Keep `config.toml` (`0600`) and the database directory outside `workspaces/`.
- On 1 GB RAM hosts, [`deploy/cordloom.service`](./deploy/cordloom.service) configures memory limits (`MemoryHigh=768M`, `MemoryMax=950M`); 1–2 GB of swap is recommended.
- The service runs via the built-in `cordloom __supervise` entrypoint to support atomic upgrades and automatic rollback.

## Build from Source

Requirements: Go 1.26+, Node.js 20+.

```bash
npm --prefix web ci
make build   # Build WebUI static assets and compile bin/cordloom
make test    # Run typecheck, vitest, go vet, and go test -race
```

The WebUI is embedded via `//go:embed all:static`; run `make build` after frontend edits.

## Discord Bot Setup

### 1. Create an Application and Obtain `bot_token`

1. Open the [Discord Developer Portal](https://discord.com/developers/applications) and create a **New Application**.
2. Go to **Bot**, click **Reset Token**, and copy it into `[discord].bot_token` in `config.toml`.
3. Disable **Public Bot** and enable **Message Content Intent** under **Privileged Gateway Intents**.

### 2. Invite the Bot to Your Server

1. Open **OAuth2 -> URL Generator** and select the `bot` scope.
2. Under **Bot Permissions**, select:
   - **Required**: `View Channels`, `Send Messages`, `Create Public Threads`, `Send Messages in Threads`, `Manage Webhooks`, `Add Reactions`, `Read Message History`.
   - **Optional**: `Manage Messages`, `Manage Roles` (only needed for `@Agent` role sync).
3. Open the generated URL to authorize the bot. If `Manage Roles` is enabled, place the bot's role above any agent roles it manages in **Server Settings -> Roles**.

### 3. Obtain `human_user_id` and `discord_channel_id`

Enable **Developer Mode** under **User Settings -> Advanced**, then right-click to copy your User ID (`[discord].human_user_id` — only this user can trigger agents and approve actions) and target Channel ID (`[[seed_channels]].discord_channel_id`). Additional channels can be bound anytime in the WebUI (**Channels**).

## Running the Hub

Authenticate any CLI runtimes you plan to use (`agy`, `codex`, `claude`, `kimi`, `pi`, etc.) under the same OS user running the daemon:

```bash
cp config.example.toml config.toml
chmod 600 config.toml
# Fill in bot_token, human_user_id, webui_token, and app_root
./bin/cordloom -config config.toml
```

| Key | Description |
| --- | --- |
| `[discord].bot_token` | Discord Bot token. |
| `[discord].human_user_id` | Your Discord User ID (sole user allowed to trigger tasks and approve actions). |
| `[server].webui_addr` | WebUI listen address (default `127.0.0.1:8787`; use a private/Tailscale IP in production). |
| `[server].webui_token` | WebUI login token. |
| `[server].app_root` | Application data root (default `./data`; manages `workspaces/`, `db/cordloom.db`, and `logs/`, each individually overridable). |
| `[server.worker_tokens]` | Optional per-node tokens for remote `cordloom worker` nodes. |

## Running Remote Workers

Configure a node token in the Hub's `config.toml`:

```toml
[server.worker_tokens]
gpu-box = "replace-with-a-random-secret"
```

Start the Worker on the remote host via a config file (recommended; supports multiple `[[workers]]` blocks to attach to multiple Hubs) or CLI flags:

```bash
# Option A: Config file (recommended)
cp worker.example.toml worker.toml
chmod 600 worker.toml
./bin/cordloom -config worker.toml

# Option B: CLI flags
CORDLOOM_WORKER_TOKEN="replace-with-a-random-secret" \
./bin/cordloom worker \
  --hub ws://100.64.0.1:8787/api/worker/ws \
  --node gpu-box \
  --name "GPU Box" \
  --workspace-root /opt/cordloom/workspaces
```

Workers automatically advertise available CLI runtimes and concurrency caps to the Hub, making them selectable in **Channels** and **Agents**.

## Permission Modes

| Mode | Behavior |
| --- | --- |
| `plan` | Read-only. File edits and mutating shell/git commands are blocked even with `!bypass on`; direct API + MCP exposes only `readonly_tools`. |
| `accept-edits` | Permits file edits inside the workspace; shell and other sensitive actions require approval. |
| `auto` | Runtime actions run without per-step approval; non-readonly MCP tools still require approval. |

## MCP Tool Servers (direct API runtimes)

`openai`, `anthropic`, and `gemini` agents can mount `stdio` or Streamable HTTP MCP servers declared in `config.toml`:

```toml
[mcp]
connect_parallelism = 4   # max concurrent connects per turn
idle_timeout_sec = 300    # idle connection TTL (negative disables pooling)
max_connections = 32      # connection pool cap

[[mcp.servers]]
name = "filesystem"
transport = "stdio"
command = "npx"
args = ["-y", "@modelcontextprotocol/server-filesystem", "/var/lib/cordloom/workspaces"]
# scope = "agent"        # default per-session isolation; use "global" only for stateless servers
# no_reuse = true        # disable pooling for stateful servers
```

## Parallel Task Graphs & Automated Verification

### Parallel Task Graphs (DAG dispatch)

Alongside serial `handoff`, agents can fan work out into a dependency graph via the structured `dispatch` action:

```action
{"action":"dispatch","summary":"parallel build","dispatch":{"auto_report":true,"tasks":[
  {"id":"backend","agent":"executor","goal":"Implement backend API and tests","deps":[]},
  {"id":"frontend","agent":"executor","goal":"Implement frontend view and tests","deps":[]},
  {"id":"review","agent":"reviewer","goal":"Review changes against acceptance criteria","deps":["backend","frontend"]}
]}}
```

- Each task runs in its own isolated git worktree (reusing gitignored `node_modules`/`.venv` dependency directories) and isolated session, merging results in topological order on completion.
- While a task graph runs, cordloom maintains and updates a **single live progress board** in place inside the original Discord thread (no extra configuration or commands required):
  - **Task status & dependency waiting**: Shows each task's state—waiting on upstream dependencies, queued, running, in review, completed, failed, skipped, or cancelled—and summarizes counts by status (task-level progress only, without exact completion percentages).
  - **Running activity**: Displays recent activity and elapsed time for active tasks so you can see which subtasks are moving forward.
  - **Review & rework**: When per-task review is enabled, reflects the review stage and any rework retry rounds when a reviewer requests changes.
  - **Cleanup on finish**: Automatically cleans up the temporary progress board once the graph finishes, fails, or is cancelled to avoid clutter, leaving only the final summary or handoff result in the thread.
- With `"auto_report": true`, a fully green graph that passes required verification closes and reports automatically without waking the planner again; any task failure, a `TASK_FAILED: <reason>` marker, or a merge conflict preserves the workspace and hands control back to the planner.
- Cancel an active graph anytime with `!stop` or `!reset`. For full dependency layouts, task details, and run logs, open **WebUI → Thread → Runs** and inspect the **Assignment Tree** and **Task Board** views.

### Automated Verification

Configure trusted test/build commands per channel in **WebUI → Channels** or `config.toml` (admin-only; agents cannot inject commands):

```toml
[[seed_channels.verify_tasks]]
name = "tests"
command = "go test ./..."
enabled = true
timeout_sec = 300
trigger = "handoff"   # "handoff" (default) | "always"
required = false      # true: blocks auto-push and final acceptance until green on current version
```

Tasks run automatically on code handoffs and DAG integration, deduplicated by workspace version, with summaries posted to Discord and the WebUI.

## Managed Local Worktrees & Storage Management

### Managed Local Worktree Isolation (Optional)

By default, plain local directories and commit-less Git repositories continue running in direct directory mode (`local_worktree_enabled = false`), while committed Git repositories use native Git worktree isolation.

You can opt in to **managed local worktree isolation** per channel in **WebUI → Channels** (or `local_worktree_enabled = true` under `[[seed_channels]]` in `config.toml`):

- Each thread works in an isolated local snapshot worktree sharing a managed local object store without touching the original directory or its `.git`.
- Sensitive files, dependencies, caches, and build outputs are excluded automatically, and local managed worktrees never configure a remote or auto-push branches.
- To apply committed changes back to the original folder, open **WebUI → Storage Management**, click **Preview Syncback**, review the diff and any conflict warnings, and explicitly confirm. External edits in the original directory are protected and block overwrite.
- Older remote Workers that do not support managed local worktrees are explicitly rejected instead of silently falling back to direct mode; upgrade the Worker before enabling the toggle.

### Storage Management & Safe Dependency Cleanup

Open **WebUI → Storage Management** to view per-node disk capacity, category usage, and per-thread reclaimable space across the Hub and online Workers:

- Dependency cleanup covers only confirmed rebuildable, Git-ignored, untracked independent dependency directories inside clean managed worktrees.
- Shared dependency links, original project directories, running/queued threads, active task graphs, pending approvals, dirty workspaces, and unverifiable states are automatically protected.
- Both cleanup and syncback require a server-generated preview and explicit confirmation, and re-check live status before executing to avoid races.

## Auto-update

Cordloom watches official GitHub **Stable Releases** by default. Manage it under **WebUI → Settings → Version & Update**, or set cold-start defaults in `config.toml`:

```toml
[update]
enabled = true
check_interval_min = 30   # 5–1440 minutes
channel = "stable"
```

- **Signed verification**: Only platform binaries matching an ed25519-signed `SHA256SUMS.txt` manifest are accepted; pre-releases, downgrades, and unsigned builds are refused.
- **Idle-gated rolling upgrades**: After an idle window with zero in-flight work, online Workers upgrade first, followed by an atomic Hub swap; Discord messages arriving during the freeze are staged and replayed after restart.
- **Automatic rollback**: If a new build fails its startup health check, cordloom rolls back to the previous binary and restores the pre-upgrade SQLite backup if needed.
- **Worker options**: Set `auto_update = false` (detect-only) or a custom `state_dir` under `[[workers]]` in `worker.toml`.
- **First migration (v0.3.x → v0.4.0+)**: Re-run `install.sh` once to upgrade manually (older Workers are safely deferred in mixed fleets); every release afterward updates automatically.

## Operations

- **Logging**: Configure `[log]` (`format`: `text`/`json`/`logfmt`, `level`); common secrets are redacted automatically. Per-run logs live under `log_dir/<run_id>.log`.
- **Crash recovery**: After an unclean exit, unfinished runs are marked `interrupted`, pending approvals `cancelled`, and unconsumed messages are surfaced in Discord.
- **Worktree cleanup**: Remove stale worktrees with `git worktree remove --force <path>` followed by `git worktree prune` rather than deleting directories directly.
- **Context management**: Tune the session context budget and rebuild window under **WebUI → Settings → Context Management** (`session_context_budget_chars`, default 120000, `0` disables proactive scrolling; `session_rebuild_history_chars` default 8000 and `session_rebuild_history_msgs` default 20), and optionally enable AI summary compression (`session_summary_*`). Budgets are character estimates, not exact tokens; changes apply to subsequent turns.
  - Rebuild windows are bounded by the history character/message limits. Unread human instructions are delivered in order in batches; only a single instruction too large to fit blocks the turn rather than being truncated.
  - AI summaries are checked only during session rebuilds and only fold read history that has exited the raw window; once the trigger is reached, history is compressed in batches. Failures keep the previous summary and continue plain rolling rebuilds; with no prior summary, the rebuild uses only the raw window and history outside it is invisible to the agent. Summaries send the history to the selected backend, incurring extra cost and leaving the machine; credentials are resolved by that backend's configuration.
  - **Summary backend** (`session_summary_source`): `api` (default) sends history to a paid provider runtime (`session_summary_provider` = openai/anthropic/gemini, optional `session_summary_model`). `runtime` instead runs a stateless, tool-less summarizer on an execution node: `session_summary_runtime` picks an installed CLI runtime (claude/codex/pi/acp/devin/opencode/kimi — only those whose CLI binary is present *and* whose tool isolation is confirmed are advertised), `session_summary_node` selects the target (`thread` = follow the thread's bound node, `local` = Hub, or a worker node ID), and `session_summary_model` optionally pins a model the node advertises. A node advertises per-runtime input budgets via `/api/nodes` (`summary_runtimes`); when isolation cannot be guaranteed the runtime is simply not advertised, and unavailable/offline/old-worker targets skip the summary instead of falling back to another node, runtime, or the paid API path. Each node runs at most one summary at a time; busy or failed calls keep the previous summary and the coverage cursor.
  - `!reset` cancels active batches, clears session and summary state, and ignores pre-reset messages.
- **Git co-author attribution**: Toggle **Add Cordloom as co-author** under **WebUI → Settings → Git Commit Attribution** (disabled by default; stored via `/api/settings` key `git_co_author_enabled` as `"1"`/`"0"`). When enabled, it only affects new commits, preserves the original author, and appends the fixed trailer `Co-Authored-By: Cordloom <371207117+Cordloom-Bot@users.noreply.github.com>`. No email or token is required, and GitHub Contributors graph attribution is not guaranteed.

## License

Licensed under the [GNU General Public License v3.0](./LICENSE).
