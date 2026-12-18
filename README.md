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

`cordloom` is a Go daemon that connects Discord channels and threads to local or remote coding agents. It compiles to a single binary with an embedded WebUI and SQLite storage, and is tuned to run on 1 GB RAM Linux hosts.

## Overview

- **Channel-to-workspace mapping**: Messages sent in a bound Discord channel automatically create a thread, initialize an isolated git worktree, and dispatch the configured agent.
- **Multi-agent collaboration**: Supports multiple agents in the same server (e.g. Planner, Reviewer, Executor) with independent webhook identities and optional Discord `@Role` synchronization.
- **Multi-machine Hub + Worker mode**: Run a single Hub connected to Discord and attach `cordloom worker` processes on additional hosts. Channels can be bound to `local` or any remote worker node.
- **Runtime support**: Integrates with CLI agents (`agy acp`, `codex`, `claude`, `devin`, `opencode`, `kimi acp`, `pi --mode rpc`) as well as direct OpenAI, Anthropic, and Gemini APIs with MCP tool servers (`stdio` and Streamable HTTP).
- **Progress tracking and approvals**: Streams tool call history, duration, and recent output into Discord, flags tools with no output for over 2 minutes, and routes sensitive operations through Discord/WebUI approval prompts.
- **Read-only `plan` enforcement**: Agents in `plan` mode are blocked from modifying files or running mutating shell/git commands at the runtime and approval layer, including when `!bypass on` is active.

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

Each channel binds to an execution node (`local` or a worker ID). Threads remain pinned to the node assigned at creation time so that their worktree, git diff, attachments, and runtime session stay on the same host.

## Build and Test

Requirements: Go 1.26+, Node.js 20+.

```bash
npm --prefix web ci
make build   # Build web/ into internal/webui/static, then compile bin/cordloom
make test    # Run typecheck, vitest, go vet, and go test -race
```

The WebUI is embedded into the binary via `//go:embed all:static` in `internal/webui/server.go`. After changing frontend code, run `make build` (or `npm --prefix web run build` first) before compiling the Go binary.

## Discord Bot Setup

### 1. Create an Application and Obtain `bot_token`

1. Open the [Discord Developer Portal](https://discord.com/developers/applications) and create a **New Application**.
2. Navigate to the **Bot** tab.
3. Click **Reset Token** and copy the token to `[discord].bot_token` in `config.toml`.
4. Disable **Public Bot** to restrict installation to your own servers.
5. Under **Privileged Gateway Intents**, enable **Message Content Intent** (required to read message content) and save changes.

### 2. Invite the Bot to Your Server

1. Navigate to **OAuth2 -> URL Generator**.
2. Under **Scopes**, select `bot`.
3. Under **Bot Permissions**, select:
   - Required: `View Channels`, `Send Messages`, `Create Public Threads`, `Send Messages in Threads`, `Manage Webhooks`, `Add Reactions`, `Read Message History`.
   - Optional: `Manage Messages`, `Manage Roles` (required only for automatic `@Agent` role synchronization).
4. Open the generated URL in a browser, select your server, and authorize.

### 3. Obtain `human_user_id` and `discord_channel_id`

1. In Discord, open **User Settings -> Advanced** and enable **Developer Mode**.
2. Right-click your profile and select **Copy User ID**. Set this value as `[discord].human_user_id`. Only this user is permitted to trigger agents and approve operations.
3. Right-click the target text channel (e.g. `#dev-agents`) and select **Copy Channel ID**. Set this value as `[[seed_channels]].discord_channel_id`.
   - For private channels, explicitly grant the bot (or its role) access under **Edit Channel -> Permissions**.

### 4. Configure Role Hierarchy (Optional)

If `Manage Roles` is enabled for `@Agent` role sync, open **Server Settings -> Roles** and place the bot's role above any agent roles it manages.

### 5. Bind Additional Channels

Once the Hub is running, channels can be added or updated from the WebUI (**Channels** view), including repository paths and target execution nodes. Sending a message (or mentioning an agent) in a bound channel starts a new thread.

## Running the Hub

Ensure that any CLI runtimes you intend to use (`agy`, `codex`, `claude`, `kimi`, `pi`, etc.) are authenticated under the same OS user running the daemon.

```bash
cp config.example.toml config.toml
chmod 600 config.toml
# Configure bot_token, human_user_id, webui_token, and app_root

./bin/cordloom -config config.toml
```

### Configuration Overview

| Key | Description |
| --- | --- |
| `[discord].bot_token` | Discord Bot token from the Developer Portal. |
| `[discord].human_user_id` | Your Discord User ID. Only this user can trigger agents and approve operations. |
| `[server].webui_addr` | WebUI listen address (default `127.0.0.1:8787`; bind to a private or Tailscale IP in production). |
| `[server].webui_token` | Access token required to log in to the WebUI. |
| `[server].app_root` | Application data root (default `./data`). Automatically creates `workspaces/` (git worktrees), `db/cordloom.db` (SQLite database), and `logs/` (per-run logs). Each path can still be overridden individually via `workspace_root`, `db_path`, and `log_dir`. |
| `[server.worker_tokens]` | Optional per-node tokens for remote `cordloom worker` connections. |

### Linux Systemd Installation

Install directly without cloning the repository (automatically downloads the matching Release binary and verifies its SHA256 checksum):

```bash
# System-wide service installed under /opt/cordloom (runs as your sudo user by default)
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash

# Non-root user service installed under ~/.local/share/cordloom
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | bash -s -- --user

# Remote Worker node (initializes [[workers]] template)
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash -s -- --worker

# Uninstall service (keeps data directory)
curl -fsSL https://cordloom.n1ghtw1nd.com/install.sh | sudo bash -s -- --uninstall
```

Or run `./deploy/install.sh` directly from a local clone (uses `./bin/cordloom` when present).

Deployment notes:
- Keep `config.toml` (`0600`) and the database directory outside `workspaces/`.
- On 1 GB RAM Linux hosts, the generated system service includes `MemoryHigh=768M`, `MemoryMax=950M`, and `OOMPolicy=continue` (see [`deploy/cordloom.service`](./deploy/cordloom.service)). Configuring 1-2 GB of swap is recommended.
- The unit runs `cordloom __supervise` as its main process: systemd owns supervisor liveness (`Restart=always`) while the supervisor owns the daemon child — version swaps, startup-crash rollback, hang kills and health commits all happen inside the service account with no `systemctl` privileges. To migrate an existing install, re-run `install.sh` (it rewrites the unit) or edit `ExecStart` to `__supervise --root=<install-dir> -- <original args>` plus `Restart=always`, then `systemctl daemon-reload` and restart the unit.

## Running Remote Workers

Configure per-node tokens in the Hub's `config.toml`:

```toml
[server.worker_tokens]
gpu-box = "replace-with-a-random-secret"
```

Start a Worker on the remote host using either a **config file** or **CLI flags**:

**Option A: Config file (recommended; supports multiple `[[workers]]` blocks to connect one Worker process to multiple Hubs, and works directly with `deploy/install.sh --config worker.toml`)**

```bash
cp worker.example.toml worker.toml
chmod 600 worker.toml
# Configure one or more [[workers]] blocks (hub, token, node, name, workspace_root)

./bin/cordloom -config worker.toml
# Or explicitly (CLI flags can override fields when a single worker entry is configured):
./bin/cordloom worker -config worker.toml
```

**Option B: CLI flags**

```bash
CORDLOOM_WORKER_TOKEN="replace-with-a-random-secret" \
./bin/cordloom worker \
  --hub ws://100.64.0.1:8787/api/worker/ws \
  --node gpu-box \
  --name "GPU Box" \
  --workspace-root /opt/cordloom/workspaces
```

Workers automatically report installed CLI runtimes, protocol version, and capability flags (workspace-task RPC, verification exec, `max_concurrent`) to the Hub. Remote nodes can then be assigned to channels in **Channels** and selected for model probing in **Agents**. Cap the worker's own execution slots with `max_concurrent` in `[[workers]]` or `--max-concurrent` — the effective per-node limit is the smaller of that and the Hub's `max_concurrent_runs`.

## Permission Modes

| Mode | Behavior |
| --- | --- |
| `plan` | Read-only. File modifications and mutating shell/git commands are denied even with `!bypass on`. For direct API + MCP, only tools listed in `readonly_tools` are exposed. |
| `accept-edits` | Permits file edits within the workspace; shell and other sensitive operations require approval (`pi` maps to `--tools read,write,edit,grep,find,ls`). |
| `auto` | Runtime actions execute without per-step approval (`pi` uses its default toolset). Non-readonly MCP tools still require approval in all modes. |

## MCP Tool Servers (direct API runtimes)

`openai`/`anthropic`/`gemini` agents can mount MCP servers declared in `config.toml` (`[mcp.servers]`, `stdio` or Streamable HTTP). Connections and tool discovery are pooled and reused across turns; servers connect in parallel (bounded by `connect_parallelism`) and a single server's failure never blocks the others.

```toml
[mcp]
connect_parallelism = 4   # max concurrent connects per turn
idle_timeout_sec = 300    # pooled connection idle TTL; negative disables reuse
max_connections = 32      # pooled connection cap

[[mcp.servers]]
name = "filesystem"
transport = "stdio"
command = "npx"
args = ["-y", "@modelcontextprotocol/server-filesystem", "/var/lib/cordloom/workspaces"]
# no_reuse = true        # opt out of pooling for stateful servers
```

Pool semantics: entries are keyed by effective connection config (endpoint, args, resolved credentials — rotation invalidates) plus an isolation scope. Default `scope = "agent"` pools per logical session (agent + workspace + permission mode + thread + runtime session), so server-side session state never crosses agents, workspaces, threads, permission contexts, or session rebuilds (`!reset` gets a fresh boundary while turns of one session keep reusing); `scope = "global"` shares one connection and is only for servers declared stateless; `no_reuse = true` forces a fresh connection per turn. Idle connections are reclaimed after `idle_timeout_sec`, the connection cap evicts the oldest idle entry and reclaims overflow as soon as leases release, `tools/list_changed` refreshes discovery on the live connection, and a transport failure evicts the entry so the next turn reconnects (the failed call is never retried). Turn cancellation does not kill pooled connections; daemon shutdown drains the pool.

## Process Warm-up and Resident Sessions (CLI runtimes)

`agy acp`/`devin`/`opencode`/`kimi acp`/`pi --mode rpc` sessions keep resident subprocesses across turns. On top of that, each runtime keeps a total of up to `max_warm_procs` (default 1 when unset, `0` disables, managed via the `max_warm_procs` setting) pre-spawned, session-less processes across all scopes — keyed per workspace for ACP, per workspace+mode+system-prompt for Pi (pi bakes those into argv). The next `EnsureSession`/session-resume consumes a warm process and skips exec + protocol initialize, moving cold-start cost off the turn's critical path. Warm processes never send prompts, run tools, or incur model cost; unused ones are reaped after `acp_idle_timeout_min` and all are closed on shutdown.

`claude` runs fully resident: one `claude -p --input-format stream-json` process per session serves sequential turns over stdin JSONL (the Agent SDK transport), so turns after the first skip CLI startup entirely. The conversation survives idle eviction, cancellation, and permission/model changes through `--resume <session_id>` respawns; `--permission-mode` startup flags keep approval semantics identical. `codex` intentionally stays on per-turn `codex exec`: its only resident transports (`app-server`, `exec-server`) are experimental with no stable third-party contract (see `internal/runtime/codex.go`).

## Automated Verification (Workflow Runner)

Channels can define verification tasks — tests, builds, static checks — that run automatically and in parallel with the reviewer turn whenever an executor hands off code changes. Tasks never occupy an agent execution slot, so review latency is unchanged; results are persisted per workspace version and summarized back to the thread without spending model turns.

Configure per channel in **WebUI → Channels → 自动化验证任务**, or seed via `config.toml`:

```toml
[[seed_channels.verify_tasks]]
name = "tests"
command = "go test ./..."
enabled = true
timeout_sec = 300        # 0 = default 300s
trigger = "handoff"      # "handoff" (default) | "always"
required = false         # true: blocks auto-push until it passes on the current version
max_concurrent = 0       # 0 = runner bound (verify_max_concurrent, default 4)
```

Behavior notes:

- Commands come only from trusted admin configuration (config file or WebUI channel settings) — agent replies and repository content can never inject executable commands. The `plan` role stays read-only.
- Verification runs on the thread's bound execution node (local Hub or a remote Worker); old workers that do not support `workspace.exec` report an explicit error instead of executing on the Hub.
- Results are deduplicated by workspace version + task config: re-handoffs on an unchanged tree reuse prior successes; any workspace change produces a fresh version and fresh runs.
- Statuses: `success` / `failed` / `timeout` / `cancelled` / `interrupted` / `error`. Run records (status, duration, exit code, sanitized output tail) are visible in **WebUI → thread → 执行记录 → 自动化验证**, and batch summaries are posted to the Discord thread.
- `required` tasks gate auto-push and final acceptance: pushing is skipped with an explanatory message until every required task has passed on the current workspace version. The human keeps the final decision.

## Parallel Task Graphs (DAG dispatch)

Agents can fan work out into a dependency graph in a single turn via the structured `dispatch` action — the serial `handoff` flow is unchanged and remains the default. A dispatch is only honored when it is an explicit, well-formed action block; malformed or ambiguous graphs are rejected wholesale before anything runs.

```action
{"action":"dispatch","summary":"三路并行","dispatch":{"tasks":[
  {"id":"analyze","agent":"规划者","goal":"分析影响面","deps":[]},
  {"id":"tests","agent":"审查者","goal":"设计测试方案","deps":[]},
  {"id":"implement","agent":"执行者","goal":"实现方案","deps":["analyze","tests"]}
]}}
```

Semantics:

- **Validation (all-or-nothing):** unique non-empty task ids, non-empty goals, every `agent` must resolve to an enabled agent with a runtime on at least one online node (thread-bound tasks additionally require availability on the thread's node; `"node":"auto"` or an explicit id opts into cross-node scheduling), every `deps` entry must reference another task in the same graph, self-dependencies and cycles are rejected, and graphs are capped at 16 tasks. Any violation rejects the entire graph with a system message explaining why.
- **Access classes are derived, never declared:** tasks assigned to `plan`-mode agents are read-only and may run in parallel with each other; every other task is write-class.
- **Isolated worktrees (git workspaces):** when the thread workspace is a git repository, every task — reads included — runs inside a managed `git worktree` on a generated `dag-*` branch rooted at the parent's committed HEAD (no re-clone, no model-supplied paths). Independent write tasks therefore run in parallel; dependent tasks start from a tree that already merges their write dependencies' branches in topological order, so they see real prerequisite artifacts. Non-git workspaces and older workers degrade explicitly to the shared parent workspace, where the P2-1 read/write exclusion still applies.
- **Artifacts:** each successful write task commits its changes on its own branch; the base SHA, branch, workspace path, result SHA, and a bounded change summary are persisted per task.
- **Integration:** when the graph completes, succeeded write branches merge in deterministic topological order inside a separate managed integration worktree (shared ancestors are never reintroduced). The channel's enabled verification tasks re-run on the merged tree — a success recorded for a different version is never reused — and only then is the parent fast-forwarded, and only while it is clean and its HEAD has not drifted. Conflicts, dirty parents, HEAD drift, crashes, and verification failures all stop auto-integration: the integration worktree and task branches are preserved for humans, nothing is force-pushed or auto-resolved, and per-task `integration_status` plus a conflict/file report feeds back to the coordinator. Daemon restart sweeps only provably clean orphaned worktrees; dirty or conflicted ones are kept.
- **Scheduling:** a task starts only after all its dependencies succeed. A failed or cancelled task marks its dependents `skipped` while independent branches keep running; when every task is terminal the graph closes once and the coordinator gets a single bounded aggregation (per-task status, executor, duration, result head, error, integration report) as a normal turn.
- **Isolation:** each task gets its own runtime session scope and message cursor — same-agent tasks never share a session — and each model call counts against the thread turn budget. Tasks never close the thread, end the batch, or trigger final push.
- **Resources:** task turns use the same node execution slots as serial turns (`max_concurrent_runs`, further bounded by each node's advertised `max_concurrent`), so `1` degrades to plain serialization without deadlock; the coordinating turn holds no slot while the graph runs.
- **Cross-node assignment:** every task records its node decision before starting — `assigned_node`, human-readable `assign_reason`, a capability snapshot, assignment time, and a lease. By default a task is pinned to the thread's bound node (the workspace, approvals, and verification all live there). A task may opt into scheduling with `"node":"auto"` in the dispatch spec, or pin an explicit node id; `auto` prefers the workspace node when capable and otherwise picks the least-loaded capable node (active slots → in-flight DAG tasks → stable node id). Only online nodes advertising the agent's runtime and the workspace-task RPC qualify — old workers without the capability handshake are excluded rather than silently downgraded onto the Hub. Write tasks always stay on the workspace node because their result branches are consumed by graph integration there. Assignment failures (offline node, missing runtime, incapable worker, write task aimed at a foreign node) fail the task with an explicit reason surfaced to the coordinator.
- **Node loss:** when a worker disconnects, its `running` tasks become `outcome_unknown` (the turn may have produced side effects — never auto-migrated or replayed) and its `assigned`-but-unstarted read tasks are requeued for reassignment, capped at 3 migration attempts before `awaiting_human`. Write tasks never auto-migrate. Daemon restart follows the same rule: running tasks recover as `outcome_unknown`, never-started tasks as `cancelled`. Recovery is manual: verify the remote state, then `!confirm` to mark the unknown turn handled and re-dispatch the graph — `!retry` does not replay DAG sub-tasks as serial turns (their goal, dependencies, and isolated workspace cannot be reconstructed, and their agent may only exist on a foreign node), and `!reset` never lifts the `outcome_unknown` guard by itself. The WebUI exposes the same per-task detail.
- **Control:** `!stop`/`!reset`/shutdown cancel the whole graph and its in-flight turns; on daemon restart, orphaned graphs are cancelled (running tasks are not blindly replayed). Human messages sent during execution are recorded and handled by the coordinator after aggregation — commands still work immediately.
- **Visibility:** graphs, per-task status/deps/timing/results are persisted in SQLite and shown in **WebUI → thread → 任务图**; each task also records a normal run entry.

## Auto-update

Cordloom watches the official GitHub **Stable Releases** and upgrades itself — Hub first rolling its Workers, then swapping its own binary — with no manual steps once a v0.4.0+ build is installed. Configure it under **WebUI → Settings → Version & Update** (the sidebar also shows the live version and an "updating" badge).

### How an upgrade runs

1. **Check** — every `check_interval_min` (default 30 minutes, WebUI-adjustable 5–1440, persisted in SQLite) the daemon queries the latest stable release. `cordloom --version` prints the injected version, commit, platform, and build date.
2. **Verify & stage** — a candidate must match this platform's asset name, carry a valid `SHA256SUMS.txt` entry, and have a manifest signed by the project's embedded ed25519 release key. Unsigned, tampered, pre-release, or downgrade candidates are refused; failures back off exponentially (up to 24 h). Verified payloads are staged under `<db_dir>/updates/` (Hub) or the worker `state_dir`.
3. **Idle gate** — the Hub installs only after the activity probe reports zero in-flight work (turns, execs, approvals, remote RPCs, unconsumed human messages) continuously for the idle window (**60 s** default). Any activity resets the window; work arriving mid-drain aborts the switch and resumes normally.
4. **Worker roll first** — capable Workers upgrade BEFORE the Hub so the fleet never splits across a half-applied roll: each node is paused, drained, authorized over `update_coord`, downloads/verifies/installs through its own pipeline, restarts, reconnects, and proves readiness (version match + idle status + no hold). Offline, old, disabled, or busy workers are deferred — never forced — and a worker failure aborts the Hub's own switch. Workers re-prove authorization (enabled flag, pending identity, deadline, live coordination connection, no release tombstone) inside the installer's final pre-swap guard, so a release during backup/staging still aborts before any binary mutation.
5. **Hub switch** — inside the install lock the payload is re-hashed and the signed manifest re-verified; the SQLite DB is backed up for conditional restore, the stable launch entry (`<root>/cordloom`) is swapped atomically, and the process hands off to the respawn supervisor — `cordloom __supervise` under systemd, or the standalone supervisor for plain binaries.
6. **Health window & commit** — the new version must boot, bind, and stay healthy for the health window (**45 s**, max 3 observed boots). Commit clears the upgrade journal and lifts the write freeze; Discord inbound messages staged during the freeze are replayed and queued work resumes automatically.
7. **Rollback** — a target that crashes before readiness, hangs past the startup timeout, or fails the health window is rolled back automatically: the failed version is suppressed (never retried until a newer release appears), the previous binary is re-linked, and a `rolled_back` entry lands in the update audit log shown in Settings.

### WebUI

**Settings → Version & Update** shows the on/off switch, check interval, last/next check times, the pending target, the live idle countdown, per-node update state (Hub + every Worker: version, target, capability, coordination phase, block reason), and the audit history — checks, downloads, switches, failures, and rollbacks.

During an upgrade a lightweight banner tracks the pipeline (check → verified download → idle window → per-node roll → Hub restart → reconnect). If the backend restarts, the page reconnects by itself and reloads **once** when the backend version or frontend bundle changed — restoring the tab, channel, thread, sub-tab, and unsent composer drafts from `sessionStorage` (no credentials are persisted). A fast restart that finishes entirely between two polls is still caught by the version comparison.

### Configuration

`config.toml` `[update]` holds cold-start defaults; WebUI settings override them at runtime:

```toml
[update]
enabled = true              # default; WebUI can override at runtime
check_interval_min = 30     # clamped to 5–1440
channel = "stable"          # only "stable" is supported
```

- **Enabled**: on by default; disabling stops automatic checks *and* auto-install of already-downloaded builds — including mid-roll (the Hub aborts remaining nodes and workers drop their authorization). Manual "Check now" still works.
- **Cancel**: cancelling a pending update discards the staged payload; a release arriving while an install is in flight kills the authorization before the binary swap.

Worker entries (`[[workers]]` in `worker.toml`) accept two update keys:

- `auto_update` (default true): the worker's *local* authorization for coordinated upgrades. `false` keeps it detect-only — Hubs defer it instead of forcing an upgrade.
- `state_dir`: where the worker keeps update state (verified payloads, suppression). Defaults to a per-user cordloom directory, never inside `workspace_root`.

### Deployment modes

- **systemd system service** — `deploy/cordloom.service` runs `cordloom __supervise --root=/opt/cordloom -- -config /opt/cordloom/config.toml`: systemd owns supervisor liveness (`Restart=always`) while the supervisor owns the daemon child across version swaps, startup-crash rollbacks, hang kills, and health commits — all inside the service account with no `systemctl` privileges. `deploy/install.sh` generates this unit.
- **systemd user service** — `install.sh --user` installs under `~/.local/share/cordloom` with the same supervised entry.
- **Plain binary** — `cordloom -config config.toml` run directly auto-spawns the standalone respawn supervisor when an upgrade needs it.
- **Worker** — `cordloom worker` / `cordloom -config worker.toml` upgrades itself through the same verified pipeline when a Hub coordinates the roll; with no Hub it stays detect-only.

### First migration (v0.3.x → v0.4.0)

Auto-update cannot upgrade a build that lacks it — the **first** hop to v0.4.0+ is manual, once:

- Hub: re-run `deploy/install.sh` (it downloads the release, verifies the checksum, and rewrites the unit), or replace the binary and restart the service.
- Workers on v0.3.x have no update capability: Hubs report them as deferred and keep serving on the old version — the node protocol is additive, so mixed fleets keep working. Upgrade each worker manually (`install.sh --worker`) at your convenience.

From v0.4.0 onward every node self-updates.

### Data safety and recovery

- Before the swap the daemon takes a consistent SQLite backup; on boot the new version restores conditionally if it cannot open the upgraded DB.
- Inbound Discord messages arriving during the write freeze are staged durably and replayed after restart — nothing is lost and nothing is processed twice.
- The upgrade journal (`<root>/upgrades/`) is the source of truth across restarts: whichever version boots next commits a healthy target, rolls back a failed one, or aborts a half-finished install. A suppressed (crash-looping) version stays blocked until a newer release appears.
- Manual recovery: check **Settings → Version & Update → 最近事件** for the audit trail; `<root>/suppressed.json` lists versions blocked after failed upgrades (delete an entry to re-allow one); `<root>/upgrade.json` shows an in-flight transaction.

### Boundaries

- Only `stable` GitHub releases; pre-releases and downgrades are refused.
- Releases must be signed by the project release key (the public half is embedded in the binary — there is no user-facing "trust this key" option); unsigned artifacts are dev builds and never auto-update. Maintainers sign `SHA256SUMS.txt` with `deploy/signmanifest`.
- Auto-update replaces the binary only — it does not migrate `config.toml`, rewrite user data, or touch `workspace_root`.
- `cordloom --version` on a plain `go build` reports `dev` and never auto-updates; only release binaries participate.

## Operations

- **Logging**: Configured under `[log]` (`format`: `text`/`json`/`logfmt`, `level`: `debug`/`info`/`warn`/`error`). Common credentials are redacted in daemon logs. Per-run logs are stored in `log_dir/<run_id>.log` (`GET /api/runs/{id}/log?tail=N`).
- **Crash recovery**: On startup after an unclean exit, unfinished runs are marked `interrupted`, pending approvals are marked `cancelled`, and unconsumed messages are reported in Discord.
- **Worktree cleanup**: Remove stale git worktrees with `git worktree remove --force <path>` followed by `git worktree prune` rather than deleting directories directly.

## License

Licensed under the [GNU General Public License v3.0](./LICENSE).
