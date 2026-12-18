package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/discord"
	"cordloom/internal/logging"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/update"
	"cordloom/internal/version"
	"cordloom/internal/webui"
	"cordloom/internal/workspace"
)

// roleManagerProvider resolves the Discord role manager backing dc. It is a
// variable so tests can substitute a manager on the real startup path without
// a bot token.
var roleManagerProvider = func(dc *discord.Client) *discord.RoleManager {
	return dc.Roles()
}

func main() {
	os.Exit(run())
}

// run executes the daemon and returns the process exit code. It never calls
// os.Exit itself, so every failure after resource creation still runs the
// deferred store cleanup and the shutdown sequence below. A non-zero return
// keeps systemd Restart=on-failure working for startup failures too.
func run() int {
	return runWithArgs(os.Args[1:])
}

func runWithArgs(args []string) int {
	if len(args) > 0 && (args[0] == "--version" || args[0] == "-version" || args[0] == "version") {
		fmt.Println(version.String())
		return 0
	}
	if len(args) > 0 && args[0] == "worker" {
		return runWorker(args[1:])
	}
	if len(args) > 0 && args[0] == "__supervise" {
		return runSupervisor(args[1:])
	}
	fs := flag.NewFlagSet("cordloom", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	cfgPath := fs.String("config", "config.toml", "path to TOML config file")
	defaultRuntime := fs.String("default-runtime", "acp", "default runtime for seeded agents (acp|codex|claude|devin|opencode|kimi|pi|openai|anthropic|gemini|mock)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if config.IsWorkerConfig(*cfgPath) {
		return runWorker([]string{"-config", *cfgPath})
	}

	// Bootstrap logger for config-load failures; replaced by the configured
	// logger (with credential redaction) as soon as config is available.
	bootstrap, _ := logging.NewLogger(os.Stderr, "text", "info")

	cfg, err := config.Load(*cfgPath, bootstrap)
	if err != nil {
		bootstrap.Error("load config failed", "err", err)
		return 1
	}

	logger, err := logging.NewLoggerWithOptions(os.Stdout, logging.Options{
		Format: cfg.Log.Format,
		Level:  cfg.Log.Level,
		Color:  cfg.Log.Color,
	})
	if err != nil {
		bootstrap.Error("init logger failed", "err", err)
		return 1
	}
	slog.SetDefault(logger)
	ctx := context.Background()

	// P1-3 upgrade recovery runs before any subsystem starts: whichever
	// version boots next resolves the persisted transaction — commit a
	// healthy target via its deadline timer, roll back a failed one, or
	// abort a half-finished install. Doing it this early means even a
	// crash during store open still counts toward the boot budget.
	exePath, _ := os.Executable()
	installRoot := update.DetectInstallRoot(exePath)
	updInstaller := &update.Installer{Root: installRoot, TrustedDir: filepath.Join(filepath.Dir(cfg.Server.DBPath), "updates")}
	upgradeJournal := &update.Journal{Root: installRoot}
	upgradeSuppression, supErr := update.LoadSuppression(installRoot)
	if supErr != nil {
		logger.Error("upgrade suppression file unreadable; treating as empty", "component", "update", "err", supErr)
		upgradeSuppression = &update.Suppression{Root: installRoot, Failed: map[string]int64{}}
	}
	upgradeService := update.DetectService(ctx)
	curSpec := update.SpecForCurrent()
	launchSpec := update.StandaloneSpec{
		InstallRoot: installRoot,
		Args:        curSpec.Args,
		Env:         curSpec.Env,
		Dir:         curSpec.Dir,
	}
	var upgradeHold *update.UpgradeRecord
	bootOutcome, bootRec, bootErr := upgradeJournal.RecoverOnBoot(version.Version, update.HealthWindow, update.MaxHealthBoots)
	switch {
	case bootErr != nil:
		logger.Error("upgrade journal recovery failed", "component", "update", "err", bootErr)
	case bootOutcome == update.BootHold:
		upgradeHold = bootRec
		logger.Info("upgrade health window engaged",
			"component", "update", "to", bootRec.To, "boots", bootRec.Boots,
			"deadline_unix", bootRec.DeadlineAt)
	case bootOutcome == update.BootRollback:
		logger.Warn("upgrade target failed health checks; rolling back",
			"component", "update", "to", bootRec.To, "prev", bootRec.PrevVer, "boots", bootRec.Boots)
		// RollbackUpgrade is the single reliable path: it suppresses the
		// failed version FIRST, restores the launch entry, and only then
		// closes the journal. A RollbackTo failure keeps the journal so
		// the next boot — or the supervisor's budget check — retries;
		// failing this boot lets the service manager respawn and retry
		// instead of faking success or losing the recovery record.
		if rbErr := update.RollbackUpgrade(updInstaller, bootRec); rbErr != nil {
			logger.Error("upgrade rollback failed; journal kept for retry", "component", "update", "err", rbErr)
			return 1
		}
		managed := upgradeService.Kind == update.ServiceSystemdSystem ||
			upgradeService.Kind == update.ServiceSystemdUser ||
			upgradeService.Kind == update.ServiceLaunchd ||
			upgradeService.Kind == update.ServiceWindowsTask
		restarted := false
		if update.IsSupervised() {
			// The respawn supervisor re-resolves the (now restored)
			// launch entry on its next spawn — exiting IS the handoff.
			requestSelfStop()
			restarted = true
		} else if managed {
			if err := upgradeService.Restart(ctx); err == nil {
				restarted = true
			} else {
				logger.Warn("service restart for rollback failed", "component", "update", "err", err)
			}
		}
		if !restarted {
			switch {
			case managed && upgradeService.WillRespawnOnExit(ctx):
				// Restart=always: a clean exit respawns into the restored
				// version without any systemctl privilege.
				requestSelfStop()
			case managed:
				// Legacy unit that will not respawn on a clean exit:
				// fail this boot so on-failure-style policies retry the
				// (already journal-verified) restore instead of going
				// silently offline.
				logger.Error("rollback restart unconfirmed; exiting non-zero for manager retry",
					"component", "update", "unit", upgradeService.Unit)
				return 1
			default:
				if err := update.EnsureSupervisor(updInstaller, launchSpec, upgradeService); err != nil {
					logger.Error("rollback supervisor spawn failed", "component", "update", "err", err)
					return 1
				}
				requestSelfStop()
			}
		}
		return 0
	case bootOutcome == update.BootAbort:
		logger.Info("aborted incomplete upgrade transaction",
			"component", "update", "to", bootRec.To)
	}

	if err := os.MkdirAll(cfg.Server.LogDir, 0o755); err != nil {
		logger.Error("create log_dir failed", "component", "daemon", "err", err)
		return 1
	}

	st, err := store.Open(cfg.Server.DBPath)
	// Conditional restore (planner ruling): inside an upgrade health
	// window a database that cannot be opened is replaced by the
	// hash+integrity-verified pre-upgrade backup; the failed database and
	// its WAL/SHM sidecars are preserved under .failed-<ts> names. A
	// compatible database is always kept — migrations are additive.
	if err != nil && upgradeHold != nil && upgradeHold.BackupPath != "" {
		logger.Warn("store open failed during upgrade; attempting verified backup restore",
			"component", "update", "err", err, "backup", upgradeHold.BackupPath)
		if rerr := store.RestoreBackup(cfg.Server.DBPath, upgradeHold.BackupPath, upgradeHold.BackupSHA); rerr != nil {
			logger.Error("upgrade backup restore failed", "component", "update", "err", rerr)
		} else {
			logger.Warn("pre-upgrade database backup restored; failed database preserved alongside",
				"component", "update", "db", cfg.Server.DBPath)
			st, err = store.Open(cfg.Server.DBPath)
		}
	}
	if err != nil {
		logger.Error("open store failed", "component", "store", "err", err)
		return 1
	}
	// Post-open integrity check inside the health window: a database that
	// opens but fails quick_check gets the same restore treatment.
	if upgradeHold != nil {
		if qerr := st.QuickCheck(ctx); qerr != nil {
			logger.Error("store integrity check failed during upgrade; restoring backup",
				"component", "update", "err", qerr)
			_ = st.CheckpointAndClose()
			if rerr := store.RestoreBackup(cfg.Server.DBPath, upgradeHold.BackupPath, upgradeHold.BackupSHA); rerr != nil {
				logger.Error("upgrade backup restore failed", "component", "update", "err", rerr)
				return 1
			}
			st, err = store.Open(cfg.Server.DBPath)
			if err != nil {
				logger.Error("open store failed after backup restore", "component", "store", "err", err)
				return 1
			}
		}
	}
	defer func() {
		if err := st.CheckpointAndClose(); err != nil {
			logger.Error("close store failed", "component", "store", "err", err)
		}
	}()

	if err := st.SeedIfEmpty(ctx, cfg, *defaultRuntime); err != nil {
		logger.Error("seed db failed", "component", "store", "err", err)
		return 1
	}

	if bf, err := st.BackfillLegacyThreadNodes(ctx, cfg.Server.WorkspaceRoot); err != nil {
		logger.Error("backfill legacy thread nodes failed", "component", "store", "err", err)
		return 1
	} else if bf.TotalLegacy > 0 {
		logger.Info("backfilled legacy thread nodes",
			"component", "store",
			"total_legacy", bf.TotalLegacy,
			"assigned_local", bf.AssignedLocal,
			"left_unknown", bf.LeftUnknown,
		)
	}

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		logger.Error("startup recovery failed", "component", "store", "err", err)
		return 1
	}
	if rec.InterruptedRuns > 0 || rec.InterruptedWorkflowRuns > 0 || len(rec.CancelledApprovals) > 0 || len(rec.UnconsumedThreads) > 0 {
		logger.Info("recovered unfinished state",
			"component", "store",
			"interrupted_runs", rec.InterruptedRuns,
			"interrupted_workflow_runs", rec.InterruptedWorkflowRuns,
			"cancelled_approvals", len(rec.CancelledApprovals),
			"unconsumed_threads", len(rec.UnconsumedThreads),
		)
	}

	wsMgr := workspace.NewManager(cfg.Server.WorkspaceRoot)
	// Restart recovery for DAG task worktrees: remove only provably
	// clean trees; dirty/conflicted/unreadable ones are kept for humans.
	if removed, kept := wsMgr.SweepTaskWorktrees(ctx); removed+kept > 0 {
		logger.Info("swept dag task worktrees",
			"component", "workspace",
			"removed", removed,
			"kept", kept,
		)
	}
	coord := approval.NewCoordinator(st, nil)

	maxIdleFn := func() int {
		return st.GetSettingInt(context.Background(), "max_idle_acp_procs", cfg.Defaults.MaxIdleACPProcs)
	}
	idleTimeoutFn := func() time.Duration {
		mins := st.GetSettingInt(context.Background(), "acp_idle_timeout_min", cfg.Defaults.ACPIdleTimeoutMin)
		return time.Duration(mins) * time.Minute
	}
	approvalTimeoutFn := func() time.Duration {
		mins := st.GetSettingInt(context.Background(), "approval_timeout_min", cfg.Defaults.ApprovalTimeoutMin)
		return time.Duration(mins) * time.Minute
	}
	maxWarmFn := func() int {
		return st.GetSettingInt(context.Background(), "max_warm_procs", cfg.Defaults.WarmProcsDefault())
	}

	acpRT := runtime.NewACPRuntime(runtime.ACPOptions{
		Command:         "agy",
		Args:            []string{"acp"},
		Coordinator:     coord,
		MaxIdleProcs:    maxIdleFn,
		IdleTimeout:     idleTimeoutFn,
		ApprovalTimeout: approvalTimeoutFn,
		MaxWarmProcs:    maxWarmFn,
	})
	devinRT := runtime.NewACPRuntime(runtime.ACPOptions{
		Command:         "devin",
		Args:            []string{"acp"},
		ModeMap:         map[string]string{"plan": "plan", "accept-edits": "accept-edits", "auto": "bypass"},
		Coordinator:     coord,
		MaxIdleProcs:    maxIdleFn,
		IdleTimeout:     idleTimeoutFn,
		ApprovalTimeout: approvalTimeoutFn,
		MaxWarmProcs:    maxWarmFn,
	})
	opencodeRT := runtime.NewACPRuntime(runtime.ACPOptions{
		Command:         "opencode",
		Args:            []string{"acp"},
		ModeMap:         map[string]string{"plan": "plan", "accept-edits": "build", "auto": "build"},
		Coordinator:     coord,
		MaxIdleProcs:    maxIdleFn,
		IdleTimeout:     idleTimeoutFn,
		ApprovalTimeout: approvalTimeoutFn,
		MaxWarmProcs:    maxWarmFn,
	})
	kimiRT := runtime.NewACPRuntime(runtime.ACPOptions{
		Command:          "kimi",
		Args:             []string{"acp"},
		ModeMap:          map[string]string{"plan": "plan", "accept-edits": "default", "auto": "auto"},
		ThinkingConfigID: "thinking",
		// kimi acp ignores session/new _meta.systemPrompt.append (verified
		// against kimi 2.10.0); deliver role_prompt via first-turn prefix.
		PrefixInitPrompt: true,
		Coordinator:      coord,
		MaxIdleProcs:     maxIdleFn,
		IdleTimeout:      idleTimeoutFn,
		ApprovalTimeout:  approvalTimeoutFn,
		MaxWarmProcs:     maxWarmFn,
	})
	piRT := runtime.NewPiRuntime(runtime.PiOptions{
		Command:      "pi",
		Args:         []string{"--mode", "rpc"},
		MaxIdleProcs: maxIdleFn,
		IdleTimeout:  idleTimeoutFn,
		MaxWarmProcs: maxWarmFn,
	})
	codexRT := runtime.NewCodexRuntime("codex")
	claudeRT := runtime.NewClaudeRuntime(runtime.ClaudeOptions{
		Command:      "claude",
		MaxIdleProcs: maxIdleFn,
		IdleTimeout:  idleTimeoutFn,
	})
	mockRT := runtime.NewMockRuntime(nil)

	providerConfigFn := func(callCtx context.Context, provider string) runtime.ProviderConfig {
		all, _ := st.GetAllSettings(callCtx)
		var entry config.ProviderEntry
		switch provider {
		case "openai":
			entry = cfg.Providers.OpenAI
		case "anthropic":
			entry = cfg.Providers.Anthropic
		case "gemini":
			entry = cfg.Providers.Gemini
		}
		return runtime.ResolveProviderConfig(provider, all, runtime.ProviderConfig{
			APIKey:  entry.APIKey,
			BaseURL: entry.BaseURL,
		})
	}

	// Shared MCP connection pool for the direct API runtimes: connections and
	// tool discovery are reused across turns/providers, bounded by config.
	// idle_timeout_sec < 0 disables pooling (legacy per-turn connect/close).
	var mcpPool *runtime.MCPPool
	mcpIdleTimeout := time.Duration(0)
	if cfg.MCP.IdleTimeoutSec >= 0 {
		mcpPool = runtime.NewMCPPool(runtime.MCPPoolOptions{
			ConnectTimeout: 30 * time.Second,
			IdleTimeout:    time.Duration(cfg.MCP.IdleTimeoutSec) * time.Second,
			MaxConnections: cfg.MCP.MaxConnections,
		})
	} else {
		mcpIdleTimeout = -1
	}

	runtimes := map[string]runtime.Runtime{
		"acp":       acpRT,
		"codex":     codexRT,
		"claude":    claudeRT,
		"devin":     devinRT,
		"opencode":  opencodeRT,
		"kimi":      kimiRT,
		"pi":        piRT,
		"openai":    runtime.NewAPIRuntime(runtime.APIRuntimeOptions{Provider: "openai", ConfigFn: providerConfigFn, Coordinator: coord, ApprovalTimeout: approvalTimeoutFn, MCPServers: cfg.MCP.Servers, MCPConnectParallelism: cfg.MCP.ConnectParallelism, MCPIdleTimeout: mcpIdleTimeout, MCPMaxConnections: cfg.MCP.MaxConnections, MCPPool: mcpPool}),
		"anthropic": runtime.NewAPIRuntime(runtime.APIRuntimeOptions{Provider: "anthropic", ConfigFn: providerConfigFn, Coordinator: coord, ApprovalTimeout: approvalTimeoutFn, MCPServers: cfg.MCP.Servers, MCPConnectParallelism: cfg.MCP.ConnectParallelism, MCPIdleTimeout: mcpIdleTimeout, MCPMaxConnections: cfg.MCP.MaxConnections, MCPPool: mcpPool}),
		"gemini":    runtime.NewAPIRuntime(runtime.APIRuntimeOptions{Provider: "gemini", ConfigFn: providerConfigFn, Coordinator: coord, ApprovalTimeout: approvalTimeoutFn, MCPServers: cfg.MCP.Servers, MCPConnectParallelism: cfg.MCP.ConnectParallelism, MCPIdleTimeout: mcpIdleTimeout, MCPMaxConnections: cfg.MCP.MaxConnections, MCPPool: mcpPool}),
		"mock":      mockRT,
	}

	sharedWorkerTok := cfg.Server.EffectiveWorkerToken()
	if sharedWorkerTok != "" {
		if len(cfg.Server.WorkerTokens) > 0 {
			logger.Warn("legacy shared worker_token is configured alongside worker_tokens; only nodes not in worker_tokens may use it",
				"component", "node")
		} else if strings.TrimSpace(cfg.Server.WorkerToken) == "" {
			logger.Warn("worker auth falls back to webui_token; recommend configuring per-node [server.worker_tokens]",
				"component", "node")
		} else {
			logger.Warn("using shared worker_token for all workers; recommend configuring per-node [server.worker_tokens]",
				"component", "node")
		}
	}

	localNode := node.NewLocalNode(wsMgr, runtimes)
	nodeMgr := node.NewManagerWithAuth(localNode, coord, sharedWorkerTok, cfg.Server.WorkerTokens, logger)
	nodeMgr.AddOnNodeOnline(func(nodeID string) {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		nodeMgr.FlushPendingCleanups(cctx, st, nodeID)
	})
	go func() {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		nodeMgr.FlushPendingCleanups(cctx, st, node.LocalNodeID)
	}()

	sched := scheduler.New(st, runtimes, coord, nil, cfg.Server.LogDir)
	sched.SetLogger(logger)
	sched.SetWorkspaceManager(wsMgr)
	sched.SetNodeManager(nodeMgr)
	sched.SetWebUIPublicURL(cfg.Server.WebUIPublicURL)
	dc, err := discord.NewClient(cfg, st, wsMgr, sched, coord, logger)
	if err != nil {
		logger.Error("init discord failed", "component", "discord", "err", err)
		return 1
	}
	dc.SetNodeManager(nodeMgr)
	coord.SetNotifier(dc)
	sched.SetMessenger(dc)

	// A boot inside an upgrade health window holds ALL new business writes
	// (update draining) until the commit resolves the transaction —
	// install success is only confirmed after the new version stays
	// healthy. The commit timer itself is armed later, only after real
	// readiness is proven (store open+migrations, scheduler, Discord and
	// the HTTP listener) — see the post-Listen block below. A boot that
	// never reaches readiness cannot commit; the independent supervisor
	// owns the timeout-and-rollback decision.
	if upgradeHold != nil {
		sched.SetUpdateDraining(true)
	}

	if err := dc.Start(); err != nil {
		logger.Error("start discord gateway failed", "component", "discord", "err", err)
		_ = dc.Close()
		return 1
	}
	// Replay human messages staged during a previous freeze window once
	// writes are admitted again (post-commit, or immediately on a normal
	// or rolled-back boot). Dedup by discord_msg_id makes overlap safe.
	go dc.RunFrozenDrain(ctx)
	roleMgr := roleManagerProvider(dc)

	// Update any cancelled approval prompts & notify threads with unconsumed human messages.
	for _, app := range rec.CancelledApprovals {
		_ = dc.UpdateApprovalPrompt(ctx, app.ThreadID, app.DiscordMsgID, app.ActionDesc, "cancelled")
	}
	for _, th := range rec.UnconsumedThreads {
		_ = dc.SendSystemMessage(ctx, th, "daemon 已重启恢复：检测到重启前存在尚未处理的人类消息，正在尝试自动续接；若长时间无响应请重新发送指令。")
	}
	// Re-drive persisted-but-unconsumed human messages instead of making the
	// user resend them — covers crashes and version-switch restarts alike.
	// Each candidate goes through the normal follow-up path, so routing and
	// mention semantics match a live message; discord_msg_id dedup makes
	// gateway redelivery harmless.
	sched.ResumeUnconsumedHumanWork(ctx)

	webSrv := webui.NewServer(cfg.Server.WebUIAddr, cfg.Server.WebUIToken, cfg.Server.LogDir, st, sched, coord, logger)
	webSrv.SetWorkspaceManager(wsMgr)
	webSrv.SetNodeManager(nodeMgr)
	webSrv.SetProviderConfigResolver(providerConfigFn)
	webSrv.SetModelDiscoverer(runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{
		ProviderConfigFn: providerConfigFn,
	}))
	if roleMgr != nil {
		webSrv.SetRoleManager(roleMgr)
	}

	// Auto-update manager: periodic release checks + verified downloads,
	// then the P1-1 idle gate. The gate only reports readiness — the actual
	// version switch stays disabled until the P1-2 installer lands. The
	// activity probe aggregates every busy signal: scheduler turns/queues/
	// pending chains/DAG engines, persisted runs/DAG/workflow/approvals/
	// unconsumed messages, Discord outbound sends and remote RPCs. Warm
	// runtimes and MCP connections hold no work and are not counted.
	updProbe := update.CombineProbes(
		func(context.Context) (map[string]int, error) { return sched.InFlightCounts(), nil },
		func(pctx context.Context) (map[string]int, error) {
			c, err := st.ActivityCounts(pctx)
			if err != nil {
				return nil, err
			}
			return map[string]int{
				"runs":               c.Runs,
				"task_graphs":        c.TaskGraphs,
				"dag_tasks":          c.DagTasks,
				"workflow_runs":      c.WorkflowRuns,
				"pending_approvals":  c.PendingApprovals,
				"unconsumed_threads": c.UnconsumedThreads,
			}, nil
		},
		func(context.Context) (map[string]int, error) {
			if n := dc.PendingOutbound(); n > 0 {
				return map[string]int{"discord_outbound": n}, nil
			}
			return nil, nil
		},
		func(context.Context) (map[string]int, error) {
			if n := dc.PendingInbound(); n > 0 {
				return map[string]int{"discord_inbound": n}, nil
			}
			return nil, nil
		},
		func(context.Context) (map[string]int, error) {
			if n := wsMgr.InFlight(); n > 0 {
				return map[string]int{"workspace_ops": n}, nil
			}
			return nil, nil
		},
		func(context.Context) (map[string]int, error) {
			if n := nodeMgr.InFlightWork(); n > 0 {
				return map[string]int{"remote_rpc": n}, nil
			}
			return nil, nil
		},
	)
	var updMgr *update.Manager
	updMgr, updErr := update.NewManager(update.Options{
		Store:              st,
		Dir:                filepath.Join(filepath.Dir(cfg.Server.DBPath), "updates"),
		DefaultEnabled:     cfg.Update.AutoEnabled(),
		DefaultIntervalMin: cfg.Update.CheckIntervalMin,
		Logger:             logger,
		ActivityProbe:      updProbe,
		Switch: &update.SwitchHooks{
			BeginDrain: func(context.Context) error {
				sched.SetUpdateDraining(true)
				return nil
			},
			EndDrain: func() {
				sched.SetUpdateDraining(false)
				// Work persisted/queued while draining was never admitted;
				// resume it through the normal follow-up paths.
				sched.ResumeUnconsumedHumanWork(context.Background())
				sched.ResumePendingChains()
			},
			// P1-2/P1-3 + P2-1: workers roll FIRST through the same
			// verified pipeline, coordinated per-node (pause → hold →
			// drain → worker-side check/install/restart → reconnect
			// version verify). The Hub switches last so mixed-version
			// fleets keep working on the additive node protocol. A
			// worker upgrade FAILURE aborts this switch — the fleet
			// never splits across a half-applied roll; deferred nodes
			// (offline/old/disabled/busy) are reported, not forced.
			Switch: func(sctx context.Context, p update.PendingInfo) error {
				reports, rollErr := sched.RollNodeUpgrade(sctx, scheduler.NodeUpgradeOptions{
					TargetVersion: p.Version,
					// The roll can wait many minutes across nodes; a
					// disable flip, pending cancel/replace or newly
					// arrived human work must stop coordinating
					// FURTHER nodes and release the current one's
					// authorization so normal scheduling resumes.
					// Nodes already past the install handoff finish
					// safely on their own.
					Abort: func(actx context.Context) string {
						en, err := updMgr.EnabledStrict()
						if err != nil || !en {
							return "auto-update disabled"
						}
						cur := updMgr.PendingSnapshot()
						if cur == nil {
							return "pending update cancelled"
						}
						if cur.Version != p.Version || cur.SHA256 != p.SHA256 || cur.Path != p.Path {
							return "pending update changed"
						}
						// UnconsumedThreads is zero at roll start (the
						// idle gate required full quiet) — any positive
						// count is human work that arrived mid-roll.
						if c, err := st.ActivityCounts(actx); err == nil && c.UnconsumedThreads > 0 {
							return "new human work arrived"
						}
						return ""
					},
				})
				for _, r := range reports {
					logger.Info("worker roll outcome",
						"component", "update", "node_id", r.NodeID,
						"outcome", r.Outcome, "detail", r.Detail)
				}
				if rollErr != nil {
					return fmt.Errorf("worker rolling upgrade: %w", rollErr)
				}
				// The roll can take minutes; a disable flipped mid-roll
				// must still stop THIS hub's own switch. Workers that
				// already upgraded are safe — the additive node protocol
				// keeps old-Hub/new-worker fleets working, and any
				// still-pending worker authorization re-checks
				// EnabledStrict before installing.
				if en, enErr := updMgr.EnabledStrict(); enErr != nil || !en {
					return fmt.Errorf("auto-update disabled during worker roll")
				}
				return switchVersion(sctx, p, upgradeDeps{
					mgr:            updMgr,
					inst:           updInstaller,
					journal:        upgradeJournal,
					svc:            upgradeService,
					spec:           launchSpec,
					gate:           sched,
					st:             st,
					probe:          updProbe,
					currentVersion: version.Version,
					log:            logger,
				})
			},
		},
		Suppression: upgradeSuppression,
	})
	updCtx, updCancel := context.WithCancel(context.Background())
	defer updCancel()
	if updErr != nil {
		logger.Warn("auto-update disabled: init failed", "component", "update", "err", updErr)
	} else {
		go updMgr.Run(updCtx)
		webSrv.SetUpdateManager(updMgr)
	}

	// Listen binds synchronously: "daemon ready" is only emitted after the
	// socket is confirmed bound, so a port conflict reports failure instead
	// of a premature ready line. Listen/Serve failures propagate to a
	// non-zero exit through the same cleanup sequence as signal shutdown.
	webErr := make(chan error, 1)
	exitCode := 0
	if ln, err := webSrv.Listen(); err != nil {
		logger.Error("webui server failed", "component", "webui", "err", err)
		exitCode = 1
	} else {
		logger.Info("daemon ready",
			"component", "daemon",
			"webui_addr", cfg.Server.WebUIAddr,
		)
		// Upgrade readiness proof for the independent supervisor: written
		// only after store open+migrations, scheduler/Discord startup AND
		// the HTTP listener is bound — the supervisor verifies the version
		// inside matches the journal's target before trusting the boot.
		if rf := os.Getenv(update.ReadyFileEnv); rf != "" {
			if err := update.WriteReadyFile(rf, version.Version); err != nil {
				logger.Warn("publish upgrade readiness failed", "component", "update", "err", err)
			}
		}
		// Readiness proven (store, scheduler, Discord, HTTP listener):
		// arm the upgrade commit timer NOW. The deadline is absolute, so
		// a slow-but-successful boot commits immediately; a boot that
		// never got here cannot commit at all — the supervisor's
		// startup-timeout + crash budget owns that decision.
		if upgradeHold != nil {
			go runUpgradeCommitTimer(upgradeHold, &update.Journal{Root: installRoot}, sched, logger)
		}
		// Kick off the startup role reconciliation only after the listener is
		// bound: a port conflict must not trigger Discord role mutations. The
		// pass is asynchronous, gated by role_sync_enabled inside, and tracked
		// by the RoleManager lifecycle for bounded shutdown.
		if roleMgr != nil {
			roleMgr.SubmitAutoSync()
		}
		go func() {
			webErr <- webSrv.Serve(ln)
		}()

		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		defer signal.Stop(sigCh)

		select {
		case sig := <-sigCh:
			logger.Info("received shutdown signal", "component", "daemon", "signal", sig.String())
		case err := <-webErr:
			if err != nil {
				logger.Error("webui server failed", "component", "webui", "err", err)
			} else {
				logger.Error("webui server stopped unexpectedly", "component", "webui")
			}
			exitCode = 1
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Shut down every subsystem; a single failure must not skip the rest.
	if updErr == nil {
		updMgr.Shutdown()
	}
	sched.Shutdown(shutCtx)
	nodeMgr.Shutdown()
	acpRT.Shutdown()
	devinRT.Shutdown()
	opencodeRT.Shutdown()
	kimiRT.Shutdown()
	piRT.Shutdown()
	claudeRT.Shutdown()
	if mcpPool != nil {
		mcpPool.Close()
	}
	if err := webSrv.Shutdown(shutCtx); err != nil {
		logger.Warn("webui shutdown failed", "component", "webui", "err", err)
	}
	// Stop accepting and bounded-wait for role sync passes before Discord and
	// the store close, so they cannot touch the Discord API or SQLite during
	// shutdown.
	if roleMgr != nil {
		roleMgr.Shutdown(5 * time.Second)
	}
	if err := dc.Close(); err != nil {
		logger.Warn("discord close failed", "component", "discord", "err", err)
	}

	// If the webui goroutine had not reported yet (signal path), collect its
	// final error now that Shutdown has run.
	select {
	case err := <-webErr:
		if err != nil && exitCode == 0 {
			logger.Error("webui server failed", "component", "webui", "err", err)
			exitCode = 1
		}
	default:
	}

	logger.Info("cordloom shutdown complete", "component", "daemon", "exit_code", exitCode)
	return exitCode
}

func normalizeHubWSURL(raw string) string {
	u := strings.TrimSpace(raw)
	if strings.HasPrefix(u, "https://") {
		u = "wss://" + strings.TrimPrefix(u, "https://")
	} else if strings.HasPrefix(u, "http://") {
		u = "ws://" + strings.TrimPrefix(u, "http://")
	}
	if !strings.Contains(u, "/api/worker/ws") {
		u = strings.TrimRight(u, "/") + "/api/worker/ws"
	}
	return u
}

func runWorker(args []string) int {
	host, _ := os.Hostname()
	fs := flag.NewFlagSet("cordloom worker", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	cfgPath := fs.String("config", "", "Optional TOML config file with [[workers]] or [worker] section")
	hubURL := fs.String("hub", "", "Hub WebUI/WebSocket URL (e.g. ws://100.64.0.1:8787/api/worker/ws)")
	token := fs.String("token", "", "Worker auth token (or CORDLOOM_WORKER_TOKEN env)")
	nodeID := fs.String("node", host, "Unique worker node ID (must not be 'local')")
	nodeName := fs.String("name", "", "Human-readable node display name (defaults to --node)")
	wsRoot := fs.String("workspace-root", "./workspaces", "Local workspace root for worktrees")
	maxIdleACP := fs.Int("max-idle-acp", 1, "Maximum idle ACP subprocesses")
	acpIdleMin := fs.Int("acp-idle-timeout", 10, "Idle ACP timeout in minutes")
	approvalMin := fs.Int("approval-timeout", 5, "Approval timeout in minutes")
	maxConc := fs.Int("max-concurrent", 0, "Node execution-slot ceiling advertised to the Hub (0 = Hub default)")
	logFormat := fs.String("log-format", "text", "Log format (text|json|logfmt)")
	logLevel := fs.String("log-level", "info", "Log level (debug|info|warn|error)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })

	logColor := "auto"
	var specs []config.WorkerConfig
	if strings.TrimSpace(*cfgPath) != "" {
		bootstrap, _ := logging.NewLogger(os.Stderr, "text", "info")
		wcfg, err := config.LoadWorker(*cfgPath, bootstrap)
		if err != nil {
			bootstrap.Error("load worker config failed", "err", err)
			return 1
		}
		specs = wcfg.EffectiveWorkers()
		if !explicit["log-format"] && wcfg.Log.Format != "" {
			*logFormat = wcfg.Log.Format
		}
		if !explicit["log-level"] && wcfg.Log.Level != "" {
			*logLevel = wcfg.Log.Level
		}
		if wcfg.Log.Color != "" {
			logColor = wcfg.Log.Color
		}
	}

	if len(specs) == 0 {
		specs = []config.WorkerConfig{{
			Hub:             *hubURL,
			Token:           *token,
			Node:            *nodeID,
			Name:            *nodeName,
			WorkspaceRoot:   *wsRoot,
			MaxIdleACP:      *maxIdleACP,
			ACPIdleTimeout:  *acpIdleMin,
			ApprovalTimeout: *approvalMin,
			MaxConcurrent:   *maxConc,
		}}
	} else if len(specs) == 1 {
		if explicit["hub"] {
			specs[0].Hub = *hubURL
		}
		if explicit["token"] {
			specs[0].Token = *token
		}
		if explicit["node"] {
			specs[0].Node = *nodeID
		}
		if explicit["name"] {
			specs[0].Name = *nodeName
		}
		if explicit["workspace-root"] {
			specs[0].WorkspaceRoot = *wsRoot
		}
		if explicit["max-idle-acp"] {
			specs[0].MaxIdleACP = *maxIdleACP
		}
		if explicit["acp-idle-timeout"] {
			specs[0].ACPIdleTimeout = *acpIdleMin
		}
		if explicit["approval-timeout"] {
			specs[0].ApprovalTimeout = *approvalMin
		}
		if explicit["max-concurrent"] {
			specs[0].MaxConcurrent = *maxConc
		}
	}

	logger, err := logging.NewLoggerWithOptions(os.Stdout, logging.Options{
		Format: *logFormat,
		Level:  *logLevel,
		Color:  logColor,
	})
	if err != nil {
		logger, _ = logging.NewLogger(os.Stderr, "text", "info")
	}
	slog.SetDefault(logger)

	// Process-wide update fleet: state store, verified-switch pipeline,
	// boot-time journal recovery and the hub-coordination endpoint. It
	// exists BEFORE the node.Worker objects so every hub connection in
	// this process shares one upgrade authority and one busy registry.
	fleet, fleetExit := setupWorkerFleet(context.Background(), args, specs, logger)
	if fleetExit >= 0 {
		return fleetExit
	}

	envToken := os.Getenv("CORDLOOM_WORKER_TOKEN")
	workers := make([]*node.Worker, 0, len(specs))
	for i := range specs {
		s := specs[i]
		if strings.TrimSpace(s.Hub) == "" {
			logger.Error("missing required --hub flag (or [[workers]].hub in config file)", "component", "worker")
			for _, w := range workers {
				w.Shutdown()
			}
			return 2
		}
		if strings.TrimSpace(s.Token) == "" {
			s.Token = envToken
		}
		if strings.TrimSpace(s.Node) == "" {
			s.Node = host
		}
		if strings.TrimSpace(s.WorkspaceRoot) == "" {
			s.WorkspaceRoot = "./workspaces"
		}
		if s.MaxIdleACP <= 0 {
			s.MaxIdleACP = 1
		}
		if s.ACPIdleTimeout <= 0 {
			s.ACPIdleTimeout = 10
		}
		if s.ApprovalTimeout <= 0 {
			s.ApprovalTimeout = 5
		}
		if s.MaxConcurrent < 0 {
			s.MaxConcurrent = 0
		}
		hubWS := normalizeHubWSURL(s.Hub)
		w, err := node.NewWorker(node.WorkerConfig{
			HubURL:          hubWS,
			Token:           s.Token,
			NodeID:          s.Node,
			NodeName:        s.Name,
			WorkspaceRoot:   s.WorkspaceRoot,
			MaxIdleACPProcs: s.MaxIdleACP,
			MaxWarmProcs:    s.MaxWarmProcs,
			ACPIdleTimeout:  time.Duration(s.ACPIdleTimeout) * time.Minute,
			ApprovalTimeout: time.Duration(s.ApprovalTimeout) * time.Minute,
			MaxConcurrent:   s.MaxConcurrent,
			Logger:          logger.With("hub", hubWS),
			Version:         version.Version,
			Shared:          fleet.shared,
			Updater:         fleet,
		})
		if err != nil {
			logger.Error("init worker failed", "component", "worker", "hub", hubWS, "err", err)
			for _, prev := range workers {
				prev.Shutdown()
			}
			return 1
		}
		fleet.addWorker(w)
		workers = append(workers, w)
		logger.Info("worker starting",
			"component", "worker",
			"node_id", s.Node,
			"hub", hubWS,
			"workspace_root", s.WorkspaceRoot,
		)
	}
	defer func() {
		for _, w := range workers {
			w.Shutdown()
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fleet.run(ctx)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		sig := <-sigCh
		logger.Info("worker received shutdown signal", "component", "worker", "signal", sig.String())
		cancel()
	}()

	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func(worker *node.Worker) {
			defer wg.Done()
			_ = worker.Run(ctx)
		}(w)
	}
	wg.Wait()
	logger.Info("worker shutdown complete", "component", "worker")
	return 0
}
