package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"cordloom/internal/config"
	_ "modernc.org/sqlite"
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agents (
    id           TEXT PRIMARY KEY,
    name         TEXT NOT NULL UNIQUE,
    avatar_url   TEXT NOT NULL DEFAULT '',
    role_prompt  TEXT NOT NULL,
    runtime      TEXT NOT NULL,
    model        TEXT NOT NULL DEFAULT '',
    effort       TEXT NOT NULL DEFAULT '',
    mode         TEXT NOT NULL,
    api_base_url TEXT NOT NULL DEFAULT '',
    api_key      TEXT NOT NULL DEFAULT '',
    enabled      INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS agent_roles (
    role_id    TEXT PRIMARY KEY,
    agent_id   TEXT NOT NULL,
    guild_id   TEXT NOT NULL DEFAULT '',
    role_name  TEXT NOT NULL DEFAULT '',
    managed    INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_agent_roles_agent_id ON agent_roles(agent_id);

CREATE TABLE IF NOT EXISTS channels (
    id                 TEXT PRIMARY KEY,
    discord_channel_id TEXT NOT NULL UNIQUE,
    name               TEXT NOT NULL DEFAULT '',
    default_agent_id   TEXT NOT NULL,
    node_id            TEXT NOT NULL DEFAULT 'local',
    webhook_url        TEXT NOT NULL DEFAULT '',
    repo_url               TEXT NOT NULL DEFAULT '',
    repo_path              TEXT NOT NULL DEFAULT '',
    local_worktree_enabled INTEGER NOT NULL DEFAULT 0,
    copy_files             TEXT NOT NULL DEFAULT '',
    setup_cmd          TEXT NOT NULL DEFAULT '',
    auto_push_branch   INTEGER NOT NULL DEFAULT 0,
    channel_prompt     TEXT NOT NULL DEFAULT '',
    turn_budget        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS threads (
    id                TEXT PRIMARY KEY,
    channel_id        TEXT NOT NULL,
    discord_thread_id TEXT NOT NULL UNIQUE,
    title             TEXT NOT NULL,
    workspace_path    TEXT NOT NULL,
    workspace_type    TEXT NOT NULL,
    branch_name       TEXT NOT NULL DEFAULT '',
    base_ref          TEXT NOT NULL DEFAULT '',
    node_id           TEXT NOT NULL DEFAULT '',
    status            TEXT NOT NULL,
    turn_budget       INTEGER NOT NULL,
    turns_used        INTEGER NOT NULL DEFAULT 0,
    reset_seq         INTEGER NOT NULL DEFAULT 0,
    cancel_seq        INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS thread_git_reports (
    thread_id    TEXT NOT NULL,
    head_sha     TEXT NOT NULL,
    reported_at  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(thread_id, head_sha)
);

CREATE TABLE IF NOT EXISTS thread_git_pushes (
    thread_id  TEXT NOT NULL,
    head_sha   TEXT NOT NULL,
    pushed_at  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(thread_id, head_sha)
);

CREATE TABLE IF NOT EXISTS thread_push_retries (
    thread_id      TEXT PRIMARY KEY,
    token          TEXT NOT NULL UNIQUE,
    discord_msg_id TEXT NOT NULL DEFAULT '',
    head_sha       TEXT NOT NULL DEFAULT '',
    run_id         TEXT NOT NULL DEFAULT '',
    created_at     INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS thread_batches (
    id             TEXT PRIMARY KEY,
    thread_id      TEXT NOT NULL,
    goal           TEXT NOT NULL DEFAULT '',
    scope          TEXT NOT NULL DEFAULT '',
    acceptance     TEXT NOT NULL DEFAULT '',
    owner_agent_id TEXT NOT NULL DEFAULT '',
    status         TEXT NOT NULL DEFAULT 'active',
    progress       TEXT NOT NULL DEFAULT '',
    progress_at    INTEGER NOT NULL DEFAULT 0,
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_thread_batches_thread ON thread_batches(thread_id, status, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS task_graphs (
    id                   TEXT PRIMARY KEY,
    thread_id            TEXT NOT NULL,
    coordinator_agent_id TEXT NOT NULL DEFAULT '',
    status               TEXT NOT NULL DEFAULT 'active',
    summary              TEXT NOT NULL DEFAULT '',
    base_sha             TEXT NOT NULL DEFAULT '',
    auto_report          INTEGER NOT NULL DEFAULT 0,
    verify_tasks         TEXT NOT NULL DEFAULT '[]',
    created_at           INTEGER NOT NULL,
    updated_at           INTEGER NOT NULL,
    aggregated_at        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_task_graphs_thread ON task_graphs(thread_id, status, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS dag_tasks (
    graph_id    TEXT NOT NULL,
    id          TEXT NOT NULL,
    thread_id   TEXT NOT NULL,
    goal        TEXT NOT NULL DEFAULT '',
    agent_id    TEXT NOT NULL DEFAULT '',
    agent_name  TEXT NOT NULL DEFAULT '',
    agent_pool  TEXT NOT NULL DEFAULT '[]',
    access      TEXT NOT NULL DEFAULT 'write',
    deps        TEXT NOT NULL DEFAULT '[]',
    status      TEXT NOT NULL DEFAULT 'pending',
    result      TEXT NOT NULL DEFAULT '',
    run_id      TEXT NOT NULL DEFAULT '',
    error       TEXT NOT NULL DEFAULT '',
    reviewer_agent_id TEXT NOT NULL DEFAULT '',
    max_retries       INTEGER NOT NULL DEFAULT 0,
    retry_count       INTEGER NOT NULL DEFAULT 0,
    review_feedback   TEXT NOT NULL DEFAULT '',
    pause_checkpoint  TEXT NOT NULL DEFAULT '',
    verify_tasks      TEXT NOT NULL DEFAULT '[]',
    base_sha        TEXT NOT NULL DEFAULT '',
    task_branch     TEXT NOT NULL DEFAULT '',
    workspace_path  TEXT NOT NULL DEFAULT '',
    result_sha      TEXT NOT NULL DEFAULT '',
    change_summary  TEXT NOT NULL DEFAULT '',
    integration_status TEXT NOT NULL DEFAULT '',
    node_hint       TEXT NOT NULL DEFAULT '',
    assigned_node   TEXT NOT NULL DEFAULT '',
    assign_reason   TEXT NOT NULL DEFAULT '',
    node_snapshot   TEXT NOT NULL DEFAULT '',
    assigned_at     INTEGER NOT NULL DEFAULT 0,
    lease_owner     TEXT NOT NULL DEFAULT '',
    lease_expires_at INTEGER NOT NULL DEFAULT 0,
    migrate_attempts INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL,
    started_at  INTEGER NOT NULL DEFAULT 0,
    finished_at INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (graph_id, id)
);
CREATE INDEX IF NOT EXISTS idx_dag_tasks_thread ON dag_tasks(thread_id, status);
CREATE INDEX IF NOT EXISTS idx_dag_tasks_graph ON dag_tasks(graph_id, status);

CREATE TABLE IF NOT EXISTS messages (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id      TEXT NOT NULL,
    author_type    TEXT NOT NULL,
    author_id      TEXT NOT NULL,
    kind           TEXT NOT NULL,
    content        TEXT NOT NULL,
    discord_msg_id TEXT UNIQUE,
    created_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_thread_id ON messages(thread_id, id);

CREATE TABLE IF NOT EXISTS sessions (
    agent_id           TEXT NOT NULL,
    thread_id          TEXT NOT NULL,
    runtime_session_id TEXT NOT NULL DEFAULT '',
    prompt_hash        TEXT NOT NULL DEFAULT '',
    last_seen_msg_id   INTEGER NOT NULL DEFAULT 0,
    mem_hash           TEXT NOT NULL DEFAULT '',
    batch_stable       TEXT NOT NULL DEFAULT '',
    batch_prog         TEXT NOT NULL DEFAULT '',
    turns              INTEGER NOT NULL DEFAULT 0,
    updated_at         INTEGER NOT NULL DEFAULT 0,
    context_chars      INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (agent_id, thread_id)
);

CREATE TABLE IF NOT EXISTS session_summaries (
    agent_id     TEXT NOT NULL,
    thread_id    TEXT NOT NULL,
    summary_text TEXT NOT NULL DEFAULT '',
    covered_upto INTEGER NOT NULL DEFAULT 0,
    epoch        INTEGER NOT NULL DEFAULT 0,
    updated_at   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (agent_id, thread_id)
);

CREATE TABLE IF NOT EXISTS runs (
    id             TEXT PRIMARY KEY,
    thread_id      TEXT NOT NULL,
    agent_id       TEXT NOT NULL,
    trigger_msg_id INTEGER NOT NULL DEFAULT 0,
    is_repair      INTEGER NOT NULL DEFAULT 0,
    status         TEXT NOT NULL,
    action         TEXT NOT NULL DEFAULT '',
    error_msg      TEXT NOT NULL DEFAULT '',
    started_at     INTEGER NOT NULL DEFAULT 0,
    ended_at       INTEGER NOT NULL DEFAULT 0,
    duration_ms    INTEGER NOT NULL DEFAULT 0,
    token_usage    TEXT NOT NULL DEFAULT '',
    log_path       TEXT NOT NULL DEFAULT '',
    batch_id       TEXT NOT NULL DEFAULT '',
    metrics_json   TEXT NOT NULL DEFAULT '',
    dispatch_phase    TEXT NOT NULL DEFAULT '',
    outcome_cause     TEXT NOT NULL DEFAULT '',
    outcome_node      TEXT NOT NULL DEFAULT '',
    outcome_lost_conn TEXT NOT NULL DEFAULT '',
    boundary_covered  INTEGER
);

CREATE TABLE IF NOT EXISTS approvals (
    id             TEXT PRIMARY KEY,
    run_id         TEXT NOT NULL,
    thread_id      TEXT NOT NULL,
    action_desc    TEXT NOT NULL,
    risk_level     TEXT NOT NULL,
    status         TEXT NOT NULL,
    discord_msg_id TEXT NOT NULL DEFAULT '',
    created_at     INTEGER NOT NULL,
    decided_at     INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_approvals_discord_msg_id ON approvals(discord_msg_id);
CREATE INDEX IF NOT EXISTS idx_threads_updated_id ON threads(updated_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_runs_started_id ON runs(started_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_runs_thread_started_id ON runs(thread_id, started_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_approvals_created_id ON approvals(created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_approvals_thread_created_id ON approvals(thread_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_approvals_status_created_id ON approvals(status, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_approvals_thread_status_created_id ON approvals(thread_id, status, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS pending_cleanups (
    id             TEXT PRIMARY KEY,
    thread_id      TEXT NOT NULL,
    node_id        TEXT NOT NULL,
    workspace_path TEXT NOT NULL,
    workspace_type TEXT NOT NULL,
    last_error     TEXT NOT NULL DEFAULT '',
    attempts       INTEGER NOT NULL DEFAULT 0,
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pending_cleanups_node_id ON pending_cleanups(node_id, created_at);

CREATE TABLE IF NOT EXISTS workflow_runs (
    id                TEXT PRIMARY KEY,
    thread_id         TEXT NOT NULL,
    channel_id        TEXT NOT NULL DEFAULT '',
    task_name         TEXT NOT NULL,
    config_hash       TEXT NOT NULL DEFAULT '',
    workspace_version TEXT NOT NULL DEFAULT '',
    node_id           TEXT NOT NULL DEFAULT '',
    status            TEXT NOT NULL,
    exit_code         INTEGER NOT NULL DEFAULT 0,
    duration_ms       INTEGER NOT NULL DEFAULT 0,
    output_tail       TEXT NOT NULL DEFAULT '',
    trigger           TEXT NOT NULL DEFAULT '',
    agent_run_id      TEXT NOT NULL DEFAULT '',
    batch_id          TEXT NOT NULL DEFAULT '',
    created_at        INTEGER NOT NULL,
    started_at        INTEGER NOT NULL DEFAULT 0,
    finished_at       INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_workflow_runs_thread ON workflow_runs(thread_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_workflow_runs_version ON workflow_runs(thread_id, workspace_version, task_name);

CREATE TABLE IF NOT EXISTS update_events (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    ts      INTEGER NOT NULL,
    kind    TEXT NOT NULL,
    version TEXT NOT NULL DEFAULT '',
    detail  TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_update_events_ts ON update_events(ts DESC, id DESC);

-- thread_outcomes records the freeze marker captured when a thread
-- entered 'outcome_unknown': the highest message id visible at freeze
-- time, the freeze timestamp, and the disconnect attribution (cause,
-- implicated node, lost connection generation) used by automatic
-- node-reconnect recovery. The head marker proves no human
-- !stop/!reset boundary landed after the freeze; frozen_at scopes which
-- DAG tasks belong to THIS freeze; cause/cause_node/lost_conn prove the
-- freeze was actually caused by a node disconnect (vs an online runtime
-- ambiguity that must stay manual); wake_* persist the resolved
-- recovery note and pending wake so unlock and wake are atomic and
-- recoverable across restarts. wake_claim_* bind the consumed wake to
-- the exact run and note message that claimed it (a stale turn can
-- never consume a newer wake), and wake_dispatch_at marks the point of
-- no return after which a crash means the recovery turn may have
-- executed — startup recovery re-arms only claims that never reached
-- it and treats later ones as outcome-unknown instead of replaying.
-- The runs row carries the matching structured proof: dispatch_phase
-- records how far the request provably got ('pre_wire' = never sent,
-- 'sent' = on the wire, '' = unproven/legacy) and outcome_* persist the
-- trusted freeze attribution written atomically with an
-- outcome_unknown completion, so startup recovery never has to guess
-- delivery or disconnect causes from error text.
CREATE TABLE IF NOT EXISTS thread_outcomes (
    thread_id        TEXT PRIMARY KEY,
    head             INTEGER NOT NULL DEFAULT 0,
    frozen_at        INTEGER NOT NULL DEFAULT 0,
    cause            TEXT NOT NULL DEFAULT '',
    cause_node       TEXT NOT NULL DEFAULT '',
    lost_conn        TEXT NOT NULL DEFAULT '',
    cause_kind       TEXT NOT NULL DEFAULT '',
    cause_ref        TEXT NOT NULL DEFAULT '',
    wake_pending     INTEGER NOT NULL DEFAULT 0,
    wake_agent_id    TEXT NOT NULL DEFAULT '',
    wake_note_msg_id INTEGER NOT NULL DEFAULT 0,
    wake_notice      TEXT NOT NULL DEFAULT '',
    wake_claim_run_id   TEXT NOT NULL DEFAULT '',
    wake_claim_note_id  INTEGER NOT NULL DEFAULT 0,
    wake_dispatch_at    INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL
);
`

type Store struct {
	db                *touchDB
	dbPath            string
	verdictDir        string
	addedThreadNodeID bool
	// verdictLocks isolates durable online-verdict record writes per
	// run: recordOnlineVerdict holds only its run's stripe across the
	// atomic rename, while AutoResumeUnknownOutcome holds the stripes
	// of every 'outcome_unknown' run it would flip across the side-log
	// scan AND the auto_resumed commit — a verdict record can never
	// slip between the guard and the transition it protects, yet an
	// auto-resume parked on the SQLite connection or write lock never
	// blocks verdicts for unrelated runs. Stripes are always acquired
	// in ascending index order, so multi-stripe holders cannot
	// deadlock, and writers never hold a stripe while acquiring the
	// database connection.
	verdictLocks [verdictLockStripes]sync.Mutex
}

// Open initializes SQLite with WAL mode, busy timeout, foreign keys, 0700 dir, 0600 file, and MaxOpenConns(1).
func Open(dbPath string) (*Store, error) {
	isMemory := dbPath == ":memory:" || strings.HasPrefix(dbPath, "file::memory:")
	if !isMemory {
		dir := filepath.Dir(dbPath)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create db dir %s: %w", dir, err)
		}
		_ = os.Chmod(dir, 0o700)
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA foreign_keys=ON;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("exec %s: %w", p, err)
		}
	}

	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}
	addedNodeID, err := migrateColumns(db)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate schema: %w", err)
	}

	// Threads frozen before freeze markers existed get a best-effort
	// marker: head = current max message id, frozen_at = 0 (unbounded DAG
	// scoping). Rows are only inserted when missing so markers written by
	// real freeze transitions always win.
	now := time.Now().Unix()
	if _, err := db.Exec(`INSERT INTO thread_outcomes(thread_id, head, frozen_at, created_at, updated_at)
		SELECT t.id,
		       COALESCE((SELECT MAX(m.id) FROM messages m WHERE m.thread_id = t.id), 0),
		       0, ?, ?
		FROM threads t
		WHERE t.status = 'outcome_unknown'
		  AND NOT EXISTS (SELECT 1 FROM thread_outcomes o WHERE o.thread_id = t.id)
	`, now, now); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("backfill outcome markers: %w", err)
	}

	if !isMemory {
		_ = os.Chmod(dbPath, 0o600)
	}

	verdictDir := ""
	if !isMemory {
		verdictDir = dbPath + onlineVerdictDirSuffix
	}

	return &Store{db: &touchDB{DB: db}, dbPath: dbPath, verdictDir: verdictDir, addedThreadNodeID: addedNodeID}, nil
}

// QuickCheck runs PRAGMA quick_check — a fast integrity scan used by the
// upgrade path to decide whether the live database is compatible enough
// to keep or must be replaced by the verified backup.
func (s *Store) QuickCheck(ctx context.Context) error {
	var res string
	if err := s.db.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&res); err != nil {
		return err
	}
	if strings.TrimSpace(res) != "ok" {
		return fmt.Errorf("sqlite quick_check: %s", res)
	}
	return nil
}

// HumanMessageExists reports whether a human message with this Discord
// message ID is already persisted — the dedup check for staged frozen
// inbound records replayed after an upgrade or backup restore.
func (s *Store) HumanMessageExists(ctx context.Context, discordMsgID string) (bool, error) {
	if discordMsgID == "" {
		return false, nil
	}
	var n int
	err := s.db.QueryRowContext(ctx,
		"SELECT COUNT(1) FROM messages WHERE discord_msg_id = ? AND author_type = 'human'",
		discordMsgID).Scan(&n)
	return n > 0, err
}

// CheckpointAndClose flushes WAL to the main DB file and closes SQLite.
func (s *Store) CheckpointAndClose() error {
	if s == nil || s.db == nil {
		return nil
	}
	_, _ = s.db.Exec("PRAGMA wal_checkpoint(TRUNCATE);")
	return s.db.Close()
}

// BackupTo writes a consistent point-in-time snapshot of the database to
// destPath using SQLite's online backup (VACUUM INTO). It is safe while the
// store is serving reads and writes — the backup sees a single committed
// snapshot — which is what the upgrade path needs before touching binaries.
func (s *Store) BackupTo(ctx context.Context, destPath string) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("store is closed")
	}
	// VACUUM INTO takes a string literal; single quotes are escaped by
	// doubling per SQL rules.
	lit := "'" + strings.ReplaceAll(destPath, "'", "''") + "'"
	_, err := s.db.ExecContext(ctx, "VACUUM INTO "+lit)
	return err
}

// SeedIfEmpty populates initial settings, default agents, and seed channels on cold start.
func (s *Store) SeedIfEmpty(ctx context.Context, cfg *config.Config, defaultRuntime string) error {
	if defaultRuntime == "" {
		defaultRuntime = "acp"
	}

	var settingCount int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM settings").Scan(&settingCount); err != nil {
		return err
	}
	if settingCount == 0 {
		defaults := map[string]string{
			"max_concurrent_runs":  strconv.Itoa(cfg.Defaults.MaxConcurrentRuns),
			"max_idle_acp_procs":   strconv.Itoa(cfg.Defaults.MaxIdleACPProcs),
			"max_warm_procs":       strconv.Itoa(cfg.Defaults.WarmProcsDefault()),
			"turn_budget":          strconv.Itoa(cfg.Defaults.TurnBudget),
			"turn_timeout_min":     strconv.Itoa(cfg.Defaults.TurnTimeoutMin),
			"approval_timeout_min": strconv.Itoa(cfg.Defaults.ApprovalTimeoutMin),
			"acp_idle_timeout_min": strconv.Itoa(cfg.Defaults.ACPIdleTimeoutMin),
		}
		for k, v := range defaults {
			if _, err := s.db.ExecContext(ctx, "INSERT OR IGNORE INTO settings(key, value) VALUES(?, ?)", k, v); err != nil {
				return err
			}
		}
	}

	var agentCount int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM agents").Scan(&agentCount); err != nil {
		return err
	}
	if agentCount == 0 {
		seedAgents := []Agent{
			{
				ID:         "planner",
				Name:       "规划者",
				RolePrompt: "负责理解人类需求、拆解任务步骤、给出明确验收标准，并分派给执行者或审查者；完成后对最终成果验收并向人类汇报。严禁直接修改代码。",
				Runtime:    defaultRuntime,
				Mode:       "plan",
				Enabled:    true,
			},
			{
				ID:         "executor",
				Name:       "执行者",
				RolePrompt: "负责按规划方案编写或修改代码、补充并运行测试，完成后提交变更至当前分支并交棒给审查者；若需求不清或反复受阻，退回规划者。",
				Runtime:    defaultRuntime,
				Mode:       "accept-edits",
				Enabled:    true,
			},
			{
				ID:         "reviewer",
				Name:       "审查者",
				RolePrompt: "负责检查 git diff、运行测试并排查逻辑与边界问题。若通过审查则交棒规划者验收；若发现问题则退回执行者修改。严禁直接修改代码。",
				Runtime:    defaultRuntime,
				Mode:       "plan",
				Enabled:    true,
			},
		}
		for _, a := range seedAgents {
			if err := s.CreateAgent(ctx, a); err != nil {
				return err
			}
		}
	}

	var chCount int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM channels").Scan(&chCount); err != nil {
		return err
	}
	if chCount == 0 {
		for i, sc := range cfg.SeedChannels {
			if sc.DiscordChannelID == "" {
				continue
			}
			defAgent := sc.DefaultAgentID
			if defAgent == "" {
				defAgent = "planner"
			}
			ch := Channel{
				ID:                   fmt.Sprintf("ch-%d", i+1),
				DiscordChannelID:     sc.DiscordChannelID,
				Name:                 sc.Name,
				DefaultAgentID:       defAgent,
				NodeID:               normalizeNodeID(sc.NodeID),
				RepoURL:              sc.RepoURL,
				RepoPath:             sc.RepoPath,
				LocalWorktreeEnabled: sc.LocalWorktreeEnabled,
				CopyFiles:            sc.CopyFiles,
				SetupCmd:             sc.SetupCmd,
				AutoPushBranch:       sc.AutoPushBranch,
				ChannelPrompt:        sc.ChannelPrompt,
				TurnBudget:           sc.TurnBudget,
				VerifyTasks:          verifyTasksFromConfig(sc.VerifyTasks),
				VerifyMaxConcurrent:  sc.VerifyMaxConcurrent,
			}
			if err := s.CreateChannel(ctx, ch); err != nil {
				return err
			}
		}
	}
	return nil
}

// RecoverOnStartup marks unfinished runs as interrupted, pending approvals as cancelled,
// and finds open threads with unconsumed human messages.
func (s *Store) RecoverOnStartup(ctx context.Context) (RecoveryResult, error) {
	var res RecoveryResult
	now := time.Now().Unix()

	// Durable online-anomaly verdicts are merged BEFORE the
	// interrupted/startup attribution below: a verdict received on a
	// live connection whose SQLite write never committed must already
	// sit on the run row as 'online' when the sweeps classify the
	// interruption, so it can never be flattened into auto-resumable
	// 'node'/'startup' proof. Corrupt records fail the recovery loudly
	// (quarantined aside for forensics) instead of being skipped.
	verdicts, err := s.readOnlineVerdictRecords()
	if err != nil {
		return res, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback() }()

	merged, err := mergeOnlineVerdictsTx(ctx, tx, verdicts)
	if err != nil {
		return res, err
	}
	res.MergedOnlineVerdicts = merged

	// Quarantined verdict remnants: an earlier pass already moved a
	// corrupt record aside, so the scan above no longer sees it — but
	// its canonical file name is still durable proof an online-anomaly
	// verdict existed for that run. Match the evidence to started,
	// still-pending run ids by name only (the corrupt payload is never
	// read or trusted) and stamp the same 'online' protection BEFORE
	// the interrupted sweep: the turn then upgrades to outcome_unknown
	// and freezes its thread for human confirmation in this same
	// transaction, instead of surviving as plain 'interrupted' work a
	// startup/node proof could auto-resume.
	quarMerged, err := s.mergeQuarantinedVerdictsTx(ctx, tx)
	if err != nil {
		return res, err
	}
	res.MergedQuarantinedVerdicts = quarMerged

	rRes, err := tx.ExecContext(ctx, `
		UPDATE runs
		SET status = 'interrupted',
		    error_msg = CASE WHEN error_msg = '' THEN 'daemon restarted' ELSE error_msg END,
		    ended_at = CASE WHEN ended_at = 0 THEN ? ELSE ended_at END
		WHERE status IN ('queued', 'running', 'waiting_approval')
	`, now)
	if err != nil {
		return res, err
	}
	affected, _ := rRes.RowsAffected()
	res.InterruptedRuns = int(affected)

	rows, err := tx.QueryContext(ctx, `
		SELECT id, run_id, thread_id, action_desc, risk_level, status, discord_msg_id, created_at, decided_at
		FROM approvals WHERE status = 'pending'
	`)
	if err != nil {
		return res, err
	}
	for rows.Next() {
		var a Approval
		if err := rows.Scan(&a.ID, &a.RunID, &a.ThreadID, &a.ActionDesc, &a.RiskLevel, &a.Status, &a.DiscordMsgID, &a.CreatedAt, &a.DecidedAt); err != nil {
			_ = rows.Close()
			return res, err
		}
		a.Status = "cancelled"
		a.DecidedAt = now
		res.CancelledApprovals = append(res.CancelledApprovals, a)
	}
	_ = rows.Close()

	if _, err := tx.ExecContext(ctx, `
		UPDATE approvals SET status = 'cancelled', decided_at = ? WHERE status = 'pending'
	`, now); err != nil {
		return res, err
	}

	// Orphaned workflow verification runs: their goroutines died with the
	// daemon, so queued/running rows must not keep HasActiveWorkflowRuns true
	// forever (which would deadlock triggers and the required-verify push gate).
	wRes, err := tx.ExecContext(ctx, `
		UPDATE workflow_runs
		SET status = 'interrupted',
		    output_tail = CASE WHEN output_tail = '' THEN 'daemon restarted' ELSE output_tail END,
		    finished_at = ?
		WHERE status IN ('queued', 'running')
	`, now)
	if err != nil {
		return res, err
	}
	wfAffected, _ := wRes.RowsAffected()
	res.InterruptedWorkflowRuns = int(wfAffected)

	// Orphaned DAG task graphs: their engine goroutines died with the
	// daemon. Tasks that never started are cancelled; RUNNING/IN_REVIEW
	// tasks may have produced remote side effects whose outcome is
	// unknowable, so they land on 'outcome_unknown' for human
	// verification — never blindly replayed (same conservative rule as
	// outcome_unknown turns). Threads that lose in-flight tasks are
	// frozen the same way a live node disconnect freezes them.
	//
	// The SAME human-boundary veto the orphan audit applies decides each
	// lost task on its own recorded run — never per thread or per graph:
	// a task whose run a !stop/!reset already covers (explicit
	// boundary_covered mark, or the legacy trigger evidence for
	// pre-marking rows) is work the operator resolved before the
	// restart, so it is finalized 'cancelled' with its lease released
	// instead of gaining a fresh unknown outcome, freeze or wake. A
	// missing or unreliable run link (empty run_id, dangling or
	// cross-thread reference) carries no coverage proof and stays
	// conservatively protected.
	type lostDagTask struct {
		graphID string
		taskID  string
	}
	var coveredLost, unknownLost []lostDagTask
	lostThreads := make(map[string]bool)
	lostGraphs := make(map[string]map[string]bool)
	ltRows, err := tx.QueryContext(ctx, `
		SELECT d.thread_id, d.graph_id, d.id,
		       r.trigger_msg_id, r.boundary_covered,
		       COALESCE(t.reset_seq, 0), COALESCE(t.cancel_seq, 0)
		FROM dag_tasks d
		JOIN task_graphs g ON g.id = d.graph_id
		LEFT JOIN runs r ON r.id = d.run_id AND r.thread_id = d.thread_id
		LEFT JOIN threads t ON t.id = d.thread_id
		WHERE d.status IN ('running','in_review')
		  AND g.status IN ('active','paused')
	`)
	if err != nil {
		return res, err
	}
	for ltRows.Next() {
		var tid, gid, taskID string
		var triggerID, boundaryCov sql.NullInt64
		var resetSeq, cancelSeq int64
		if err := ltRows.Scan(&tid, &gid, &taskID,
			&triggerID, &boundaryCov, &resetSeq, &cancelSeq); err != nil {
			_ = ltRows.Close()
			return res, err
		}
		cov := int64(boundaryCoveredLegacy)
		if boundaryCov.Valid {
			cov = boundaryCov.Int64
		}
		if triggerID.Valid && humanBoundaryCoveredRun(triggerID.Int64, resetSeq, cancelSeq, cov) {
			coveredLost = append(coveredLost, lostDagTask{graphID: gid, taskID: taskID})
			continue
		}
		unknownLost = append(unknownLost, lostDagTask{graphID: gid, taskID: taskID})
		lostThreads[tid] = true
		if lostGraphs[tid] == nil {
			lostGraphs[tid] = make(map[string]bool)
		}
		lostGraphs[tid][gid] = true
	}
	_ = ltRows.Close()
	if err := ltRows.Err(); err != nil {
		return res, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE dag_tasks
		SET status = 'cancelled',
		    finished_at = CASE WHEN finished_at = 0 THEN ? ELSE finished_at END,
		    error = CASE WHEN error = '' THEN 'daemon restarted' ELSE error END
		WHERE status IN ('pending','ready','assigned')
		  AND graph_id IN (SELECT id FROM task_graphs WHERE status = 'active')
	`, now); err != nil {
		return res, err
	}
	// Paused graphs survive daemon restart intact. Any task caught in
	// ready/assigned while pausing never started a turn and returns cleanly
	// to pending; any task caught in running/in_review resolves per its
	// run's human-boundary coverage below — uncovered work upgrades to
	// outcome_unknown and freezes the thread for human confirmation.
	if _, err := tx.ExecContext(ctx, `
		UPDATE dag_tasks
		SET status = 'pending',
		    assigned_node = '', assign_reason = '', node_snapshot = '',
		    assigned_at = 0, lease_owner = '', lease_expires_at = 0
		WHERE status IN ('ready','assigned')
		  AND graph_id IN (SELECT id FROM task_graphs WHERE status = 'paused')
	`); err != nil {
		return res, err
	}
	// Human-covered lost work is finalized as a human cancel — the
	// operator already chose its fate before the restart — with the
	// lease released. It produces no outcome_unknown task, no thread
	// freeze and no wake; the covered run keeps 'interrupted' and its
	// existing attribution below.
	for _, tk := range coveredLost {
		if _, err := tx.ExecContext(ctx, `
			UPDATE dag_tasks
			SET status = 'cancelled',
			    finished_at = CASE WHEN finished_at = 0 THEN ? ELSE finished_at END,
			    lease_owner = '', lease_expires_at = 0,
			    error = CASE WHEN error = '' THEN 'cancelled by human boundary' ELSE error END
			WHERE graph_id = ? AND id = ? AND status IN ('running','in_review')
		`, now, tk.graphID, tk.taskID); err != nil {
			return res, err
		}
	}
	for _, tk := range unknownLost {
		if _, err := tx.ExecContext(ctx, `
			UPDATE dag_tasks
			SET status = 'outcome_unknown',
			    finished_at = CASE WHEN finished_at = 0 THEN ? ELSE finished_at END,
			    lease_owner = '', lease_expires_at = 0,
			    error = CASE WHEN error = '' THEN 'daemon restarted while running' ELSE error END
			WHERE graph_id = ? AND id = ? AND status IN ('running','in_review')
		`, now, tk.graphID, tk.taskID); err != nil {
			return res, err
		}
	}
	// The generic run sweep above already marked every in-flight run
	// 'interrupted'; DAG task runs whose outcome is unknowable upgrade to
	// 'outcome_unknown' so !confirm/!retry can resolve them like any
	// other unknown turn. The candidate set is every interrupted run an
	// outcome_unknown task references — including HISTORICAL frozen
	// tasks whose runs were still in flight at the crash — but each run
	// is judged on its own human-boundary coverage: a covered run keeps
	// 'interrupted' and its existing attribution (an 'online' verdict
	// stays 'online') instead of gaining a fresh unknown outcome no
	// freeze ever claimed, which would veto every later freeze's
	// auto-resume on this thread.
	dagRunRows, err := tx.QueryContext(ctx, `
		SELECT r.id, r.trigger_msg_id,
		       COALESCE(t.reset_seq, 0), COALESCE(t.cancel_seq, 0),
		       COALESCE(r.boundary_covered, -1)
		FROM runs r
		LEFT JOIN threads t ON t.id = r.thread_id
		WHERE r.status = 'interrupted'
		  AND r.id IN (SELECT run_id FROM dag_tasks
		               WHERE status = 'outcome_unknown' AND run_id != '')
	`)
	if err != nil {
		return res, err
	}
	var dagUpgrades []string
	for dagRunRows.Next() {
		var id string
		var triggerID, resetSeq, cancelSeq, covered int64
		if err := dagRunRows.Scan(&id, &triggerID, &resetSeq, &cancelSeq, &covered); err != nil {
			_ = dagRunRows.Close()
			return res, err
		}
		if humanBoundaryCoveredRun(triggerID, resetSeq, cancelSeq, covered) {
			continue
		}
		dagUpgrades = append(dagUpgrades, id)
	}
	_ = dagRunRows.Close()
	if err := dagRunRows.Err(); err != nil {
		return res, err
	}
	for _, id := range dagUpgrades {
		if _, err := tx.ExecContext(ctx, `
			UPDATE runs
			SET status = 'outcome_unknown',
			    error_msg = CASE WHEN error_msg = '' THEN 'daemon restarted while running' ELSE error_msg END,
			    outcome_cause = CASE WHEN outcome_cause != '' THEN outcome_cause ELSE 'startup' END
			WHERE id = ? AND status = 'interrupted'
		`, id); err != nil {
			return res, err
		}
	}
	// Runs carrying the explicit online-anomaly verdict
	// (outcome_cause = 'online', written by MarkRunOutcomeOnline while
	// the turn was still in flight) were interrupted by the same
	// restart, but they were never disconnect/startup work: a
	// worker-side ambiguous outcome on a live connection still needs
	// human confirmation. Upgrade them to 'outcome_unknown'
	// regardless of DAG membership — the DAG upgrade above cannot see
	// serial turns — so the claim and orphan audits below freeze their
	// threads with the 'online' attribution. Without this the verdict
	// would be flattened into 'startup' proof (or lost entirely on a
	// serial run) and AutoResumeUnknownOutcome could wake a
	// possibly-executed turn. started_at > 0 keeps never-dispatched
	// rows out: they cannot carry a received anomaly.
	//
	// The SAME human-boundary veto the orphan audit applies also gates
	// the upgrade: a run a !stop/!reset already covers (explicitly
	// marked, or a legacy triggered run whose trigger the boundary
	// reached) was decided by the operator — upgrading it would leave
	// an outcome_unknown row no freeze ever claims, which then vetoes
	// every LATER freeze's auto-resume on this thread. Such runs keep
	// the plain 'interrupted' attribution instead.
	ouRows, err := tx.QueryContext(ctx, `
		SELECT r.id, r.trigger_msg_id,
		       COALESCE(t.reset_seq, 0), COALESCE(t.cancel_seq, 0),
		       COALESCE(r.boundary_covered, -1)
		FROM runs r
		LEFT JOIN threads t ON t.id = r.thread_id
		WHERE r.status = 'interrupted'
		  AND r.outcome_cause = 'online'
		  AND r.started_at > 0
	`)
	if err != nil {
		return res, err
	}
	var onlineUpgrades []string
	for ouRows.Next() {
		var id string
		var triggerID, resetSeq, cancelSeq, covered int64
		if err := ouRows.Scan(&id, &triggerID, &resetSeq, &cancelSeq, &covered); err != nil {
			_ = ouRows.Close()
			return res, err
		}
		if humanBoundaryCoveredRun(triggerID, resetSeq, cancelSeq, covered) {
			continue
		}
		onlineUpgrades = append(onlineUpgrades, id)
	}
	_ = ouRows.Close()
	if err := ouRows.Err(); err != nil {
		return res, err
	}
	for _, id := range onlineUpgrades {
		if _, err := tx.ExecContext(ctx, `
			UPDATE runs
			SET status = 'outcome_unknown',
			    error_msg = CASE WHEN error_msg = '' THEN 'daemon restarted while running' ELSE error_msg END
			WHERE id = ? AND status = 'interrupted'
		`, id); err != nil {
			return res, err
		}
	}
	// A daemon restart resets every connection generation (connSeq is
	// in-memory): 'node' markers recorded against pre-restart conn ids
	// could never prove a strictly-newer reconnect, so re-attribute them
	// as 'startup' freezes — post-restart recovery then only requires
	// the implicated nodes online again, which is exactly what a hub
	// restart guarantees once workers re-handshake.
	if _, err := tx.ExecContext(ctx, `
		UPDATE thread_outcomes
		SET cause = 'startup', cause_node = '', lost_conn = '', updated_at = ?
		WHERE cause = 'node'
	`, now); err != nil {
		return res, err
	}
	// Freeze parent threads that lost in-flight DAG work — identical to
	// the live node-disconnect path: auto-scheduling pauses until a
	// human resolves via !confirm/!retry/!reset, or automatic
	// node-reconnect recovery resumes it once every implicated node is
	// reachable again.
	for tid := range lostThreads {
		fres, err := tx.ExecContext(ctx, `
			UPDATE threads SET status = 'outcome_unknown', updated_at = ?
			WHERE id = ? AND status IN ('open','waiting_human','paused')
		`, now, tid)
		if err != nil {
			return res, err
		}
		if n, _ := fres.RowsAffected(); n > 0 {
			// 'startup' attribution: the daemon restart itself is the
			// disconnect — every remote node reconnects with a fresh
			// connection, so recovery only requires them online again.
			// The graph ids pin recovery to exactly the graphs that lost
			// in-flight work — no timestamp-window guessing.
			var gids []string
			for gid := range lostGraphs[tid] {
				gids = append(gids, gid)
			}
			sort.Strings(gids)
			kind, ref := "", ""
			if len(gids) > 0 {
				kind, ref = "graphs", strings.Join(gids, ",")
			}
			if err := recordThreadOutcomeFreezeTx(ctx, tx, tid, "startup", "", "", kind, ref, now); err != nil {
				return res, err
			}
		}
	}
	gRes, err := tx.ExecContext(ctx, `
		UPDATE task_graphs
		SET status = 'cancelled', summary = 'interrupted: daemon restarted',
		    updated_at = ?, aggregated_at = ?
		WHERE status = 'active'
	`, now, now)
	if err != nil {
		return res, err
	}
	gAffected, _ := gRes.RowsAffected()
	res.InterruptedTaskGraphs = int(gAffected)

	// Claimed outcome-wake recovery. ClaimOutcomeWakeAndCreateRun commits
	// the wake consumption and its run row atomically, so every consumed
	// wake has a run to audit — and the run sweep above already flipped
	// in-flight claims to 'interrupted'. Claims are audited in every
	// status a crashed run finalization can leave behind:
	// 'interrupted'/'cancelled' (turn aborted before or during
	// completion), 'failed' (a determinate failure committed but the
	// paired re-arm never ran) and 'outcome_unknown' (a possibly
	// executed result committed but the paired thread freeze never
	// ran). 'cancelled' claims are audited too: a vetoed turn (stop
	// boundary, dispatch-mark failure) is finalized before its wake
	// re-arm runs, so a crash in that gap would otherwise strand the
	// consumed wake forever. For each audited claim the decision comes
	// ONLY from persisted structure — never from error text, which a
	// worker can spoof or a refactor can reword:
	//   - wake_dispatch_at = 0: dispatch never began, so nothing
	//     reached the executor — re-arm the ORIGINAL wake verbatim
	//     (same note, agent and notice) under the same boundary guards
	//     as RearmOutcomeWake. A refused re-arm simply leaves the wake
	//     consumed, exactly like the live pre-wire abort path.
	//   - runs.dispatch_phase = 'pre_wire': the finalize path recorded
	//     structured proof the request never reached the wire (send
	//     failure or dispatch veto), so the claim re-arms exactly like
	//     an undispatched one even though the dispatch mark committed.
	//   - 'outcome_unknown' runs freeze the same way regardless of the
	//     dispatch mark: the status itself proves possible execution.
	//   - 'failed' runs without 'pre_wire' proof are determinate
	//     outcomes whose wake was legitimately consumed and are left
	//     untouched — re-arming would replay executed work, and
	//     error_msg can never substitute for the missing proof.
	//   - 'interrupted'/'cancelled' runs past the dispatch mark without
	//     'pre_wire' proof may have executed — they freeze below.
	// Wakes still pending (re-armed, or replaced by a newer resolve),
	// claims whose note snapshot no longer matches the live wake, runs
	// that already reached a terminal status, and threads a human
	// stopped/reset/paused are all left untouched.
	wRows, err := tx.QueryContext(ctx, `
		SELECT o.thread_id, o.wake_claim_run_id, o.wake_claim_note_id,
		       o.wake_note_msg_id, o.wake_dispatch_at,
		       t.reset_seq, t.cancel_seq, COALESCE(o.head, 0),
		       r.status, r.dispatch_phase,
		       r.outcome_cause, r.outcome_node, r.outcome_lost_conn
		FROM thread_outcomes o
		JOIN threads t ON t.id = o.thread_id
		JOIN runs r ON r.id = o.wake_claim_run_id AND r.thread_id = o.thread_id
		WHERE o.wake_claim_run_id != ''
		  AND o.wake_pending = 0
		  AND r.status IN ('interrupted', 'cancelled', 'failed', 'outcome_unknown')
	`)
	if err != nil {
		return res, err
	}
	type claimedWake struct {
		threadID      string
		runID         string
		claimNoteID   int64
		noteMsgID     int64
		dispatchAt    int64
		resetSeq      int64
		cancelSeq     int64
		head          int64
		runStatus     string
		dispatchPhase string
		outcomeCause  string
		outcomeNode   string
		outcomeLost   string
	}
	var claimed []claimedWake
	for wRows.Next() {
		var w claimedWake
		if err := wRows.Scan(&w.threadID, &w.runID, &w.claimNoteID,
			&w.noteMsgID, &w.dispatchAt,
			&w.resetSeq, &w.cancelSeq, &w.head,
			&w.runStatus, &w.dispatchPhase,
			&w.outcomeCause, &w.outcomeNode, &w.outcomeLost); err != nil {
			_ = wRows.Close()
			return res, err
		}
		claimed = append(claimed, w)
	}
	_ = wRows.Close()
	if err := wRows.Err(); err != nil {
		return res, err
	}
	for _, w := range claimed {
		// A wake re-resolved to a different note supersedes the claim:
		// the newer pending record owns recovery, so the stale claim is
		// left exactly as it is.
		if w.claimNoteID != w.noteMsgID {
			continue
		}
		// Human !stop/!reset boundaries at or past the freeze head veto
		// both recovery shapes — same guard the claim and re-arm apply.
		if w.head <= 0 || w.resetSeq >= w.head || w.cancelSeq >= w.head {
			continue
		}
		var pausedGraph int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM task_graphs
			WHERE thread_id = ? AND status = 'paused'
		`, w.threadID).Scan(&pausedGraph); err != nil {
			return res, err
		}
		if pausedGraph > 0 {
			continue
		}
		// rearmClaim restores the consumed wake verbatim under the same
		// boundary guards as RearmOutcomeWake plus the claim/note
		// identity checks. dispatchCond additionally pins the dispatch
		// phase the classification was made under, so a claim whose
		// mark moved between the audit read and this write can never be
		// re-armed on stale proof.
		rearmClaim := func(dispatchCond string) (bool, error) {
			rres, err := tx.ExecContext(ctx, `
				UPDATE thread_outcomes
				SET wake_pending = 1, wake_dispatch_at = 0, updated_at = ?
				WHERE thread_id = ?
				  AND wake_pending = 0
				  AND wake_claim_run_id = ?
				  AND wake_claim_note_id = wake_note_msg_id
				  AND wake_note_msg_id > 0
				  `+dispatchCond+`
				  AND (SELECT status FROM threads t WHERE t.id = thread_outcomes.thread_id) = 'open'
				  AND (SELECT cancel_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
				  AND (SELECT reset_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
				  AND NOT EXISTS (
				      SELECT 1 FROM task_graphs g
				      WHERE g.thread_id = thread_outcomes.thread_id AND g.status = 'paused'
				  )
			`, now, w.threadID, w.runID)
			if err != nil {
				return false, err
			}
			n, _ := rres.RowsAffected()
			return n > 0, nil
		}
		switch {
		case w.runStatus == "outcome_unknown":
			// Possibly executed — the status itself proves the request
			// may have reached the executor, so freeze below regardless
			// of the dispatch mark.
		case w.dispatchAt == 0:
			// Provably undispatched: nothing reached the executor, so
			// re-hanging the original wake cannot replay executed
			// work. The guarded UPDATE re-checks every boundary
			// atomically.
			if ok, err := rearmClaim("AND wake_dispatch_at = 0"); err != nil {
				return res, err
			} else if ok {
				res.RearmedOutcomeWakes++
			}
			continue
		case w.dispatchPhase == RunDispatchPreWire:
			// The dispatch mark committed but the run's persisted
			// phase proves the request never reached the wire — a
			// send failure or dispatch veto recorded atomically at
			// finalize, for ANY terminal status: nothing executed, so
			// re-arming cannot replay remote side effects.
			if ok, err := rearmClaim("AND wake_dispatch_at > 0"); err != nil {
				return res, err
			} else if ok {
				res.RearmedOutcomeWakes++
			}
			continue
		case w.runStatus == "failed":
			// Determinate failure after dispatch — the turn ran and
			// reported a known outcome, so the consumed wake stays
			// consumed: re-arming would replay executed work and
			// freezing would block a thread whose result is known.
			// Runs whose error text merely LOOKS like a delivery
			// failure land here too: only the persisted phase counts.
			continue
		}
		// Possibly dispatched (or already outcome_unknown, or a
		// determinate 'failed' is excluded above): the turn may have
		// executed before the daemon died, so it is outcome-unknown —
		// never blindly replayed. Only threads still in an active
		// state freeze; stopped, paused, done or already-frozen threads
		// keep their human/system-set status.
		fres, err := tx.ExecContext(ctx, `
			UPDATE threads SET status = 'outcome_unknown', updated_at = ?
			WHERE id = ? AND status IN ('open', 'waiting_human')
		`, now, w.threadID)
		if err != nil {
			return res, err
		}
		if n, _ := fres.RowsAffected(); n == 0 {
			continue
		}
		// The wake bookkeeping stays untouched — the consumed claim,
		// its note snapshot and the dispatch mark remain the audit
		// trail — but the FREEZE fields are rewritten for THIS freeze:
		// head/frozen_at re-bound to now, cause/cause_node taken only
		// from the claiming run's persisted outcome_* proof, and
		// cause_ref pins the freeze to this exact run. A run the
		// startup sweep itself flipped to 'interrupted' carries its
		// own structured proof — the restart is what interrupted it —
		// so it freezes as 'startup' (same attribution the DAG-loss
		// freeze uses) and auto-resume waits only for the nodes to be
		// back. Every other unproven run ('cancelled', 'outcome_unknown'
		// without persisted attribution, legacy rows) stays
		// unattributed: a stale marker's disconnect attribution must
		// never leak into a new freeze, or an online anomaly would
		// auto-resume on reconnect. outcome_lost_conn always names a
		// pre-restart connection generation, so it is dropped like the
		// orphan audit does: any live connection then qualifies.
		cause, causeNode := w.outcomeCause, w.outcomeNode
		if cause == "" && w.runStatus == "interrupted" {
			cause = "startup"
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE thread_outcomes
			SET head = (SELECT COALESCE(MAX(id), 0) FROM messages WHERE thread_id = thread_outcomes.thread_id),
			    frozen_at = ?,
			    cause = ?, cause_node = ?, lost_conn = '',
			    cause_kind = 'run', cause_ref = ?,
			    updated_at = ?
			WHERE thread_id = ?
		`, now, cause, causeNode, w.runID, now, w.threadID); err != nil {
			return res, err
		}
		// Stamp the run with the same attribution the marker just
		// recorded: the scope guard admits auto-resume only for runs
		// carrying persisted 'node'/'startup' proof, and this flip is
		// precisely the startup interruption that proof attests.
		if _, err := tx.ExecContext(ctx, `
			UPDATE runs SET status = 'outcome_unknown',
			    outcome_cause = ?, outcome_node = ?, outcome_lost_conn = ''
			WHERE id = ? AND status IN ('interrupted', 'cancelled')
		`, cause, causeNode, w.runID); err != nil {
			return res, err
		}
		res.FrozenWakeRuns++
	}

	// Unclaimed 'outcome_unknown' runs: the run row reached its terminal
	// status but the paired thread freeze never committed — the crash
	// window between a plain run completion and the freeze write
	// (serial turn or DAG task alike). The thread is still schedulable,
	// so the possibly-executed turn must be frozen now rather than
	// letting a later turn race unverified remote side effects. Runs
	// that claimed a wake are excluded: the claim audit above already
	// resolved them and re-bound the freeze marker to the claiming run
	// (a fresh marker write here would wrongly overwrite it and lose
	// the wake bookkeeping). Human
	// !stop/!reset boundaries veto the freeze for the runs they
	// actually covered — explicit marks first, legacy trigger evidence
	// only for rows that predate the marking column.
	// Freeze attribution comes ONLY from the run's persisted
	// outcome_cause/outcome_node/outcome_lost_conn — the trusted triple
	// the finalize path recorded atomically with the terminal status
	// (typed disconnect evidence, never error text a worker could
	// spoof). outcome_lost_conn always refers to a pre-restart
	// connection generation — connSeq resets with the process — so it
	// is recorded blank: any live connection then qualifies as the
	// reconnect, exactly like the marker sweep's 'node'→'startup'
	// re-attribution. Runs without persisted attribution (legacy rows,
	// online runtime anomalies, worker-side ambiguous outcomes on a
	// live connection) stay unattributed and keep the manual
	// !confirm/!retry path — an online anomaly must never auto-resume
	// in a loop, and identical error text proves nothing either way.
	// cause_ref pins the freeze to the exact run (or graph set for DAG
	// task runs) so recovery never has to guess.
	orRows, err := tx.QueryContext(ctx, `
		SELECT r.id, r.thread_id, r.trigger_msg_id,
		       r.outcome_cause, r.outcome_node, r.outcome_lost_conn,
		       t.reset_seq, t.cancel_seq, COALESCE(r.boundary_covered, -1)
		FROM runs r
		JOIN threads t ON t.id = r.thread_id
		WHERE r.status = 'outcome_unknown'
		  AND t.status IN ('open', 'waiting_human')
		  AND r.id NOT IN (
		      SELECT wake_claim_run_id FROM thread_outcomes
		      WHERE wake_claim_run_id != ''
		  )
		ORDER BY r.started_at DESC, r.id DESC
	`)
	if err != nil {
		return res, err
	}
	type orphanUnknownRun struct {
		runID     string
		threadID  string
		triggerID int64
		cause     string
		causeNode string
		lostConn  string
		resetSeq  int64
		cancelSeq int64
		covered   int64
	}
	var orphans []orphanUnknownRun
	for orRows.Next() {
		var o orphanUnknownRun
		if err := orRows.Scan(&o.runID, &o.threadID, &o.triggerID,
			&o.cause, &o.causeNode, &o.lostConn, &o.resetSeq, &o.cancelSeq,
			&o.covered); err != nil {
			_ = orRows.Close()
			return res, err
		}
		orphans = append(orphans, o)
	}
	_ = orRows.Close()
	if err := orRows.Err(); err != nil {
		return res, err
	}
	for _, o := range orphans {
		// A human boundary covering this run means the operator
		// already saw this work and chose a resolution — re-freezing
		// would override that decision. Coverage comes from the
		// explicit stop/reset mark (or the legacy trigger evidence
		// for pre-marking rows), never from a bare historical
		// boundary on the thread.
		if humanBoundaryCoveredRun(o.triggerID, o.resetSeq, o.cancelSeq, o.covered) {
			continue
		}
		// DAG task runs freeze with 'graphs' attribution — the same
		// shape the live node-disconnect path writes — but only while
		// a referencing task is still unresolved ('outcome_unknown'):
		// a resolved task means the graph already absorbed the unknown
		// outcome. The task status, not the parent graph's, is the
		// liveness signal because the graph sweep above has already
		// cancelled every 'active' graph by the time this audit runs —
		// a crash-left graph is 'cancelled' yet its unknown task still
		// needs the thread frozen for !confirm/!retry. Serial runs pin
		// 'run'+run id.
		var gids []string
		gRows, err := tx.QueryContext(ctx, `
			SELECT DISTINCT graph_id FROM dag_tasks
			WHERE run_id = ? AND status = 'outcome_unknown' AND graph_id != ''
		`, o.runID)
		if err != nil {
			return res, err
		}
		for gRows.Next() {
			var gid string
			if err := gRows.Scan(&gid); err != nil {
				_ = gRows.Close()
				return res, err
			}
			gids = append(gids, gid)
		}
		_ = gRows.Close()
		if err := gRows.Err(); err != nil {
			return res, err
		}
		kind, ref := "run", o.runID
		if len(gids) > 0 {
			sort.Strings(gids)
			kind, ref = "graphs", strings.Join(gids, ",")
		}
		// Trusted attribution persisted at finalize time. The recorded
		// lost connection generation always predates this restart
		// (connSeq is per-process), so it is deliberately dropped: a
		// stale generation could never prove a strictly-newer
		// reconnect and would wedge the freeze on the manual path
		// forever. cause/cause_node still identify WHICH disconnect
		// the run attests; anything unpersisted stays unattributed.
		cause, causeNode := o.cause, o.causeNode
		fres, err := tx.ExecContext(ctx, `
			UPDATE threads SET status = 'outcome_unknown', updated_at = ?
			WHERE id = ? AND status IN ('open', 'waiting_human')
		`, now, o.threadID)
		if err != nil {
			return res, err
		}
		if n, _ := fres.RowsAffected(); n == 0 {
			continue
		}
		if err := recordThreadOutcomeFreezeTx(ctx, tx, o.threadID,
			cause, causeNode, "", kind, ref, now); err != nil {
			return res, err
		}
		res.FrozenWakeRuns++
	}

	if err := tx.Commit(); err != nil {
		return res, err
	}

	// Verdict records are deleted only now — after the merge commit is
	// durable — and only when the run row verifiably carries the
	// protection (or the run was resolved and the record is obsolete).
	// A record whose protection did not commit keeps its file and fails
	// the recovery instead of being silently dropped; one rewritten
	// while recovery ran is left for the next pass.
	if err := s.cleanupOnlineVerdicts(ctx, verdicts); err != nil {
		return res, err
	}

	// Find open threads where the latest human message after reset_seq has no corresponding or subsequent run.
	unconsumed, err := s.listThreadsWithUnconsumedHuman(ctx, s.db)
	if err != nil {
		return res, err
	}
	res.UnconsumedThreads = unconsumed
	return res, nil
}

// consumptionBoundarySQL computes the newest message ID definitely consumed
// by execution on a thread: run triggers cover messages that started turns
// (including failed ones, whose triggers must never auto-replay), while
// sessions.last_seen_msg_id additionally covers messages absorbed as
// in-turn context by COMPLETED turns — without it those would look
// unconsumed and be replayed on resume. Anything above the boundary was
// persisted but never executed and is safe to re-drive.
const consumptionBoundarySQL = `COALESCE((
	SELECT MAX(b) FROM (
		SELECT MAX(r.trigger_msg_id) AS b FROM runs r WHERE r.thread_id = t.id
		UNION ALL
		SELECT MAX(s.last_seen_msg_id) AS b FROM sessions s WHERE s.thread_id = t.id
		UNION ALL
		SELECT t.cancel_seq AS b
	)
), 0)`

// unconsumedHumanThreadsQuery selects threads whose latest human message
// (after reset_seq and the consumption boundary) was never executed. All
// statuses except outcome_unknown qualify: InsertMessage does not change
// thread status, so messages deferred during an update drain onto done/
// waiting_human/stopped/paused threads must still be resumable, while
// outcome_unknown stays frozen for human verification. Shared by startup
// recovery and the update drain-resume path.
const unconsumedHumanThreadsQuery = `
	SELECT t.id, t.channel_id, t.discord_thread_id, t.title, t.workspace_path, t.workspace_type,
	       t.branch_name, t.base_ref, t.node_id, t.status, t.turn_budget, t.turns_used, t.reset_seq, t.cancel_seq, t.created_at, t.updated_at
	FROM threads t
	WHERE t.status != 'outcome_unknown'
	  AND EXISTS (
		SELECT 1 FROM messages m
		WHERE m.thread_id = t.id
		  AND m.author_type = 'human'
		  AND m.id > t.reset_seq
		  AND m.id > t.cancel_seq
		  AND m.id > ` + consumptionBoundarySQL + `
	  )
`

type queryRower interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func (s *Store) listThreadsWithUnconsumedHuman(ctx context.Context, q queryRower) ([]Thread, error) {
	return s.listThreadsMatching(ctx, q, unconsumedHumanThreadsQuery)
}

// listThreadsMatching runs a thread-select query using the shared thread
// column list and scanThread row mapping.
func (s *Store) listThreadsMatching(ctx context.Context, q queryRower, query string, args ...any) ([]Thread, error) {
	tRows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer tRows.Close()
	var out []Thread
	for tRows.Next() {
		var t Thread
		if err := scanThread(tRows, &t); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, tRows.Err()
}

// ListThreadsWithUnconsumedHuman returns threads whose latest human
// message was persisted but never consumed by execution — candidates for
// resume after a restart or an aborted update drain.
func (s *Store) ListThreadsWithUnconsumedHuman(ctx context.Context) ([]Thread, error) {
	return s.listThreadsWithUnconsumedHuman(ctx, s.db)
}

// outcomeUnknownThreadsForNodeQuery selects threads frozen in
// outcome_unknown whose lost work is attributable to nodeID — either the
// thread's own bound node or a DAG task claimed by it. Used for the
// node-reconnect reminder so humans revisit pending !confirm/!retry
// decisions after an unattended outage.
const outcomeUnknownThreadsForNodeQuery = `
	SELECT t.id, t.channel_id, t.discord_thread_id, t.title, t.workspace_path, t.workspace_type,
	       t.branch_name, t.base_ref, t.node_id, t.status, t.turn_budget, t.turns_used, t.reset_seq, t.cancel_seq, t.created_at, t.updated_at
	FROM threads t
	WHERE t.status = 'outcome_unknown'
	  AND (t.node_id = ? OR EXISTS (
	    SELECT 1 FROM dag_tasks d
	    WHERE d.thread_id = t.id AND d.assigned_node = ? AND d.status = 'outcome_unknown'))
`

// ListOutcomeUnknownThreadsForNode returns outcome_unknown threads whose
// freeze is attributable to the given execution node.
func (s *Store) ListOutcomeUnknownThreadsForNode(ctx context.Context, nodeID string) ([]Thread, error) {
	return s.listThreadsMatching(ctx, s.db, outcomeUnknownThreadsForNodeQuery, nodeID, nodeID)
}

// HumanConsumptionBoundary returns the newest message ID definitely consumed
// on this thread — the resume cursor for unconsumed human work. checkHuman-
// Preemption-style scans must start strictly above it so already-consumed
// mentions can never pick the wrong agent and completed turns are never
// replayed.
func (s *Store) HumanConsumptionBoundary(ctx context.Context, threadID string) (int64, error) {
	var b int64
	err := s.db.QueryRowContext(ctx, `
		SELECT `+consumptionBoundarySQL+` FROM threads t WHERE t.id = ?
	`, threadID).Scan(&b)
	return b, err
}

// ActivityCounts summarizes persisted in-flight work for the auto-update
// idle probe. Any non-zero field means the daemon is busy and a version
// switch must wait. Warm runtimes/MCP connections are deliberately absent:
// they hold no work.
type ActivityCounts struct {
	Runs              int // runs queued/running/waiting_approval
	TaskGraphs        int // task_graphs status='active'
	DagTasks          int // dag_tasks pending/ready/assigned/running under active graphs
	WorkflowRuns      int // workflow_runs queued/running
	PendingApprovals  int // approvals status='pending'
	UnconsumedThreads int // threads with an unconsumed human message
}

// Busy reports whether any tracked work is in flight.
func (c ActivityCounts) Busy() bool {
	return c.Runs+c.TaskGraphs+c.DagTasks+c.WorkflowRuns+c.PendingApprovals+c.UnconsumedThreads > 0
}

// ActivityCounts samples every persisted busy signal in one round trip.
func (s *Store) ActivityCounts(ctx context.Context) (ActivityCounts, error) {
	var c ActivityCounts
	err := s.db.QueryRowContext(ctx, `
		SELECT
		  (SELECT COUNT(*) FROM runs WHERE status IN ('queued','running','waiting_approval')),
		  (SELECT COUNT(*) FROM task_graphs WHERE status = 'active'),
		  (SELECT COUNT(*) FROM dag_tasks
		     WHERE status IN ('pending','ready','assigned','running','in_review')
		       AND graph_id IN (SELECT id FROM task_graphs WHERE status = 'active')),
		  (SELECT COUNT(*) FROM workflow_runs WHERE status IN ('queued','running')),
		  (SELECT COUNT(*) FROM approvals WHERE status = 'pending'),
		  (SELECT COUNT(*) FROM threads t
		     WHERE t.status != 'outcome_unknown' AND EXISTS (
		       SELECT 1 FROM messages m
		       WHERE m.thread_id = t.id
		         AND m.author_type = 'human'
		         AND m.id > t.reset_seq
		         AND m.id > t.cancel_seq
		         AND m.id > `+consumptionBoundarySQL+`
		     ))
	`).Scan(&c.Runs, &c.TaskGraphs, &c.DagTasks, &c.WorkflowRuns, &c.PendingApprovals, &c.UnconsumedThreads)
	return c, err
}

// ThreadActivityCounts samples every persisted busy signal for a single thread
// in one round trip. Used by storage cleanup guards to refuse deleting deps
// when a thread has running/queued runs, active DAGs, active workflow runs,
// pending approvals, or unconsumed human messages.
func (s *Store) ThreadActivityCounts(ctx context.Context, threadID string) (ActivityCounts, error) {
	var c ActivityCounts
	err := s.db.QueryRowContext(ctx, `
		SELECT
		  (SELECT COUNT(*) FROM runs WHERE thread_id = ? AND status IN ('queued','running','waiting_approval')),
		  (SELECT COUNT(*) FROM task_graphs WHERE thread_id = ? AND status IN ('active','paused')),
		  (SELECT COUNT(*) FROM dag_tasks
		     WHERE thread_id = ? AND status IN ('pending','ready','assigned','running','in_review')
		       AND graph_id IN (SELECT id FROM task_graphs WHERE status IN ('active','paused'))),
		  (SELECT COUNT(*) FROM workflow_runs WHERE thread_id = ? AND status IN ('queued','running')),
		  (SELECT COUNT(*) FROM approvals WHERE thread_id = ? AND status = 'pending'),
		  (SELECT COUNT(*) FROM threads t
		     WHERE t.id = ? AND t.status != 'outcome_unknown' AND EXISTS (
		       SELECT 1 FROM messages m
		       WHERE m.thread_id = t.id
		         AND m.author_type = 'human'
		         AND m.id > t.reset_seq
		         AND m.id > t.cancel_seq
		         AND m.id > `+consumptionBoundarySQL+`
		     ))
	`, threadID, threadID, threadID, threadID, threadID, threadID).Scan(
		&c.Runs, &c.TaskGraphs, &c.DagTasks, &c.WorkflowRuns, &c.PendingApprovals, &c.UnconsumedThreads,
	)
	return c, err
}

// --- Settings ---

func (s *Store) GetAllSettings(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT key, value FROM settings")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, rows.Err()
}

// GetSetting returns the raw string value for key.
func (s *Store) GetSetting(ctx context.Context, key string) (string, bool) {
	var val string
	if err := s.db.QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", key).Scan(&val); err != nil {
		return "", false
	}
	return val, true
}

// GetSettingStrict is GetSetting but distinguishes a read failure from a
// missing key — callers gating destructive actions must refuse on error
// rather than fall back to a default.
func (s *Store) GetSettingStrict(ctx context.Context, key string) (string, bool, error) {
	var val string
	err := s.db.QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", key).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return val, true, nil
}

func (s *Store) GetSettingInt(ctx context.Context, key string, fallback int) int {
	var val string
	if err := s.db.QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", key).Scan(&val); err != nil {
		return fallback
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func (s *Store) SetSetting(ctx context.Context, key, value string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO settings(key, value) VALUES(?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value
	`, key, value)
	return err
}

// SetSettings writes a batch of settings inside one transaction: either all
// keys are persisted or none are. Keys are applied in sorted order for
// deterministic behavior.
func (s *Store) SetSettings(ctx context.Context, kv map[string]string) error {
	if len(kv) == 0 {
		return nil
	}
	keys := make([]string, 0, len(kv))
	for k := range kv {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, k := range keys {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO settings(key, value) VALUES(?, ?)
			ON CONFLICT(key) DO UPDATE SET value = excluded.value
		`, k, kv[k]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// --- Update events ---

// UpdateEvent is one row of the auto-update audit log.
type UpdateEvent struct {
	ID      int64  `json:"id"`
	TS      int64  `json:"ts"`
	Kind    string `json:"kind"`
	Version string `json:"version"`
	Detail  string `json:"detail"`
}

// AddUpdateEvent appends one audit row. kind is a short machine token
// (check|download|verified|installed|failed|cancelled|rolled_back|skipped).
func (s *Store) AddUpdateEvent(ctx context.Context, kind, version, detail string) error {
	if _, err := s.db.ExecContext(ctx,
		"INSERT INTO update_events(ts, kind, version, detail) VALUES(?, ?, ?, ?)",
		time.Now().Unix(), kind, version, detail); err != nil {
		return err
	}
	// Bound the audit log: the periodic check loop would otherwise append a
	// row every interval forever. Keep the newest 200.
	_, err := s.db.ExecContext(ctx,
		"DELETE FROM update_events WHERE id NOT IN (SELECT id FROM update_events ORDER BY id DESC LIMIT 200)")
	return err
}

// ListUpdateEvents returns the most recent events, newest first.
func (s *Store) ListUpdateEvents(ctx context.Context, limit int) ([]UpdateEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx,
		"SELECT id, ts, kind, version, detail FROM update_events ORDER BY ts DESC, id DESC LIMIT ?", limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []UpdateEvent
	for rows.Next() {
		var e UpdateEvent
		if err := rows.Scan(&e.ID, &e.TS, &e.Kind, &e.Version, &e.Detail); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// --- Agents ---

func (s *Store) CreateAgent(ctx context.Context, a Agent) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO agents(id, name, avatar_url, role_prompt, runtime, model, effort, mode, api_base_url, api_key, enabled)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, a.ID, a.Name, a.AvatarURL, a.RolePrompt, a.Runtime, a.Model, a.Effort, a.Mode, a.APIBaseURL, a.APIKey, boolToInt(a.Enabled))
	return err
}

func (s *Store) UpdateAgent(ctx context.Context, a Agent) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE agents SET name=?, avatar_url=?, role_prompt=?, runtime=?, model=?, effort=?, mode=?, api_base_url=?, api_key=?, enabled=?
		WHERE id=?
	`, a.Name, a.AvatarURL, a.RolePrompt, a.Runtime, a.Model, a.Effort, a.Mode, a.APIBaseURL, a.APIKey, boolToInt(a.Enabled), a.ID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) DeleteAgent(ctx context.Context, id string) error {
	var refCount int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM channels WHERE default_agent_id = ?", id).Scan(&refCount); err != nil {
		return err
	}
	if refCount > 0 {
		return ErrAgentInUse
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, "DELETE FROM agents WHERE id = ?", id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM agent_roles WHERE agent_id = ?", id); err != nil {
		return err
	}
	return tx.Commit()
}

// DeleteAgentForce reassigns any channels referencing id and deletes the agent atomically.
func (s *Store) DeleteAgentForce(ctx context.Context, id, reassignTo string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, "UPDATE channels SET default_agent_id = ? WHERE default_agent_id = ?", reassignTo, id); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM agents WHERE id = ?", id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM agent_roles WHERE agent_id = ?", id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) GetAgent(ctx context.Context, id string) (Agent, error) {
	var a Agent
	var enabled int
	err := s.db.QueryRowContext(ctx, `
		SELECT id, name, avatar_url, role_prompt, runtime, model, effort, mode, api_base_url, api_key, enabled
		FROM agents WHERE id = ?
	`, id).Scan(&a.ID, &a.Name, &a.AvatarURL, &a.RolePrompt, &a.Runtime, &a.Model, &a.Effort, &a.Mode, &a.APIBaseURL, &a.APIKey, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrNotFound
	}
	a.Enabled = enabled != 0
	return a, err
}

func (s *Store) GetAgentByName(ctx context.Context, name string) (Agent, error) {
	var a Agent
	var enabled int
	err := s.db.QueryRowContext(ctx, `
		SELECT id, name, avatar_url, role_prompt, runtime, model, effort, mode, api_base_url, api_key, enabled
		FROM agents WHERE name = ?
	`, name).Scan(&a.ID, &a.Name, &a.AvatarURL, &a.RolePrompt, &a.Runtime, &a.Model, &a.Effort, &a.Mode, &a.APIBaseURL, &a.APIKey, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrNotFound
	}
	a.Enabled = enabled != 0
	return a, err
}

func (s *Store) ListAgents(ctx context.Context, onlyEnabled bool) ([]Agent, error) {
	query := "SELECT id, name, avatar_url, role_prompt, runtime, model, effort, mode, api_base_url, api_key, enabled FROM agents"
	if onlyEnabled {
		query += " WHERE enabled = 1"
	}
	query += " ORDER BY rowid ASC"
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Agent
	for rows.Next() {
		var a Agent
		var enabled int
		if err := rows.Scan(&a.ID, &a.Name, &a.AvatarURL, &a.RolePrompt, &a.Runtime, &a.Model, &a.Effort, &a.Mode, &a.APIBaseURL, &a.APIKey, &enabled); err != nil {
			return nil, err
		}
		a.Enabled = enabled != 0
		out = append(out, a)
	}
	return out, rows.Err()
}

// --- Agent role bindings ---

func (s *Store) UpsertAgentRole(ctx context.Context, r AgentRole) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO agent_roles(role_id, agent_id, guild_id, role_name, managed, created_at)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(role_id) DO UPDATE SET agent_id = excluded.agent_id, guild_id = excluded.guild_id, role_name = excluded.role_name, managed = excluded.managed
	`, r.RoleID, r.AgentID, r.GuildID, r.RoleName, boolToInt(r.Managed), time.Now().Unix())
	return err
}

// ReplaceAgentRoleBinding atomically removes all bindings for (agentID, guildID)
// and optionally inserts r as the single binding. r == nil clears the binding.
func (s *Store) ReplaceAgentRoleBinding(ctx context.Context, agentID, guildID string, r *AgentRole) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM agent_roles WHERE agent_id = ? AND guild_id = ?", agentID, guildID); err != nil {
		return err
	}
	if r != nil {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO agent_roles(role_id, agent_id, guild_id, role_name, managed, created_at)
			VALUES(?, ?, ?, ?, ?, ?)
		`, r.RoleID, r.AgentID, r.GuildID, r.RoleName, boolToInt(r.Managed), time.Now().Unix()); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) DeleteAgentRole(ctx context.Context, roleID string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM agent_roles WHERE role_id = ?", roleID)
	return err
}

func (s *Store) DeleteAgentRolesByAgent(ctx context.Context, agentID string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM agent_roles WHERE agent_id = ?", agentID)
	return err
}

func (s *Store) GetAgentIDByRole(ctx context.Context, roleID string) (string, error) {
	var agentID string
	err := s.db.QueryRowContext(ctx, "SELECT agent_id FROM agent_roles WHERE role_id = ?", roleID).Scan(&agentID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return agentID, err
}

func (s *Store) ListAgentRoles(ctx context.Context) ([]AgentRole, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT role_id, agent_id, guild_id, role_name, managed, created_at FROM agent_roles ORDER BY created_at ASC, role_id ASC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AgentRole
	for rows.Next() {
		var r AgentRole
		var managed int
		if err := rows.Scan(&r.RoleID, &r.AgentID, &r.GuildID, &r.RoleName, &managed, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.Managed = managed != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- Channels ---

func normalizeNodeID(nodeID string) string {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return DefaultNodeID
	}
	return nodeID
}

func (s *Store) CreateChannel(ctx context.Context, c Channel) error {
	tasksJSON, err := marshalVerifyTasks(c.VerifyTasks)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO channels(id, discord_channel_id, name, default_agent_id, node_id, webhook_url, repo_url, repo_path, local_worktree_enabled, copy_files, setup_cmd, auto_push_branch, channel_prompt, turn_budget, verify_tasks, verify_max_concurrent)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, c.ID, c.DiscordChannelID, c.Name, c.DefaultAgentID, normalizeNodeID(c.NodeID), c.WebhookURL, c.RepoURL, c.RepoPath, boolToInt(c.LocalWorktreeEnabled), c.CopyFiles, c.SetupCmd, boolToInt(c.AutoPushBranch), c.ChannelPrompt, c.TurnBudget, tasksJSON, c.VerifyMaxConcurrent)
	return err
}

func (s *Store) UpdateChannel(ctx context.Context, c Channel) error {
	tasksJSON, err := marshalVerifyTasks(c.VerifyTasks)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE channels
		SET discord_channel_id=?, name=?, default_agent_id=?, node_id=?, repo_url=?, repo_path=?, local_worktree_enabled=?, copy_files=?, setup_cmd=?, auto_push_branch=?, channel_prompt=?, turn_budget=?, verify_tasks=?, verify_max_concurrent=?
		WHERE id=?
	`, c.DiscordChannelID, c.Name, c.DefaultAgentID, normalizeNodeID(c.NodeID), c.RepoURL, c.RepoPath, boolToInt(c.LocalWorktreeEnabled), c.CopyFiles, c.SetupCmd, boolToInt(c.AutoPushBranch), c.ChannelPrompt, c.TurnBudget, tasksJSON, c.VerifyMaxConcurrent, c.ID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdateChannelWebhook(ctx context.Context, channelID, webhookURL string) error {
	res, err := s.db.ExecContext(ctx, "UPDATE channels SET webhook_url=? WHERE id=?", webhookURL, channelID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) DeleteChannel(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, "DELETE FROM channels WHERE id=?", id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

const channelColumns = `id, discord_channel_id, name, default_agent_id, node_id, webhook_url, repo_url, repo_path, local_worktree_enabled, copy_files, setup_cmd, auto_push_branch, channel_prompt, turn_budget, verify_tasks, verify_max_concurrent`

func (s *Store) GetChannel(ctx context.Context, id string) (Channel, error) {
	return s.scanChannelRow(s.db.QueryRowContext(ctx, `
		SELECT `+channelColumns+`
		FROM channels WHERE id = ?
	`, id))
}

func (s *Store) GetChannelByDiscordID(ctx context.Context, discordChannelID string) (Channel, error) {
	return s.scanChannelRow(s.db.QueryRowContext(ctx, `
		SELECT `+channelColumns+`
		FROM channels WHERE discord_channel_id = ?
	`, discordChannelID))
}

func (s *Store) ListChannels(ctx context.Context) ([]Channel, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+channelColumns+`
		FROM channels ORDER BY rowid ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Channel
	for rows.Next() {
		var c Channel
		var localWT int
		var autoPush int
		var tasksJSON string
		if err := rows.Scan(&c.ID, &c.DiscordChannelID, &c.Name, &c.DefaultAgentID, &c.NodeID, &c.WebhookURL, &c.RepoURL, &c.RepoPath, &localWT, &c.CopyFiles, &c.SetupCmd, &autoPush, &c.ChannelPrompt, &c.TurnBudget, &tasksJSON, &c.VerifyMaxConcurrent); err != nil {
			return nil, err
		}
		c.NodeID = normalizeNodeID(c.NodeID)
		c.LocalWorktreeEnabled = localWT != 0
		c.AutoPushBranch = autoPush != 0
		c.VerifyTasks = decodeVerifyTasks(tasksJSON)
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) scanChannelRow(row *sql.Row) (Channel, error) {
	var c Channel
	var localWT int
	var autoPush int
	var tasksJSON string
	err := row.Scan(&c.ID, &c.DiscordChannelID, &c.Name, &c.DefaultAgentID, &c.NodeID, &c.WebhookURL, &c.RepoURL, &c.RepoPath, &localWT, &c.CopyFiles, &c.SetupCmd, &autoPush, &c.ChannelPrompt, &c.TurnBudget, &tasksJSON, &c.VerifyMaxConcurrent)
	if errors.Is(err, sql.ErrNoRows) {
		return c, ErrNotFound
	}
	c.NodeID = normalizeNodeID(c.NodeID)
	c.LocalWorktreeEnabled = localWT != 0
	c.AutoPushBranch = autoPush != 0
	c.VerifyTasks = decodeVerifyTasks(tasksJSON)
	return c, err
}

func marshalVerifyTasks(tasks []VerifyTask) (string, error) {
	if len(tasks) == 0 {
		return "[]", nil
	}
	b, err := json.Marshal(tasks)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func unmarshalVerifyTasks(raw string) ([]VerifyTask, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if trimmed == "null" {
		return nil, errors.New("verify_tasks must be a JSON array, got null")
	}
	var tasks []VerifyTask
	if err := json.Unmarshal([]byte(trimmed), &tasks); err != nil {
		return nil, err
	}
	return tasks, nil
}

func decodeVerifyTasks(raw string) []VerifyTask {
	tasks, err := unmarshalVerifyTasks(raw)
	if err != nil {
		return nil
	}
	return tasks
}

// --- Threads ---

func (s *Store) CreateThread(ctx context.Context, t Thread) error {
	now := time.Now().Unix()
	if t.CreatedAt == 0 {
		t.CreatedAt = now
	}
	if t.UpdatedAt == 0 {
		t.UpdatedAt = now
	}
	t.NodeID = strings.TrimSpace(t.NodeID)
	if t.NodeID == "" {
		if t.ChannelID != "" {
			var chNode string
			if err := s.db.QueryRowContext(ctx, "SELECT node_id FROM channels WHERE id = ?", t.ChannelID).Scan(&chNode); err == nil {
				t.NodeID = normalizeNodeID(chNode)
			}
		}
		if t.NodeID == "" {
			t.NodeID = DefaultNodeID
		}
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO threads(id, channel_id, discord_thread_id, title, workspace_path, workspace_type, branch_name, base_ref, node_id, status, turn_budget, turns_used, reset_seq, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, t.ID, t.ChannelID, t.DiscordThreadID, t.Title, t.WorkspacePath, t.WorkspaceType, t.BranchName, t.BaseRef, t.NodeID, t.Status, t.TurnBudget, t.TurnsUsed, t.ResetSeq, t.CreatedAt, t.UpdatedAt)
	return err
}

func (s *Store) GetThread(ctx context.Context, id string) (Thread, error) {
	var t Thread
	row := s.db.QueryRowContext(ctx, `
		SELECT id, channel_id, discord_thread_id, title, workspace_path, workspace_type, branch_name, base_ref, node_id, status, turn_budget, turns_used, reset_seq, cancel_seq, created_at, updated_at
		FROM threads WHERE id = ?
	`, id)
	err := scanThread(row, &t)
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

func (s *Store) GetThreadByDiscordID(ctx context.Context, discordThreadID string) (Thread, error) {
	var t Thread
	row := s.db.QueryRowContext(ctx, `
		SELECT id, channel_id, discord_thread_id, title, workspace_path, workspace_type, branch_name, base_ref, node_id, status, turn_budget, turns_used, reset_seq, cancel_seq, created_at, updated_at
		FROM threads WHERE discord_thread_id = ?
	`, discordThreadID)
	err := scanThread(row, &t)
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

// ThreadCursor is an exclusive keyset position in the threads list ordering
// (updated_at DESC, id DESC).
type ThreadCursor struct {
	UpdatedAt int64
	ID        string
}

func (s *Store) ListThreads(ctx context.Context, limit int) ([]Thread, error) {
	items, _, err := s.ListThreadsPage(ctx, nil, limit)
	return items, err
}

// ListThreadsPage returns up to limit threads ordered by (updated_at DESC, id DESC).
// When before is non-nil only rows strictly older than the cursor are returned.
// hasMore reports whether older rows exist beyond the returned page.
// Note: updated_at is mutable, so rows can move between pages across requests;
// there is no cross-request snapshot guarantee.
func (s *Store) ListThreadsPage(ctx context.Context, before *ThreadCursor, limit int) ([]Thread, bool, error) {
	if limit <= 0 {
		limit = 100
	}
	query := `
		SELECT id, channel_id, discord_thread_id, title, workspace_path, workspace_type, branch_name, base_ref, node_id, status, turn_budget, turns_used, reset_seq, cancel_seq, created_at, updated_at
		FROM threads
	`
	var args []any
	if before != nil {
		query += " WHERE updated_at < ? OR (updated_at = ? AND id < ?)"
		args = append(args, before.UpdatedAt, before.UpdatedAt, before.ID)
	}
	query += " ORDER BY updated_at DESC, id DESC LIMIT ?"
	args = append(args, limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []Thread
	for rows.Next() {
		var t Thread
		if err := scanThread(rows, &t); err != nil {
			return nil, false, err
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	hasMore := len(out) > limit
	if hasMore {
		out = out[:limit]
	}
	return out, hasMore, nil
}

func (s *Store) UpdateThreadStatus(ctx context.Context, id, status string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE threads SET status=?, updated_at=? WHERE id=?", status, time.Now().Unix(), id)
	return err
}

// UpdateThreadNodeID assigns an execution node to a thread (clearing 'paused' if set).
func (s *Store) UpdateThreadNodeID(ctx context.Context, threadID, nodeID string) error {
	nid := strings.TrimSpace(nodeID)
	if nid == "" {
		return errors.New("node_id must not be empty")
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE threads
		SET node_id = ?,
		    status = CASE WHEN status = 'paused' THEN 'open' ELSE status END,
		    updated_at = ?
		WHERE id = ?
	`, nid, time.Now().Unix(), threadID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// LatestUnknownOutcomeRun returns the most recent run still marked
// 'outcome_unknown' for the thread, or ErrNoUnknownOutcome when none exists.
// It does not mutate state, so callers can validate preconditions (agent,
// node availability) before committing to a resolution.
func (s *Store) LatestUnknownOutcomeRun(ctx context.Context, threadID string) (Run, error) {
	r, err := scanRun(s.db.QueryRowContext(ctx, `
		SELECT `+runCols+`
		FROM runs
		WHERE thread_id = ? AND status = 'outcome_unknown'
		ORDER BY started_at DESC, id DESC
		LIMIT 1
	`, threadID))
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, ErrNoUnknownOutcome
	}
	if err != nil {
		return Run{}, err
	}
	return r, nil
}

// ResolveUnknownOutcome atomically verifies a thread is in 'outcome_unknown', transitions
// its status to newThreadStatus, updates its 'outcome_unknown' runs to newRunStatus,
// and returns the latest 'outcome_unknown' run (if present).
func (s *Store) ResolveUnknownOutcome(ctx context.Context, threadID, newThreadStatus, newRunStatus string) (Run, error) {
	return s.resolveUnknownOutcome(ctx, threadID, newThreadStatus, newRunStatus, false)
}

// ConfirmUnknownOutcome resolves an 'outcome_unknown' thread as human-confirmed
// (run -> 'confirmed_done'). In the same transaction it advances every session
// watermark for the thread past the unknown turn's trigger message, so the
// original instruction is not replayed as unseen input on the next turn.
func (s *Store) ConfirmUnknownOutcome(ctx context.Context, threadID, newThreadStatus string) (Run, error) {
	return s.resolveUnknownOutcome(ctx, threadID, newThreadStatus, "confirmed_done", true)
}

func (s *Store) resolveUnknownOutcome(ctx context.Context, threadID, newThreadStatus, newRunStatus string, confirmDone bool) (Run, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Run{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var status string
	if err := tx.QueryRowContext(ctx, "SELECT status FROM threads WHERE id = ?", threadID).Scan(&status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Run{}, ErrNotFound
		}
		return Run{}, err
	}
	if status != "outcome_unknown" {
		return Run{}, ErrNoUnknownOutcome
	}

	var latest Run
	latest, err = scanRun(tx.QueryRowContext(ctx, `
		SELECT `+runCols+`
		FROM runs
		WHERE thread_id = ? AND status = 'outcome_unknown'
		ORDER BY started_at DESC, id DESC
		LIMIT 1
	`, threadID))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Run{}, err
	}

	if newRunStatus != "" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE runs SET status = ? WHERE thread_id = ? AND status = 'outcome_unknown'
		`, newRunStatus, threadID); err != nil {
			return Run{}, err
		}
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE threads SET status = ?, updated_at = ? WHERE id = ? AND status = 'outcome_unknown'
	`, newThreadStatus, time.Now().Unix(), threadID)
	if err != nil {
		return Run{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return Run{}, ErrNoUnknownOutcome
	}

	if confirmDone && latest.TriggerMsgID > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE sessions SET last_seen_msg_id = ?
			WHERE thread_id = ? AND last_seen_msg_id < ?
		`, latest.TriggerMsgID, threadID, latest.TriggerMsgID); err != nil {
			return Run{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return Run{}, err
	}
	return latest, nil
}

// boundaryCoveredLegacy is the sentinel callers pass for
// runs.boundary_covered when the row predates the explicit
// boundary-marking mechanism (the column stays NULL on such rows):
// neither provably covered nor provably uncovered, so the legacy
// message-id evidence decides.
const boundaryCoveredLegacy = -1

// humanBoundaryCoveredRun reports whether a human !stop/!reset boundary
// already covers this run — the single per-run veto every audit shares.
// Coverage evidence, strongest first:
//
//   - boundaryCovered = 1: a stop/reset transaction explicitly marked
//     this run while it existed — the boundary strictly follows the
//     run's creation, whatever its trigger or message ordering.
//   - boundaryCovered = 0: the run was written under the marking
//     mechanism and no boundary has covered it since — never covered,
//     even when its trigger message predates a historical boundary (a
//     retried turn legitimately reuses the old trigger id, and a
//     triggerless turn has no message ordering at all).
//   - boundaryCoveredLegacy (NULL column): fall back to the only
//     ordering evidence old rows carry — a triggered run is covered
//     when reset_seq or cancel_seq reached its trigger message. A
//     triggerless legacy run has NO proof any boundary postdates its
//     creation, so it stays conservatively uncovered: historical
//     non-zero boundaries must never exempt work they cannot be shown
//     to have decided.
//
// Frozen threads keep their protection regardless — this only decides
// whether NEW freeze or upgrade work may treat the run as already
// decided.
func humanBoundaryCoveredRun(triggerMsgID, resetSeq, cancelSeq, boundaryCovered int64) bool {
	if boundaryCovered >= 0 {
		return boundaryCovered > 0
	}
	return triggerMsgID > 0 && (resetSeq >= triggerMsgID || cancelSeq >= triggerMsgID)
}

// recordThreadOutcomeFreezeTx writes the freeze marker for a thread that
// just transitioned into 'outcome_unknown' inside tx: head is the highest
// message id visible at freeze time, frozen_at the freeze timestamp, and
// cause/causeNode/lostConn the disconnect attribution automatic recovery
// needs — cause is 'node' (a specific node's connection was lost),
// 'startup' (daemon restart froze in-flight work), 'online' (an explicit
// online-anomaly verdict carried over from a run — manual recovery
// only), or ” (unattributed: online runtime ambiguity, legacy rows —
// manual recovery only).
// causeKind/causeRef pin the freeze to the exact work that was lost:
// 'run' + run_id for a serial turn, 'graphs' + comma-joined graph ids
// for DAG freezes — recovery never has to guess attribution from a
// time window. Callers must invoke it only when the freeze transition
// actually happened — an already-frozen thread keeps its FIRST marker.
func recordThreadOutcomeFreezeTx(ctx context.Context, tx sqlTx, threadID, cause, causeNode, lostConn, causeKind, causeRef string, now int64) error {
	var head int64
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(id), 0) FROM messages WHERE thread_id = ?`, threadID).Scan(&head); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO thread_outcomes(thread_id, head, frozen_at, cause, cause_node, lost_conn, cause_kind, cause_ref, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(thread_id) DO UPDATE SET
			head = excluded.head,
			frozen_at = excluded.frozen_at,
			cause = excluded.cause,
			cause_node = excluded.cause_node,
			lost_conn = excluded.lost_conn,
			cause_kind = excluded.cause_kind,
			cause_ref = excluded.cause_ref,
			wake_pending = 0,
			wake_agent_id = '',
			wake_note_msg_id = 0,
			wake_notice = '',
			wake_claim_run_id = '',
			wake_claim_note_id = 0,
			wake_dispatch_at = 0,
			updated_at = excluded.updated_at
	`, threadID, head, now, cause, causeNode, lostConn, causeKind, causeRef, now, now)
	return err
}

// MarkThreadOutcomeUnknown atomically freezes a thread into
// 'outcome_unknown' and records the freeze marker used by automatic
// node-reconnect recovery. cause/causeNode/lostConn attribute the freeze
// to a disconnect: pass ("node", nodeID, deadConnID) when a specific
// connection generation was lost, ("startup", "", "") for crash-recovery
// freezes, ("online", "", "") when the freeze carries an explicit
// online-anomaly verdict, or ("", "", "") when the cause is not a node
// disconnect (e.g. an online worker reporting an ambiguous turn) —
// unattributed freezes never auto-resume. causeKind/causeRef identify
// the interrupted work
// ('run'+run_id, 'graphs'+comma-joined ids, or ” when unknown). It is
// a no-op when the thread is already frozen or missing, preserving the
// FIRST freeze's marker; like the previous unconditional
// UpdateThreadStatus call sites it does not restrict which prior
// status may freeze.
func (s *Store) MarkThreadOutcomeUnknown(ctx context.Context, threadID, cause, causeNode, lostConn, causeKind, causeRef string) error {
	now := time.Now().Unix()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `
		UPDATE threads SET status = 'outcome_unknown', updated_at = ?
		WHERE id = ? AND status != 'outcome_unknown'
	`, now, threadID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return tx.Commit()
	}
	if err := recordThreadOutcomeFreezeTx(ctx, tx, threadID, cause, causeNode, lostConn, causeKind, causeRef, now); err != nil {
		return err
	}
	return tx.Commit()
}

// FrozenOutcomeThread is a thread parked in 'outcome_unknown' plus the
// freeze bookkeeping captured when protection engaged. OutcomeHead is the
// highest message id visible at freeze time; OutcomeFrozenAt is the unix
// freeze timestamp. Cause attributes the freeze: 'node' (CauseNode lost
// connection LostConn), 'startup' (daemon restart), 'online' (an explicit
// online-anomaly verdict — never auto-resumes), or ” (unattributed —
// online runtime ambiguity or a legacy freeze, which never auto-resumes).
// CauseKind/CauseRef pin the interrupted work: 'run'+run id for serial
// turns, 'graphs'+comma-joined graph ids for DAG freezes, ” when the
// freeze predates precise attribution (callers then fall back to the
// timestamp-window heuristic). All marker fields are zero/empty when no
// marker row exists.
type FrozenOutcomeThread struct {
	Thread
	OutcomeHead     int64
	OutcomeFrozenAt int64
	Cause           string
	CauseNode       string
	LostConn        string
	CauseKind       string
	CauseRef        string
}

// OutcomeFreezeIdentity pins an automatic resume to the exact freeze
// marker the caller scanned: head/frozen_at bound the freeze instant,
// cause/cause_node/lost_conn carry its disconnect attribution and
// cause_kind/cause_ref identify the interrupted work. The resolve
// transaction re-reads the live marker and refuses when ANY field
// moved — a stale scan can never lift a newer freeze's protection.
type OutcomeFreezeIdentity struct {
	Head      int64
	FrozenAt  int64
	Cause     string
	CauseNode string
	LostConn  string
	CauseKind string
	CauseRef  string
}

// FreezeIdentity projects the marker fields into the identity an
// auto-resume resolve must re-verify inside its transaction.
func (ft FrozenOutcomeThread) FreezeIdentity() OutcomeFreezeIdentity {
	return OutcomeFreezeIdentity{
		Head:      ft.OutcomeHead,
		FrozenAt:  ft.OutcomeFrozenAt,
		Cause:     ft.Cause,
		CauseNode: ft.CauseNode,
		LostConn:  ft.LostConn,
		CauseKind: ft.CauseKind,
		CauseRef:  ft.CauseRef,
	}
}

// FreezeIdentity returns the thread's current freeze-marker identity,
// or the zero value when no marker row exists.
func (s *Store) FreezeIdentity(ctx context.Context, threadID string) (OutcomeFreezeIdentity, error) {
	var idn OutcomeFreezeIdentity
	err := s.db.QueryRowContext(ctx, `
		SELECT head, frozen_at, cause, cause_node, lost_conn, cause_kind, cause_ref
		FROM thread_outcomes WHERE thread_id = ?
	`, threadID).Scan(&idn.Head, &idn.FrozenAt, &idn.Cause, &idn.CauseNode,
		&idn.LostConn, &idn.CauseKind, &idn.CauseRef)
	if errors.Is(err, sql.ErrNoRows) {
		return OutcomeFreezeIdentity{}, nil
	}
	return idn, err
}

// ListOutcomeUnknownThreads returns every thread currently guarded by
// outcome_unknown, each with its freeze marker (zero values when the
// marker row is absent).
func (s *Store) ListOutcomeUnknownThreads(ctx context.Context) ([]FrozenOutcomeThread, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, channel_id, discord_thread_id, title, workspace_path, workspace_type,
		       branch_name, base_ref, node_id, status, turn_budget, turns_used,
		       reset_seq, cancel_seq, created_at, updated_at
		FROM threads
		WHERE status = 'outcome_unknown'
		ORDER BY updated_at, id
	`)
	if err != nil {
		return nil, err
	}
	var out []FrozenOutcomeThread
	for rows.Next() {
		var ft FrozenOutcomeThread
		if err := scanThread(rows, &ft.Thread); err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, ft)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	if len(out) == 0 {
		return out, nil
	}
	markers := make(map[string]FrozenOutcomeThread, len(out))
	mrows, err := s.db.QueryContext(ctx, `
		SELECT thread_id, head, frozen_at, cause, cause_node, lost_conn, cause_kind, cause_ref
		FROM thread_outcomes
	`)
	if err != nil {
		return nil, err
	}
	defer mrows.Close()
	for mrows.Next() {
		var tid string
		var ft FrozenOutcomeThread
		if err := mrows.Scan(&tid, &ft.OutcomeHead, &ft.OutcomeFrozenAt, &ft.Cause, &ft.CauseNode, &ft.LostConn, &ft.CauseKind, &ft.CauseRef); err != nil {
			return nil, err
		}
		markers[tid] = ft
	}
	if err := mrows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		if m, ok := markers[out[i].ID]; ok {
			out[i].OutcomeHead = m.OutcomeHead
			out[i].OutcomeFrozenAt = m.OutcomeFrozenAt
			out[i].Cause = m.Cause
			out[i].CauseNode = m.CauseNode
			out[i].LostConn = m.LostConn
			out[i].CauseKind = m.CauseKind
			out[i].CauseRef = m.CauseRef
		}
	}
	return out, nil
}

// OutcomeWake is the durable pending-wake record written atomically with
// an auto-resume resolve: the recovery note message and the agent meant
// to receive it. WakePending stays set until a scheduler claims and
// fires the wake, so a crash or drain between unlock and dispatch can
// never lose the recovery silently.
type OutcomeWake struct {
	ThreadID        string
	Status          string
	ResetSeq        int64
	CancelSeq       int64
	ChannelID       string
	NodeID          string
	OutcomeHead     int64
	OutcomeFrozenAt int64
	Cause           string
	CauseNode       string
	LostConn        string
	CauseKind       string
	CauseRef        string
	WakePending     bool
	WakeAgentID     string
	WakeNoteMsgID   int64
	WakeNotice      string
	// WakeClaimRunID/WakeClaimNoteID/WakeDispatchAt describe the run
	// that consumed this wake, if any: the claiming run id, the note
	// message it was bound to, and the unix time dispatch began (0 =
	// claimed but never reached the point of no return). They are what
	// startup recovery uses to re-arm provably-undispatched claims and
	// freeze possibly-executed ones instead of replaying them.
	WakeClaimRunID  string
	WakeClaimNoteID int64
	WakeDispatchAt  int64
}

// outcomeWakeCols scans the thread + marker columns GetOutcomeWake and
// ListOutcomeWakes share. The marker fields let the wake path re-verify
// disconnect attribution and implicated nodes at fire time — state that
// may have changed since the resolve committed.
const outcomeWakeCols = `
	SELECT t.id, t.status, t.reset_seq, t.cancel_seq, t.channel_id, t.node_id,
	       COALESCE(o.head, 0), COALESCE(o.frozen_at, 0),
	       COALESCE(o.cause, ''), COALESCE(o.cause_node, ''), COALESCE(o.lost_conn, ''),
	       COALESCE(o.cause_kind, ''), COALESCE(o.cause_ref, ''),
	       COALESCE(o.wake_pending, 0),
	       COALESCE(o.wake_agent_id, ''), COALESCE(o.wake_note_msg_id, 0),
	       COALESCE(o.wake_notice, ''),
	       COALESCE(o.wake_claim_run_id, ''), COALESCE(o.wake_claim_note_id, 0),
	       COALESCE(o.wake_dispatch_at, 0)
	FROM thread_outcomes o JOIN threads t ON t.id = o.thread_id`

func scanOutcomeWake(row rowScanner) (OutcomeWake, error) {
	var w OutcomeWake
	var pending int
	err := row.Scan(&w.ThreadID, &w.Status, &w.ResetSeq, &w.CancelSeq,
		&w.ChannelID, &w.NodeID, &w.OutcomeHead, &w.OutcomeFrozenAt,
		&w.Cause, &w.CauseNode, &w.LostConn, &w.CauseKind, &w.CauseRef, &pending,
		&w.WakeAgentID, &w.WakeNoteMsgID, &w.WakeNotice,
		&w.WakeClaimRunID, &w.WakeClaimNoteID, &w.WakeDispatchAt)
	w.WakePending = pending != 0
	return w, err
}

// GetOutcomeWake returns the pending-wake record for a thread, or a
// zero OutcomeWake (WakePending=false) when none exists.
func (s *Store) GetOutcomeWake(ctx context.Context, threadID string) (OutcomeWake, error) {
	w, err := scanOutcomeWake(s.db.QueryRowContext(ctx,
		outcomeWakeCols+` WHERE o.thread_id = ?`, threadID))
	if errors.Is(err, sql.ErrNoRows) {
		return OutcomeWake{}, nil
	}
	return w, err
}

// ListOutcomeWakes returns every thread with an unfired auto-resume wake.
func (s *Store) ListOutcomeWakes(ctx context.Context) ([]OutcomeWake, error) {
	rows, err := s.db.QueryContext(ctx,
		outcomeWakeCols+` WHERE o.wake_pending != 0 ORDER BY t.updated_at, t.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OutcomeWake
	for rows.Next() {
		w, err := scanOutcomeWake(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// ClaimOutcomeWake atomically consumes a pending wake — but only while
// every boundary that could have vetoed it still holds: the thread must
// remain 'open', no !stop/!reset boundary may have reached the freeze
// head, and no task graph may be explicitly paused. The claim runs at
// chain start (not at fire time) so human boundaries landing anywhere
// in the register→claim gap still win; a refused claim leaves
// wake_pending set for the next sweep to re-verify or clear. Exactly
// one caller sees RowsAffected==1, so duplicate scans and racing sweeps
// can never fire the same recovery twice.
func (s *Store) ClaimOutcomeWake(ctx context.Context, threadID string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `
		UPDATE thread_outcomes
		SET wake_pending = 0,
		    wake_claim_run_id = '', wake_claim_note_id = 0, wake_dispatch_at = 0,
		    updated_at = ?
		WHERE thread_id = ? AND wake_pending != 0 AND wake_note_msg_id > 0
		  AND (SELECT status FROM threads t WHERE t.id = thread_outcomes.thread_id) = 'open'
		  AND (SELECT cancel_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
		  AND (SELECT reset_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
		  AND NOT EXISTS (
		      SELECT 1 FROM task_graphs g
		      WHERE g.thread_id = thread_outcomes.thread_id AND g.status = 'paused'
		  )
	`, time.Now().Unix(), threadID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ClaimOutcomeWakeAndCreateRun consumes a pending outcome wake and
// records the run that will carry it out in ONE transaction. The claim
// applies the same boundary guards as ClaimOutcomeWake; the run insert
// either commits with it or rolls the whole thing back — a crash or
// insert failure between the two can never leave the wake consumed
// with no run to show for it (or vice versa). Returns claimed=false
// when a boundary refused the claim; in that case nothing was written.
//
// The claim is bound to the exact recovery note the turn was built for:
// r.TriggerMsgID must equal the wake's wake_note_msg_id (the scheduler
// passes the note id it read at fire time as the chain's trigger), so a
// wake re-resolved to a NEW note between fire-time read and claim can
// never be consumed by a stale turn — the claim refuses, the newer wake
// stays pending, and the next sweep fires a fresh turn for it. On
// success the claim persists its identity — claiming run id, the note
// snapshot and a zero dispatch mark — so startup recovery can tell a
// provably-undispatched claim (safe to re-arm) from a possibly-executed
// one (outcome-unknown, never replayed).
func (s *Store) ClaimOutcomeWakeAndCreateRun(ctx context.Context, threadID string, r Run) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, `
		UPDATE thread_outcomes
		SET wake_pending = 0,
		    wake_claim_run_id = ?, wake_claim_note_id = wake_note_msg_id,
		    wake_dispatch_at = 0,
		    updated_at = ?
		WHERE thread_id = ? AND wake_pending != 0 AND wake_note_msg_id > 0
		  AND wake_note_msg_id = ?
		  AND (SELECT status FROM threads t WHERE t.id = thread_outcomes.thread_id) = 'open'
		  AND (SELECT cancel_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
		  AND (SELECT reset_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
		  AND NOT EXISTS (
		      SELECT 1 FROM task_graphs g
		      WHERE g.thread_id = thread_outcomes.thread_id AND g.status = 'paused'
		  )
	`, r.ID, time.Now().Unix(), threadID, r.TriggerMsgID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return false, nil
	}
	if err := insertRun(ctx, tx, r); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// ClearOutcomeWake drops a pending wake that must never fire (a human
// !stop/!reset or graph pause landed between resolve and dispatch). It
// also erases any claim bookkeeping: a cleared wake must never be
// resurrected by startup recovery as if it were still armed.
func (s *Store) ClearOutcomeWake(ctx context.Context, threadID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE thread_outcomes
		SET wake_pending = 0,
		    wake_claim_run_id = '', wake_claim_note_id = 0, wake_dispatch_at = 0,
		    updated_at = ?
		WHERE thread_id = ?`,
		time.Now().Unix(), threadID)
	return err
}

// RearmOutcomeWake restores a wake that was claimed but whose turn
// aborted before the request could reach the executor (the node dropped
// in the claim→dispatch gap, so nothing ran). The same boundary guards
// as ClaimOutcomeWake apply in reverse: a !stop/!reset or graph pause
// that landed after the claim still vetoes the re-arm, and
// fireOutcomeWake re-verifies node availability and drain state before
// refiring — the recovery simply waits for the next reconnect. The
// dispatch mark is reset: the pre-wire error proves the turn never
// reached the point of no return, so the re-armed wake is again
// provably undispatched. The claim identity stays as audit until the
// next claim overwrites it; wake_pending=1 already excludes the row
// from startup claim recovery.
func (s *Store) RearmOutcomeWake(ctx context.Context, threadID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE thread_outcomes
		SET wake_pending = 1, wake_dispatch_at = 0, updated_at = ?
		WHERE thread_id = ? AND wake_pending = 0 AND wake_note_msg_id > 0
		  AND (SELECT status FROM threads t WHERE t.id = thread_outcomes.thread_id) = 'open'
		  AND (SELECT cancel_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
		  AND (SELECT reset_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
		  AND NOT EXISTS (
		      SELECT 1 FROM task_graphs g
		      WHERE g.thread_id = thread_outcomes.thread_id AND g.status = 'paused'
		  )
	`, time.Now().Unix(), threadID)
	return err
}

// MarkOutcomeWakeDispatching records that the run which claimed the
// thread's outcome wake has reached the dispatch point of no return:
// from here on the request may reach the executor, so a crash can no
// longer prove the recovery turn never ran. It binds to the exact
// claiming run via wake_claim_run_id — a stale turn can never mark a
// newer wake — and requires the claim's note snapshot to still match
// the live wake_note_msg_id, so a wake superseded between claim and
// dispatch refuses the mark. First mark wins (wake_dispatch_at = 0 in
// the guard), making repeat calls harmless; the bool reports whether
// THIS call performed the transition. Returns false when no matching
// consumed claim exists — already dispatched, re-armed, cleared,
// superseded, or never claimed.
func (s *Store) MarkOutcomeWakeDispatching(ctx context.Context, threadID, runID string) (bool, error) {
	now := time.Now().Unix()
	res, err := s.db.ExecContext(ctx, `
		UPDATE thread_outcomes
		SET wake_dispatch_at = ?, updated_at = ?
		WHERE thread_id = ?
		  AND wake_pending = 0
		  AND wake_claim_run_id != ''
		  AND wake_claim_run_id = ?
		  AND wake_claim_note_id = wake_note_msg_id
		  AND wake_dispatch_at = 0
	`, now, now, threadID, runID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// AutoResumeResult reports what AutoResumeUnknownOutcome committed: the
// latest interrupted run (pre-transition status) and the persisted
// recovery-note message that anchors the pending wake.
type AutoResumeResult struct {
	Run         Run
	NoteMsgID   int64
	WakeAgentID string
}

// LatestOutcomeUnknownRun returns the most recent SERIAL run frozen as
// outcome_unknown on the thread. Runs referenced by dag_tasks are
// excluded: an old graph's interrupted subtasks must never hijack the
// wake target of a serial freeze. Callers use it to pick the agent an
// auto-resume should wake before the resolve transaction; a missing row
// yields a zero Run with ErrNoRows.
func (s *Store) LatestOutcomeUnknownRun(ctx context.Context, threadID string) (Run, error) {
	return scanRun(s.db.QueryRowContext(ctx, `
		SELECT `+runCols+`
		FROM runs
		WHERE thread_id = ? AND status = 'outcome_unknown'
		  AND id NOT IN (SELECT run_id FROM dag_tasks WHERE run_id != '')
		ORDER BY started_at DESC, id DESC
		LIMIT 1
	`, threadID))
}

// OutcomeFreezeCause returns the disconnect attribution recorded on the
// thread's freeze marker ('node', 'startup' or ” for unattributed), or
// "" when no marker row exists. Used by user-facing hints that must not
// promise automatic recovery for freezes that can never auto-resume.
func (s *Store) OutcomeFreezeCause(ctx context.Context, threadID string) (string, error) {
	var cause string
	err := s.db.QueryRowContext(ctx,
		`SELECT cause FROM thread_outcomes WHERE thread_id = ?`, threadID).Scan(&cause)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return cause, err
}

// AutoResumeUnknownOutcome resolves an 'outcome_unknown' thread as a
// SYSTEM-automatic node-reconnect recovery. Bookkeeping matches
// ConfirmUnknownOutcome — runs move to 'auto_resumed' (an honest label,
// never 'confirmed_done' which would fake a human confirmation) and the
// thread reopens — but the transition additionally requires the freeze
// marker and yields to any human boundary: it refuses when no marker
// exists (legacy/unattributed freeze), when the live marker no longer
// matches expected (a NEWER freeze replaced the one the caller scanned
// — the stale scan must never lift it), when reset_seq/cancel_seq
// reached the freeze head (a human !reset/!stop intervened), when any
// 'outcome_unknown' run on the thread falls outside the freeze's
// recorded scope (an online anomaly that landed while the thread was
// already frozen keeps its own human-confirmation protection), when any
// run this transition would flip still has durable online-verdict
// evidence whose SQLite attribution never committed (the side log is
// checked inside the transaction under the per-run verdict stripes —
// main-db 'node'/'startup' proof alone is not sufficient),
// or — for DAG-attributed freezes (refuseIfGraphPaused) — when a task
// graph on the thread is explicitly paused. The recovery note and the
// pending-wake intent are written in the SAME transaction, so unlock
// can never leave a thread open with its recovery brief missing or its
// wake forgotten; the scheduler claims the wake via ClaimOutcomeWake
// once it re-verifies stop/reset/drain state. Returns
// ErrNoUnknownOutcome for every guard failure so callers can treat
// races with !confirm/!retry/!reset uniformly.
func (s *Store) AutoResumeUnknownOutcome(ctx context.Context, threadID string, expected OutcomeFreezeIdentity, noteContent, wakeAgentID, wakeNotice string, refuseIfGraphPaused bool) (AutoResumeResult, error) {
	// NOTE: no verdict lock is held while acquiring the SQLite
	// connection or waiting on its write lock — that head-of-line
	// blocking is exactly what let a parked resume stall verdict
	// persistence for unrelated runs. The per-run stripes are taken
	// below, only after every database guard has passed and only for
	// the 'outcome_unknown' runs this transaction would flip.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return AutoResumeResult{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var status string
	var resetSeq, cancelSeq int64
	if err := tx.QueryRowContext(ctx,
		`SELECT status, reset_seq, cancel_seq FROM threads WHERE id = ?`, threadID,
	).Scan(&status, &resetSeq, &cancelSeq); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AutoResumeResult{}, ErrNotFound
		}
		return AutoResumeResult{}, err
	}
	if status != "outcome_unknown" {
		return AutoResumeResult{}, ErrNoUnknownOutcome
	}
	var marker OutcomeFreezeIdentity
	if err := tx.QueryRowContext(ctx, `
		SELECT head, frozen_at, cause, cause_node, lost_conn, cause_kind, cause_ref
		FROM thread_outcomes WHERE thread_id = ?
	`, threadID).Scan(&marker.Head, &marker.FrozenAt, &marker.Cause,
		&marker.CauseNode, &marker.LostConn, &marker.CauseKind, &marker.CauseRef); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AutoResumeResult{}, ErrNoUnknownOutcome
		}
		return AutoResumeResult{}, err
	}
	// The scan→commit gap is where a resolved-then-refrozen thread
	// slips through: the caller's checks (cause, node availability,
	// freeze work) all describe the marker AS SCANNED, so the live
	// marker must still be exactly that freeze — every field, not just
	// the head the boundary guards need.
	if marker != expected {
		return AutoResumeResult{}, ErrNoUnknownOutcome
	}
	// Cause admission inside the transaction, not only in the caller's
	// pre-checks: only disconnect/startup-attributed freezes may
	// auto-resolve. An unattributed marker is an online anomaly or a
	// legacy freeze whose unknown outcome still needs human
	// confirmation — a caller holding a perfectly valid identity for it
	// must be refused here too.
	if marker.Cause != "node" && marker.Cause != "startup" {
		return AutoResumeResult{}, ErrNoUnknownOutcome
	}
	head := marker.Head
	if head <= 0 || resetSeq >= head || cancelSeq >= head {
		return AutoResumeResult{}, ErrNoUnknownOutcome
	}
	if refuseIfGraphPaused {
		var paused int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM task_graphs WHERE thread_id = ? AND status = 'paused'`,
			threadID).Scan(&paused); err != nil {
			return AutoResumeResult{}, err
		}
		if paused > 0 {
			return AutoResumeResult{}, ErrNoUnknownOutcome
		}
	}

	// Scope guard: every 'outcome_unknown' run on the thread must
	// belong to THIS freeze — with ONE exemption: a run a human
	// !stop/!reset boundary already covers is decided work the operator
	// resolved before this freeze existed (the same veto the startup
	// orphan audit applies). Such foreign runs neither need the
	// freeze's scope nor block it, and this transition never flips
	// them. A second unknown turn that landed while the thread was
	// already frozen — an online anomaly on a healthy node, say — is
	// not the disconnect/startup work being resumed and is not
	// human-decided either, so it still vetoes the whole resume and
	// stays on the manual path. Precise markers scope the covered runs
	// ('run'+id, 'graphs'+ids); kind='' markers recorded no scope and
	// keep the historical blanket semantics.
	unknown, err := outcomeUnknownRunsTx(ctx, tx, threadID)
	if err != nil {
		return AutoResumeResult{}, err
	}
	flippable, covered, err := outcomeRunsCoveredByFreeze(ctx, tx, threadID, marker, unknown, resetSeq, cancelSeq)
	if err != nil {
		return AutoResumeResult{}, err
	}
	if !covered {
		return AutoResumeResult{}, ErrNoUnknownOutcome
	}

	// Durable-verdict guard: the coverage check above reads only the
	// main database, but pending side-log evidence proves an online
	// anomaly whose attribution write never committed — the run row can
	// still carry 'node'/'startup' proof. Resuming past it would stamp
	// 'auto_resumed' and let verdict cleanup retire the record as
	// resolved, silently dropping a possibly-executed turn's
	// human-confirmation protection. Any pending record for a run this
	// transition would flip refuses the whole resume; records belonging
	// to other threads, non-unknown runs, or human-decided foreign runs
	// this transition leaves untouched never block it.
	//
	// The check and the commit are serialized per run: holding every
	// flipped run's verdict stripe from here through tx.Commit makes a
	// racing recordOnlineVerdict either verifiably exist at check time
	// (resume refuses) or land only after the commit (the run is
	// resolved and the verdict legitimately loses the race). Only these
	// runs' stripes are held, so an auto-resume waiting on the SQLite
	// connection or write lock never blocks verdicts for unrelated
	// turns.
	unlockVerdicts := s.lockOnlineVerdictStripes(flippable)
	defer unlockVerdicts()
	pending, err := s.runsHavePendingOnlineVerdict(flippable)
	if err != nil {
		return AutoResumeResult{}, err
	}
	if pending {
		return AutoResumeResult{}, ErrNoUnknownOutcome
	}

	var latest Run
	latest, err = scanRun(tx.QueryRowContext(ctx, `
		SELECT `+runCols+`
		FROM runs
		WHERE thread_id = ? AND status = 'outcome_unknown'
		ORDER BY started_at DESC, id DESC
		LIMIT 1
	`, threadID))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return AutoResumeResult{}, err
	}

	// Flip exactly the runs the scope guard admitted — the freeze's own
	// work. Human-decided foreign runs keep their outcome_unknown
	// status: they were never this freeze's to resolve, and stamping
	// them 'auto_resumed' would fake a safe recovery of possibly-
	// executed work the operator already chose to set aside.
	if len(flippable) > 0 {
		marks := strings.TrimSuffix(strings.Repeat("?,", len(flippable)), ",")
		args := make([]any, 0, len(flippable)+1)
		args = append(args, threadID)
		for _, id := range flippable {
			args = append(args, id)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE runs SET status = 'auto_resumed'
			WHERE thread_id = ? AND status = 'outcome_unknown' AND id IN (`+marks+`)
		`, args...); err != nil {
			return AutoResumeResult{}, err
		}
	}

	// Persist the recovery brief and the wake intent atomically with the
	// unlock: the note is what the woken turn triggers on, and
	// wake_pending survives crashes/drains until a scheduler claims it.
	noteRes, err := tx.ExecContext(ctx, `
		INSERT INTO messages(thread_id, author_type, author_id, kind, content, discord_msg_id, created_at)
		VALUES(?, 'system', 'scheduler', 'speech', ?, NULL, ?)
	`, threadID, noteContent, time.Now().Unix())
	if err != nil {
		return AutoResumeResult{}, err
	}
	noteMsgID, err := noteRes.LastInsertId()
	if err != nil {
		return AutoResumeResult{}, err
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE threads SET status = 'open', updated_at = ? WHERE id = ? AND status = 'outcome_unknown'
	`, time.Now().Unix(), threadID)
	if err != nil {
		return AutoResumeResult{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return AutoResumeResult{}, ErrNoUnknownOutcome
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE thread_outcomes
		SET wake_pending = 1, wake_agent_id = ?, wake_note_msg_id = ?, wake_notice = ?, updated_at = ?
		WHERE thread_id = ?
	`, wakeAgentID, noteMsgID, wakeNotice, time.Now().Unix(), threadID); err != nil {
		return AutoResumeResult{}, err
	}

	if latest.TriggerMsgID > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE sessions SET last_seen_msg_id = ?
			WHERE thread_id = ? AND last_seen_msg_id < ?
		`, latest.TriggerMsgID, threadID, latest.TriggerMsgID); err != nil {
			return AutoResumeResult{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return AutoResumeResult{}, err
	}
	return AutoResumeResult{Run: latest, NoteMsgID: noteMsgID, WakeAgentID: wakeAgentID}, nil
}

// outcomeUnknownRun is one 'outcome_unknown' run row plus the trigger
// message, persisted attribution and boundary coverage the
// freeze-scope guard needs.
type outcomeUnknownRun struct {
	id      string
	cause   string
	trigger int64
	covered int64
}

// outcomeUnknownRunsTx lists every 'outcome_unknown' run on the thread
// inside the caller's transaction, so the set matches the guarded
// UPDATE's snapshot exactly.
func outcomeUnknownRunsTx(ctx context.Context, tx sqlTx, threadID string) ([]outcomeUnknownRun, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT id, outcome_cause, trigger_msg_id, COALESCE(boundary_covered, -1) FROM runs WHERE thread_id = ? AND status = 'outcome_unknown'`, threadID)
	if err != nil {
		return nil, err
	}
	var unknown []outcomeUnknownRun
	for rows.Next() {
		var u outcomeUnknownRun
		if err := rows.Scan(&u.id, &u.cause, &u.trigger, &u.covered); err != nil {
			_ = rows.Close()
			return nil, err
		}
		unknown = append(unknown, u)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	return unknown, nil
}

// outcomeRunsCoveredByFreeze verifies every 'outcome_unknown' run on
// the thread is accounted for by the freeze described by marker, and
// returns the ids this resume may flip to 'auto_resumed'. Precise
// markers scope the covered runs: 'run'+ref covers that single run (an
// empty ref means the serial freeze recorded no id — then the freeze's
// own work is the unknown run no DAG task references, provided exactly
// one unambiguous candidate survives), 'graphs'+ids covers every run
// referenced by a task of the listed graphs. Markers recorded with an
// empty kind cover everything — the historical blanket semantics for
// legacy freezes, under which EVERY unknown run is this freeze's work.
//
// One exemption keeps old decided work from wedging new freezes: a run
// a human !stop/!reset boundary already covers
// (humanBoundaryCoveredRun — the same veto the startup orphan audit
// applies) is work the operator resolved BEFORE this freeze existed.
// It is exempt ONLY while it sits outside the freeze's scope: foreign
// decided runs neither need coverage nor block the resume and are
// never flipped. Inside the scope — including blanket legacy markers —
// every run still needs its own auto-resumable proof.
//
// Coverage alone is not sufficient: a same-graph task whose unknown
// outcome was an ONLINE anomaly (worker-side ambiguous result on a
// live connection) is inside a 'graphs' freeze's scope yet was never
// interrupted by the disconnect/startup the freeze attests. Each
// covered run must therefore carry its own persisted outcome_cause of
// 'node' or 'startup' — the proof the finalize/startup paths record
// atomically with the terminal status. Runs with no persisted
// attribution (empty or anything unrecognized) lack trustworthy evidence
// of WHY they are unknown and keep their human-confirmation
// protection: the whole resume refuses rather than guessing per run.
func outcomeRunsCoveredByFreeze(ctx context.Context, tx sqlTx, threadID string, marker OutcomeFreezeIdentity, unknown []outcomeUnknownRun, resetSeq, cancelSeq int64) ([]string, bool, error) {
	kind := marker.CauseKind
	if kind != "run" && kind != "graphs" {
		// Legacy unscoped markers still get per-run cause admission:
		// blanket coverage never meant blanket forgiveness — and every
		// unknown run is this freeze's transition.
		ids := make([]string, 0, len(unknown))
		for _, u := range unknown {
			if !outcomeRunAutoResumable(u.cause) {
				return nil, false, nil
			}
			ids = append(ids, u.id)
		}
		return ids, true, nil
	}
	if len(unknown) == 0 {
		return nil, true, nil
	}

	// Partition human-decided runs: explicit stop/reset coverage (or
	// the legacy trigger evidence for pre-marking rows) means the
	// operator already chose this work's fate, so it is exempt from the
	// scope requirement — but only OUTSIDE the freeze's covered set
	// (enforced below).
	decided := make(map[string]bool)
	for _, u := range unknown {
		if humanBoundaryCoveredRun(u.trigger, resetSeq, cancelSeq, u.covered) {
			decided[u.id] = true
		}
	}

	covered := make(map[string]bool)
	switch kind {
	case "run":
		if marker.CauseRef != "" {
			covered[marker.CauseRef] = true
		} else {
			// Serial freeze without a recorded run id: the freeze's own
			// work is the unknown run no DAG task references. Live
			// (not human-decided) candidates identify it
			// unambiguously; when none survive, a single remaining
			// serial run — even a decided one — is still the only work
			// this freeze can mean (a boundary that predates the freeze
			// head does not veto it). Anything else stays ambiguous
			// and the resume refuses rather than guessing.
			dagRuns, err := dagReferencedRunIDs(ctx, tx, threadID, nil)
			if err != nil {
				return nil, false, err
			}
			var serialLive, serialAll []string
			for _, u := range unknown {
				if dagRuns[u.id] {
					continue
				}
				serialAll = append(serialAll, u.id)
				if !decided[u.id] {
					serialLive = append(serialLive, u.id)
				}
			}
			pick := ""
			switch {
			case len(serialLive) == 1:
				pick = serialLive[0]
			case len(serialLive) == 0 && len(serialAll) == 1:
				pick = serialAll[0]
			}
			if pick == "" {
				return nil, false, nil
			}
			covered[pick] = true
		}
	case "graphs":
		var gids []string
		for _, gid := range strings.Split(marker.CauseRef, ",") {
			if gid = strings.TrimSpace(gid); gid != "" {
				gids = append(gids, gid)
			}
		}
		if len(gids) == 0 {
			// A 'graphs' marker with no graph ids covers nothing:
			// any unknown run is foreign work.
			return nil, false, nil
		}
		dagRuns, err := dagReferencedRunIDs(ctx, tx, threadID, gids)
		if err != nil {
			return nil, false, err
		}
		for id := range dagRuns {
			covered[id] = true
		}
	}

	var flippable []string
	for _, u := range unknown {
		if covered[u.id] {
			if !outcomeRunAutoResumable(u.cause) {
				return nil, false, nil
			}
			flippable = append(flippable, u.id)
		} else if !decided[u.id] {
			// Foreign LIVE work outside this freeze's scope —
			// typically an online anomaly that landed while the
			// thread was already frozen — keeps its own protection.
			return nil, false, nil
		}
	}
	return flippable, true, nil
}

// outcomeRunAutoResumable reports whether a run's persisted freeze
// cause proves disconnect/startup interruption — the only evidence an
// automatic resume may act on. An empty cause (online anomaly,
// unattributed) and unrecognized values keep the manual !confirm/!retry path.
func outcomeRunAutoResumable(cause string) bool {
	return cause == "node" || cause == "startup"
}

// dagReferencedRunIDs returns the set of run ids referenced by the
// thread's DAG tasks — restricted to the given graph ids when gids is
// non-empty, otherwise across every graph on the thread.
func dagReferencedRunIDs(ctx context.Context, tx sqlTx, threadID string, gids []string) (map[string]bool, error) {
	query := `SELECT DISTINCT run_id FROM dag_tasks WHERE thread_id = ? AND run_id != ''`
	args := []any{threadID}
	if len(gids) > 0 {
		marks := make([]string, len(gids))
		for i, gid := range gids {
			marks[i] = "?"
			args = append(args, gid)
		}
		query += ` AND graph_id IN (` + strings.Join(marks, ",") + `)`
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}

// BackfillLegacyThreadNodes conservatively backfills threads with node_id == ”
// once after schema migration. Only threads provably belonging to the local Hub
// machine are assigned 'local'; ambiguous legacy threads keep ” so execution pauses.
func (s *Store) BackfillLegacyThreadNodes(ctx context.Context, localWSRoot string) (BackfillResult, error) {
	var res BackfillResult

	const doneKey = "legacy_thread_node_backfilled"
	var doneVal string
	err := s.db.QueryRowContext(ctx, "SELECT value FROM settings WHERE key = ?", doneKey).Scan(&doneVal)
	if err == nil && doneVal == "1" && !s.addedThreadNodeID {
		return res, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return res, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback() }()

	var remoteChCount int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM channels WHERE COALESCE(NULLIF(TRIM(node_id), ''), 'local') != 'local'
	`).Scan(&remoteChCount); err != nil {
		return res, err
	}
	hasRemoteChannels := remoteChCount > 0

	chNodes := make(map[string]string)
	cRows, err := tx.QueryContext(ctx, "SELECT id, node_id FROM channels")
	if err != nil {
		return res, err
	}
	for cRows.Next() {
		var cid, nid string
		if err := cRows.Scan(&cid, &nid); err != nil {
			_ = cRows.Close()
			return res, err
		}
		chNodes[cid] = nid
	}
	if err := cRows.Err(); err != nil {
		_ = cRows.Close()
		return res, err
	}
	_ = cRows.Close()

	type legacyRow struct {
		id        string
		channelID string
		wsPath    string
		wsType    string
	}
	var legacy []legacyRow
	tRows, err := tx.QueryContext(ctx, "SELECT id, channel_id, workspace_path, workspace_type FROM threads WHERE TRIM(node_id) = ''")
	if err != nil {
		return res, err
	}
	for tRows.Next() {
		var r legacyRow
		if err := tRows.Scan(&r.id, &r.channelID, &r.wsPath, &r.wsType); err != nil {
			_ = tRows.Close()
			return res, err
		}
		legacy = append(legacy, r)
	}
	if err := tRows.Err(); err != nil {
		_ = tRows.Close()
		return res, err
	}
	_ = tRows.Close()

	for _, r := range legacy {
		res.TotalLegacy++
		chNode, ok := chNodes[r.channelID]
		if !ok {
			res.LeftUnknown++
			continue
		}
		wsPath := strings.TrimSpace(r.wsPath)
		assigned := ""
		if (r.wsType == "empty" || r.wsType == "worktree") && wsPath != "" && isLocalDirUnderRoot(wsPath, localWSRoot) {
			assigned = DefaultNodeID
		} else if !hasRemoteChannels && normalizeNodeID(chNode) == DefaultNodeID {
			if wsPath == "" {
				assigned = DefaultNodeID
			} else if r.wsType == "dir" && isLocalDir(wsPath) {
				assigned = DefaultNodeID
			} else if isLocalDirUnderRoot(wsPath, localWSRoot) {
				assigned = DefaultNodeID
			}
		}
		if assigned != "" {
			if _, err := tx.ExecContext(ctx, "UPDATE threads SET node_id = ? WHERE id = ?", assigned, r.id); err != nil {
				return res, err
			}
			res.AssignedLocal++
		} else {
			res.LeftUnknown++
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO settings(key, value) VALUES(?, '1')
		ON CONFLICT(key) DO UPDATE SET value = excluded.value
	`, doneKey); err != nil {
		return res, err
	}
	if err := tx.Commit(); err != nil {
		return res, err
	}
	s.addedThreadNodeID = false
	return res, nil
}

func isLocalDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func isLocalDirUnderRoot(path, root string) bool {
	if !isLocalDir(path) {
		return false
	}
	root = strings.TrimSpace(root)
	if root == "" {
		return true
	}
	absRoot, err1 := filepath.Abs(root)
	absPath, err2 := filepath.Abs(path)
	if err1 != nil || err2 != nil {
		return false
	}
	rel, err := filepath.Rel(absRoot, absPath)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func (s *Store) IncrementThreadTurns(ctx context.Context, id string) (int, error) {
	now := time.Now().Unix()
	var turns int
	err := s.db.QueryRowContext(ctx, `
		UPDATE threads SET turns_used = turns_used + 1, updated_at = ?
		WHERE id = ?
		RETURNING turns_used
	`, now, id).Scan(&turns)
	return turns, err
}

// ReserveThreadTurn atomically checks the budget and increments
// turns_used in one statement, so concurrent DAG task turns cannot all
// pass a stale read-then-increment check and overshoot the budget.
// budget <= 0 means unlimited. Returns (newTurns, true) on success and
// (current, false) when the budget is already exhausted — the caller
// must not run the model turn in that case.
func (s *Store) ReserveThreadTurn(ctx context.Context, id string, budget int) (int, bool, error) {
	now := time.Now().Unix()
	var turns int
	err := s.db.QueryRowContext(ctx, `
		UPDATE threads SET turns_used = turns_used + 1, updated_at = ?
		WHERE id = ? AND (? <= 0 OR turns_used < ?)
		RETURNING turns_used
	`, now, id, budget, budget).Scan(&turns)
	if errors.Is(err, sql.ErrNoRows) {
		var cur int
		if gerr := s.db.QueryRowContext(ctx, `SELECT turns_used FROM threads WHERE id = ?`, id).Scan(&cur); gerr != nil {
			return 0, false, gerr
		}
		return cur, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return turns, true, nil
}

// RefundThreadTurn returns one previously reserved turn to the budget
// when the attempt provably never reached the node — session
// preparation lost the worker connection or the run_turn request was
// rejected before any bytes were written. Callers refund at most once
// per ReserveThreadTurn, inside the same attempt that made the
// reservation, so refunds can never exceed reservations. The decrement
// is atomic and floored at zero; freeing a slot lets another reservation
// take it, which is correct because the budget limits delivered turns,
// not queued attempts.
func (s *Store) RefundThreadTurn(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE threads SET turns_used = MAX(turns_used - 1, 0), updated_at = ?
		WHERE id = ?
	`, time.Now().Unix(), id)
	return err
}

func (s *Store) ResetThreadTurns(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE threads
		SET turns_used = 0,
		    status = CASE WHEN status = 'outcome_unknown' THEN status ELSE 'open' END,
		    updated_at = ?
		WHERE id = ?
	`, time.Now().Unix(), id)
	return err
}

func (s *Store) ResetThreadSeq(ctx context.Context, threadID string) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	var maxID int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(id), 0) FROM messages WHERE thread_id = ?", threadID).Scan(&maxID); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE threads
		SET reset_seq = ?, turns_used = 0,
		    status = CASE WHEN status = 'outcome_unknown' THEN status ELSE 'open' END,
		    updated_at = ?
		WHERE id = ?
	`, maxID, time.Now().Unix(), threadID); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM sessions WHERE thread_id = ?", threadID); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM session_summaries WHERE thread_id = ?", threadID); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM thread_git_reports WHERE thread_id = ?", threadID); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM thread_push_retries WHERE thread_id = ?", threadID); err != nil {
		return 0, err
	}
	// !reset is a human boundary like !stop: every run existing now is
	// decided work, marked explicitly so audits never infer coverage
	// from the historical reset_seq/cancel_seq values alone.
	if _, err := tx.ExecContext(ctx, `
		UPDATE runs SET boundary_covered = 1 WHERE thread_id = ?
	`, threadID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return maxID, nil
}

// MarkThreadStopBoundary records that every message up to the current head
// was cancelled by an explicit stop (!stop / WebUI stop): those messages
// must never be resurrected by restart recovery, worker-online resume or
// update drain-resume, while messages arriving after the stop (id >
// cancel_seq) remain resumable. Monotonic — repeated stops only advance it.
//
// The same transaction explicitly marks every run row that already
// exists as boundary-covered: the stop decides the fate of all work
// present at this instant — triggered or triggerless, message-backed or
// not — so later audits never have to infer coverage from historical
// non-zero boundaries. Runs created after this commit keep
// boundary_covered = 0 and stay live work.
func (s *Store) MarkThreadStopBoundary(ctx context.Context, threadID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `
		UPDATE threads
		SET cancel_seq = MAX(cancel_seq, COALESCE((
			SELECT MAX(id) FROM messages WHERE thread_id = ?
		), 0))
		WHERE id = ?
	`, threadID, threadID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE runs SET boundary_covered = 1 WHERE thread_id = ?
	`, threadID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) DeleteThread(ctx context.Context, threadID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	for _, q := range []string{
		"DELETE FROM approvals WHERE thread_id = ?",
		"DELETE FROM runs WHERE thread_id = ?",
		"DELETE FROM sessions WHERE thread_id = ?",
		"DELETE FROM session_summaries WHERE thread_id = ?",
		"DELETE FROM messages WHERE thread_id = ?",
		"DELETE FROM thread_git_reports WHERE thread_id = ?",
		"DELETE FROM thread_git_pushes WHERE thread_id = ?",
		"DELETE FROM thread_push_retries WHERE thread_id = ?",
		"DELETE FROM thread_batches WHERE thread_id = ?",
		"DELETE FROM dag_tasks WHERE thread_id = ?",
		"DELETE FROM task_graphs WHERE thread_id = ?",
		"DELETE FROM thread_outcomes WHERE thread_id = ?",
	} {
		if _, err := tx.ExecContext(ctx, q, threadID); err != nil {
			return err
		}
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM threads WHERE id = ?", threadID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return tx.Commit()
}

func (s *Store) HasThreadGitReportHead(ctx context.Context, threadID, head string) (bool, error) {
	var exists int
	err := s.db.QueryRowContext(ctx, "SELECT 1 FROM thread_git_reports WHERE thread_id = ? AND head_sha = ?", threadID, head).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) MarkThreadGitReportHead(ctx context.Context, threadID, head string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO thread_git_reports(thread_id, head_sha, reported_at) VALUES(?, ?, ?)
	`, threadID, head, time.Now().Unix())
	return err
}

func (s *Store) HasThreadGitPushHead(ctx context.Context, threadID, head string) (bool, error) {
	var exists int
	err := s.db.QueryRowContext(ctx, "SELECT 1 FROM thread_git_pushes WHERE thread_id = ? AND head_sha = ?", threadID, head).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) MarkThreadGitPushHead(ctx context.Context, threadID, head string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO thread_git_pushes(thread_id, head_sha, pushed_at) VALUES(?, ?, ?)
	`, threadID, head, time.Now().Unix())
	return err
}

// LatestThreadGitPushHead returns the head SHA of the most recently recorded
// push for the thread, or "" when the thread has never recorded a push.
// pushed_at has second granularity, so rowid breaks ties toward the newest row.
func (s *Store) LatestThreadGitPushHead(ctx context.Context, threadID string) (string, error) {
	var head string
	err := s.db.QueryRowContext(ctx, `
		SELECT head_sha FROM thread_git_pushes
		WHERE thread_id = ?
		ORDER BY pushed_at DESC, rowid DESC
		LIMIT 1
	`, threadID).Scan(&head)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.ToLower(strings.TrimSpace(head)), nil
}

// --- Thread push retries ---

const threadPushRetryCols = "thread_id, token, discord_msg_id, head_sha, run_id, created_at"

func scanThreadPushRetry(row rowScanner) (ThreadPushRetry, error) {
	var r ThreadPushRetry
	err := row.Scan(&r.ThreadID, &r.Token, &r.DiscordMsgID, &r.HeadSHA, &r.RunID, &r.CreatedAt)
	return r, err
}

// UpsertThreadPushRetry records (or replaces) the thread's single outstanding
// push-retry button token. discord_msg_id starts empty and is filled by
// UpdateThreadPushRetryMsgID once the Discord message is actually sent.
func (s *Store) UpsertThreadPushRetry(ctx context.Context, threadID, token, headSHA, runID string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO thread_push_retries(thread_id, token, discord_msg_id, head_sha, run_id, created_at)
		VALUES(?, ?, '', ?, ?, ?)
		ON CONFLICT(thread_id) DO UPDATE SET
			token = excluded.token,
			discord_msg_id = '',
			head_sha = excluded.head_sha,
			run_id = excluded.run_id,
			created_at = excluded.created_at
	`, threadID, token, headSHA, runID, time.Now().Unix())
	return err
}

// UpdateThreadPushRetryMsgID stores the Discord message ID carrying the
// retry button so later clears can remove it. The update is conditional on
// (thread_id, token) so a send that finishes after its record was consumed
// or replaced cannot stamp the message ID onto a newer retry attempt.
// Returns updated=false when no matching row exists.
func (s *Store) UpdateThreadPushRetryMsgID(ctx context.Context, threadID, token, msgID string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `
		UPDATE thread_push_retries SET discord_msg_id = ? WHERE thread_id = ? AND token = ?
	`, msgID, threadID, token)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func (s *Store) GetThreadPushRetry(ctx context.Context, threadID string) (ThreadPushRetry, error) {
	r, err := scanThreadPushRetry(s.db.QueryRowContext(ctx,
		`SELECT `+threadPushRetryCols+` FROM thread_push_retries WHERE thread_id = ?`, threadID))
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

func (s *Store) GetThreadPushRetryByToken(ctx context.Context, token string) (ThreadPushRetry, error) {
	r, err := scanThreadPushRetry(s.db.QueryRowContext(ctx,
		`SELECT `+threadPushRetryCols+` FROM thread_push_retries WHERE token = ?`, token))
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

// ConsumeThreadPushRetryByToken atomically deletes and returns the retry
// record for a button token, making each token single-use. Returns
// ErrNotFound when the token is unknown or already consumed.
func (s *Store) ConsumeThreadPushRetryByToken(ctx context.Context, token string) (ThreadPushRetry, error) {
	r, err := scanThreadPushRetry(s.db.QueryRowContext(ctx, `
		DELETE FROM thread_push_retries WHERE token = ?
		RETURNING thread_id, token, discord_msg_id, head_sha, run_id, created_at
	`, token))
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

// DeleteThreadPushRetry removes the thread's retry record without consuming
// a token; used when a newer push supersedes or a reset clears the button.
func (s *Store) DeleteThreadPushRetry(ctx context.Context, threadID string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM thread_push_retries WHERE thread_id = ?", threadID)
	return err
}

// DeleteThreadPushRetryByToken removes the retry record only when both the
// thread and token still match, so a failed send cannot delete a newer
// retry attempt that replaced the record while the send was in flight.
func (s *Store) DeleteThreadPushRetryByToken(ctx context.Context, threadID, token string) error {
	_, err := s.db.ExecContext(ctx,
		"DELETE FROM thread_push_retries WHERE thread_id = ? AND token = ?", threadID, token)
	return err
}

// --- Thread batches ---

const threadBatchCols = "id, thread_id, goal, scope, acceptance, owner_agent_id, status, progress, progress_at, created_at, updated_at"

func scanThreadBatch(row rowScanner) (ThreadBatch, error) {
	var b ThreadBatch
	err := row.Scan(&b.ID, &b.ThreadID, &b.Goal, &b.Scope, &b.Acceptance,
		&b.OwnerAgentID, &b.Status, &b.Progress, &b.ProgressAt, &b.CreatedAt, &b.UpdatedAt)
	return b, err
}

// CreateThreadBatch inserts a batch. When the new batch is 'active' it
// atomically cancels every other active batch of the same thread, keeping the
// single-active-batch invariant.
func (s *Store) CreateThreadBatch(ctx context.Context, b ThreadBatch) error {
	now := time.Now().Unix()
	if b.CreatedAt == 0 {
		b.CreatedAt = now
	}
	if b.UpdatedAt == 0 {
		b.UpdatedAt = now
	}
	if b.Status == "" {
		b.Status = "active"
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if b.Status == "active" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE thread_batches SET status = 'cancelled', updated_at = ?
			WHERE thread_id = ? AND status = 'active'
		`, now, b.ThreadID); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO thread_batches(id, thread_id, goal, scope, acceptance, owner_agent_id, status, progress, progress_at, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, b.ID, b.ThreadID, b.Goal, b.Scope, b.Acceptance, b.OwnerAgentID, b.Status, b.Progress, b.ProgressAt, b.CreatedAt, b.UpdatedAt); err != nil {
		return err
	}
	return tx.Commit()
}

// CancelActiveThreadBatches marks every 'active' batch of the thread as
// 'cancelled' while preserving the rows as history.
func (s *Store) CancelActiveThreadBatches(ctx context.Context, threadID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE thread_batches SET status = 'cancelled', updated_at = ?
		WHERE thread_id = ? AND status = 'active'
	`, time.Now().Unix(), threadID)
	return err
}

func (s *Store) GetThreadBatch(ctx context.Context, id string) (ThreadBatch, error) {
	b, err := scanThreadBatch(s.db.QueryRowContext(ctx,
		"SELECT "+threadBatchCols+" FROM thread_batches WHERE id = ?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

// ActiveThreadBatch returns the most recently created 'active' batch for the
// thread, or ErrNotFound when the thread has no open batch.
func (s *Store) ActiveThreadBatch(ctx context.Context, threadID string) (ThreadBatch, error) {
	b, err := scanThreadBatch(s.db.QueryRowContext(ctx, `
		SELECT `+threadBatchCols+` FROM thread_batches
		WHERE thread_id = ? AND status = 'active'
		ORDER BY created_at DESC, id DESC
		LIMIT 1
	`, threadID))
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

// UpdateThreadBatchProgress records the latest explicit progress note for a
// batch. It does not infer step completion; callers persist evidence text.
func (s *Store) UpdateThreadBatchProgress(ctx context.Context, id, progress string) error {
	now := time.Now().Unix()
	res, err := s.db.ExecContext(ctx, `
		UPDATE thread_batches SET progress = ?, progress_at = ?, updated_at = ?
		WHERE id = ?
	`, progress, now, now, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) SetThreadBatchStatus(ctx context.Context, id, status string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE thread_batches SET status = ?, updated_at = ?
		WHERE id = ?
	`, status, time.Now().Unix(), id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// ListThreadBatches returns batches of a thread, newest first.
func (s *Store) ListThreadBatches(ctx context.Context, threadID string, limit int) ([]ThreadBatch, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+threadBatchCols+` FROM thread_batches
		WHERE thread_id = ?
		ORDER BY created_at DESC, id DESC
		LIMIT ?
	`, threadID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ThreadBatch
	for rows.Next() {
		b, err := scanThreadBatch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// BatchRunStats aggregates run timings for one batch. Runs without recorded
// metrics still count toward RunCount, RuntimeMs, WallMs and StatusCounts;
// MetricsCount reports how many runs persisted a metrics breakdown (an
// all-zero collected breakdown counts), and stage totals only include those.
func (s *Store) BatchRunStats(ctx context.Context, batchID string) (BatchStats, error) {
	st := BatchStats{BatchID: batchID, StatusCounts: map[string]int{}}
	rows, err := s.db.QueryContext(ctx, `
		SELECT status, is_repair, started_at, ended_at, duration_ms, metrics_json
		FROM runs WHERE batch_id = ?
	`, batchID)
	if err != nil {
		return st, err
	}
	defer rows.Close()

	var firstStart, lastEnd, firstEventTotal int64
	for rows.Next() {
		var status string
		var isRepair, startedAt, endedAt, durMs int64
		var metricsJSON string
		if err := rows.Scan(&status, &isRepair, &startedAt, &endedAt, &durMs, &metricsJSON); err != nil {
			return st, err
		}
		st.RunCount++
		st.StatusCounts[status]++
		if isRepair != 0 {
			st.RepairCount++
		}
		st.RuntimeMs += durMs
		if startedAt > 0 && (firstStart == 0 || startedAt < firstStart) {
			firstStart = startedAt
		}
		end := endedAt
		if end == 0 {
			end = time.Now().Unix() // still running: wall clock extends to now
		}
		if end > lastEnd {
			lastEnd = end
		}
		if metricsJSON == "" {
			continue
		}
		var m RunMetrics
		if err := json.Unmarshal([]byte(metricsJSON), &m); err != nil {
			continue
		}
		st.MetricsCount++
		if m.ActionParse == "local" {
			st.LocalRepairs++
		}
		st.QueueMs += m.QueueMs
		st.PrepareMs += m.PrepareMs
		st.ApprovalWaitMs += m.ApprovalWaitMs
		st.HandoffMs += m.HandoffMs
		if m.FirstEventSeen {
			st.FirstEventCount++
			firstEventTotal += m.FirstEventMs
		}
	}
	if err := rows.Err(); err != nil {
		return st, err
	}
	if firstStart > 0 && lastEnd > firstStart {
		st.WallMs = (lastEnd - firstStart) * 1000
	}
	st.LastActivityAt = lastEnd
	if st.FirstEventCount > 0 {
		st.AvgFirstEventMs = firstEventTotal / int64(st.FirstEventCount)
	}
	return st, nil
}

// --- Messages ---

// InsertMessage inserts a message. If discord_msg_id collides, returns (m, false, nil) for idempotency.
func (s *Store) InsertMessage(ctx context.Context, m Message) (Message, bool, error) {
	if m.CreatedAt == 0 {
		m.CreatedAt = time.Now().Unix()
	}
	var dID sql.NullString
	if m.DiscordMsgID != "" {
		dID = sql.NullString{String: m.DiscordMsgID, Valid: true}
	}
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO messages(thread_id, author_type, author_id, kind, content, discord_msg_id, created_at)
		VALUES(?, ?, ?, ?, ?, ?, ?)
	`, m.ThreadID, m.AuthorType, m.AuthorID, m.Kind, m.Content, dID, m.CreatedAt)
	if err != nil {
		if m.DiscordMsgID != "" && isUniqueConstraintErr(err) {
			return m, false, nil
		}
		return m, false, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return m, true, err
	}
	m.ID = id
	return m, true, nil
}

func (s *Store) ListMessagesSince(ctx context.Context, threadID string, afterID int64, authorType string) ([]Message, error) {
	query := `
		SELECT id, thread_id, author_type, author_id, kind, content, COALESCE(discord_msg_id, ''), created_at
		FROM messages
		WHERE thread_id = ? AND id > ? AND kind = 'speech'
	`
	args := []any{threadID, afterID}
	if authorType != "" {
		query += " AND author_type = ?"
		args = append(args, authorType)
	}
	query += " ORDER BY id ASC"
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.ThreadID, &m.AuthorType, &m.AuthorID, &m.Kind, &m.Content, &m.DiscordMsgID, &m.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) ListThreadMessages(ctx context.Context, threadID string, limit int) ([]Message, error) {
	items, _, err := s.ListThreadMessagesBefore(ctx, threadID, 0, limit)
	return items, err
}

// ListThreadMessagesBefore returns up to limit messages for a thread with
// id < beforeID (beforeID <= 0 means no lower bound), ordered by id ASC —
// i.e. the newest page ending just below beforeID. hasMore reports whether
// even older messages exist beyond the returned page.
func (s *Store) ListThreadMessagesBefore(ctx context.Context, threadID string, beforeID int64, limit int) ([]Message, bool, error) {
	if limit <= 0 {
		limit = 200
	}
	// Fetch limit+1 rows newest-first; the extra oldest row is only a probe
	// for hasMore and is dropped before the page is reversed to ASC order.
	query := `
		SELECT id, thread_id, author_type, author_id, kind, content, COALESCE(discord_msg_id, ''), created_at
		FROM messages
		WHERE thread_id = ?
	`
	args := []any{threadID}
	if beforeID > 0 {
		query += " AND id < ?"
		args = append(args, beforeID)
	}
	query += " ORDER BY id DESC LIMIT ?"
	args = append(args, limit+1)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var desc []Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.ThreadID, &m.AuthorType, &m.AuthorID, &m.Kind, &m.Content, &m.DiscordMsgID, &m.CreatedAt); err != nil {
			return nil, false, err
		}
		desc = append(desc, m)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	hasMore := len(desc) > limit
	if hasMore {
		desc = desc[:limit]
	}
	out := make([]Message, len(desc))
	for i, m := range desc {
		out[len(desc)-1-i] = m
	}
	return out, hasMore, nil
}

// ListSpeechMessagesRange returns up to limit speech messages with
// afterID < id <= maxID in ascending id order — a bounded oldest-first
// window used by incremental history summarization.
func (s *Store) ListSpeechMessagesRange(ctx context.Context, threadID string, afterID, maxID int64, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, thread_id, author_type, author_id, kind, content, COALESCE(discord_msg_id, ''), created_at
		FROM messages
		WHERE thread_id = ? AND id > ? AND id <= ? AND kind = 'speech'
		ORDER BY id ASC LIMIT ?
	`, threadID, afterID, maxID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.ThreadID, &m.AuthorType, &m.AuthorID, &m.Kind, &m.Content, &m.DiscordMsgID, &m.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) ListRecentSpeechSince(ctx context.Context, threadID string, resetSeq int64, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, thread_id, author_type, author_id, kind, content, COALESCE(discord_msg_id, ''), created_at
		FROM (
			SELECT id, thread_id, author_type, author_id, kind, content, discord_msg_id, created_at
			FROM messages
			WHERE thread_id = ? AND id > ? AND kind = 'speech'
			ORDER BY id DESC LIMIT ?
		) sub
		ORDER BY id ASC
	`, threadID, resetSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.ThreadID, &m.AuthorType, &m.AuthorID, &m.Kind, &m.Content, &m.DiscordMsgID, &m.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// --- Sessions ---

func (s *Store) GetSession(ctx context.Context, agentID, threadID string) (Session, error) {
	var sess Session
	err := s.db.QueryRowContext(ctx, `
		SELECT agent_id, thread_id, runtime_session_id, prompt_hash, last_seen_msg_id,
		       COALESCE(mem_hash, ''), COALESCE(batch_stable, ''), COALESCE(batch_prog, ''),
		       COALESCE(turns, 0), COALESCE(updated_at, 0), COALESCE(context_chars, 0)
		FROM sessions WHERE agent_id = ? AND thread_id = ?
	`, agentID, threadID).Scan(&sess.AgentID, &sess.ThreadID, &sess.RuntimeSessionID, &sess.PromptHash, &sess.LastSeenMsgID,
		&sess.MemHash, &sess.BatchStable, &sess.BatchProg, &sess.Turns, &sess.UpdatedAt, &sess.ContextChars)
	if errors.Is(err, sql.ErrNoRows) {
		return sess, ErrNotFound
	}
	return sess, err
}

func (s *Store) UpsertSession(ctx context.Context, sess Session) error {
	if sess.UpdatedAt == 0 {
		sess.UpdatedAt = time.Now().Unix()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO sessions(agent_id, thread_id, runtime_session_id, prompt_hash, last_seen_msg_id,
		                     mem_hash, batch_stable, batch_prog, turns, updated_at, context_chars)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(agent_id, thread_id) DO UPDATE SET
			runtime_session_id = excluded.runtime_session_id,
			prompt_hash = excluded.prompt_hash,
			last_seen_msg_id = excluded.last_seen_msg_id,
			mem_hash = excluded.mem_hash,
			batch_stable = excluded.batch_stable,
			batch_prog = excluded.batch_prog,
			turns = excluded.turns,
			updated_at = excluded.updated_at,
			context_chars = excluded.context_chars
	`, sess.AgentID, sess.ThreadID, sess.RuntimeSessionID, sess.PromptHash, sess.LastSeenMsgID,
		sess.MemHash, sess.BatchStable, sess.BatchProg, sess.Turns, sess.UpdatedAt, sess.ContextChars)
	return err
}

// InvalidateSessionRuntime marks the persisted runtime session unusable while
// preserving LastSeenMsgID (and the dynamic-layer hashes). Used when the
// runtime reports an explicit context-limit failure: the next turn must
// rebuild from the durable message window instead of resuming a session whose
// context can no longer accept prompts.
func (s *Store) InvalidateSessionRuntime(ctx context.Context, agentID, threadID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE sessions
		SET runtime_session_id = '', prompt_hash = '', context_chars = 0,
		    turns = 0, updated_at = ?
		WHERE agent_id = ? AND thread_id = ?
	`, time.Now().Unix(), agentID, threadID)
	return err
}

// --- Session summaries ---

func (s *Store) GetSessionSummary(ctx context.Context, agentID, threadID string) (SessionSummary, error) {
	var sum SessionSummary
	err := s.db.QueryRowContext(ctx, `
		SELECT agent_id, thread_id, summary_text, covered_upto, epoch, updated_at
		FROM session_summaries WHERE agent_id = ? AND thread_id = ?
	`, agentID, threadID).Scan(&sum.AgentID, &sum.ThreadID, &sum.Text, &sum.CoveredUpto, &sum.Epoch, &sum.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return sum, ErrNotFound
	}
	return sum, err
}

// PutSessionSummary upserts the (agent, thread) summary. The upsert guard
// keeps coverage monotonic within an epoch and refuses older-epoch writes,
// so a summarize call that resolves after a !reset cannot regress or
// resurrect stale state.
func (s *Store) PutSessionSummary(ctx context.Context, sum SessionSummary) error {
	if sum.UpdatedAt == 0 {
		sum.UpdatedAt = time.Now().Unix()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO session_summaries(agent_id, thread_id, summary_text, covered_upto, epoch, updated_at)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(agent_id, thread_id) DO UPDATE SET
			summary_text = excluded.summary_text,
			covered_upto = excluded.covered_upto,
			epoch = excluded.epoch,
			updated_at = excluded.updated_at
		WHERE excluded.epoch > session_summaries.epoch
		   OR (excluded.epoch = session_summaries.epoch AND excluded.covered_upto >= session_summaries.covered_upto)
	`, sum.AgentID, sum.ThreadID, sum.Text, sum.CoveredUpto, sum.Epoch, sum.UpdatedAt)
	return err
}

// --- Runs ---

func (s *Store) CreateRun(ctx context.Context, r Run) error {
	return insertRun(ctx, s.db, r)
}

// insertRun writes a run row through any SQL executor (db or tx) so the
// insert can participate in a larger transaction.
func insertRun(ctx context.Context, ex interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, r Run) error {
	metricsJSON := ""
	if r.Metrics != nil {
		if b, err := json.Marshal(r.Metrics); err == nil {
			metricsJSON = string(b)
		}
	}
	// boundary_covered starts at 0 — "written under the marking
	// mechanism, not yet covered by any human boundary". Stop/reset
	// transactions flip existing rows to 1; rows predating the column
	// keep NULL and are handled by the legacy evidence fallback.
	_, err := ex.ExecContext(ctx, `
		INSERT INTO runs(id, thread_id, agent_id, trigger_msg_id, is_repair, status, action, error_msg, started_at, ended_at, duration_ms, token_usage, log_path, batch_id, metrics_json, boundary_covered)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
	`, r.ID, r.ThreadID, r.AgentID, r.TriggerMsgID, boolToInt(r.IsRepair), r.Status, r.Action, r.ErrorMsg, r.StartedAt, r.EndedAt, r.DurationMs, r.TokenUsage, r.LogPath, r.BatchID, metricsJSON)
	return err
}

func (s *Store) GetRun(ctx context.Context, id string) (Run, error) {
	r, err := scanRun(s.db.QueryRowContext(ctx, `
		SELECT `+runCols+`
		FROM runs WHERE id = ?
	`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, ErrNotFound
	}
	return r, err
}

// RunOutcomeAttribution returns the persisted freeze-proof columns of a
// run — the outcome_cause/outcome_node/outcome_lost_conn triple the
// finalize and startup paths stamp. Read-only diagnostics for tests and
// audits; the Run struct deliberately does not carry these columns.
func (s *Store) RunOutcomeAttribution(ctx context.Context, runID string) (cause, node, lostConn string, err error) {
	err = s.db.QueryRowContext(ctx, `
		SELECT outcome_cause, outcome_node, outcome_lost_conn FROM runs WHERE id = ?
	`, runID).Scan(&cause, &node, &lostConn)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", "", ErrNotFound
	}
	return cause, node, lostConn, err
}

// OutcomeCauseOnline is the runs.outcome_cause value carrying the
// explicit ONLINE-anomaly verdict: the turn's ambiguous outcome was
// received on a LIVE connection (a worker-side uncertain result, not a
// disconnect and not a startup interruption), so the run requires
// human confirmation and must never auto-resume. It is deliberately
// distinct from "" (unattributed/legacy): 'online' is written BEFORE
// the run finalizes — while the turn is still in flight — so a crash
// in the verdict→finalize window still lets startup recovery classify
// the interruption correctly instead of flattening it to 'startup' or
// preserving a racing 'node' stamp. Every auto-resume guard already
// admits only 'node'/'startup', so 'online' stays on the manual path
// everywhere it is read back.
const OutcomeCauseOnline = "online"

// MarkRunOutcomeOnline records the explicit verdict that a run's
// ambiguous outcome is an ONLINE anomaly — the worker reported an
// uncertain result on a live connection — requiring human
// confirmation, and persists it while the run is still in flight. It
// is the pre-finalize counterpart of the attribution the CompleteRun*
// paths write at terminal status: persisting it early is what lets
// startup recovery recognize the anomaly even when the daemon dies
// before the finalize commit.
//
// The write is idempotent — repeating it lands the same
// ('online', '', '') outcome triple — and it deliberately OVERWRITES
// earlier disconnect attribution: a 'node'/'startup' stamp (or stale
// outcome_node/outcome_lost_conn pair) recorded before the anomaly
// response arrived is exactly the mis-attribution this verdict exists
// to correct. Once written, the verdict is sticky: every finalize
// write preserves it (see completeRunTx), disconnect stamps can no
// longer attach node proof to it (see MarkDagRunOutcomeUnknown), and
// startup recovery upgrades the interrupted run to outcome_unknown
// with this cause so the orphan/wake audits freeze the thread for
// human review instead of auto-resuming possibly-executed work.
//
// The write is refused — reported as applied=false — for every status
// that is not still in flight or unresolved: terminal and
// human/system-resolved rows ('done', 'failed', 'cancelled',
// 'interrupted', 'confirmed_done', 'auto_resumed', 'retried', ...)
// are never touched, so a verdict arriving after the outcome was
// already resolved cannot rewrite history. 'outcome_unknown' IS
// admitted: an unresolved unknown may still carry a wrong 'node'
// stamp the verdict must correct. A missing run or empty id yields
// (false, nil).
//
// Before the SQLite write the verdict is persisted to the per-run
// durable record under <dbPath>.online-verdicts/ (see verdict_log.go),
// which shares the database's filesystem but never its write lock: a
// held write transaction or a crash before this UPDATE commits can no
// longer lose the anomaly. RecoverOnStartup merges trusted records
// ahead of its interrupted/startup attribution and deletes each only
// after the protection verifiably commits; ApplyOnlineVerdicts is the
// live-process retry for records whose SQLite write failed. The record
// carries no response body. A record-write failure is returned alongside
// the database outcome — never silently dropped.
func (s *Store) MarkRunOutcomeOnline(ctx context.Context, runID, errMsg string) (bool, error) {
	if strings.TrimSpace(runID) == "" {
		return false, nil
	}
	recErr := s.recordOnlineVerdict(runID)
	res, err := s.db.ExecContext(ctx, `
		UPDATE runs
		SET outcome_cause = ?,
		    outcome_node = '',
		    outcome_lost_conn = '',
		    error_msg = CASE WHEN error_msg = '' THEN ? ELSE error_msg END
		WHERE id = ?
		  AND status IN ('queued', 'running', 'waiting_approval', 'outcome_unknown')
	`, OutcomeCauseOnline, errMsg, runID)
	if err != nil {
		return false, errors.Join(recErr, err)
	}
	n, _ := res.RowsAffected()
	return n > 0, recErr
}

// RunCursor is an exclusive keyset position in the runs list ordering
// (started_at DESC, id DESC).
type RunCursor struct {
	StartedAt int64
	ID        string
}

func (s *Store) ListRuns(ctx context.Context, threadID string, limit int) ([]Run, error) {
	items, _, err := s.ListRunsPage(ctx, threadID, nil, limit)
	return items, err
}

// ListRunsPage returns up to limit runs ordered by (started_at DESC, id DESC),
// optionally filtered to one thread. When before is non-nil only rows strictly
// older than the cursor are returned. hasMore reports whether older rows exist.
// Note: started_at is set when a queued run begins and can be 0 for queued
// runs; ordering ties are broken by id. started_at does not change on
// completion, so mutable fields (status) may go stale for deep pages.
func (s *Store) ListRunsPage(ctx context.Context, threadID string, before *RunCursor, limit int) ([]Run, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	query := `
		SELECT ` + runCols + `
		FROM runs
	`
	var clauses []string
	var args []any
	if threadID != "" {
		clauses = append(clauses, "thread_id = ?")
		args = append(args, threadID)
	}
	if before != nil {
		clauses = append(clauses, "(started_at < ? OR (started_at = ? AND id < ?))")
		args = append(args, before.StartedAt, before.StartedAt, before.ID)
	}
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY started_at DESC, id DESC LIMIT ?"
	args = append(args, limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, false, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	hasMore := len(out) > limit
	if hasMore {
		out = out[:limit]
	}
	return out, hasMore, nil
}

func (s *Store) UpdateRunStatus(ctx context.Context, id, status string, startedAt int64) error {
	if startedAt > 0 {
		_, err := s.db.ExecContext(ctx,
			"UPDATE runs SET status=?, started_at=? WHERE id=? AND status IN ('queued','running','waiting_approval') AND ended_at = 0",
			status, startedAt, id)
		return err
	}
	_, err := s.db.ExecContext(ctx,
		"UPDATE runs SET status=? WHERE id=? AND status IN ('queued','running','waiting_approval') AND ended_at = 0",
		status, id)
	return err
}

func (s *Store) CompleteRun(ctx context.Context, id, status, action, errMsg, tokenUsage string, endedAt, durationMs int64) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE runs SET status=?, action=?, error_msg=?, token_usage=?, ended_at=?, duration_ms=?
		WHERE id=?
	`, status, action, errMsg, tokenUsage, endedAt, durationMs, id)
	return err
}

// CompleteRunDetailed persists a run's terminal fields together with its
// structured dispatch phase and outcome attribution in ONE transaction —
// the scheduler-facing finalize interface for paths that cannot use the
// paired CompleteRunAndRearmWake / CompleteRunAndFreezeOutcome helpers.
// Populating DispatchPhase and the Outcome* triple here is what lets
// startup recovery classify the run after a crash without ever reading
// error_msg: 'pre_wire' proves non-delivery (safe re-arm), 'sent' plus a
// determinate status proves the wake was legitimately consumed, and the
// Outcome* triple is the trusted freeze attribution an orphaned
// outcome_unknown audit writes verbatim. Empty proof fields preserve any
// previously recorded values. Returns ErrNotFound when no run with
// (ID, ThreadID) exists.
func (s *Store) CompleteRunDetailed(ctx context.Context, c RunCompletion) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	ok, err := completeRunTx(ctx, tx, c)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNotFound
	}
	return tx.Commit()
}

// Dispatch phases persisted on runs.dispatch_phase. They are the
// structured, error-text-free record of how far a turn request
// provably progressed toward the executor, written atomically with the
// run's terminal status so startup recovery can classify crash-left
// runs without parsing error_msg:
//
//	RunDispatchUnknown — no proof recorded (legacy rows, or a finalize
//	    path that cannot attest delivery). Treated conservatively:
//	    never proof of non-delivery.
//	RunDispatchPreWire — the caller proved the request never reached
//	    the wire (send failure before write, or a dispatch veto before
//	    RunTurn). Safe to re-drive/re-arm: nothing executed.
//	RunDispatchSent    — the request reached the wire; the outcome is
//	    whatever status says ('done', 'failed', 'outcome_unknown', ...).
const (
	RunDispatchUnknown = ""
	RunDispatchPreWire = "pre_wire"
	RunDispatchSent    = "sent"
)

// RunCompletion carries the terminal fields a finished run persists.
// ThreadID binds the write to the run's owning thread so a stale or
// mismatched caller can never finalize another thread's run — the
// update matches on (id, thread_id) and reports ErrNotFound otherwise.
//
// DispatchPhase/OutcomeCause/OutcomeNode/OutcomeLostConn are the
// structured recovery proof persisted alongside the terminal status:
// DispatchPhase attests delivery (see the RunDispatch* constants) and
// the Outcome* triple carries the same freeze attribution
// OutcomeFreezeAttribution persists on the thread marker, so a crash
// between run completion and the paired thread freeze still leaves
// trusted evidence on the run row. Empty fields never overwrite
// previously recorded proof — unless OutcomeExplicit is set.
type RunCompletion struct {
	ID              string
	ThreadID        string
	Status          string
	Action          string
	ErrMsg          string
	TokenUsage      string
	EndedAt         int64
	DurationMs      int64
	DispatchPhase   string
	OutcomeCause    string
	OutcomeNode     string
	OutcomeLostConn string
	// OutcomeExplicit writes the Outcome* triple verbatim — including
	// empty values — instead of preserve-on-empty. A finalize whose
	// outcome verdict is already decided sets it so a stamp a racing
	// callback wrote earlier (e.g. the node-offline path marking a
	// still-'running' row 'node' in the window between the worker's
	// online outcome_unknown response and this commit) can never
	// masquerade as disconnect proof for an online anomaly.
	OutcomeExplicit bool
}

// completeRunTx writes the terminal run fields inside tx, reporting
// whether a run row on the given thread was actually updated. The
// structured proof columns use preserve-on-empty semantics: a caller
// that cannot attest a phase or attribution leaves whatever was
// recorded before untouched instead of erasing it — unless
// RunCompletion.OutcomeExplicit marks the outcome verdict as final,
// in which case the Outcome* triple is written verbatim.
func completeRunTx(ctx context.Context, tx sqlTx, c RunCompletion) (bool, error) {
	var q string
	var args []any
	if c.OutcomeExplicit {
		// The caller's outcome verdict is final: write the attribution
		// verbatim so empty (unattributed) overwrites any proof a
		// racing callback stamped while the run was still in-flight.
		// dispatch_phase keeps preserve-on-empty — it attests delivery,
		// not the outcome classification. The ONE exception is the
		// explicit online-anomaly verdict: once outcome_cause='online'
		// is persisted (MarkRunOutcomeOnline, possibly before this
		// finalize), no finalize write may convert it into
		// auto-resumable 'node'/'startup' proof or resurrect a cleared
		// node/lost_conn pair — the online anomaly keeps its
		// human-confirmation protection.
		q = `UPDATE runs SET status=?, action=?, error_msg=?, token_usage=?, ended_at=?, duration_ms=?,
			dispatch_phase = COALESCE(NULLIF(?, ''), dispatch_phase),
			outcome_cause = CASE WHEN outcome_cause = 'online' THEN 'online' ELSE ? END,
			outcome_node = CASE WHEN outcome_cause = 'online' THEN '' ELSE ? END,
			outcome_lost_conn = CASE WHEN outcome_cause = 'online' THEN '' ELSE ? END
			WHERE id=? AND thread_id=?`
		args = []any{c.Status, c.Action, c.ErrMsg, c.TokenUsage, c.EndedAt, c.DurationMs,
			c.DispatchPhase, c.OutcomeCause, c.OutcomeNode, c.OutcomeLostConn, c.ID, c.ThreadID}
	} else {
		q = `UPDATE runs SET status=?, action=?, error_msg=?, token_usage=?, ended_at=?, duration_ms=?,
			dispatch_phase    = COALESCE(NULLIF(?, ''), dispatch_phase),
			outcome_cause     = CASE WHEN outcome_cause = 'online' THEN 'online' ELSE COALESCE(NULLIF(?, ''), outcome_cause) END,
			outcome_node      = CASE WHEN outcome_cause = 'online' THEN '' ELSE COALESCE(NULLIF(?, ''), outcome_node) END,
			outcome_lost_conn = CASE WHEN outcome_cause = 'online' THEN '' ELSE COALESCE(NULLIF(?, ''), outcome_lost_conn) END
			WHERE id=? AND thread_id=?`
		args = []any{c.Status, c.Action, c.ErrMsg, c.TokenUsage, c.EndedAt, c.DurationMs,
			c.DispatchPhase, c.OutcomeCause, c.OutcomeNode, c.OutcomeLostConn, c.ID, c.ThreadID}
	}
	res, err := tx.ExecContext(ctx, q, args...)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// CompleteRunAndRearmWake atomically completes a run AND re-hangs the
// outcome wake that run claimed — the transactional form of
// CompleteRun + RearmOutcomeWake, closing the crash window between the
// two writes: a daemon dying after the run row commits but before the
// re-arm used to strand the consumed wake forever (startup recovery
// only audited 'interrupted'/'cancelled' claims, missing the 'failed'
// status a pre-wire node-offline abort persists).
//
// Call ONLY when the turn provably never reached the executor — a
// pre-dispatch veto or a send failure, never an ambiguous outcome:
// re-hanging a possibly-executed wake would replay remote side
// effects, so 'outcome_unknown' completions must use
// CompleteRunAndFreezeOutcome instead. The store cannot verify
// delivery itself; it re-verifies everything it can: the completing
// run must be the recorded claiming run (wake_claim_run_id), the
// claim's note snapshot must still match the live wake_note_msg_id
// (a wake re-resolved to a newer note refuses, so an old claim can
// never overwrite a new wake), the wake must still be consumed, and
// every boundary that guarded the original claim — thread 'open', no
// !stop/!reset at or past the freeze head, no paused task graph —
// must still hold. The dispatch mark resets to 0: the caller's
// non-delivery proof makes the re-armed wake provably undispatched
// again. Claim identity stays as audit until the next claim
// overwrites it, exactly like RearmOutcomeWake.
//
// The run completion always commits; the re-arm is conditional and
// reported via the bool. Non-failure statuses ('done',
// 'outcome_unknown', resolutions) never re-arm — a succeeded turn
// consumed its wake legitimately. Returns ErrNotFound when no run
// with (ID, ThreadID) exists, rolling everything back.
func (s *Store) CompleteRunAndRearmWake(ctx context.Context, c RunCompletion) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	// This method's contract IS the non-delivery proof: callers invoke
	// it only for turns that provably never reached the executor, so
	// the run row records dispatch_phase='pre_wire' atomically with the
	// terminal status. If the paired re-arm below is refused or lost,
	// startup recovery can still re-arm the consumed wake from the
	// persisted phase instead of guessing from error text.
	switch c.Status {
	case "failed", "cancelled", "interrupted":
		c.DispatchPhase = RunDispatchPreWire
	}

	ok, err := completeRunTx(ctx, tx, c)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, ErrNotFound
	}

	rearmed := false
	switch c.Status {
	case "failed", "cancelled", "interrupted":
		res, err := tx.ExecContext(ctx, `
			UPDATE thread_outcomes
			SET wake_pending = 1, wake_dispatch_at = 0, updated_at = ?
			WHERE thread_id = ?
			  AND wake_pending = 0
			  AND wake_note_msg_id > 0
			  AND wake_claim_run_id = ?
			  AND wake_claim_note_id = wake_note_msg_id
			  AND (SELECT status FROM threads t WHERE t.id = thread_outcomes.thread_id) = 'open'
			  AND (SELECT cancel_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
			  AND (SELECT reset_seq FROM threads t WHERE t.id = thread_outcomes.thread_id) < thread_outcomes.head
			  AND NOT EXISTS (
			      SELECT 1 FROM task_graphs g
			      WHERE g.thread_id = thread_outcomes.thread_id AND g.status = 'paused'
			  )
		`, time.Now().Unix(), c.ThreadID, c.ID)
		if err != nil {
			return false, err
		}
		n, _ := res.RowsAffected()
		rearmed = n > 0
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return rearmed, nil
}

// OutcomeFreezeAttribution carries the disconnect attribution recorded
// on a thread's freeze marker when it enters 'outcome_unknown' — the
// same fields MarkThreadOutcomeUnknown persists: cause is 'node' (a
// specific node's connection was lost, with CauseNode/LostConn
// identifying it), 'startup' (daemon restart), 'online' (an explicit
// online-anomaly verdict — sticky on the run row, mirrored here so the
// marker admits no auto-resume either), or ” (unattributed:
// online runtime ambiguity or legacy rows — manual recovery only).
// CauseKind/CauseRef pin the interrupted work ('run'+run id for a
// serial turn, 'graphs'+comma-joined graph ids for DAG freezes).
type OutcomeFreezeAttribution struct {
	Cause     string
	CauseNode string
	LostConn  string
	CauseKind string
	CauseRef  string
}

// CompleteRunAndFreezeOutcome atomically completes a run AND freezes
// its thread into 'outcome_unknown' — the transactional form of
// CompleteRun + MarkThreadOutcomeUnknown, closing the crash window
// between the two writes: a daemon dying after the run row committed
// 'outcome_unknown' but before the thread freeze used to leave the
// thread schedulable while a possibly-executed turn stayed
// unverified.
//
// Call ONLY for the possibly-executed case (the scheduler's
// isOutcomeUnknown path): freezing a determinate failure would block
// the thread on work whose outcome is already known. The freeze
// itself mirrors MarkThreadOutcomeUnknown exactly — any non-frozen
// status transitions, an already-frozen thread keeps its FIRST
// marker, and the wake bookkeeping is reset so a consumed wake can
// never be resurrected by startup recovery. Pass the run's own id as
// CauseRef ('run' kind) so recovery attributes the freeze to THIS
// turn. Returns ErrNotFound when the run or its thread is missing,
// rolling the completion back with it.
func (s *Store) CompleteRunAndFreezeOutcome(ctx context.Context, c RunCompletion, fr OutcomeFreezeAttribution) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	// Persist the same trusted attribution on the run row atomically
	// with the terminal status: if the paired thread freeze below is
	// refused (thread already frozen) or the daemon dies right after
	// commit, startup recovery still finds the cause/node/lost-conn
	// proof on the run instead of reconstructing it from error text.
	c.OutcomeCause = fr.Cause
	c.OutcomeNode = fr.CauseNode
	c.OutcomeLostConn = fr.LostConn
	// fr IS the outcome verdict: write it verbatim so an empty
	// (unattributed) result clears any disconnect proof a racing
	// callback stamped while the run was still in-flight.
	c.OutcomeExplicit = true

	ok, err := completeRunTx(ctx, tx, c)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNotFound
	}

	now := time.Now().Unix()
	res, err := tx.ExecContext(ctx, `
		UPDATE threads SET status = 'outcome_unknown', updated_at = ?
		WHERE id = ? AND status != 'outcome_unknown'
	`, now, c.ThreadID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n > 0 {
		// The run row's outcome verdict is final even when a racing
		// stamp wrote 'node' earlier: completeRunTx keeps an explicit
		// 'online' anomaly verdict sticky, so the freeze marker must
		// carry the SAME attribution — a 'node'/'startup' marker over
		// an online-anomaly run would let AutoResumeUnknownOutcome
		// treat manual work as disconnect recovery.
		var runCause string
		if err := tx.QueryRowContext(ctx,
			`SELECT outcome_cause FROM runs WHERE id = ?`, c.ID).Scan(&runCause); err != nil {
			return err
		}
		if runCause == OutcomeCauseOnline {
			fr.Cause, fr.CauseNode, fr.LostConn = OutcomeCauseOnline, "", ""
		}
		if err := recordThreadOutcomeFreezeTx(ctx, tx, c.ThreadID,
			fr.Cause, fr.CauseNode, fr.LostConn, fr.CauseKind, fr.CauseRef, now); err != nil {
			return err
		}
	} else {
		// No transition: either the thread is already frozen (first
		// marker wins — nothing more to write) or it does not exist,
		// which must roll the run completion back rather than strand
		// a terminal run on a missing thread.
		var status string
		if err := tx.QueryRowContext(ctx,
			`SELECT status FROM threads WHERE id = ?`, c.ThreadID).Scan(&status); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
	}
	return tx.Commit()
}

// ListRunsByBatch returns runs associated with a batch, newest first.
// Runs predating batch tracking have batch_id = ” and never match.
func (s *Store) ListRunsByBatch(ctx context.Context, batchID string, limit int) ([]Run, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+runCols+`
		FROM runs
		WHERE batch_id = ?
		ORDER BY started_at DESC, id DESC
		LIMIT ?
	`, batchID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// SetRunMetrics persists the staged timing breakdown for a completed run.
// The write is unconditional: a collected all-zero breakdown stays
// distinguishable from runs recorded before metrics existed (empty
// metrics_json scans back as Metrics == nil).
func (s *Store) SetRunMetrics(ctx context.Context, id string, m RunMetrics) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx, "UPDATE runs SET metrics_json = ? WHERE id = ?", string(b), id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Approvals ---

func (s *Store) CreateApproval(ctx context.Context, a Approval) error {
	if a.CreatedAt == 0 {
		a.CreatedAt = time.Now().Unix()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO approvals(id, run_id, thread_id, action_desc, risk_level, status, discord_msg_id, created_at, decided_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, a.ID, a.RunID, a.ThreadID, a.ActionDesc, a.RiskLevel, a.Status, a.DiscordMsgID, a.CreatedAt, a.DecidedAt)
	return err
}

func (s *Store) SetApprovalDiscordMsgID(ctx context.Context, id, discordMsgID string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE approvals SET discord_msg_id=? WHERE id=?", discordMsgID, id)
	return err
}

func (s *Store) GetApproval(ctx context.Context, id string) (Approval, error) {
	var a Approval
	err := s.db.QueryRowContext(ctx, `
		SELECT id, run_id, thread_id, action_desc, risk_level, status, discord_msg_id, created_at, decided_at
		FROM approvals WHERE id = ?
	`, id).Scan(&a.ID, &a.RunID, &a.ThreadID, &a.ActionDesc, &a.RiskLevel, &a.Status, &a.DiscordMsgID, &a.CreatedAt, &a.DecidedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrNotFound
	}
	return a, err
}

func (s *Store) GetApprovalByDiscordMsgID(ctx context.Context, discordMsgID string) (Approval, error) {
	var a Approval
	err := s.db.QueryRowContext(ctx, `
		SELECT id, run_id, thread_id, action_desc, risk_level, status, discord_msg_id, created_at, decided_at
		FROM approvals WHERE discord_msg_id = ?
	`, discordMsgID).Scan(&a.ID, &a.RunID, &a.ThreadID, &a.ActionDesc, &a.RiskLevel, &a.Status, &a.DiscordMsgID, &a.CreatedAt, &a.DecidedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrNotFound
	}
	return a, err
}

// ApprovalCursor is an exclusive keyset position in the approvals list ordering
// (created_at DESC, id DESC).
type ApprovalCursor struct {
	CreatedAt int64
	ID        string
}

func (s *Store) ListApprovals(ctx context.Context, status string, limit int) ([]Approval, error) {
	items, _, err := s.ListApprovalsPage(ctx, status, "", nil, limit)
	return items, err
}

func (s *Store) ListApprovalsFiltered(ctx context.Context, status, threadID string, limit int) ([]Approval, error) {
	items, _, err := s.ListApprovalsPage(ctx, status, threadID, nil, limit)
	return items, err
}

// ListApprovalsPage returns up to limit approvals ordered by
// (created_at DESC, id DESC) with optional status and thread_id filters.
// When before is non-nil only rows strictly older than the cursor are returned.
// hasMore reports whether older rows exist beyond the returned page.
// Note: status/decided_at are mutable; deep pages may show stale decision state.
func (s *Store) ListApprovalsPage(ctx context.Context, status, threadID string, before *ApprovalCursor, limit int) ([]Approval, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	query := "SELECT id, run_id, thread_id, action_desc, risk_level, status, discord_msg_id, created_at, decided_at FROM approvals"
	var clauses []string
	var args []any
	if status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, status)
	}
	if threadID != "" {
		clauses = append(clauses, "thread_id = ?")
		args = append(args, threadID)
	}
	if before != nil {
		clauses = append(clauses, "(created_at < ? OR (created_at = ? AND id < ?))")
		args = append(args, before.CreatedAt, before.CreatedAt, before.ID)
	}
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY created_at DESC, id DESC LIMIT ?"
	args = append(args, limit+1)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []Approval
	for rows.Next() {
		var a Approval
		if err := rows.Scan(&a.ID, &a.RunID, &a.ThreadID, &a.ActionDesc, &a.RiskLevel, &a.Status, &a.DiscordMsgID, &a.CreatedAt, &a.DecidedAt); err != nil {
			return nil, false, err
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	hasMore := len(out) > limit
	if hasMore {
		out = out[:limit]
	}
	return out, hasMore, nil
}

// GetPendingApprovalByThread returns the latest pending approval for a thread, or nil if none.
func (s *Store) GetPendingApprovalByThread(ctx context.Context, threadID string) (*Approval, error) {
	var a Approval
	err := s.db.QueryRowContext(ctx, `
		SELECT id, run_id, thread_id, action_desc, risk_level, status, discord_msg_id, created_at, decided_at
		FROM approvals WHERE thread_id = ? AND status = 'pending'
		ORDER BY created_at DESC LIMIT 1
	`, threadID).Scan(&a.ID, &a.RunID, &a.ThreadID, &a.ActionDesc, &a.RiskLevel, &a.Status, &a.DiscordMsgID, &a.CreatedAt, &a.DecidedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &a, nil
}

// DecideApproval atomically transitions a pending approval to a decided status.
func (s *Store) DecideApproval(ctx context.Context, id, newStatus string) (Approval, error) {
	now := time.Now().Unix()
	res, err := s.db.ExecContext(ctx, `
		UPDATE approvals SET status = ?, decided_at = ?
		WHERE id = ? AND status = 'pending'
	`, newStatus, now, id)
	if err != nil {
		return Approval{}, err
	}
	n, _ := res.RowsAffected()
	a, err := s.GetApproval(ctx, id)
	if err != nil {
		return Approval{}, err
	}
	if n == 0 {
		return a, ErrAlreadyDecided
	}
	return a, nil
}

// --- Pending Cleanups ---

func (s *Store) CreatePendingCleanup(ctx context.Context, c PendingCleanup) error {
	now := time.Now().Unix()
	if c.CreatedAt == 0 {
		c.CreatedAt = now
	}
	if c.UpdatedAt == 0 {
		c.UpdatedAt = now
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO pending_cleanups(id, thread_id, node_id, workspace_path, workspace_type, last_error, attempts, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, c.ID, c.ThreadID, strings.TrimSpace(c.NodeID), c.WorkspacePath, c.WorkspaceType, c.LastError, c.Attempts, c.CreatedAt, c.UpdatedAt)
	return err
}

func (s *Store) GetPendingCleanup(ctx context.Context, id string) (PendingCleanup, error) {
	var c PendingCleanup
	err := s.db.QueryRowContext(ctx, `
		SELECT id, thread_id, node_id, workspace_path, workspace_type, last_error, attempts, created_at, updated_at
		FROM pending_cleanups WHERE id = ?
	`, id).Scan(&c.ID, &c.ThreadID, &c.NodeID, &c.WorkspacePath, &c.WorkspaceType, &c.LastError, &c.Attempts, &c.CreatedAt, &c.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return c, ErrNotFound
	}
	return c, err
}

func (s *Store) ListPendingCleanups(ctx context.Context) ([]PendingCleanup, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, thread_id, node_id, workspace_path, workspace_type, last_error, attempts, created_at, updated_at
		FROM pending_cleanups ORDER BY created_at ASC, id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PendingCleanup
	for rows.Next() {
		var c PendingCleanup
		if err := rows.Scan(&c.ID, &c.ThreadID, &c.NodeID, &c.WorkspacePath, &c.WorkspaceType, &c.LastError, &c.Attempts, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) ListPendingCleanupsByNode(ctx context.Context, nodeID string) ([]PendingCleanup, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, thread_id, node_id, workspace_path, workspace_type, last_error, attempts, created_at, updated_at
		FROM pending_cleanups WHERE node_id = ? ORDER BY created_at ASC, id ASC
	`, strings.TrimSpace(nodeID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PendingCleanup
	for rows.Next() {
		var c PendingCleanup
		if err := rows.Scan(&c.ID, &c.ThreadID, &c.NodeID, &c.WorkspacePath, &c.WorkspaceType, &c.LastError, &c.Attempts, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) MarkPendingCleanupError(ctx context.Context, id, errMsg string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE pending_cleanups
		SET attempts = attempts + 1, last_error = ?, updated_at = ?
		WHERE id = ?
	`, errMsg, time.Now().Unix(), id)
	return err
}

func (s *Store) DeletePendingCleanup(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, "DELETE FROM pending_cleanups WHERE id = ?", id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Helpers ---

type rowScanner interface {
	Scan(dest ...any) error
}

// runCols is the canonical runs column list shared by every run query.
const runCols = "id, thread_id, agent_id, trigger_msg_id, is_repair, status, action, error_msg, started_at, ended_at, duration_ms, token_usage, log_path, batch_id, metrics_json"

func scanRun(row rowScanner) (Run, error) {
	var r Run
	var isRepair int
	var metricsJSON string
	err := row.Scan(&r.ID, &r.ThreadID, &r.AgentID, &r.TriggerMsgID, &isRepair, &r.Status, &r.Action, &r.ErrorMsg, &r.StartedAt, &r.EndedAt, &r.DurationMs, &r.TokenUsage, &r.LogPath, &r.BatchID, &metricsJSON)
	if err != nil {
		return Run{}, err
	}
	r.IsRepair = isRepair != 0
	if metricsJSON != "" {
		m := &RunMetrics{}
		if err := json.Unmarshal([]byte(metricsJSON), m); err == nil {
			r.Metrics = m
		}
	}
	return r, nil
}

func scanThread(row rowScanner, t *Thread) error {
	return row.Scan(
		&t.ID, &t.ChannelID, &t.DiscordThreadID, &t.Title, &t.WorkspacePath,
		&t.WorkspaceType, &t.BranchName, &t.BaseRef, &t.NodeID, &t.Status, &t.TurnBudget, &t.TurnsUsed,
		&t.ResetSeq, &t.CancelSeq, &t.CreatedAt, &t.UpdatedAt,
	)
}

func migrateColumns(db *sql.DB) (bool, error) {
	addedThreadNodeID := false
	migrations := []struct {
		table string
		col   string
		ddl   string
	}{
		{"channels", "local_worktree_enabled", "ALTER TABLE channels ADD COLUMN local_worktree_enabled INTEGER NOT NULL DEFAULT 0"},
		{"channels", "copy_files", "ALTER TABLE channels ADD COLUMN copy_files TEXT NOT NULL DEFAULT ''"},
		{"channels", "setup_cmd", "ALTER TABLE channels ADD COLUMN setup_cmd TEXT NOT NULL DEFAULT ''"},
		{"channels", "node_id", "ALTER TABLE channels ADD COLUMN node_id TEXT NOT NULL DEFAULT 'local'"},
		{"threads", "base_ref", "ALTER TABLE threads ADD COLUMN base_ref TEXT NOT NULL DEFAULT ''"},
		{"threads", "node_id", "ALTER TABLE threads ADD COLUMN node_id TEXT NOT NULL DEFAULT ''"},
		{"agents", "effort", "ALTER TABLE agents ADD COLUMN effort TEXT NOT NULL DEFAULT ''"},
		{"agents", "api_base_url", "ALTER TABLE agents ADD COLUMN api_base_url TEXT NOT NULL DEFAULT ''"},
		{"agents", "api_key", "ALTER TABLE agents ADD COLUMN api_key TEXT NOT NULL DEFAULT ''"},
		{"agent_roles", "managed", "ALTER TABLE agent_roles ADD COLUMN managed INTEGER NOT NULL DEFAULT 0"},
		{"agent_roles", "role_name", "ALTER TABLE agent_roles ADD COLUMN role_name TEXT NOT NULL DEFAULT ''"},
		{"runs", "batch_id", "ALTER TABLE runs ADD COLUMN batch_id TEXT NOT NULL DEFAULT ''"},
		{"runs", "metrics_json", "ALTER TABLE runs ADD COLUMN metrics_json TEXT NOT NULL DEFAULT ''"},
		{"runs", "dispatch_phase", "ALTER TABLE runs ADD COLUMN dispatch_phase TEXT NOT NULL DEFAULT ''"},
		{"runs", "outcome_cause", "ALTER TABLE runs ADD COLUMN outcome_cause TEXT NOT NULL DEFAULT ''"},
		{"runs", "outcome_node", "ALTER TABLE runs ADD COLUMN outcome_node TEXT NOT NULL DEFAULT ''"},
		{"runs", "outcome_lost_conn", "ALTER TABLE runs ADD COLUMN outcome_lost_conn TEXT NOT NULL DEFAULT ''"},
		{"channels", "verify_tasks", "ALTER TABLE channels ADD COLUMN verify_tasks TEXT NOT NULL DEFAULT '[]'"},
		{"channels", "verify_max_concurrent", "ALTER TABLE channels ADD COLUMN verify_max_concurrent INTEGER NOT NULL DEFAULT 0"},
		{"sessions", "mem_hash", "ALTER TABLE sessions ADD COLUMN mem_hash TEXT NOT NULL DEFAULT ''"},
		{"sessions", "batch_stable", "ALTER TABLE sessions ADD COLUMN batch_stable TEXT NOT NULL DEFAULT ''"},
		{"sessions", "batch_prog", "ALTER TABLE sessions ADD COLUMN batch_prog TEXT NOT NULL DEFAULT ''"},
		{"sessions", "turns", "ALTER TABLE sessions ADD COLUMN turns INTEGER NOT NULL DEFAULT 0"},
		{"sessions", "updated_at", "ALTER TABLE sessions ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0"},
		{"sessions", "context_chars", "ALTER TABLE sessions ADD COLUMN context_chars INTEGER NOT NULL DEFAULT 0"},
		{"dag_tasks", "base_sha", "ALTER TABLE dag_tasks ADD COLUMN base_sha TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "task_branch", "ALTER TABLE dag_tasks ADD COLUMN task_branch TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "workspace_path", "ALTER TABLE dag_tasks ADD COLUMN workspace_path TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "result_sha", "ALTER TABLE dag_tasks ADD COLUMN result_sha TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "change_summary", "ALTER TABLE dag_tasks ADD COLUMN change_summary TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "integration_status", "ALTER TABLE dag_tasks ADD COLUMN integration_status TEXT NOT NULL DEFAULT ''"},
		{"task_graphs", "base_sha", "ALTER TABLE task_graphs ADD COLUMN base_sha TEXT NOT NULL DEFAULT ''"},
		{"task_graphs", "auto_report", "ALTER TABLE task_graphs ADD COLUMN auto_report INTEGER NOT NULL DEFAULT 0"},
		{"task_graphs", "verify_tasks", "ALTER TABLE task_graphs ADD COLUMN verify_tasks TEXT NOT NULL DEFAULT '[]'"},
		{"dag_tasks", "node_hint", "ALTER TABLE dag_tasks ADD COLUMN node_hint TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "assigned_node", "ALTER TABLE dag_tasks ADD COLUMN assigned_node TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "assign_reason", "ALTER TABLE dag_tasks ADD COLUMN assign_reason TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "node_snapshot", "ALTER TABLE dag_tasks ADD COLUMN node_snapshot TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "assigned_at", "ALTER TABLE dag_tasks ADD COLUMN assigned_at INTEGER NOT NULL DEFAULT 0"},
		{"dag_tasks", "lease_owner", "ALTER TABLE dag_tasks ADD COLUMN lease_owner TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "lease_expires_at", "ALTER TABLE dag_tasks ADD COLUMN lease_expires_at INTEGER NOT NULL DEFAULT 0"},
		{"dag_tasks", "migrate_attempts", "ALTER TABLE dag_tasks ADD COLUMN migrate_attempts INTEGER NOT NULL DEFAULT 0"},
		{"threads", "cancel_seq", "ALTER TABLE threads ADD COLUMN cancel_seq INTEGER NOT NULL DEFAULT 0"},
		{"dag_tasks", "agent_pool", "ALTER TABLE dag_tasks ADD COLUMN agent_pool TEXT NOT NULL DEFAULT '[]'"},
		{"dag_tasks", "reviewer_agent_id", "ALTER TABLE dag_tasks ADD COLUMN reviewer_agent_id TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "max_retries", "ALTER TABLE dag_tasks ADD COLUMN max_retries INTEGER NOT NULL DEFAULT 0"},
		{"dag_tasks", "retry_count", "ALTER TABLE dag_tasks ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0"},
		{"dag_tasks", "review_feedback", "ALTER TABLE dag_tasks ADD COLUMN review_feedback TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "pause_checkpoint", "ALTER TABLE dag_tasks ADD COLUMN pause_checkpoint TEXT NOT NULL DEFAULT ''"},
		{"dag_tasks", "verify_tasks", "ALTER TABLE dag_tasks ADD COLUMN verify_tasks TEXT NOT NULL DEFAULT '[]'"},
		{"thread_outcomes", "cause_kind", "ALTER TABLE thread_outcomes ADD COLUMN cause_kind TEXT NOT NULL DEFAULT ''"},
		{"thread_outcomes", "cause_ref", "ALTER TABLE thread_outcomes ADD COLUMN cause_ref TEXT NOT NULL DEFAULT ''"},
		{"thread_outcomes", "wake_claim_run_id", "ALTER TABLE thread_outcomes ADD COLUMN wake_claim_run_id TEXT NOT NULL DEFAULT ''"},
		{"thread_outcomes", "wake_claim_note_id", "ALTER TABLE thread_outcomes ADD COLUMN wake_claim_note_id INTEGER NOT NULL DEFAULT 0"},
		{"thread_outcomes", "wake_dispatch_at", "ALTER TABLE thread_outcomes ADD COLUMN wake_dispatch_at INTEGER NOT NULL DEFAULT 0"},
		// Nullable on purpose: NULL marks run rows written before the
		// explicit boundary-marking mechanism existed, so audits can
		// tell "provably uncovered" (0) from "no evidence" (NULL).
		{"runs", "boundary_covered", "ALTER TABLE runs ADD COLUMN boundary_covered INTEGER"},
	}
	for _, m := range migrations {
		rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", m.table))
		if err != nil {
			return false, err
		}
		found := false
		for rows.Next() {
			var cid int
			var name, typ string
			var notnull int
			var dflt sql.NullString
			var pk int
			if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
				_ = rows.Close()
				return false, err
			}
			if name == m.col {
				found = true
				break
			}
		}
		_ = rows.Close()
		if !found {
			if _, err := db.Exec(m.ddl); err != nil {
				return false, err
			}
			if m.table == "threads" && m.col == "node_id" {
				addedThreadNodeID = true
			}
		}
	}
	return addedThreadNodeID, nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func isUniqueConstraintErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") || strings.Contains(msg, "constraint failed: UNIQUE")
}
