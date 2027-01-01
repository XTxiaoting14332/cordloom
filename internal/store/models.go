package store

import "errors"

var (
	ErrNotFound         = errors.New("record not found")
	ErrConflict         = errors.New("record state conflict")
	ErrAgentInUse       = errors.New("agent is referenced by one or more channels")
	ErrAlreadyDecided   = errors.New("approval already decided")
	ErrNoUnknownOutcome = errors.New("thread has no unknown execution outcome")
)

type Agent struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	AvatarURL  string `json:"avatar_url"`
	RolePrompt string `json:"role_prompt"`
	Runtime    string `json:"runtime"` // "acp"|"codex"|"claude"|"devin"|"opencode"|"openai"|"anthropic"|"gemini"|"mock"
	Model      string `json:"model"`
	Effort     string `json:"effort"`
	Mode       string `json:"mode"` // "plan" | "accept-edits" | "auto"
	APIBaseURL string `json:"api_base_url"`
	APIKey     string `json:"api_key"`
	APIKeySet  bool   `json:"api_key_set,omitempty"`
	Enabled    bool   `json:"enabled"`
}

// AgentRole binds a Discord role ID to an agent for native @-mention routing.
// RoleID is a globally unique Discord snowflake; GuildID is kept for per-guild management.
type AgentRole struct {
	RoleID    string `json:"role_id"`
	AgentID   string `json:"agent_id"`
	GuildID   string `json:"guild_id"`
	RoleName  string `json:"role_name"`
	Managed   bool   `json:"managed"` // true = auto-created/synced by us; false = user-bound existing role
	CreatedAt int64  `json:"created_at"`
}

const DefaultNodeID = "local"

// VerifyTask is a channel-level automated verification command (tests, build,
// static checks). Definitions only come from trusted admin configuration —
// the config file seed or the WebUI channel settings API — never from agent
// output or repository content. Commands run on the thread's bound node via
// the workflow runner; they do not occupy agent execution slots.
type VerifyTask struct {
	Name          string `json:"name"`
	Command       string `json:"command"`
	Enabled       bool   `json:"enabled"`
	TimeoutSec    int    `json:"timeout_sec"`    // 0 = workflow default (300s)
	Trigger       string `json:"trigger"`        // "handoff" (default) | "always"
	Required      bool   `json:"required"`       // must pass before auto-push/final acceptance
	MaxConcurrent int    `json:"max_concurrent"` // simultaneous instances of this task; 0 = runner bound
}

const DefaultVerifyMaxConcurrent = 4
const DefaultVerifyTimeoutSec = 300

type Channel struct {
	ID                   string       `json:"id"`
	DiscordChannelID     string       `json:"discord_channel_id"`
	Name                 string       `json:"name"`
	DefaultAgentID       string       `json:"default_agent_id"`
	NodeID               string       `json:"node_id"`
	WebhookURL           string       `json:"webhook_url"`
	RepoURL              string       `json:"repo_url"`
	RepoPath             string       `json:"repo_path"`
	LocalWorktreeEnabled bool         `json:"local_worktree_enabled"`
	CopyFiles            string       `json:"copy_files"`
	SetupCmd             string       `json:"setup_cmd"`
	AutoPushBranch       bool         `json:"auto_push_branch"`
	ChannelPrompt        string       `json:"channel_prompt"`
	TurnBudget           int          `json:"turn_budget"`
	VerifyTasks          []VerifyTask `json:"verify_tasks"`
	VerifyMaxConcurrent  int          `json:"verify_max_concurrent"` // 0 = DefaultVerifyMaxConcurrent
}

// EnabledVerifyTasks returns the channel's enabled verification tasks.
func (c Channel) EnabledVerifyTasks() []VerifyTask {
	var out []VerifyTask
	for _, t := range c.VerifyTasks {
		if t.Enabled {
			out = append(out, t)
		}
	}
	return out
}

// WorkflowRun is one persisted verification task execution. WorkspaceVersion
// is a content hash of the working tree state (HEAD tree including uncommitted
// and untracked changes) so results are only reused for an identical tree.
type WorkflowRun struct {
	ID               string `json:"id"`
	ThreadID         string `json:"thread_id"`
	ChannelID        string `json:"channel_id"`
	TaskName         string `json:"task_name"`
	ConfigHash       string `json:"config_hash"`
	WorkspaceVersion string `json:"workspace_version"`
	NodeID           string `json:"node_id"`
	Status           string `json:"status"` // "queued"|"running"|"success"|"failed"|"timeout"|"cancelled"|"interrupted"|"error"
	ExitCode         int    `json:"exit_code"`
	DurationMs       int64  `json:"duration_ms"`
	OutputTail       string `json:"output_tail"` // sanitized, truncated
	Trigger          string `json:"trigger"`     // "handoff"|"manual"|"always"
	AgentRunID       string `json:"agent_run_id"`
	BatchID          string `json:"batch_id,omitempty"`
	CreatedAt        int64  `json:"created_at"`
	StartedAt        int64  `json:"started_at"`
	FinishedAt       int64  `json:"finished_at"`
}

type Thread struct {
	ID              string `json:"id"`
	ChannelID       string `json:"channel_id"`
	DiscordThreadID string `json:"discord_thread_id"`
	Title           string `json:"title"`
	WorkspacePath   string `json:"workspace_path"`
	WorkspaceType   string `json:"workspace_type"` // "empty" | "worktree" | "dir"
	BranchName      string `json:"branch_name"`
	BaseRef         string `json:"base_ref"`
	NodeID          string `json:"node_id"` // execution node snapshot; "" means unknown legacy thread
	Status          string `json:"status"`  // "open" | "done" | "waiting_human" | "stopped" | "paused" | "outcome_unknown"
	TurnBudget      int    `json:"turn_budget"`
	TurnsUsed       int    `json:"turns_used"`
	ResetSeq        int64  `json:"reset_seq"`
	CancelSeq       int64  `json:"cancel_seq"` // messages at/below this id were cancelled by !stop and never auto-resume
	CreatedAt       int64  `json:"created_at"`
	UpdatedAt       int64  `json:"updated_at"`
}

// ThreadPushRetry tracks the single outstanding "retry push" button posted
// to a thread's Discord channel after a push approval or push execution
// timed out. One row per thread (thread_id is the PK); the token embedded in
// the button's custom_id is the only handle RetryTimedOutPush accepts, and
// ConsumeByToken makes the retry single-use.
type ThreadPushRetry struct {
	ThreadID     string `json:"thread_id"`
	Token        string `json:"token"`
	DiscordMsgID string `json:"discord_msg_id"`
	HeadSHA      string `json:"head_sha"`
	RunID        string `json:"run_id"`
	CreatedAt    int64  `json:"created_at"`
}

type Message struct {
	ID           int64  `json:"id"`
	ThreadID     string `json:"thread_id"`
	AuthorType   string `json:"author_type"` // "human" | "agent" | "system"
	AuthorID     string `json:"author_id"`
	Kind         string `json:"kind"` // "speech" | "progress" | "status"
	Content      string `json:"content"`
	DiscordMsgID string `json:"discord_msg_id"`
	CreatedAt    int64  `json:"created_at"`
}

type Session struct {
	AgentID          string `json:"agent_id"`
	ThreadID         string `json:"thread_id"`
	RuntimeSessionID string `json:"runtime_session_id"`
	PromptHash       string `json:"prompt_hash"`
	LastSeenMsgID    int64  `json:"last_seen_msg_id"`
	// MemHash is the version hash of the channel long-term memory last
	// injected into this runtime session; a mismatch triggers a dynamic
	// re-injection instead of a session rebuild.
	MemHash string `json:"mem_hash"`
	// BatchStable/BatchProg are version hashes of the active batch's stable
	// fields (goal/scope/acceptance) and progress last injected into this
	// runtime session.
	BatchStable string `json:"batch_stable"`
	BatchProg   string `json:"batch_prog"`
	// Turns counts consecutive turns executed on this runtime session since
	// creation/rebuild; UpdatedAt stores the unix timestamp of the last
	// completed turn for cold-wake cache-window detection. ContextChars is
	// the cumulative rune estimate of prompt context delivered to this
	// runtime session; it resets whenever the session is rebuilt.
	Turns        int   `json:"turns"`
	UpdatedAt    int64 `json:"updated_at"`
	ContextChars int64 `json:"context_chars"`
}

// SessionSummary is the persisted AI condensation of a (agent, thread)
// session's read-but-window-evicted history. CoveredUpto is the highest
// message id folded into the summary; Epoch records the thread reset_seq at
// write time so summaries produced before a !reset are never mistaken for
// current-epoch state.
type SessionSummary struct {
	AgentID     string `json:"agent_id"`
	ThreadID    string `json:"thread_id"`
	Text        string `json:"text"`
	CoveredUpto int64  `json:"covered_upto"`
	Epoch       int64  `json:"epoch"`
	UpdatedAt   int64  `json:"updated_at"`
}

// RunMetrics holds per-stage wall-clock timings for a run, in milliseconds.
// Stage boundaries are disjoint so values never double-count:
//   - queue_ms: time blocked waiting for an execution slot before the turn's
//     run record was created.
//   - prepare_ms: session preparation inside the turn — batch read, channel
//     memory, system prompt assembly, session resume/ensure, and incremental
//     prompt build, up to the RunTurn call. For repair runs this also covers
//     the gap between the main RunTurn return and the repair RunTurn call
//     (action parse, preemption check, repair prompt build).
//   - runtime_ms: wall-clock time of this run record's runtime phase, measured
//     from run start bookkeeping to the RunTurn return; identical to
//     duration_ms (both share the same end timestamp).
//   - first_event_ms: offset from RunTurn start to the first "text" event.
//     Meaningful only when FirstEventSeen is true; a measured 0 is a real
//     sub-millisecond latency, distinct from FirstEventSeen=false (the
//     runtime emitted no text event at all).
//   - approval_wait_ms: cumulative time spent waiting on human approval while
//     the runtime turn was blocked. This is a SUBSET of runtime_ms, reported
//     for diagnosis and not additive with the other stages.
//   - handoff_ms: post-runtime processing after the last RunTurn of the turn —
//     action parse, agent speech send, batch persist, git report/push (which
//     may itself wait on approval), and handoff note build.
//   - action_parse: how this run's action block was resolved — "standard"
//     (first ParseAction pass), "local" (deterministic RepairAction, no extra
//     runtime turn), or "model" (a repair runtime turn was invoked). Empty
//     when no valid action was produced (repair_failed, repair_unknown,
//     preempted before parse, or runtime error). Repair run records
//     (is_repair) leave it empty — they are the model-repair invocation
//     itself and are counted via IsRepair.
//
// A persisted RunMetrics always represents collected data, even when every
// stage rounds to 0ms. Runs recorded before metrics existed (or still
// running) have Metrics == nil.
type RunMetrics struct {
	QueueMs        int64  `json:"queue_ms"`
	PrepareMs      int64  `json:"prepare_ms"`
	FirstEventMs   int64  `json:"first_event_ms"`
	FirstEventSeen bool   `json:"first_event_seen"`
	RuntimeMs      int64  `json:"runtime_ms"`
	ApprovalWaitMs int64  `json:"approval_wait_ms"`
	HandoffMs      int64  `json:"handoff_ms"`
	ActionParse    string `json:"action_parse,omitempty"`
	// MCP* fields describe this run's MCP preparation phase: how many
	// configured servers were cold-connected vs served from the connection
	// pool, how many were unavailable, and the wall-clock cost of the
	// parallel acquire phase in milliseconds. All zero when the agent has
	// no MCP servers configured.
	MCPColdConnects int   `json:"mcp_cold_connects,omitempty"`
	MCPReuseHits    int   `json:"mcp_reuse_hits,omitempty"`
	MCPFailures     int   `json:"mcp_failures,omitempty"`
	MCPInitMs       int64 `json:"mcp_init_ms,omitempty"`
	// Context* fields describe the prompt context delivered for this run:
	// ContextChars is the rune count of the turn prompt actually sent to
	// the runtime (identity prefix + dynamic injections + history); on
	// rebuild turns it also includes the system prompt, which a fresh
	// session receives for the first time. ContextPath is "rebuild" or
	// "incremental"; RebuildReason is empty for incremental turns and
	// otherwise explains why the session was rebuilt (new_session,
	// prompt_changed, resume_failed, resume_unsupported, cold_wake,
	// turn_cap, context_budget, context_limit).
	ContextChars  int64  `json:"context_chars,omitempty"`
	SystemChars   int64  `json:"system_chars,omitempty"`
	ContextPath   string `json:"context_path,omitempty"`
	RebuildReason string `json:"rebuild_reason,omitempty"`
}

type Run struct {
	ID           string      `json:"id"`
	ThreadID     string      `json:"thread_id"`
	AgentID      string      `json:"agent_id"`
	TriggerMsgID int64       `json:"trigger_msg_id"`
	IsRepair     bool        `json:"is_repair"`
	Status       string      `json:"status"` // "queued"|"running"|"done"|"failed"|"cancelled"|"waiting_approval"|"interrupted"|"outcome_unknown"|"confirmed_done"|"auto_resumed"|"retried"
	Action       string      `json:"action"`
	ErrorMsg     string      `json:"error_msg"`
	StartedAt    int64       `json:"started_at"`
	EndedAt      int64       `json:"ended_at"`
	DurationMs   int64       `json:"duration_ms"`
	TokenUsage   string      `json:"token_usage"`
	LogPath      string      `json:"log_path"`
	BatchID      string      `json:"batch_id"` // "" for runs predating batch tracking
	Metrics      *RunMetrics `json:"metrics"`  // nil for runs predating stage metrics
}

// ThreadBatch is a planner-issued unit of work on a thread. Progress is the
// latest explicit note recorded by the owning agent; step completion is judged
// from recorded evidence (progress text plus associated runs), not from this
// row alone.
type ThreadBatch struct {
	ID           string `json:"id"`
	ThreadID     string `json:"thread_id"`
	Goal         string `json:"goal"`
	Scope        string `json:"scope"`
	Acceptance   string `json:"acceptance"`
	OwnerAgentID string `json:"owner_agent_id"`
	Status       string `json:"status"` // "active"|"done"|"cancelled"
	Progress     string `json:"progress"`
	ProgressAt   int64  `json:"progress_at"`
	CreatedAt    int64  `json:"created_at"`
	UpdatedAt    int64  `json:"updated_at"`
}

// BatchStats aggregates run-level timings for one thread batch. Stage sums
// cover only runs that persisted metrics (MetricsCount of RunCount); runs
// predating metrics contribute to RunCount/RuntimeMs/WallMs but not to the
// stage totals. FirstEventCount counts runs that actually emitted a text
// event (measured 0ms included); AvgFirstEventMs averages over those.
type BatchStats struct {
	BatchID         string         `json:"batch_id"`
	RunCount        int            `json:"run_count"`
	MetricsCount    int            `json:"metrics_count"`
	RepairCount     int            `json:"repair_count"`
	LocalRepairs    int            `json:"local_repairs"` // runs whose action was fixed locally, saving a model call
	StatusCounts    map[string]int `json:"status_counts"`
	RuntimeMs       int64          `json:"runtime_ms"` // sum of run duration_ms (runtime exec only)
	QueueMs         int64          `json:"queue_ms"`
	PrepareMs       int64          `json:"prepare_ms"`
	ApprovalWaitMs  int64          `json:"approval_wait_ms"`
	HandoffMs       int64          `json:"handoff_ms"`
	FirstEventCount int            `json:"first_event_count"`
	AvgFirstEventMs int64          `json:"avg_first_event_ms"`
	WallMs          int64          `json:"wall_ms"` // first run start -> last run end (or now if still running)
	LastActivityAt  int64          `json:"last_activity_at"`
}

type Approval struct {
	ID           string `json:"id"`
	RunID        string `json:"run_id"`
	ThreadID     string `json:"thread_id"`
	ActionDesc   string `json:"action_desc"`
	RiskLevel    string `json:"risk_level"` // "high"
	Status       string `json:"status"`     // "pending"|"approved"|"rejected"|"timeout"|"cancelled"
	DiscordMsgID string `json:"discord_msg_id"`
	CreatedAt    int64  `json:"created_at"`
	DecidedAt    int64  `json:"decided_at"`
}

type RecoveryResult struct {
	InterruptedRuns         int
	InterruptedWorkflowRuns int
	InterruptedTaskGraphs   int
	// RearmedOutcomeWakes counts consumed outcome wakes re-hung verbatim
	// because their claiming run provably never reached dispatch.
	RearmedOutcomeWakes int
	// FrozenWakeRuns counts possibly-dispatched claim runs upgraded to
	// outcome_unknown with their thread re-frozen (never replayed).
	FrozenWakeRuns int
	// MergedOnlineVerdicts counts durable online-anomaly verdict records
	// (the <db>.online-verdicts side log) merged onto run rows before the
	// interrupted/startup attribution sweeps ran.
	MergedOnlineVerdicts int
	// MergedQuarantinedVerdicts counts started, still-pending runs
	// stamped with the 'online' outcome triple from QUARANTINED
	// (.corrupt-*) verdict record evidence: the corrupt payload is
	// never read — the canonical record file name alone binds the run.
	MergedQuarantinedVerdicts int
	CancelledApprovals   []Approval
	UnconsumedThreads    []Thread
}

type PendingCleanup struct {
	ID            string `json:"id"`
	ThreadID      string `json:"thread_id"`
	NodeID        string `json:"node_id"`
	WorkspacePath string `json:"workspace_path"`
	WorkspaceType string `json:"workspace_type"`
	LastError     string `json:"last_error"`
	Attempts      int    `json:"attempts"`
	CreatedAt     int64  `json:"created_at"`
	UpdatedAt     int64  `json:"updated_at"`
}

type BackfillResult struct {
	TotalLegacy   int
	AssignedLocal int
	LeftUnknown   int
}

// TaskGraph is the persisted form of a dag.Graph: one dispatch per row,
// with per-task rows in dag_tasks. Status values mirror dag.GraphStatus.
type TaskGraph struct {
	ID                 string `json:"id"`
	ThreadID           string `json:"thread_id"`
	CoordinatorAgentID string `json:"coordinator_agent_id"`
	Status             string `json:"status"` // "active"|"paused"|"done"|"failed"|"cancelled"
	Summary            string `json:"summary"`
	// BaseSHA is the single committed HEAD every task worktree of this
	// graph was cut from, resolved once on the execution node. Empty
	// means the workspace is not git-backed (tasks degrade to shared).
	BaseSHA      string       `json:"base_sha"`
	AutoReport   bool         `json:"auto_report,omitempty"`
	VerifyTasks  []VerifyTask `json:"verify_tasks,omitempty"`
	CreatedAt    int64        `json:"created_at"`
	UpdatedAt    int64        `json:"updated_at"`
	AggregatedAt int64        `json:"aggregated_at"`
}

// DagTask is one node of a persisted task graph. Deps is a JSON array of
// task ids within the same graph; Status/RunID/Error track execution.
// Status values mirror dag.Status.
type DagTask struct {
	GraphID   string `json:"graph_id"`
	ID        string `json:"id"`
	ThreadID  string `json:"thread_id"`
	Goal      string `json:"goal"`
	AgentID   string `json:"agent_id"`
	AgentName string `json:"agent_name"`
	AgentPool string `json:"agent_pool"` // JSON array of candidate agent IDs for dynamic claiming
	Access    string `json:"access"`     // "read"|"write"
	Deps      string `json:"deps"`       // JSON array
	Status    string `json:"status"`
	Result    string `json:"result"`
	RunID     string `json:"run_id"`
	Error     string `json:"error"`
	// Per-task review & rework pipeline fields.
	ReviewerAgentID string `json:"reviewer_agent_id"`
	MaxRetries      int    `json:"max_retries"`
	RetryCount      int    `json:"retry_count"`
	ReviewFeedback  string `json:"review_feedback"`
	// PauseCheckpoint holds serialized DagTaskCheckpoint JSON saved when
	// a task is hard-paused mid-flight so resume picks up with context.
	PauseCheckpoint string `json:"pause_checkpoint"`
	// VerifyTasks holds task-level verification commands independent from
	// TaskGraph.VerifyTasks.
	VerifyTasks []VerifyTask `json:"verify_tasks,omitempty"`
	// Worktree/artifact fields populated by P2-2 isolated writes.
	BaseSHA           string `json:"base_sha"`
	TaskBranch        string `json:"task_branch"`
	WorkspacePath     string `json:"workspace_path"`
	ResultSHA         string `json:"result_sha"`
	ChangeSummary     string `json:"change_summary"`
	IntegrationStatus string `json:"integration_status"`
	// Node assignment fields populated by P2-3 cross-node scheduling.
	// NodeHint is the dispatch-specified preference ("" = thread-bound,
	// "auto" = allocator, otherwise an explicit node id).
	NodeHint      string `json:"node_hint"`
	AssignedNode  string `json:"assigned_node"`
	AssignReason  string `json:"assign_reason"`
	NodeSnapshot  string `json:"node_snapshot"` // JSON capability snapshot at assign time
	AssignedAt    int64  `json:"assigned_at"`
	LeaseOwner    string `json:"lease_owner"`
	LeaseExpireAt int64  `json:"lease_expires_at"`
	MigrateTries  int    `json:"migrate_attempts"`
	CreatedAt     int64  `json:"created_at"`
	StartedAt     int64  `json:"started_at"`
	FinishedAt    int64  `json:"finished_at"`
}

// DagTaskCheckpoint records recovery context saved when a DAG task is
// hard-paused so the resumed turn knows where it was interrupted.
type DagTaskCheckpoint struct {
	Phase         string `json:"phase"`
	RunID         string `json:"run_id,omitempty"`
	SessionID     string `json:"session_id,omitempty"`
	AssignedNode  string `json:"assigned_node,omitempty"`
	WorkspacePath string `json:"workspace_path,omitempty"`
	TaskBranch    string `json:"task_branch,omitempty"`
	ResultSHA     string `json:"result_sha,omitempty"`
	ChangeSummary string `json:"change_summary,omitempty"`
	PartialResult string `json:"partial_result,omitempty"`
	WriteResult   string `json:"write_result,omitempty"`
	PauseCount    int    `json:"pause_count,omitempty"`
	PausedAt      int64  `json:"paused_at,omitempty"`
	Reason        string `json:"reason,omitempty"`
}
