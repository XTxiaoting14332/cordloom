package store

import "errors"

var (
	ErrNotFound         = errors.New("record not found")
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

type Channel struct {
	ID               string `json:"id"`
	DiscordChannelID string `json:"discord_channel_id"`
	Name             string `json:"name"`
	DefaultAgentID   string `json:"default_agent_id"`
	NodeID           string `json:"node_id"`
	WebhookURL       string `json:"webhook_url"`
	RepoURL          string `json:"repo_url"`
	RepoPath         string `json:"repo_path"`
	CopyFiles        string `json:"copy_files"`
	SetupCmd         string `json:"setup_cmd"`
	AutoPushBranch   bool   `json:"auto_push_branch"`
	ChannelPrompt    string `json:"channel_prompt"`
	TurnBudget       int    `json:"turn_budget"`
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
	CreatedAt       int64  `json:"created_at"`
	UpdatedAt       int64  `json:"updated_at"`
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
}

type Run struct {
	ID           string `json:"id"`
	ThreadID     string `json:"thread_id"`
	AgentID      string `json:"agent_id"`
	TriggerMsgID int64  `json:"trigger_msg_id"`
	IsRepair     bool   `json:"is_repair"`
	Status       string `json:"status"` // "queued"|"running"|"done"|"failed"|"cancelled"|"waiting_approval"|"interrupted"|"outcome_unknown"|"confirmed_done"|"retried"
	Action       string `json:"action"`
	ErrorMsg     string `json:"error_msg"`
	StartedAt    int64  `json:"started_at"`
	EndedAt      int64  `json:"ended_at"`
	DurationMs   int64  `json:"duration_ms"`
	TokenUsage   string `json:"token_usage"`
	LogPath      string `json:"log_path"`
	BatchID      string `json:"batch_id"` // "" for runs predating batch tracking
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
	InterruptedRuns    int
	CancelledApprovals []Approval
	UnconsumedThreads  []Thread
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
