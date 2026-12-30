package node

import (
	"encoding/json"

	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

const (
	msgTypeHello        = "hello"
	msgTypeHelloAck     = "hello_ack"
	msgTypePing         = "ping"
	msgTypePong         = "pong"
	msgTypeReq          = "req"
	msgTypeResp         = "resp"
	msgTypeEvent        = "event"
	msgTypeApprovalReq  = "approval_req"
	msgTypeApprovalResp = "approval_resp"
	// msgTypeBypassSync pushes a thread's bypass-approval state to workers
	// mid-connection so permission decisions made after a !bypass toggle
	// observe the current value instead of the per-turn run_turn snapshot.
	// Old workers ignore the unknown envelope type; the next runtime.run_turn
	// request re-seeds state for workers that missed it.
	msgTypeBypassSync = "bypass_sync"
	// msgTypeUpdateCoord is a Hub -> Worker update coordination frame
	// (hold/release/check). It carries no URL, binary or command — the
	// worker only ever installs releases from its own configured trusted
	// source after signature verification.
	msgTypeUpdateCoord = "update_coord"
	// msgTypeUpdateEvent is a Worker -> Hub update progress report. The
	// Hub mirrors it into NodeInfo.Update so coordinators and the WebUI
	// observe live upgrade state without a side channel.
	msgTypeUpdateEvent = "update_event"
)

const (
	methodWorkspaceInspect        = "workspace.inspect"
	methodWorkspacePrepare        = "workspace.prepare"
	methodWorkspaceDiff           = "workspace.diff"
	methodWorkspacePush           = "workspace.push"
	methodWorkspaceRemoteRef      = "workspace.remote_ref"
	methodWorkspacePushChecked    = "workspace.push_checked"
	methodWorkspacePushCancel     = "workspace.push_cancel"
	methodWorkspaceCleanup        = "workspace.cleanup"
	methodWorkspaceWriteInbox     = "workspace.write_inbox"
	methodWorkspaceVersion        = "workspace.version"
	methodWorkspaceExec           = "workspace.exec"
	methodWorkspaceExecCancel     = "workspace.exec_cancel"
	methodWorkspaceTaskPrep       = "workspace.task_prepare"
	methodWorkspaceTaskCommit     = "workspace.task_commit"
	methodWorkspaceTaskRel        = "workspace.task_release"
	methodWorkspaceIntegrate      = "workspace.integrate"
	methodWorkspaceParentUpd      = "workspace.parent_update"
	methodWorkspaceIntRelease     = "workspace.int_release"
	methodWorkspaceLocalPreview   = "workspace.local_preview"
	methodWorkspaceLocalApply     = "workspace.local_apply"
	methodWorkspaceStorageInspect = "workspace.storage_inspect"
	methodWorkspaceStoragePreview = "workspace.storage_preview"
	methodWorkspaceStorageClean   = "workspace.storage_clean"

	methodRuntimeEnsureSession = "runtime.ensure_session"
	methodRuntimeResumeSession = "runtime.resume_session"
	methodRuntimeRunTurn       = "runtime.run_turn"
	methodRuntimeCancel        = "runtime.cancel"
	methodRuntimeModels        = "runtime.models"
	// methodRuntimeSummarize runs a stateless summarization call on a
	// CLI runtime that advertised the capability via NodeInfo
	// .SummaryRuntimes. SummarizeID identifies the task for
	// methodRuntimeSummarizeCancel; old workers answer "unknown method"
	// and callers must treat that as unsupported.
	methodRuntimeSummarize       = "runtime.summarize"
	methodRuntimeSummarizeCancel = "runtime.summarize_cancel"
	// methodNodeIdleStatus asks a worker for its in-flight work counts so
	// the Hub can confirm a node is fully drained before coordinating an
	// upgrade. Workers that predate it answer "unknown method" — callers
	// must treat that as "cannot confirm idle" and defer, never assume.
	methodNodeIdleStatus = "node.idle_status"
)

const errCodeAuthRequired = "auth_required"

// errCodeOutcomeUnknown tells the Hub that the remote runtime delivered a
// prompt whose outcome could not be confirmed (e.g. the agent process
// exited mid-turn without a result). It must never be auto-retried.
const errCodeOutcomeUnknown = "outcome_unknown"

// errCodeTaskWorktree marks workspace.task_* failures where the remote
// workspace cannot support managed task isolation (non-git dir, no
// committed HEAD, unsafe path). The Hub maps it back to
// workspace.ErrTaskWorktreeUnsupported so callers degrade explicitly —
// a plain error string would be indistinguishable from a real failure.
const errCodeTaskWorktree = "task_worktree_unsupported"
const errCodeApplyConfirm = "apply_confirm_required"
const errCodeNotLocalSnapshot = "not_local_snapshot_workspace"
const errCodeLocalWorktreeUnsupported = "local_worktree_unsupported"
const errCodeStorageUnsupported = "storage_unsupported"
const errCodeLocalSnapshotPush = "local_snapshot_push_disabled"
const errCodePushInvalidBranch = "push_invalid_branch"
const errCodePushCommitMismatch = "push_commit_mismatch"
const errCodeRemoteQueryFailed = "remote_query_failed"
const errCodePushOutcomeUnknown = "push_outcome_unknown"
const errCodePushUnsupported = "push_transport_unsupported"
const errCodeSummaryUnavailable = "summary_unavailable"
const errCodeSummaryBusy = "summary_busy"

// Envelope is the single JSON frame exchanged over the Hub <-> Worker WebSocket.
type Envelope struct {
	Type      string          `json:"type"`
	ConnID    string          `json:"conn_id,omitempty"`
	ID        string          `json:"id,omitempty"`
	Method    string          `json:"method,omitempty"`
	RunID     string          `json:"run_id,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Error     string          `json:"error,omitempty"`
	ErrorCode string          `json:"error_code,omitempty"`
}

type inspectReq struct {
	RepoPath             string `json:"repo_path"`
	LocalWorktreeEnabled bool   `json:"local_worktree_enabled,omitempty"`
}

type prepareReq struct {
	ThreadID string        `json:"thread_id"`
	Channel  store.Channel `json:"channel"`
}

type diffReq struct {
	WSPath      string `json:"ws_path"`
	BaseRef     string `json:"base_ref"`
	MaxBytes    int    `json:"max_bytes"`
	SummaryOnly bool   `json:"summary_only,omitempty"`
}

type pushReq struct {
	WSPath     string `json:"ws_path"`
	BranchName string `json:"branch_name"`
}

type remoteRefReq struct {
	WSPath     string `json:"ws_path"`
	BranchName string `json:"branch_name"`
	TimeoutSec int    `json:"timeout_sec,omitempty"`
	OpID       string `json:"op_id,omitempty"` // hub-assigned id for push_cancel
}

type pushCheckedReq struct {
	WSPath      string `json:"ws_path"`
	BranchName  string `json:"branch_name"`
	ExpectedSHA string `json:"expected_sha"`
	TimeoutSec  int    `json:"timeout_sec,omitempty"`
	OpID        string `json:"op_id,omitempty"` // hub-assigned id for push_cancel
}

// pushCancelReq asks the worker to cancel a running workspace.push_checked or
// workspace.remote_ref identified by OpID. Unknown ids are tombstoned briefly
// so a cancel that overtakes registration still cancels on arrival.
type pushCancelReq struct {
	OpID string `json:"op_id"`
}

type cleanupReq struct {
	WSPath string `json:"ws_path"`
	WSType string `json:"ws_type"`
}

type taskCommitReq struct {
	TW      workspace.TaskWorktree `json:"tw"`
	Message string                 `json:"message"`
}

type parentUpdateReq struct {
	ParentWS     string `json:"parent_ws"`
	ExpectedHEAD string `json:"expected_head"`
	TargetSHA    string `json:"target_sha"`
}

type writeInboxReq struct {
	WSPath   string `json:"ws_path"`
	MsgID    string `json:"msg_id"`
	Filename string `json:"filename"`
	DataB64  string `json:"data_b64"`
}

type writeInboxResp struct {
	RelPath string `json:"rel_path"`
}

type versionReq struct {
	WSPath string `json:"ws_path"`
}

type versionResp struct {
	Version string `json:"version"`
}

type execReq struct {
	WSPath     string `json:"ws_path"`
	Command    string `json:"command"`
	TimeoutSec int    `json:"timeout_sec"`
	ExecID     string `json:"exec_id,omitempty"` // hub-assigned id for exec_cancel
}

// execCancelReq asks the worker to kill the process group of a running
// workspace.exec identified by ExecID. Unknown ids are ignored (idempotent).
type execCancelReq struct {
	ExecID string `json:"exec_id"`
}

type execResp struct {
	ExitCode   int    `json:"exit_code"`
	TimedOut   bool   `json:"timed_out"`
	DurationMs int64  `json:"duration_ms"`
	OutputTail string `json:"output_tail"`
}

type ensureSessionReq struct {
	Runtime            string       `json:"runtime"`
	Agent              store.Agent  `json:"agent"`
	Thread             store.Thread `json:"thread"`
	InitPrompt         string       `json:"init_prompt"`
	GitCoAuthorEnabled *bool        `json:"git_co_author_enabled,omitempty"`
}

type resumeSessionReq struct {
	Runtime            string       `json:"runtime"`
	SessionID          string       `json:"session_id"`
	Agent              store.Agent  `json:"agent"`
	Thread             store.Thread `json:"thread"`
	InitPrompt         string       `json:"init_prompt"`
	GitCoAuthorEnabled *bool        `json:"git_co_author_enabled,omitempty"`
}

type sessionResp struct {
	SessionID string `json:"session_id"`
}

type runTurnReq struct {
	Runtime   string `json:"runtime"`
	SessionID string `json:"session_id"`
	Prompt    string `json:"prompt"`
	RunID     string `json:"run_id"`
	Bypass    bool   `json:"bypass"`
	// BypassSeq is the thread's bypass-state generation at sampling time.
	// Hubs that push bypass_sync frames bump it on every !bypass toggle so
	// workers can drop stale snapshots that arrive after a newer sync.
	// Old hubs omit it (seq 0), which workers treat as per-turn snapshot
	// semantics.
	BypassSeq uint64 `json:"bypass_seq,omitempty"`
	// ThreadID is the REAL parent thread for approval routing — DAG
	// task turns run under a scope-derived session identity, so without
	// this the worker would file approvals against the virtual task
	// thread. Old workers ignore the field and fall back to the
	// session's thread, preserving prior behavior.
	ThreadID string `json:"thread_id,omitempty"`
	// GitCoAuthorEnabled mirrors the Hub's global git_co_author_enabled
	// setting for this turn so remote workers update their managed hook
	// state file before executing commits. Old workers ignore the field;
	// old hubs omit it (nil).
	GitCoAuthorEnabled *bool `json:"git_co_author_enabled,omitempty"`
}

type runTurnResp struct {
	Reply string `json:"reply"`
}

type cancelReq struct {
	Runtime   string `json:"runtime"`
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id,omitempty"`
}

// cancelResp is the worker's verifiable answer to runtime.cancel.
// Cancelled reports that the worker took responsibility for stopping the
// targeted turn: a registered turn's cancel func ran, or a cancel that
// overtook run_turn registration was tombstoned so the turn aborts the
// moment it registers (and can never execute). It stays false when
// nothing matched — unknown run id, a turn that already finished, or a
// tombstone table that could not record the cancel. Workers that predate
// the field reply with an empty payload; hubs must treat a missing or
// false flag as "unconfirmed", never as proof the turn stopped.
type cancelResp struct {
	Cancelled bool `json:"cancelled"`
}

type runtimeModelsReq struct {
	Runtime string `json:"runtime"`
	Refresh bool   `json:"refresh"`
}

// summarizeReq carries one stateless summarization call. SummarizeID is
// the hub-assigned task id used by runtime.summarize_cancel; the worker
// also derives its execution context from the connection context so a
// disconnect kills the task even when no cancel frame is sent.
type summarizeReq struct {
	Runtime     string `json:"runtime"`
	Model       string `json:"model"`
	Input       string `json:"input"`
	MaxRunes    int    `json:"max_runes,omitempty"`
	SummarizeID string `json:"summarize_id,omitempty"`
}

type summarizeResp struct {
	Summary string `json:"summary"`
}

type summarizeCancelReq struct {
	SummarizeID string `json:"summarize_id"`
}

type eventPayload struct {
	Kind string `json:"kind"`
	Text string `json:"text"`
}

type approvalReqPayload struct {
	RunID      string `json:"run_id"`
	ThreadID   string `json:"thread_id"`
	ActionDesc string `json:"action_desc"`
	TimeoutMs  int64  `json:"timeout_ms"`
}

type approvalRespPayload struct {
	Approved bool   `json:"approved"`
	Status   string `json:"status"`
	Error    string `json:"error,omitempty"`
}

// UpdateCoordPayload is the Hub -> Worker coordination frame. Action is
// one of "hold" (reject new work on this connection), "release" (lift the
// hold) or "check" (trigger an immediate release check+verified download
// through the worker's own trusted update source). Version names the
// release the Hub is rolling toward; workers never fetch arbitrary URLs,
// binaries or commands from this frame.
type UpdateCoordPayload struct {
	AttemptID string `json:"attempt_id"`
	Action    string `json:"action"`
	Version   string `json:"version,omitempty"`
	// DeadlineUnix bounds the install authorization granted by a "check"
	// frame (unix seconds). The worker must not install after it — a
	// vanished Hub cannot leave a worker holding an upgrade forever.
	// Zero means the worker applies its own default TTL.
	DeadlineUnix int64 `json:"deadline_unix,omitempty"`
}

// UpdateCoordAction values for UpdateCoordPayload.Action.
const (
	UpdateCoordHold    = "hold"
	UpdateCoordRelease = "release"
	UpdateCoordCheck   = "check"
)

// UpdateEventPayload is the Worker -> Hub progress report. Phase is a
// coarse lifecycle marker (held/released/checking/downloading/ready/
// switching/switched/failed/deferred); Detail carries a bounded reason
// string for operators and the WebUI.
type UpdateEventPayload struct {
	AttemptID string `json:"attempt_id,omitempty"`
	Phase     string `json:"phase"`
	Version   string `json:"version,omitempty"`
	Detail    string `json:"detail,omitempty"`
}

// Update event phases reported worker -> hub.
const (
	UpdatePhaseHeld        = "held"
	UpdatePhaseReleased    = "released"
	UpdatePhaseChecking    = "checking"
	UpdatePhaseDownloading = "downloading"
	UpdatePhaseReady       = "ready"
	UpdatePhaseSwitching   = "switching"
	UpdatePhaseSwitched    = "switched"
	UpdatePhaseFailed      = "failed"
	UpdatePhaseDeferred    = "deferred"
)

// idleStatusReq is an empty payload for methodNodeIdleStatus.
type IdleStatusResp struct {
	// Busy is true while ANY in-flight work exists — this connection's
	// turns/execs/approvals/requests plus every sibling connection the
	// worker process serves (a process upgrade kills them all).
	Busy       bool `json:"busy"`
	Turns      int  `json:"turns"`
	Execs      int  `json:"execs"`
	Approvals  int  `json:"approvals"`
	Requests   int  `json:"requests"`
	Held       bool `json:"held"`
	UpdateHold bool `json:"update_hold"`
}

// bypassSyncPayload carries one thread's bypass-approval flag. Workers key
// it by ThreadID so concurrent turns of different threads stay isolated.
// Seq is the hub-side per-thread generation of this state: workers apply a
// frame only when its seq is not older than the stored one, so concurrent
// !bypass toggles whose broadcasts overtake each other still converge on
// the newest state.
type bypassSyncPayload struct {
	ThreadID string `json:"thread_id"`
	Bypass   bool   `json:"bypass"`
	Seq      uint64 `json:"seq,omitempty"`
}

func mustMarshal(v any) json.RawMessage {
	if v == nil {
		return nil
	}
	b, _ := json.Marshal(v)
	return b
}
