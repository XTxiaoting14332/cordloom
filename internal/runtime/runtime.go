package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"cordloom/internal/store"
)

var ErrAuthRequired = errors.New("authentication required")

// ErrOutcomeUnknown marks a turn whose prompt may have been delivered to
// the agent process but whose final result was never observed — e.g. the
// process exited after a (possibly partial) stdin write without emitting a
// complete result record. Callers must NOT auto-retry such turns: the
// request may already have produced side effects. The scheduler maps this
// to the thread/run 'outcome_unknown' state pending manual confirmation.
var ErrOutcomeUnknown = errors.New("turn outcome unknown: prompt may have been delivered")

// ErrTurnStoppedByCancel is the explicit cancellation proof for
// Runtime.RunTurn: it certifies that THIS turn was stopped by
// cancellation — or deterministically never started — so the caller may
// treat the turn as finished with no further side effects pending. The
// sentinel itself wraps context.Canceled, so every error carrying the
// proof still satisfies errors.Is(err, context.Canceled); callers that
// need the strict verdict check errors.Is(err, ErrTurnStoppedByCancel).
//
// A RunTurn implementation may return an error wrapping
// ErrTurnStoppedByCancel ONLY when it can prove one of the following
// about the target turn:
//
//   - the turn actually stopped on cancellation: the turn's own cancel
//     path fired (its context was canceled, or the runtime/session
//     cancel reached this turn) AND the runtime observed the turn's
//     execution terminate on that signal — the agent process exited,
//     the turn's result channel closed with the ctx error, or the
//     remote worker confirmed the stop. The proof must be specific to
//     this turn: a sibling turn on the same session stopping proves
//     nothing about this one.
//   - the turn deterministically never started: the prompt provably
//     never reached the agent — a pre-cancelled context observed before
//     dispatch, or the send boundary aborted before any bytes were
//     written — so nothing can still be running.
//
// It must NOT be returned while the outcome is ambiguous: the turn may
// have completed, may still be running, or may have produced side
// effects before the cancel landed. Those keep their ordinary errors —
// a bare context.Canceled/DeadlineExceeded, or ErrOutcomeUnknown when
// delivery cannot be ruled out. An ordinary context error is NOT proof:
// errors.Is(err, context.Canceled) alone never implies
// errors.Is(err, ErrTurnStoppedByCancel). The proof is also mutually
// exclusive with ErrOutcomeUnknown — a stopped or never-started turn
// has no unknown outcome left to reconcile.
var ErrTurnStoppedByCancel = fmt.Errorf("%w: turn stopped by cancellation", context.Canceled)

// Runtime matches §7.2 interface for executing agent turns.
type Runtime interface {
	EnsureSession(ctx context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error)
	RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event)) (string, error)
	Cancel(sessionID string) error
}

// SessionResumer is optionally implemented by runtimes that support resuming persisted session IDs.
type SessionResumer interface {
	ResumeSession(ctx context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error)
}

// ModelReporter is optionally implemented by runtimes that can report the
// model a session is actually configured to use. It returns "" when the
// runtime cannot confirm a concrete model.
type ModelReporter interface {
	ConfirmedModel(sessionID string) string
}

// HistoryTrimmer is optionally implemented by runtimes that internally
// bound their message history (e.g. APIRuntime trims to a fixed window).
// For these runtimes the scheduler re-injects versioned dynamic context
// (channel memory, batch constraints) on every turn, because a context
// injected turns ago may already have been trimmed away while the session
// hashes still say it was delivered.
type HistoryTrimmer interface {
	TrimsMessageHistory() bool
}

// Summarizer is optionally implemented by runtimes that can produce a
// stateless plain-text summary of conversation/work history through a direct
// LLM call. It must not use sessions, tools, MCP, workspace access, or the
// main agent's credentials/context. maxRunes <= 0 selects a runtime default.
type Summarizer interface {
	Summarize(ctx context.Context, model, input string, maxRunes int) (string, error)
}

type Event struct {
	Kind string // "text" | "tool" | "plan" | "notice" | "usage" | "session_id"
	Text string
}

type turnMetaKey struct{}

// MCPPrepareStats reports the outcome of one turn's MCP preparation phase:
// how many configured servers were attempted, how many reused a pooled
// connection vs established a cold one, how many were unavailable, and the
// wall-clock cost of the (parallel) acquire phase. Reported per turn so run
// metrics never attribute shared-pool global counters to a single run.
type MCPPrepareStats struct {
	Servers      int
	ColdConnects int
	ReuseHits    int
	Failures     int
	InitDuration time.Duration
}

// TurnDelivery is a per-turn, concurrently-readable marker recording
// whether the runtime turn request provably crossed the node send
// boundary. Remote runtimes mark it inside the same critical section
// that passes the connection's closed check — immediately before the
// run_turn frame is written — so a concurrent observer (the DAG
// node-offline scan) can distinguish "turn provably never reached the
// wire" from "delivery was attempted" without racing the
// connection-close decision and without the transport calling back
// into the scheduler.
type TurnDelivery struct {
	sent atomic.Bool
}

// NewTurnDelivery returns a fresh, unmarked delivery marker.
func NewTurnDelivery() *TurnDelivery { return &TurnDelivery{} }

// MarkSent records that the turn request passed the send boundary.
// Safe to call on a nil receiver and from any goroutine.
func (d *TurnDelivery) MarkSent() {
	if d != nil {
		d.sent.Store(true)
	}
}

// Sent reports whether the turn request provably crossed the send
// boundary. Safe to call on a nil receiver and from any goroutine.
func (d *TurnDelivery) Sent() bool {
	return d != nil && d.sent.Load()
}

// TurnMeta passes run-level metadata (runID, approval pause hook, bypass flag) into Runtime.RunTurn via ctx.
type TurnMeta struct {
	RunID string
	// ThreadID, when set, is the thread approvals should be recorded
	// against. DAG task sessions run under a derived scope identity
	// (thread::dag:graph:task) so their session key stays isolated, but
	// approval routing must still reach the real parent thread.
	ThreadID       string
	OnApprovalWait func(waiting bool)
	IsBypass       func() bool
	// BypassState, when set, atomically returns the thread's bypass flag
	// and its per-thread generation. Remote runtimes forward both so the
	// worker can order bypass_sync frames against per-turn snapshots.
	// IsBypass remains the live read used by local permission checks.
	BypassState func() (on bool, seq uint64)
	// OnMCPPrepare, when set, receives this turn's MCP preparation stats.
	OnMCPPrepare func(stats MCPPrepareStats)
	// GitCoAuthorEnabled, when non-nil, toggles the Cordloom Co-Authored-By
	// trailer for managed git commits executed during this turn (including
	// across reused resident processes).
	GitCoAuthorEnabled *bool
	// TurnDelivery, when non-nil, is marked by remote runtimes at the
	// exact send boundary inside RunTurn — after the connection's closed
	// check passes and the run_turn frame is about to be written. Local
	// runtimes never mark it (there is no wire boundary to cross).
	TurnDelivery *TurnDelivery
	// PreDispatch, when set, is invoked synchronously inside RunTurn
	// immediately before the run_turn request is handed to the node
	// transport — after the turn is registered but before the
	// connection's closed check runs. Tests use it to land a
	// same-generation disconnect in the exact pre-delivery window.
	// Always nil in production.
	PreDispatch func()
}

func WithTurnMeta(ctx context.Context, meta TurnMeta) context.Context {
	return context.WithValue(ctx, turnMetaKey{}, meta)
}

func TurnMetaFromContext(ctx context.Context) TurnMeta {
	if v, ok := ctx.Value(turnMetaKey{}).(TurnMeta); ok {
		return v
	}
	return TurnMeta{}
}

// tuneChildOOMScore nudges OOM killer toward child processes rather than the Go daemon.
func tuneChildOOMScore(pid, score int) {
	if pid <= 0 {
		return
	}
	path := fmt.Sprintf("/proc/%d/oom_score_adj", pid)
	_ = os.WriteFile(path, []byte(strconv.Itoa(score)), 0o644)
}

func isAuthErrorText(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(lower, "authentication required") ||
		strings.Contains(lower, "authrequired") ||
		strings.Contains(lower, "auth_required") ||
		strings.Contains(lower, "auth required") ||
		strings.Contains(lower, "not logged in") ||
		strings.Contains(lower, "unauthenticated") ||
		strings.Contains(lower, "login required") ||
		strings.Contains(lower, "invalid_api_key") ||
		strings.Contains(lower, "has expired") ||
		strings.Contains(lower, "unauthorized")
}
