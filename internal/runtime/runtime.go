package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"cordloom/internal/store"
)

var ErrAuthRequired = errors.New("authentication required")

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

type Event struct {
	Kind string // "text" | "tool" | "plan" | "notice" | "usage" | "session_id"
	Text string
}

type turnMetaKey struct{}

// TurnMeta passes run-level metadata (runID, approval pause hook, bypass flag) into Runtime.RunTurn via ctx.
type TurnMeta struct {
	RunID          string
	OnApprovalWait func(waiting bool)
	IsBypass       func() bool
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

// killProcessGroup sends SIGTERM to -pgid, waits up to 3s, then sends SIGKILL.
func killProcessGroup(pgid int, done <-chan struct{}) {
	if pgid <= 0 {
		return
	}
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	if done != nil {
		select {
		case <-done:
			return
		case <-time.After(3 * time.Second):
		}
	} else {
		time.Sleep(3 * time.Second)
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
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
