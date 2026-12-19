package runtime

import (
	"context"
	"sync"

	"cordloom/internal/workspace"
)

type gitCoAuthorKey struct{}

// WithGitCoAuthorEnabled attaches the git_co_author_enabled flag to ctx for
// EnsureSession, ResumeSession, and RunTurn calls.
func WithGitCoAuthorEnabled(ctx context.Context, enabled bool) context.Context {
	return context.WithValue(ctx, gitCoAuthorKey{}, enabled)
}

// GitCoAuthorEnabledFromContext returns the git_co_author_enabled flag from ctx,
// checking the explicit context value first and falling back to TurnMeta.
func GitCoAuthorEnabledFromContext(ctx context.Context) (enabled bool, set bool) {
	if ctx == nil {
		return false, false
	}
	if v, ok := ctx.Value(gitCoAuthorKey{}).(bool); ok {
		return v, true
	}
	if meta := TurnMetaFromContext(ctx); meta.GitCoAuthorEnabled != nil {
		return *meta.GitCoAuthorEnabled, true
	}
	return false, false
}

// coAuthorHookManager lazily creates and manages a workspace.GitCoAuthorHooks
// instance for a runtime.
type coAuthorHookManager struct {
	mu     sync.Mutex
	hooks  *workspace.GitCoAuthorHooks
	closed bool
}

func (m *coAuthorHookManager) ensure(initial bool) *workspace.GitCoAuthorHooks {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	if m.hooks == nil {
		h, err := workspace.NewGitCoAuthorHooks(initial)
		if err != nil {
			return nil
		}
		m.hooks = h
	}
	return m.hooks
}

// sync updates the managed hook state file whenever ctx carries an explicit
// git_co_author_enabled value so already-running resident/warm processes
// observe toggle changes on their next git commit.
func (m *coAuthorHookManager) sync(ctx context.Context) {
	enabled, ok := GitCoAuthorEnabledFromContext(ctx)
	if !ok {
		return
	}
	if h := m.ensure(enabled); h != nil {
		_ = h.SetEnabled(enabled)
	}
}

// envForResident syncs ctx (when present) and always injects the managed hooks
// env so long-lived resident or warm processes can dynamically toggle between
// disabled and enabled without respawning.
func (m *coAuthorHookManager) envForResident(ctx context.Context, baseEnv []string) []string {
	initial := false
	if enabled, ok := GitCoAuthorEnabledFromContext(ctx); ok {
		initial = enabled
	}
	h := m.ensure(initial)
	if h == nil {
		return baseEnv
	}
	if enabled, ok := GitCoAuthorEnabledFromContext(ctx); ok {
		_ = h.SetEnabled(enabled)
	}
	return h.Env(baseEnv)
}

// envForEphemeral injects an enabled managed hooks env when ctx enables
// attribution and leaves baseEnv untouched otherwise, avoiding cross-turn
// races for per-turn or per-command subprocess runtimes.
func (m *coAuthorHookManager) envForEphemeral(ctx context.Context, baseEnv []string) []string {
	enabled, ok := GitCoAuthorEnabledFromContext(ctx)
	if !ok || !enabled {
		return baseEnv
	}
	h := m.ensure(true)
	if h == nil {
		return baseEnv
	}
	_ = h.SetEnabled(true)
	return h.Env(baseEnv)
}

func (m *coAuthorHookManager) close() {
	m.mu.Lock()
	m.closed = true
	h := m.hooks
	m.hooks = nil
	m.mu.Unlock()
	if h != nil {
		_ = h.Close()
	}
}
