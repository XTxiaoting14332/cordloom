package runtime

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/store"
)

// MockHandler produces a scripted reply for a mock agent turn.
type MockHandler func(ctx context.Context, agent store.Agent, thread store.Thread, initPrompt, prompt string, onEvent func(Event)) (string, error)

type mockSess struct {
	agent      store.Agent
	thread     store.Thread
	initPrompt string
	cancel     context.CancelFunc
}

// MockRuntime is an in-memory programmable Runtime for M0/M1 tests and local smoke tests.
type MockRuntime struct {
	mu       sync.Mutex
	seq      atomic.Int64
	sessions map[string]*mockSess
	handler  MockHandler
}

func NewMockRuntime(handler MockHandler) *MockRuntime {
	if handler == nil {
		handler = defaultMockHandler
	}
	return &MockRuntime{
		sessions: make(map[string]*mockSess),
		handler:  handler,
	}
}

func (m *MockRuntime) SetHandler(h MockHandler) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handler = h
}

func (m *MockRuntime) EnsureSession(_ context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	sid := fmt.Sprintf("mock-%s-%d", agent.ID, m.seq.Add(1))
	m.mu.Lock()
	m.sessions[sid] = &mockSess{
		agent:      agent,
		thread:     thread,
		initPrompt: initPrompt,
	}
	m.mu.Unlock()
	return sid, nil
}

func (m *MockRuntime) ResumeSession(_ context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.sessions[sessionID]; ok {
		s.agent = agent
		s.thread = thread
		if initPrompt != "" {
			s.initPrompt = initPrompt
		}
		return sessionID, nil
	}
	return "", fmt.Errorf("mock session %s not found", sessionID)
}

func (m *MockRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event)) (string, error) {
	m.mu.Lock()
	sess, ok := m.sessions[sessionID]
	handler := m.handler
	m.mu.Unlock()
	if !ok {
		return "", fmt.Errorf("unknown mock session %s", sessionID)
	}
	if ctx.Err() != nil {
		// Pre-cancelled before dispatch: the handler never ran, so the
		// prompt provably never reached the agent.
		return "", turnCancelProofErr(ctx)
	}

	turnCtx, cancel := context.WithCancel(ctx)
	m.mu.Lock()
	sess.cancel = cancel
	m.mu.Unlock()
	defer cancel()

	// The handler owns the turn's lifecycle evidence and its result is
	// returned unchanged: a custom handler's plain context error is NOT
	// upgraded to the cancel proof — only a handler that wraps
	// ErrTurnStoppedByCancel itself (or the built-in default handler,
	// whose whole execution is observable here) may report a confirmed
	// stop.
	return handler(turnCtx, sess.agent, sess.thread, sess.initPrompt, prompt, onEvent)
}

func (m *MockRuntime) Cancel(sessionID string) error {
	m.mu.Lock()
	sess := m.sessions[sessionID]
	m.mu.Unlock()
	if sess != nil && sess.cancel != nil {
		sess.cancel()
	}
	return nil
}

func defaultMockHandler(ctx context.Context, agent store.Agent, _ store.Thread, _, prompt string, onEvent func(Event)) (string, error) {
	if onEvent != nil {
		onEvent(Event{Kind: "tool", Text: "Mock 思考中..."})
	}
	select {
	case <-ctx.Done():
		// The default handler's entire execution is the wait above:
		// returning here means the turn observably terminated on the
		// cancel signal with nothing left running, so it may carry the
		// explicit stop proof.
		return "", turnCancelProofErr(ctx)
	case <-time.After(10 * time.Millisecond):
	}
	return fmt.Sprintf("[%s] 已收到任务，Mock 回复完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"Mock 完成\"}\n```", agent.Name), nil
}

// turnCancelProofErr builds the RunTurn cancellation proof for a turn
// whose stop was actually confirmed: it satisfies
// errors.Is(err, ErrTurnStoppedByCancel) while preserving ctx's concrete
// cause (context.Canceled vs context.DeadlineExceeded) in the wrap
// chain for callers that still classify by it.
func turnCancelProofErr(ctx context.Context) error {
	if ctx.Err() == nil {
		return ErrTurnStoppedByCancel
	}
	return fmt.Errorf("%w: %w", ErrTurnStoppedByCancel, ctx.Err())
}
