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

	turnCtx, cancel := context.WithCancel(ctx)
	m.mu.Lock()
	sess.cancel = cancel
	m.mu.Unlock()
	defer cancel()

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
		return "", ctx.Err()
	case <-time.After(10 * time.Millisecond):
	}
	return fmt.Sprintf("[%s] 已收到任务，Mock 回复完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"Mock 完成\"}\n```", agent.Name), nil
}
