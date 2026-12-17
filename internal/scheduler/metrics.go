package scheduler

import (
	"sync"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// turnMetrics accumulates per-stage wall-clock timings for a single run
// record. All values are milliseconds. Stage boundaries are disjoint except
// approval_wait_ms, which is a subset of runtime_ms — see store.RunMetrics
// for the full metric definitions.
type turnMetrics struct {
	mu                 sync.Mutex
	queueMs            int64
	prepareMs          int64
	runtimeMs          int64
	firstEventMs       int64
	firstEventSeen     bool
	approvalWaitMs     int64
	approvalWaitActive bool
	approvalWaitSince  time.Time
	handoffMs          int64
	actionParse        string
	mcpColdConnects    int
	mcpReuseHits       int
	mcpFailures        int
	mcpInitMs          int64
}

func (m *turnMetrics) setQueue(d time.Duration) {
	m.mu.Lock()
	m.queueMs = d.Milliseconds()
	m.mu.Unlock()
}
func (m *turnMetrics) setPrepare(d time.Duration) {
	m.mu.Lock()
	m.prepareMs = d.Milliseconds()
	m.mu.Unlock()
}
func (m *turnMetrics) setRuntime(d time.Duration) {
	m.mu.Lock()
	m.runtimeMs = d.Milliseconds()
	m.mu.Unlock()
}
func (m *turnMetrics) setHandoff(d time.Duration) {
	m.mu.Lock()
	m.handoffMs = d.Milliseconds()
	m.mu.Unlock()
}

func (m *turnMetrics) setActionParse(v string) {
	m.mu.Lock()
	m.actionParse = v
	m.mu.Unlock()
}

// setMCP records this run's MCP preparation outcome reported by the runtime.
// Counts are per-run (cold connect vs pool reuse hit), so shared-pool global
// counters are never attributed to a single run.
func (m *turnMetrics) setMCP(st runtime.MCPPrepareStats) {
	m.mu.Lock()
	m.mcpColdConnects = st.ColdConnects
	m.mcpReuseHits = st.ReuseHits
	m.mcpFailures = st.Failures
	m.mcpInitMs = st.InitDuration.Milliseconds()
	m.mu.Unlock()
}

func (m *turnMetrics) runtimeDuration() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.runtimeMs
}

// markFirstEvent records the offset from RunTurn start to the first "text"
// event; only the first call has an effect.
func (m *turnMetrics) markFirstEvent(now, runStart time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.firstEventSeen {
		m.firstEventSeen = true
		m.firstEventMs = now.Sub(runStart).Milliseconds()
	}
}

// onApprovalWait tracks approval wait transitions using the same waiting flag
// the runtime reports through TurnMeta.OnApprovalWait.
func (m *turnMetrics) onApprovalWait(waiting bool, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if waiting && !m.approvalWaitActive {
		m.approvalWaitActive = true
		m.approvalWaitSince = now
	} else if !waiting && m.approvalWaitActive {
		m.approvalWaitMs += now.Sub(m.approvalWaitSince).Milliseconds()
		m.approvalWaitActive = false
	}
}

// closeApprovalWait finalizes an in-progress approval wait when RunTurn
// returns while still waiting (e.g. cancelled or timed out mid-approval).
func (m *turnMetrics) closeApprovalWait(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.approvalWaitActive {
		m.approvalWaitMs += now.Sub(m.approvalWaitSince).Milliseconds()
		m.approvalWaitActive = false
	}
}

func (m *turnMetrics) snapshot() store.RunMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	return store.RunMetrics{
		QueueMs:         m.queueMs,
		PrepareMs:       m.prepareMs,
		FirstEventMs:    m.firstEventMs,
		FirstEventSeen:  m.firstEventSeen,
		RuntimeMs:       m.runtimeMs,
		ApprovalWaitMs:  m.approvalWaitMs,
		HandoffMs:       m.handoffMs,
		ActionParse:     m.actionParse,
		MCPColdConnects: m.mcpColdConnects,
		MCPReuseHits:    m.mcpReuseHits,
		MCPFailures:     m.mcpFailures,
		MCPInitMs:       m.mcpInitMs,
	}
}
