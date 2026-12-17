package scheduler

import (
	"context"
	"strings"
	"sync"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

const (
	progressTickInterval   = 5 * time.Second
	progressEditInterval   = 2 * time.Second
	progressMaxRunes       = 1800
	progressStallThreshold = 2 * time.Minute
)

const (
	statusThinking = "🧠 正在思考"
	statusTool     = "🔧 正在执行工具"
	statusPlan     = "📋 制定计划"
	statusWaiting  = "⏸️ 等待人类审批"
	statusTimedOut = "⏱️ 已超时，正在结束"
)

type turnProgress struct {
	sched  *Scheduler
	thread store.Thread
	agent  store.Agent

	mu           sync.Mutex
	msgID        string
	lastKind     string
	lastEvent    string
	start        time.Time
	lastActivity time.Time
	lastEdit     time.Time
	running      bool
	stopCh       chan struct{}
	reqCh        chan struct{}
	runLogURL    string
}

func newTurnProgress(s *Scheduler, tc *threadCtrl, th store.Thread, agent store.Agent, runID string) *turnProgress {
	now := time.Now()
	runLogURL := ""
	if base := s.getWebUIURL(); base != "" && runID != "" {
		runLogURL = base + "/#runs/" + th.ID + "/" + runID
	}
	p := &turnProgress{
		sched:        s,
		thread:       th,
		agent:        agent,
		start:        now,
		lastActivity: now,
		stopCh:       make(chan struct{}),
		reqCh:        make(chan struct{}, 1),
		runLogURL:    runLogURL,
	}
	p.running = true
	s.mu.Lock()
	tc.activeSessionID = ""
	s.mu.Unlock()
	// All Discord progress I/O runs on this dedicated goroutine: turn start,
	// runtime events and shutdown never wait on a slow or queued send, while
	// renders stay serialized so the progress message cannot be duplicated.
	// The scheduler's progressWG tracks the loop so shutdown can bounded-wait
	// for cleanup without holding the execution slot.
	s.progressWG.Add(1)
	go p.sendLoop()
	p.requestRender()
	return p
}

func splitToolStatus(label string) (base, status string) {
	s := strings.TrimSpace(label)
	if idx := strings.LastIndex(s, " ("); idx > 0 && strings.HasSuffix(s, ")") {
		return strings.TrimSpace(s[:idx]), strings.ToLower(strings.TrimSpace(s[idx+2 : len(s)-1]))
	}
	return s, ""
}

func (p *turnProgress) onEvent(ev runtime.Event) {
	now := time.Now()
	p.mu.Lock()
	p.lastActivity = now
	switch ev.Kind {
	case "text":
		p.lastKind, p.lastEvent = "text", ""
	case "tool":
		p.lastKind, p.lastEvent = "tool", ev.Text
	case "plan":
		p.lastKind, p.lastEvent = "plan", ev.Text
	case "notice":
		p.lastKind, p.lastEvent = "notice", ev.Text
	}
	need := p.msgID == "" || now.Sub(p.lastEdit) >= progressEditInterval
	p.mu.Unlock()
	if need {
		p.requestRender()
	}
}

// requestRender asks the send loop to refresh the progress message. The
// channel is capacity-1 so bursts coalesce into a single render of the
// latest state, and the call never blocks the runtime event path.
func (p *turnProgress) requestRender() {
	select {
	case p.reqCh <- struct{}{}:
	default:
	}
}

// sendLoop is the only goroutine that talks to the messenger for this turn.
// It serializes create/edit/delete, keeps the 5s heartbeat, and performs the
// final delete on stop — preserving message-ID, ordering and cleanup
// semantics without coupling them to RunTurn.
func (p *turnProgress) sendLoop() {
	defer p.sched.progressWG.Done()
	t := time.NewTicker(progressTickInterval)
	defer t.Stop()
	for {
		select {
		case <-p.stopCh:
			// A turn can end before this loop is first scheduled; drain a
			// pending render request so the initial progress create is not
			// lost to the stop race, then remove the transient message.
			select {
			case <-p.reqCh:
				p.render(false)
			default:
			}
			p.mu.Lock()
			p.running = false
			p.mu.Unlock()
			p.deleteProgress()
			return
		case <-t.C:
			p.render(false)
		case <-p.reqCh:
			p.render(false)
		}
	}
}

func (p *turnProgress) deleteProgress() {
	p.mu.Lock()
	msgID := p.msgID
	p.mu.Unlock()
	m := p.sched.getMessenger()
	if m != nil && msgID != "" {
		_ = m.DeleteProgress(context.Background(), p.thread, msgID)
	}
}

func compactProgressLabel(raw string, maxRunes int) string {
	joined := strings.Join(strings.Fields(strings.TrimSpace(raw)), " ")
	joined = strings.ReplaceAll(joined, "`", "'")
	if maxRunes <= 0 {
		maxRunes = 72
	}
	if r := []rune(joined); len(r) > maxRunes {
		return string(r[:maxRunes-1]) + "…"
	}
	return joined
}

func (p *turnProgress) statusLine() string {
	s := p.sched
	p.mu.Lock()
	kind := p.lastKind
	event := p.lastEvent
	start := p.start
	lastActivity := p.lastActivity
	running := p.running
	runLogURL := p.runLogURL
	waiting := false
	s.mu.Lock()
	if tc := s.threads[p.thread.ID]; tc != nil {
		waiting = tc.waitingApproval
	}
	s.mu.Unlock()
	p.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(start).Round(time.Second)
	suffix := "（已用时 " + elapsed.String() + "）"
	var line string
	switch {
	case !running:
		return ""
	case waiting || kind == "waiting":
		line = statusWaiting + " " + suffix
	case kind == "tool":
		base, status := splitToolStatus(event)
		label := compactProgressLabel(base, 72)
		if label == "" {
			label = compactProgressLabel(event, 72)
		}
		switch status {
		case "failed", "error", "cancelled":
			line = "⚠️ 工具执行失败"
		default:
			line = statusTool
		}
		if label != "" {
			line += " `" + label + "`"
		}
		line += " " + suffix
		if idle := now.Sub(lastActivity).Round(time.Second); idle >= progressStallThreshold {
			line += "\n⚠️ 已连续 " + idle.String() + " 无新输出，疑似卡住（可发 `!stop` 中断）"
		}
	case kind == "plan":
		if label := compactProgressLabel(event, 72); label != "" {
			line = statusPlan + " `" + label + "` " + suffix
		} else {
			line = statusPlan + " " + suffix
		}
	case kind == "notice":
		line = "ℹ️ " + compactProgressLabel(event, 96) + " " + suffix
	case kind == "text":
		line = "✍️ 正在输出 " + suffix
	default:
		line = statusThinking + "…" + suffix
	}

	if runLogURL != "" {
		line += "\n[查看运行日志 ↗](" + runLogURL + ")"
	}
	if r := []rune(line); len(r) > progressMaxRunes {
		return string(r[:progressMaxRunes-1]) + "…"
	}
	return line
}

func (p *turnProgress) render(force bool) {
	m := p.sched.getMessenger()
	if m == nil {
		return
	}
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return
	}
	msgID := p.msgID
	need := force || msgID == ""
	if !need && time.Since(p.lastEdit) >= progressEditInterval {
		need = true
	}
	if need {
		p.lastEdit = time.Now()
	}
	p.mu.Unlock()
	if !need {
		return
	}

	text := p.statusLine()
	if text == "" {
		return
	}
	if msgID == "" {
		id, err := m.SendProgress(context.Background(), p.thread, p.agent, text)
		if err == nil {
			p.mu.Lock()
			p.msgID = id
			p.mu.Unlock()
		}
		return
	}
	_ = m.EditProgress(context.Background(), p.thread, p.agent, msgID, text)
}

// stop asks the send loop to finish its cleanup (final render drain and
// progress delete) without waiting: the loop is tracked by the scheduler's
// progressWG so shutdown can bounded-wait, while the execution slot is
// released as soon as the Runtime turn completes. running stays true until
// the loop exits so a pending initial render still produces the progress
// message before its delete — preserving the create/edit/delete lifecycle
// without ever blocking RunTurn, the event path, or slot release on Discord
// I/O.
func (p *turnProgress) stop() {
	close(p.stopCh)
}
