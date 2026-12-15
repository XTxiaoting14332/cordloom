package scheduler

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

const (
	progressTickInterval   = 5 * time.Second
	progressEditInterval   = 2 * time.Second
	progressMaxRunes       = 1800
	progressMaxSnippet     = 240
	progressMaxToolHistory = 4
	progressMaxToolOutput  = 240
	progressStallThreshold = 2 * time.Minute
)

const (
	statusThinking = "🧠 正在思考"
	statusTool     = "🔧 正在执行工具"
	statusPlan     = "📋 制定计划"
	statusWaiting  = "⏸️ 等待人类审批"
	statusTimedOut = "⏱️ 已超时，正在结束"
)

type toolTraceItem struct {
	base      string
	label     string
	startedAt time.Time
	endedAt   time.Time
}

type turnProgress struct {
	sched  *Scheduler
	thread store.Thread
	agent  store.Agent
	name   string

	mu           sync.Mutex
	msgID        string
	snippet      string
	toolOutput   string
	toolHistory  []toolTraceItem
	lastKind     string
	lastEvent    string
	start        time.Time
	lastActivity time.Time
	lastEdit     time.Time
	running      bool
	stopCh       chan struct{}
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
		name:         agent.Name,
		start:        now,
		lastActivity: now,
		stopCh:       make(chan struct{}),
		runLogURL:    runLogURL,
	}
	p.running = true
	s.mu.Lock()
	tc.activeSessionID = ""
	s.mu.Unlock()
	go p.tick()
	p.render(true)
	return p
}

func splitToolStatus(label string) (base, status string) {
	s := strings.TrimSpace(label)
	if idx := strings.LastIndex(s, " ("); idx > 0 && strings.HasSuffix(s, ")") {
		return strings.TrimSpace(s[:idx]), strings.ToLower(strings.TrimSpace(s[idx+2 : len(s)-1]))
	}
	return s, ""
}

func compactToolOutputTail(raw string) string {
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	raw = strings.ReplaceAll(raw, "```", "` ` `")
	var lines []string
	for _, ln := range strings.Split(raw, "\n") {
		if t := strings.TrimRight(ln, " \t"); strings.TrimSpace(t) != "" {
			lines = append(lines, t)
		}
	}
	if len(lines) == 0 {
		return ""
	}
	if len(lines) > 4 {
		lines = lines[len(lines)-4:]
	}
	joined := strings.Join(lines, "\n")
	if r := []rune(joined); len(r) > progressMaxToolOutput {
		joined = "…" + string(r[len(r)-(progressMaxToolOutput-1):])
	}
	return joined
}

func (p *turnProgress) onEvent(ev runtime.Event) {
	now := time.Now()
	p.mu.Lock()
	p.lastActivity = now
	switch ev.Kind {
	case "text":
		p.snippet += ev.Text
		if utf8.RuneCountInString(p.snippet) > progressMaxSnippet {
			r := []rune(p.snippet)
			p.snippet = "..." + string(r[len(r)-progressMaxSnippet:])
		}
	case "tool":
		p.lastKind, p.lastEvent = "tool", ev.Text
		base, status := splitToolStatus(ev.Text)
		isDone := status == "completed" || status == "failed" || status == "error" || status == "cancelled"
		if n := len(p.toolHistory); n > 0 && p.toolHistory[n-1].base == base {
			p.toolHistory[n-1].label = strings.TrimSpace(ev.Text)
			if isDone && p.toolHistory[n-1].endedAt.IsZero() {
				p.toolHistory[n-1].endedAt = now
			}
		} else {
			if n > 0 && p.toolHistory[n-1].endedAt.IsZero() {
				p.toolHistory[n-1].endedAt = now
			}
			item := toolTraceItem{
				base:      base,
				label:     strings.TrimSpace(ev.Text),
				startedAt: now,
			}
			if isDone {
				item.endedAt = now
			}
			p.toolHistory = append(p.toolHistory, item)
			if len(p.toolHistory) > progressMaxToolHistory {
				p.toolHistory = p.toolHistory[len(p.toolHistory)-progressMaxToolHistory:]
			}
			p.toolOutput = ""
		}
	case "tool_output":
		if tail := compactToolOutputTail(ev.Text); tail != "" {
			p.toolOutput = tail
		}
	case "plan":
		p.lastKind, p.lastEvent = "plan", ev.Text
	case "notice":
		p.lastKind, p.lastEvent = "notice", ev.Text
	}
	need := p.msgID == "" || now.Sub(p.lastEdit) >= progressEditInterval
	p.mu.Unlock()
	if need {
		p.render(false)
	}
}

func (p *turnProgress) setWaiting(waiting bool) {
	p.mu.Lock()
	if waiting {
		p.lastKind = "waiting"
		p.lastEvent = ""
	}
	p.lastActivity = time.Now()
	p.mu.Unlock()
	p.render(false)
}

func (p *turnProgress) tick() {
	t := time.NewTicker(progressTickInterval)
	defer t.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-t.C:
			p.render(false)
		}
	}
}

func (p *turnProgress) statusLine() string {
	s := p.sched
	p.mu.Lock()
	kind := p.lastKind
	event := p.lastEvent
	start := p.start
	lastActivity := p.lastActivity
	running := p.running
	snippet := p.snippet
	toolOut := p.toolOutput
	history := make([]toolTraceItem, len(p.toolHistory))
	copy(history, p.toolHistory)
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
		return statusWaiting + " " + suffix
	case kind == "tool":
		ev := strings.TrimSpace(event)
		if ev != "" {
			line = statusTool + " `" + ev + "` " + suffix
		} else {
			line = statusTool + " " + suffix
		}
		if idle := now.Sub(lastActivity).Round(time.Second); idle >= progressStallThreshold {
			line += "\n⚠️ 已连续 " + idle.String() + " 无新输出，疑似卡住（可发 `!stop` 中断）"
		}
	case kind == "plan":
		ev := strings.TrimSpace(event)
		if ev != "" {
			line = statusPlan + " `" + ev + "` " + suffix
		} else {
			line = statusPlan + " " + suffix
		}
	case kind == "notice":
		line = "ℹ️ " + strings.TrimSpace(event) + " " + suffix
	case kind == "text" || strings.TrimSpace(snippet) != "":
		line = "✍️ 正在输出 " + suffix
	default:
		line = statusThinking + "…" + suffix
	}

	var sections []string
	sections = append(sections, line)

	// Show recent tool steps (up to last 3 prior steps) so user can trace what already ran.
	if len(history) > 1 {
		var traceLines []string
		for _, item := range history[:len(history)-1] {
			dur := item.endedAt.Sub(item.startedAt).Round(time.Second)
			if item.endedAt.IsZero() || dur < 0 {
				dur = 0
			}
			traceLines = append(traceLines, "▸ `"+item.label+"` ("+dur.String()+")")
		}
		sections = append(sections, strings.Join(traceLines, "\n"))
	}

	if toolOut != "" {
		sections = append(sections, "```text\n"+toolOut+"\n```")
	}

	out := strings.Join(sections, "\n")
	if strings.TrimSpace(snippet) != "" {
		if m := maxInt(progressMaxRunes-utf8.RuneCountInString(out)-1, 0); m > 0 {
			if r := []rune(snippet); len(r) > m {
				return out + "\n" + string(r[len(r)-m:])
			}
			return out + "\n" + snippet
		}
	}
	if r := []rune(out); len(r) > progressMaxRunes {
		return string(r[:progressMaxRunes-1]) + "…"
	}
	return out
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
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

// stop flushes final state and removes the transient progress message.
func (p *turnProgress) stop() {
	close(p.stopCh)
	p.mu.Lock()
	p.running = false
	msgID := p.msgID
	p.mu.Unlock()
	p.render(true)
	m := p.sched.getMessenger()
	if m != nil && msgID != "" {
		_ = m.DeleteProgress(context.Background(), p.thread, msgID)
	}
}
