package scheduler

import (
	"context"
	"strings"
	"sync"
	"time"

	"cordloom/internal/dag"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

var (
	dagProgressTickInterval = progressTickInterval
	dagProgressEditInterval = progressEditInterval
)

type dagTaskProgressState struct {
	gen             uint64
	activity        dagTaskActivity
	waitingApproval bool
	approvalAgent   string
	approvalAt      time.Time
	inReview        bool
	terminal        bool
}

// dagProgress manages one transient Discord progress message for a single DAG
// execution. All Messenger I/O runs serially on one dedicated goroutine so
// task execution, event callbacks, slot release, and shutdown never block on
// slow or failing Discord requests.
type dagProgress struct {
	sched   *Scheduler
	thread  store.Thread
	coord   store.Agent
	graphID string

	ioCtx    context.Context
	ioCancel context.CancelFunc
	stopCh   chan struct{}
	reqCh    chan struct{}
	stopOnce sync.Once

	mu           sync.Mutex
	started      bool
	stopped      bool
	dirty        bool
	phase        string
	msgID        string
	lastEdit     time.Time
	lastSendFail time.Time
	lastRendered string
	tasks        map[string]*dagTaskProgressState
}

func newDagProgress(s *Scheduler, th store.Thread, g store.TaskGraph) *dagProgress {
	ioCtx, ioCancel := context.WithCancel(context.Background())
	return &dagProgress{
		sched:    s,
		thread:   th,
		coord:    resolveDagCoordinator(context.Background(), s, th, g),
		graphID:  g.ID,
		ioCtx:    ioCtx,
		ioCancel: ioCancel,
		stopCh:   make(chan struct{}),
		reqCh:    make(chan struct{}, 1),
		tasks:    make(map[string]*dagTaskProgressState),
	}
}

func resolveDagCoordinator(ctx context.Context, s *Scheduler, th store.Thread, g store.TaskGraph) store.Agent {
	if s != nil && s.store != nil {
		if coordID := strings.TrimSpace(g.CoordinatorAgentID); coordID != "" {
			if a, err := s.store.GetAgent(ctx, coordID); err == nil && a.ID != "" {
				return a
			}
		}
		if th.ChannelID != "" {
			if ch, err := s.store.GetChannel(ctx, th.ChannelID); err == nil {
				if defID := strings.TrimSpace(ch.DefaultAgentID); defID != "" {
					if a, err := s.store.GetAgent(ctx, defID); err == nil && a.ID != "" {
						return a
					}
				}
			}
		}
	}
	return store.Agent{ID: "dag", Name: "协调者"}
}

// startLocked starts the progress sendLoop. Caller must hold s.mu and verify
// !s.shuttingDown so progressWG.Add(1) cannot race Shutdown's Wait.
func (p *dagProgress) startLocked() {
	if p == nil || p.started || p.stopped {
		return
	}
	p.started = true
	p.dirty = true
	p.sched.progressWG.Add(1)
	go p.sendLoop()
	p.requestRender()
}

// stop asynchronously halts future renders and triggers deletion of the
// progress message without blocking engine shutdown or task slot release.
func (p *dagProgress) stop() {
	if p == nil {
		return
	}
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stopped = true
		p.mu.Unlock()
		p.ioCancel()
		close(p.stopCh)
	})
}

func (p *dagProgress) requestRender() {
	if p == nil {
		return
	}
	p.mu.Lock()
	stopped := p.stopped
	if !stopped {
		p.dirty = true
	}
	p.mu.Unlock()
	if stopped {
		return
	}
	select {
	case p.reqCh <- struct{}{}:
	default:
	}
}

func (p *dagProgress) ensureTaskLocked(taskID string) *dagTaskProgressState {
	st, ok := p.tasks[taskID]
	if !ok {
		st = &dagTaskProgressState{}
		p.tasks[taskID] = st
	}
	return st
}

func (p *dagProgress) setPhase(phase string) {
	if p == nil {
		return
	}
	wallNow := time.Now()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	changed := p.phase != phase
	p.phase = phase
	p.dirty = p.dirty || changed
	need := p.msgID == "" || wallNow.Sub(p.lastEdit) >= dagProgressEditInterval
	p.mu.Unlock()
	if changed || need {
		p.requestRender()
	}
}

func (p *dagProgress) taskAssigned(taskID, agentName string) {
	if p == nil || taskID == "" {
		return
	}
	agentName = strings.TrimSpace(agentName)
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	st := p.ensureTaskLocked(taskID)
	if st.terminal {
		p.mu.Unlock()
		return
	}
	if agentName != "" {
		st.activity.AgentName = agentName
		if st.waitingApproval {
			st.approvalAgent = agentName
		}
	}
	p.dirty = true
	p.mu.Unlock()
	p.requestRender()
}

func (p *dagProgress) taskReleased(taskID string) {
	if p == nil || taskID == "" {
		return
	}
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	st := p.ensureTaskLocked(taskID)
	if st.terminal {
		p.mu.Unlock()
		return
	}
	st.gen++
	st.inReview = false
	st.waitingApproval = false
	st.approvalAgent = ""
	st.approvalAt = time.Time{}
	if st.activity.Kind != "rework" {
		st.activity = dagTaskActivity{}
	}
	p.dirty = true
	p.mu.Unlock()
	p.requestRender()
}

func (p *dagProgress) taskEnteringReview(taskID string) {
	if p == nil || taskID == "" {
		return
	}
	now := p.sched.nowTime()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	st := p.ensureTaskLocked(taskID)
	st.gen++
	st.terminal = false
	st.inReview = true
	st.waitingApproval = false
	st.approvalAgent = ""
	st.approvalAt = time.Time{}
	st.activity = dagTaskActivity{
		Kind:      "review",
		UpdatedAt: now,
	}
	p.dirty = true
	p.mu.Unlock()
	p.requestRender()
}

func (p *dagProgress) taskRequeued(taskID string) {
	if p == nil || taskID == "" {
		return
	}
	now := p.sched.nowTime()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	st := p.ensureTaskLocked(taskID)
	st.gen++
	st.terminal = false
	st.inReview = false
	st.waitingApproval = false
	st.approvalAgent = ""
	st.approvalAt = time.Time{}
	// Clear prior executor/tool activity so the next attempt starts clean and
	// pooled tasks show the newly claimed agent once re-assigned.
	st.activity = dagTaskActivity{
		Kind:      "rework",
		UpdatedAt: now,
	}
	p.dirty = true
	p.mu.Unlock()
	p.requestRender()
}

func (p *dagProgress) taskTerminal(taskID string) {
	if p == nil || taskID == "" {
		return
	}
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	st := p.ensureTaskLocked(taskID)
	st.gen++
	st.terminal = true
	st.inReview = false
	st.waitingApproval = false
	st.approvalAgent = ""
	st.approvalAt = time.Time{}
	st.activity = dagTaskActivity{}
	p.dirty = true
	p.mu.Unlock()
	p.requestRender()
}

func (p *dagProgress) markTasksTerminal(taskIDs []string) {
	if p == nil || len(taskIDs) == 0 {
		return
	}
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	for _, id := range taskIDs {
		if id == "" {
			continue
		}
		st := p.ensureTaskLocked(id)
		st.gen++
		st.terminal = true
		st.inReview = false
		st.waitingApproval = false
		st.approvalAgent = ""
		st.approvalAt = time.Time{}
		st.activity = dagTaskActivity{}
	}
	p.dirty = true
	p.mu.Unlock()
	p.requestRender()
}

// dagTaskTurnHandle binds runtime events and approval callbacks to one turn
// generation so late callbacks from a finished or superseded turn cannot
// overwrite newer or terminal task state.
type dagTaskTurnHandle struct {
	prog      *dagProgress
	taskID    string
	gen       uint64
	agentName string
	inReview  bool
}

func (p *dagProgress) beginTurn(taskID, agentName string, inReview bool) dagTaskTurnHandle {
	if p == nil || taskID == "" {
		return dagTaskTurnHandle{}
	}
	agentName = strings.TrimSpace(agentName)
	now := p.sched.nowTime()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return dagTaskTurnHandle{}
	}
	st := p.ensureTaskLocked(taskID)
	st.gen++
	gen := st.gen
	st.terminal = false
	st.inReview = inReview
	st.waitingApproval = false
	st.approvalAgent = ""
	st.approvalAt = time.Time{}
	kind := ""
	if inReview {
		kind = "review"
	}
	st.activity = dagTaskActivity{
		Kind:      kind,
		AgentName: agentName,
		UpdatedAt: now,
	}
	p.dirty = true
	p.mu.Unlock()
	p.requestRender()
	return dagTaskTurnHandle{
		prog:      p,
		taskID:    taskID,
		gen:       gen,
		agentName: agentName,
		inReview:  inReview,
	}
}

func (h dagTaskTurnHandle) onEvent(ev runtime.Event) {
	p := h.prog
	if p == nil || h.taskID == "" {
		return
	}
	kind, label, ok := sanitizeDagEvent(ev)
	if !ok {
		return
	}
	now := p.sched.nowTime()
	wallNow := time.Now()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	st := p.tasks[h.taskID]
	if st == nil || st.terminal || st.gen != h.gen {
		p.mu.Unlock()
		return
	}
	if kind == "notice" {
		// Notices refresh liveness without clobbering the active tool/review
		// summary or leaking raw notice text.
		st.activity.UpdatedAt = now
		if st.activity.AgentName == "" {
			st.activity.AgentName = h.agentName
		}
	} else {
		st.activity.Kind = kind
		st.activity.Label = label
		st.activity.AgentName = h.agentName
		st.activity.UpdatedAt = now
	}
	wasDirty := p.dirty
	p.dirty = true
	need := p.msgID == "" || !wasDirty || wallNow.Sub(p.lastEdit) >= dagProgressEditInterval
	p.mu.Unlock()
	if need {
		p.requestRender()
	}
}

func (h dagTaskTurnHandle) setApproval(waiting bool) {
	p := h.prog
	if p == nil || h.taskID == "" {
		return
	}
	now := p.sched.nowTime()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	st := p.tasks[h.taskID]
	if st == nil || st.terminal || st.gen != h.gen {
		p.mu.Unlock()
		return
	}
	if waiting {
		st.waitingApproval = true
		st.approvalAgent = h.agentName
		st.approvalAt = now
	} else {
		st.waitingApproval = false
		st.approvalAgent = ""
		st.approvalAt = time.Time{}
		st.activity.UpdatedAt = now
		if st.activity.AgentName == "" {
			st.activity.AgentName = h.agentName
		}
	}
	p.dirty = true
	p.mu.Unlock()
	p.requestRender()
}

func (h dagTaskTurnHandle) close() {
	p := h.prog
	if p == nil || h.taskID == "" {
		return
	}
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	st := p.tasks[h.taskID]
	if st == nil || st.gen != h.gen {
		p.mu.Unlock()
		return
	}
	// Invalidate this turn generation so late runtime events cannot mutate
	// subsequent turns, and clear any dangling approval wait flag if the turn
	// exited with an error before firing OnApprovalWait(false).
	st.gen++
	if st.waitingApproval {
		st.waitingApproval = false
		st.approvalAgent = ""
		st.approvalAt = time.Time{}
		p.dirty = true
	}
	p.mu.Unlock()
}

func sanitizeDagEvent(ev runtime.Event) (kind, label string, ok bool) {
	switch ev.Kind {
	case "text":
		return "text", "", true
	case "plan":
		return "plan", "", true
	case "notice":
		return "notice", "", true
	case "tool":
		return "tool", safeDagToolLabel(ev.Text), true
	default:
		return "", "", false
	}
}

func safeDagToolLabel(raw string) string {
	base, status := splitToolStatus(raw)
	name := sanitizeDagToolName(base)
	switch status {
	case "failed", "error", "cancelled", "canceled":
		if name != "" {
			return name + " (" + status + ")"
		}
		return "tool (" + status + ")"
	}
	return name
}

func isDagTaskTerminalStatus(status string) bool {
	switch dag.Status(strings.ToLower(strings.TrimSpace(status))) {
	case dag.StatusSucceeded, dag.StatusFailed, dag.StatusInterrupted,
		dag.StatusCancelled, dag.StatusSkipped, dag.StatusOutcomeUnknown:
		return true
	default:
		return false
	}
}

func (p *dagProgress) snapshot(tasks []store.DagTask) (map[string]dagTaskActivity, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]dagTaskActivity, len(tasks))
	for _, t := range tasks {
		if isDagTaskTerminalStatus(t.Status) {
			continue
		}
		st := p.tasks[t.ID]
		if st == nil || st.terminal {
			continue
		}
		if st.waitingApproval {
			agent := st.approvalAgent
			if agent == "" {
				agent = st.activity.AgentName
			}
			out[t.ID] = dagTaskActivity{
				Kind:      "waiting",
				AgentName: agent,
				UpdatedAt: st.approvalAt,
			}
			continue
		}
		act := st.activity
		switch dag.Status(strings.ToLower(strings.TrimSpace(t.Status))) {
		case dag.StatusPending, dag.StatusReady, dag.StatusAssigned:
			// Never let stale running/tool/review activity bleed onto a
			// queued, waiting, or newly requeued card.
			if act.Kind != "rework" {
				act.Kind = ""
				act.Label = ""
			}
		}
		if act.Kind != "" || act.AgentName != "" || !act.UpdatedAt.IsZero() {
			out[t.ID] = act
		}
	}
	return out, p.phase
}

func (p *dagProgress) sendLoop() {
	defer p.sched.progressWG.Done()
	tick := time.NewTicker(dagProgressTickInterval)
	defer tick.Stop()

	var retryTimer *time.Timer
	var retryCh <-chan time.Time
	defer func() {
		if retryTimer != nil {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
		}
	}()
	scheduleRetry := func(d time.Duration) {
		if d <= 0 {
			return
		}
		if retryTimer == nil {
			retryTimer = time.NewTimer(d)
			retryCh = retryTimer.C
			return
		}
		if !retryTimer.Stop() {
			select {
			case <-retryTimer.C:
			default:
			}
		}
		retryTimer.Reset(d)
		retryCh = retryTimer.C
	}

	for {
		// Prioritize stopCh so a stopped graph never issues a late create/edit
		// when stopCh and reqCh/tick are ready simultaneously.
		select {
		case <-p.stopCh:
			p.deleteProgress()
			return
		default:
		}

		select {
		case <-p.stopCh:
			p.deleteProgress()
			return
		case <-tick.C:
			if wait := p.render(true); wait > 0 {
				scheduleRetry(wait)
			}
		case <-retryCh:
			retryCh = nil
			if wait := p.render(false); wait > 0 {
				scheduleRetry(wait)
			}
		case <-p.reqCh:
			if wait := p.render(false); wait > 0 {
				scheduleRetry(wait)
			}
		}
	}
}

// render attempts a single create or edit of the board message. It returns a
// positive delay if a pending update was deferred by the edit rate limit.
func (p *dagProgress) render(periodic bool) time.Duration {
	m := p.sched.getMessenger()
	if m == nil || p.sched.store == nil {
		return 0
	}
	now := p.sched.nowTime()
	wallNow := time.Now()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return 0
	}
	msgID := p.msgID
	if !periodic && !p.dirty && msgID != "" {
		p.mu.Unlock()
		return 0
	}
	if !p.lastEdit.IsZero() {
		if elapsed := wallNow.Sub(p.lastEdit); elapsed >= 0 && elapsed < dagProgressEditInterval {
			shouldRetry := p.dirty
			p.mu.Unlock()
			if shouldRetry {
				return dagProgressEditInterval - elapsed
			}
			return 0
		}
	}
	// Back off after a failed Messenger call: without this, a dirty event
	// burst or the fast tick can retry a dead Discord endpoint far more
	// often than the tick interval intends.
	if !p.lastSendFail.IsZero() && wallNow.Sub(p.lastSendFail) < 2*dagProgressTickInterval {
		p.mu.Unlock()
		return 0
	}
	// Claim the edit slot before releasing the lock so failed sends also obey
	// the cooldown instead of hammering an unavailable Discord API.
	prevEdit := p.lastEdit
	p.lastEdit = wallNow
	p.dirty = false
	p.mu.Unlock()

	g, tasks, err := p.sched.store.GetTaskGraphWithTasks(p.ioCtx, p.graphID)
	if err != nil {
		return 0
	}
	if g.Status != "active" && msgID == "" {
		return 0
	}
	activity, phase := p.snapshot(tasks)
	text := renderDagProgress(g, tasks, activity, phase, now)
	if text == "" {
		return 0
	}

	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return 0
	}
	if msgID != "" && text == p.lastRendered {
		p.lastEdit = prevEdit
		p.mu.Unlock()
		return 0
	}
	p.mu.Unlock()

	if msgID == "" {
		id, err := m.SendProgress(p.ioCtx, p.thread, p.coord, text)
		p.mu.Lock()
		if err != nil {
			p.lastSendFail = time.Now()
		} else {
			p.lastSendFail = time.Time{}
		}
		if err == nil && id != "" {
			p.msgID = id
			p.lastRendered = text
			stopped := p.stopped
			p.mu.Unlock()
			if stopped {
				p.deleteProgress()
			}
		} else {
			p.mu.Unlock()
		}
		return 0
	}
	if err := m.EditProgress(p.ioCtx, p.thread, p.coord, msgID, text); err == nil {
		p.mu.Lock()
		p.lastSendFail = time.Time{}
		p.lastRendered = text
		p.mu.Unlock()
	} else {
		p.mu.Lock()
		p.lastSendFail = time.Now()
		p.mu.Unlock()
	}
	return 0
}

func (p *dagProgress) deleteProgress() {
	p.mu.Lock()
	msgID := p.msgID
	p.msgID = ""
	p.mu.Unlock()
	if msgID == "" {
		return
	}
	if m := p.sched.getMessenger(); m != nil {
		_ = m.DeleteProgress(context.Background(), p.thread, msgID)
	}
}
