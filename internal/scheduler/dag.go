package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"cordloom/internal/dag"
	"cordloom/internal/logging"
	"cordloom/internal/node"
	"cordloom/internal/prompt"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// P2-1 DAG execution engine. A validated task graph runs under a single
// dagEngine goroutine per thread: the engine owns scheduling decisions
// (dependency frontier, workspace read/write exclusion) while each task
// executes on its own goroutine with an isolated runtime session scope.
// The engine itself never holds a node execution slot — only leaf task
// turns do — so MaxConcurrentRuns=1 degrades to plain serialization
// without deadlock.

const (
	// dagTaskResultRunes bounds the result text persisted per task; the
	// full reply remains in the run record/log.
	dagTaskResultRunes = 4000
	// dagSummaryRunes bounds the aggregation message posted back to the
	// thread so the coordinator always gets a digestible summary.
	dagSummaryRunes = 6000
	// dagEnginePoll is the safety-net wake interval if a completion signal
	// is ever missed; normal progress is event-driven.
	dagEnginePoll = 30 * time.Second
	// dagDepResultsRunes bounds the aggregate dependency-results block a
	// single task prompt may carry, so 16 large predecessors cannot flood
	// one task's input.
	dagDepResultsRunes = 12000
	// dagTaskMemoryRunes bounds the channel-memory excerpt injected into
	// each task prompt.
	dagTaskMemoryRunes = 3000
	// dagTaskHumanRunes bounds the latest human instruction excerpt.
	dagTaskHumanRunes = 1500
)

// dagSessionScope returns the synthetic thread scope that isolates a DAG
// task's runtime session and message cursor from the parent thread's
// (agent, thread) session row. Two tasks for the same agent therefore get
// independent sessions and cursors.
func dagSessionScope(threadID, graphID, taskID string) string {
	return threadID + "::dag:" + graphID + ":" + taskID
}

type dagEngine struct {
	sched    *Scheduler
	ctx      context.Context
	cancel   context.CancelFunc
	threadID string
	graphID  string
	nodeID   string

	ctrl *threadCtrl // slot waitReason state shared by task goroutines

	// wsMu enforces workspace access classes inside the graph: read tasks
	// hold it concurrently (RLock), write tasks exclusively (Lock), so a
	// write task excludes every other task in the graph.
	wsMu sync.RWMutex

	mu       sync.Mutex
	active   map[string]bool
	finished chan struct{}
	done     chan struct{}
}

// launchTaskGraph registers and starts the engine for an active graph.
// The graph must already be persisted; the engine re-reads state every
// wake so store rows are the single source of truth.
func (s *Scheduler) launchTaskGraph(ctx context.Context, threadID, graphID string) {
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return
	}
	nodeID := node.NormalizeNodeID(th.NodeID)
	ectx, cancel := context.WithCancel(context.Background())
	e := &dagEngine{
		sched:    s,
		ctx:      ectx,
		cancel:   cancel,
		threadID: threadID,
		graphID:  graphID,
		nodeID:   nodeID,
		ctrl:     &threadCtrl{},
		active:   make(map[string]bool),
		finished: make(chan struct{}, 1),
		done:     make(chan struct{}),
	}

	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		cancel()
		return
	}
	s.dagEngines[threadID] = e
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		e.run()
	}()
}

func (s *Scheduler) unregisterDagEngine(threadID string, e *dagEngine) {
	s.mu.Lock()
	if s.dagEngines[threadID] == e {
		delete(s.dagEngines, threadID)
	}
	s.mu.Unlock()
}

// dagEngineFor returns the live engine of a thread, if any.
func (s *Scheduler) dagEngineFor(threadID string) *dagEngine {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dagEngines[threadID]
}

// cancelDagEngine stops the thread's engine, if running. Used by
// StopThread/ResetThread/Shutdown.
func (s *Scheduler) cancelDagEngine(threadID string) {
	if e := s.dagEngineFor(threadID); e != nil {
		e.cancel()
	}
}

// run is the engine loop: reload state, skip blocked tasks, launch the
// ready frontier, wait for completions, finalize once.
func (e *dagEngine) run() {
	defer close(e.done)
	defer e.sched.unregisterDagEngine(e.threadID, e)

	for {
		if e.ctx.Err() != nil {
			e.cancelGraph("cancelled", "任务图已被取消")
			return
		}
		g, tasks, err := e.sched.store.GetTaskGraphWithTasks(context.Background(), e.graphID)
		if err != nil {
			e.sched.logger.Warn("dag engine lost graph",
				"component", "scheduler", "thread_id", e.threadID, "graph_id", e.graphID,
				"err", logging.Redact(err.Error()))
			return
		}
		if g.Status != "active" {
			e.aggregate(g, tasks)
			return
		}

		view := toDagGraph(g, tasks)

		// Dep-blocked pending tasks can never run: mark them skipped so the
		// frontier keeps moving and the graph can converge.
		if blocked := view.BlockedTasks(); len(blocked) > 0 {
			if _, err := e.sched.store.SkipDagTasks(context.Background(), e.graphID, blocked); err != nil {
				e.sched.logger.Warn("dag skip blocked failed",
					"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
			}
			continue
		}

		// Launch the ready frontier. MarkDagTaskReady's guarded UPDATE is
		// the claim: a racing/duplicate engine can never start a task twice.
		for _, id := range view.ReadyTasks() {
			task, ok := findDagTask(tasks, id)
			if !ok {
				continue
			}
			e.mu.Lock()
			already := e.active[id]
			e.mu.Unlock()
			if already {
				continue
			}
			if err := e.sched.store.MarkDagTaskReady(e.ctx, e.graphID, id); err != nil {
				continue // lost the claim or state moved on
			}
			e.mu.Lock()
			e.active[id] = true
			e.mu.Unlock()
			e.sched.wg.Add(1)
			go func() {
				defer e.sched.wg.Done()
				e.runTask(task)
			}()
		}

		// All tasks terminal but graph still active: finalize exactly once
		// via the guarded graph transition.
		if view.AllTerminal() {
			final := string(view.FinalStatus())
			summary := buildDagSummary(tasks)
			if final == "done" {
				summary += e.integrateGraph(tasks)
			} else {
				e.markTasksNotIntegrated(tasks)
			}
			if err := e.sched.store.SetTaskGraphStatus(context.Background(), e.graphID,
				[]string{"active"}, final, summary); err != nil && !isStoreConflict(err) {
				e.sched.logger.Warn("dag finalize failed",
					"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
			}
			continue
		}

		select {
		case <-e.ctx.Done():
		case <-e.finished:
		case <-time.After(dagEnginePoll):
		}
	}
}

// runTask executes one claimed task end-to-end: workspace lock, node slot,
// isolated session turn, guarded finish. It always releases engine
// bookkeeping and signals the loop, even on failure.
func (e *dagEngine) runTask(t store.DagTask) {
	defer func() {
		e.mu.Lock()
		delete(e.active, t.ID)
		e.mu.Unlock()
		select {
		case e.finished <- struct{}{}:
		default:
		}
	}()

	// Claim ready -> running with the run id before any fallible work, so
	// every later error path can still reach a guarded terminal finish.
	runID := fmt.Sprintf("run-%d", time.Now().UnixNano())
	if err := e.sched.store.StartDagTask(e.ctx, e.graphID, t.ID, runID); err != nil {
		return // graph/task moved on (e.g. bulk cancel)
	}

	// Every task first tries an isolated worktree on its node — reads
	// included, so a read task sees exactly the tree its dependencies
	// produced. Dependency write-branches are merged in at prepare time.
	// Workspaces without git support or old workers degrade to the
	// shared parent workspace under the wsMu access classes; a
	// dependency merge conflict fails the task outright (degrading would
	// silently drop the prerequisites' artifacts).
	tw, prepErr := e.prepareTaskWorktree(t)
	switch {
	case prepErr == nil:
		// isolated
	case errors.Is(prepErr, workspace.ErrTaskMergeConflict):
		e.finishTask(t, "failed", "", prepErr.Error())
		return
	case errors.Is(prepErr, workspace.ErrTaskWorktreeUnsupported):
		// degrade to shared workspace below
	default:
		e.finishTask(t, "failed", "", "task workspace prepare: "+prepErr.Error())
		return
	}
	isolated := tw != nil

	// Degraded tasks share the parent workspace: keep the P2-1 access
	// classes so writers exclude every other degraded task there.
	// Isolated tasks hold no workspace lock at all — their worktrees
	// are private directories.
	if !isolated {
		if t.Access == "write" {
			e.wsMu.Lock()
			defer e.wsMu.Unlock()
		} else {
			e.wsMu.RLock()
			defer e.wsMu.RUnlock()
		}
	}

	queueWait, err := e.sched.acquireSlot(e.ctx, e.ctrl, e.threadID, t.AgentID, e.nodeID)
	_ = queueWait // slot wait is reflected in run duration; per-stage metrics land with P2-1C
	if err != nil {
		// acquireSlot only fails on engine cancellation; cancelGraph's bulk
		// update moves the still-'ready' row to cancelled.
		return
	}
	defer e.sched.releaseSlot(e.nodeID)

	wsOverride := ""
	if tw != nil {
		wsOverride = tw.Path
		if err := e.sched.store.SetDagTaskWorkspace(context.Background(), e.graphID, t.ID,
			tw.BaseSHA, tw.Branch, tw.Path); err != nil {
			e.sched.logger.Warn("dag task workspace record failed",
				"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
				"err", logging.Redact(err.Error()))
		}
	} else {
		e.sched.logger.Warn("dag task worktree unavailable; using shared workspace",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID)
	}

	result, runErr := e.executeTask(t, runID, wsOverride)

	// Persist the task artifact: commit whatever the turn produced on
	// its branch (successful turns only — a failed/cancelled turn may
	// hold partial work that must NOT be committed as a result), record
	// SHA + change summary, then release the worktree. Release keeps
	// dirty/uncommitted trees for human recovery; the branch always
	// survives.
	if tw != nil {
		e.finishTaskWorktree(t, tw, runErr == nil)
	}

	switch {
	case runErr != nil && isOutcomeUnknown(runErr) && e.ctx.Err() == nil:
		// The remote side may have executed the turn but the result was
		// never observed. Like the serial path this must freeze the
		// thread for human verification — never auto-continue or replay
		// the graph as a normal failure.
		e.finishTask(t, "failed", "", "outcome_unknown: "+runErr.Error())
		e.handleDagOutcomeUnknown(runErr)
	case runErr != nil && e.ctx.Err() != nil:
		e.finishTask(t, "cancelled", result, runErr.Error())
	default:
		status := "succeeded"
		errMsg := ""
		if runErr != nil {
			status = "failed"
			errMsg = runErr.Error()
		}
		e.finishTask(t, status, result, errMsg)
	}
}

// prepareTaskWorktree resolves the thread workspace's committed HEAD as
// the fixed base and asks the task's node for a managed worktree. Write
// dependencies' task branches are merged in (declared order) so the
// task starts from a tree containing their artifacts; read dependencies
// contribute results via the prompt only. Returns
// ErrTaskWorktreeUnsupported when the workspace/node cannot isolate.
func (e *dagEngine) prepareTaskWorktree(t store.DagTask) (*workspace.TaskWorktree, error) {
	s := e.sched
	ctx := e.ctx
	th, err := s.store.GetThread(ctx, e.threadID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(th.WorkspacePath) == "" {
		return nil, workspace.ErrTaskWorktreeUnsupported
	}
	exec, err := s.nodeExecutorFor(e.nodeID)
	if err != nil {
		return nil, err
	}

	// Dependency artifacts: succeeded write tasks expose their result
	// branch; merge them so this task sees prerequisite changes. Deps
	// that ran degraded (no branch) contribute nothing to the tree —
	// their text results still arrive via the prompt.
	var mergeBranches []string
	if _, tasks, err := s.store.GetTaskGraphWithTasks(context.Background(), e.graphID); err == nil {
		byID := make(map[string]store.DagTask, len(tasks))
		for _, dt := range tasks {
			byID[dt.ID] = dt
		}
		if deps, derr := store.DagTaskDeps(t); derr == nil {
			for _, d := range deps {
				dt, ok := byID[d]
				if ok && dt.Access == "write" && dt.Status == "succeeded" && dt.TaskBranch != "" {
					mergeBranches = append(mergeBranches, dt.TaskBranch)
				}
			}
		}
	}

	tw, err := exec.PrepareTaskWorktree(ctx, workspace.TaskWorktreeRequest{
		ParentWS:      th.WorkspacePath,
		GraphID:       e.graphID,
		TaskID:        t.ID,
		MergeBranches: mergeBranches,
	})
	if err != nil {
		return nil, err
	}
	return &tw, nil
}

// finishTaskWorktree commits a successful task's changes on its branch,
// records the artifact fields, and releases the worktree. Every step
// degrades to "kept for humans" rather than dropping work.
func (e *dagEngine) finishTaskWorktree(t store.DagTask, tw *workspace.TaskWorktree, succeeded bool) {
	s := e.sched
	ctx := context.Background()
	exec, err := s.nodeExecutorFor(e.nodeID)
	if err != nil {
		return
	}
	integration := "none"
	if succeeded {
		commit, err := exec.CommitTaskWorktree(ctx, *tw,
			fmt.Sprintf("dag task %s (%s)", t.ID, t.AgentName))
		if err != nil {
			s.logger.Warn("dag task commit failed; worktree kept",
				"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
				"err", logging.Redact(err.Error()))
			integration = "commit_failed"
		} else {
			integration = "pending"
			if err := s.store.SetDagTaskArtifacts(ctx, e.graphID, t.ID,
				commit.SHA, commit.Summary, integration); err != nil {
				s.logger.Warn("dag task artifact record failed",
					"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
					"err", logging.Redact(err.Error()))
			}
		}
	} else {
		// Failed/cancelled turns may hold partial work — record that the
		// workspace was preserved untouched for recovery.
		integration = "preserved"
		_ = s.store.SetDagTaskArtifacts(ctx, e.graphID, t.ID, "", "", integration)
	}
	rel, err := exec.ReleaseTaskWorktree(ctx, *tw)
	if err != nil {
		s.logger.Warn("dag task worktree release failed",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
			"err", logging.Redact(err.Error()))
		return
	}
	if rel.Kept {
		s.logger.Info("dag task worktree kept for recovery",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
			"reason", rel.Reason, "path", tw.Path)
	}
}

// handleDagOutcomeUnknown freezes the parent thread exactly like the
// serial outcome_unknown path, then stops the engine: remaining tasks
// are cancelled by cancelGraph's bulk update and the graph never
// aggregates into a coordinator turn, so nothing auto-continues while
// the remote result is unverified.
func (e *dagEngine) handleDagOutcomeUnknown(runErr error) {
	s := e.sched
	ctx := context.Background()
	_ = s.store.UpdateThreadStatus(ctx, e.threadID, "outcome_unknown")
	if th, err := s.store.GetThread(ctx, e.threadID); err == nil {
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 任务图执行期间执行节点断线，任务结果未知（`outcome_unknown`），已暂停自动调度。请核实远端状态后发送 `!confirm`（标记已生效并继续）或 `!reset` 后重新派发；也可在 WebUI 处理。错误：%v", runErr))
		}
	}
	e.cancel()
}

func (e *dagEngine) finishTask(t store.DagTask, status, result, errMsg string) {
	result = boundRunes(result, dagTaskResultRunes)
	errMsg = boundRunes(errMsg, 500)
	if err := e.sched.store.FinishDagTask(context.Background(), e.graphID, t.ID, status, result, errMsg); err != nil {
		e.sched.logger.Warn("dag task finish rejected",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
			"err", logging.Redact(err.Error()))
	}
}

// executeTask runs the single runtime turn for a task and returns the
// result text. It never touches the parent thread's session, message
// cursor, or chain state.
//
// Store bookkeeping deliberately uses a detached context: once the
// engine is cancelled (stop/reset/shutdown/outcome_unknown) in-flight
// tasks must still record run/task terminal state, exactly like the
// serial path's post-turn writes.
func (e *dagEngine) executeTask(t store.DagTask, runID, wsOverride string) (string, error) {
	s := e.sched
	ctx := e.ctx
	sctx := context.Background()

	th, err := s.store.GetThread(sctx, e.threadID)
	if err != nil {
		return "", err
	}
	ch, err := s.store.GetChannel(sctx, th.ChannelID)
	if err != nil {
		return "", err
	}
	agent, err := s.store.GetAgent(sctx, t.AgentID)
	if err != nil {
		return "", fmt.Errorf("agent %s: %w", t.AgentID, err)
	}
	if !agent.Enabled {
		return "", fmt.Errorf("agent %s is disabled", agent.Name)
	}

	// Turn budget: reserve one turn atomically (check+increment in a
	// single UPDATE) so concurrent frontier tasks can never overshoot
	// the thread budget. The reservation stands even if the turn later
	// fails or is cancelled — a possibly-delivered remote turn must
	// still count.
	budget := s.effectiveTurnBudget(sctx, th, ch)
	reservedTurns, ok, err := s.store.ReserveThreadTurn(sctx, th.ID, budget)
	if err != nil {
		return "", fmt.Errorf("reserve turn: %w", err)
	}
	if !ok {
		return "", fmt.Errorf("thread turn budget exhausted (%d/%d)", reservedTurns, budget)
	}
	turnsUsed := reservedTurns

	rt, err := s.runtimeForNode(e.nodeID, agent.Runtime)
	if err != nil {
		return "", err
	}

	enabledAgents, err := s.store.ListAgents(sctx, true)
	if err != nil {
		return "", err
	}
	agentNames := make(map[string]string, len(enabledAgents))
	for _, a := range enabledAgents {
		agentNames[a.ID] = a.Name
	}
	routableAgents := s.dispatchableAgents(e.nodeID, enabledAgents)

	sysPrompt := prompt.AssembleSystemPrompt(agent, routableAgents, ch.ChannelPrompt)
	fingerprint := strings.Join([]string{
		sysPrompt, agent.Runtime, e.nodeID, th.WorkspacePath,
		agent.Mode, agent.Model, agent.Effort,
	}, "\x00")
	pHash := prompt.ComputePromptHash(fingerprint)

	// Task sessions are scoped per (graph, task): a fresh EnsureSession
	// gives every task an independent context — same-agent tasks never
	// share a runtime session or message cursor. The runtime-facing thread
	// carries the scope id (workspace path and channel stay real) so
	// runtimes that key session/proc identity on thread.ID cannot collide
	// two concurrent tasks of the same agent. Approval routing still
	// targets the real parent thread via TurnMeta.ThreadID.
	scope := dagSessionScope(e.threadID, e.graphID, t.ID)
	rtThread := th
	rtThread.ID = scope
	if wsOverride != "" {
		rtThread.WorkspacePath = wsOverride
	}
	sess, sessErr := s.store.GetSession(sctx, agent.ID, scope)
	var runtimeSID string
	needEnsure := true
	if sessErr == nil && sess.RuntimeSessionID != "" {
		if resumer, ok := rt.(runtime.SessionResumer); ok {
			if resumed, rErr := resumer.ResumeSession(sctx, sess.RuntimeSessionID, agent, rtThread, sysPrompt); rErr == nil && resumed != "" {
				runtimeSID = resumed
				needEnsure = false
			}
		}
	}
	if needEnsure {
		sid, err := rt.EnsureSession(sctx, agent, rtThread, sysPrompt)
		if err != nil {
			return "", fmt.Errorf("ensure session: %w", err)
		}
		runtimeSID = sid
	}

	depResults, err := e.dependencyResults(t)
	if err != nil {
		return "", err
	}
	turnPrompt, err := e.buildTaskPrompt(sctx, th, ch, t, depResults, turnsUsed, budget, agentNames)
	if err != nil {
		return "", err
	}

	startedAt := time.Now()
	if err := s.store.CreateRun(sctx, store.Run{
		ID:        runID,
		ThreadID:  th.ID,
		AgentID:   agent.ID,
		Status:    "running",
		StartedAt: startedAt.Unix(),
	}); err != nil {
		return "", fmt.Errorf("record run: %w", err)
	}

	// Per-turn timeout mirrors runRuntimeWithProgress; expiry cancels the
	// runtime session so remote work does not linger.
	turnCtx := runtime.WithTurnMeta(ctx, runtime.TurnMeta{
		RunID:    runID,
		ThreadID: th.ID,
		IsBypass: func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			if tc := s.threads[e.threadID]; tc != nil {
				return tc.bypassApproval
			}
			return false
		},
		OnApprovalWait: func(waiting bool) {
			s.mu.Lock()
			if tc := s.threads[e.threadID]; tc != nil {
				tc.waitingApproval = waiting
				if waiting {
					tc.waitReason = "等待人类审批"
				} else {
					tc.waitReason = ""
				}
			}
			s.mu.Unlock()
			if waiting {
				s.logger.Info("dag task run waiting for approval",
					"component", "scheduler",
					"thread_id", th.ID,
					"run_id", runID,
					"task_id", t.ID,
					"agent_id", agent.ID,
				)
				_ = s.store.UpdateRunStatus(sctx, runID, "waiting_approval", 0)
			} else {
				_ = s.store.UpdateRunStatus(sctx, runID, "running", 0)
			}
		},
	})
	cancelTurn := context.CancelFunc(func() {})
	if s.turnTimeout > 0 {
		turnCtx, cancelTurn = context.WithTimeout(turnCtx, s.turnTimeout)
	} else if timeoutMin := s.store.GetSettingInt(sctx, "turn_timeout_min", 15); timeoutMin > 0 {
		turnCtx, cancelTurn = context.WithTimeout(turnCtx, time.Duration(timeoutMin)*time.Minute)
	}
	reply, runErr := rt.RunTurn(turnCtx, runtimeSID, turnPrompt, func(runtime.Event) {})
	cancelTurn()
	endedAt := time.Now()
	durationMs := endedAt.Sub(startedAt).Milliseconds()

	if runErr != nil {
		_ = rt.Cancel(runtimeSID)
		runStatus := "failed"
		if isOutcomeUnknown(runErr) && ctx.Err() == nil {
			runStatus = "outcome_unknown"
		}
		_ = s.store.CompleteRun(sctx, runID, runStatus, "dag_task", runErr.Error(), "", endedAt.Unix(), durationMs)
		return "", fmt.Errorf("runtime turn: %w", runErr)
	}
	_ = s.store.CompleteRun(sctx, runID, "done", "dag_task", "", "", endedAt.Unix(), durationMs)

	// Persist the task-scoped session for forensics; tasks are one-shot so
	// LastSeenMsgID stays 0 — the task prompt is self-contained.
	_ = s.store.UpsertSession(sctx, store.Session{
		AgentID:          agent.ID,
		ThreadID:         scope,
		RuntimeSessionID: runtimeSID,
		PromptHash:       pHash,
		LastSeenMsgID:    0,
	})

	// Action blocks are protocol for the serial chain; inside a task they
	// carry no scheduling meaning — strip them and keep the result text.
	clean, _, _, _ := prompt.ParseAction(reply)
	if strings.TrimSpace(clean) == "" {
		clean = reply
	}
	return clean, nil
}

// dependencyResults collects the persisted results of a task's
// dependencies (all succeeded by the time the task is ready).
func (e *dagEngine) dependencyResults(t store.DagTask) (string, error) {
	deps, err := store.DagTaskDeps(t)
	if err != nil {
		return "", fmt.Errorf("task %s deps decode: %w", t.ID, err)
	}
	if len(deps) == 0 {
		return "（无前置任务）", nil
	}
	_, tasks, err := e.sched.store.GetTaskGraphWithTasks(context.Background(), e.graphID)
	if err != nil {
		return "", err
	}
	byID := make(map[string]store.DagTask, len(tasks))
	for _, dt := range tasks {
		byID[dt.ID] = dt
	}
	var b strings.Builder
	for _, d := range deps {
		dt, ok := byID[d]
		if !ok {
			continue
		}
		fmt.Fprintf(&b, "### 任务 %s（%s）\n%s\n\n", d, dt.AgentName, strings.TrimSpace(dt.Result))
	}
	if b.Len() == 0 {
		return "（前置任务无结果）", nil
	}
	return boundRunes(b.String(), dagDepResultsRunes), nil
}

// cancelGraph marks the graph cancelled after engine shutdown/cancel.
func (e *dagEngine) cancelGraph(status, summary string) {
	ctx := context.Background()
	if _, err := e.sched.store.CancelDagTasksBulk(ctx, e.graphID); err != nil {
		e.sched.logger.Warn("dag bulk cancel failed",
			"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
	}
	if err := e.sched.store.SetTaskGraphStatus(ctx, e.graphID, []string{"active"}, status, summary); err != nil {
		e.sched.logger.Warn("dag graph cancel rejected",
			"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
	}
}

// aggregate runs once when the graph reaches a terminal status: it posts
// the bounded summary into the thread and hands the coordinator a turn so
// the serial chain resumes with full results. The guarded graph
// transition guarantees this happens at most once. Cancelled graphs
// (user !stop or superseded by a newer dispatch) never resume the chain —
// the human or the newer graph owns what happens next.
func (e *dagEngine) aggregate(g store.TaskGraph, tasks []store.DagTask) {
	if g.Status == "cancelled" {
		return
	}
	summary := buildDagSummary(tasks)
	if g.Summary != "" {
		summary = g.Summary
	}
	ctx := context.Background()
	if _, err := e.sched.store.GetThread(ctx, e.threadID); err != nil {
		return
	}
	statusLabel := map[string]string{
		"done":      "已完成",
		"failed":    "已失败",
		"cancelled": "已取消",
	}[g.Status]
	content := fmt.Sprintf("（系统提示）任务图「%s」%s。\n\n%s", g.ID, statusLabel, summary)
	msg, _, err := e.sched.store.InsertMessage(ctx, store.Message{
		ThreadID:   e.threadID,
		AuthorType: "system",
		AuthorID:   "dag",
		Kind:       "speech",
		Content:    content,
	})
	if err != nil {
		e.sched.logger.Warn("dag aggregate message failed",
			"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
		return
	}

	coordID := strings.TrimSpace(g.CoordinatorAgentID)
	if coordID == "" {
		return
	}
	agent, err := e.sched.store.GetAgent(ctx, coordID)
	if err != nil || !agent.Enabled {
		e.sched.logger.Warn("dag coordinator unavailable",
			"component", "scheduler", "graph_id", e.graphID, "agent", coordID)
		return
	}
	e.sched.triggerChainForMessage(e.threadID, agent.ID, msg.ID)
}

// triggerChainForMessage starts a serial chain turn for an agent on an
// existing thread message — the same bookkeeping HandleHumanMessage does,
// minus routing (the caller already resolved the target).
func (s *Scheduler) triggerChainForMessage(threadID, agentID string, msgID int64) {
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return
	}
	tc := s.getOrCreateThreadLocked(threadID)
	if tc.running {
		tc.humanPending = true
		s.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(context.Background())
	tc.running = true
	tc.cancel = cancel
	tc.doneCh = make(chan struct{})
	tc.consecutiveAgentID = ""
	tc.consecutiveCount = 0
	tc.lastPromptMsgID = msgID
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runChain(runCtx, threadID, agentID, msgID)
	}()
}

// --- helpers ---------------------------------------------------------------

// toDagGraph adapts persisted rows to the pure dag.Graph view used for
// frontier computation.
func toDagGraph(g store.TaskGraph, tasks []store.DagTask) *dag.Graph {
	out := &dag.Graph{ID: g.ID, ThreadID: g.ThreadID, Status: dag.GraphStatus(g.Status)}
	for _, t := range tasks {
		deps, _ := store.DagTaskDeps(t)
		out.Tasks = append(out.Tasks, dag.Task{
			ID:     t.ID,
			Deps:   deps,
			Status: dag.Status(t.Status),
		})
	}
	return out
}

func findDagTask(tasks []store.DagTask, id string) (store.DagTask, bool) {
	for _, t := range tasks {
		if t.ID == id {
			return t, true
		}
	}
	return store.DagTask{}, false
}

func isStoreConflict(err error) bool {
	return errors.Is(err, store.ErrConflict)
}

// boundRunes truncates s to at most n runes.
func boundRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

// nodeExecutorFor resolves the Executor for a node — the same lookup
// the serial path performs for workspace operations. Without a node
// manager (tests/local-only setups) it wraps the hub workspace manager
// as a LocalNode.
func (s *Scheduler) nodeExecutorFor(nodeID string) (node.Executor, error) {
	if nm := s.getNodeMgr(); nm != nil {
		return nm.Get(nodeID)
	}
	if wm := s.getWSMgr(); wm != nil {
		return node.NewLocalNode(wm, s.runtimes), nil
	}
	return nil, fmt.Errorf("no workspace executor for node %s", nodeID)
}

// runtimeForNode resolves a runtime by name on the thread's execution
// node — the same lookup executeSingleTurn performs inline.
func (s *Scheduler) runtimeForNode(nodeID, runtimeName string) (runtime.Runtime, error) {
	if nm := s.getNodeMgr(); nm != nil {
		exec, err := nm.Get(nodeID)
		if err != nil {
			return nil, fmt.Errorf("execution node %s unavailable: %w", nodeID, err)
		}
		rt, ok := exec.Runtime(runtimeName)
		if !ok {
			return nil, fmt.Errorf("node %s has no runtime %q", nodeID, runtimeName)
		}
		return rt, nil
	}
	rt, ok := s.runtimes[runtimeName]
	if !ok {
		return nil, fmt.Errorf("runtime %q not configured", runtimeName)
	}
	return rt, nil
}

// buildTaskPrompt assembles the self-contained instruction for one
// task: identity, goal, the thread's standing context (channel memory,
// active batch constraints, latest human instruction), and bounded
// dependency results. Task sessions are one-shot with no dynamic-layer
// history, so the durable context is inlined directly — every excerpt
// is rune-bounded to keep one task's input predictable.
func (e *dagEngine) buildTaskPrompt(sctx context.Context, th store.Thread, ch store.Channel, t store.DagTask, depResults string, turnsUsed, budget int, agentNames map[string]string) (string, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "你正在执行任务图中的子任务「%s」。\n\n任务目标：\n%s\n\n", t.ID, t.Goal)

	if wsMgr := e.sched.getWSMgr(); wsMgr != nil {
		if mem, err := wsMgr.ReadChannelMemory(ch.ID, workspace.DefaultMemoryMax); err == nil && strings.TrimSpace(mem) != "" {
			fmt.Fprintf(&b, "频道长期记忆（请遵守其中的约束）：\n%s\n\n", boundRunes(mem, dagTaskMemoryRunes))
		}
	}
	if batch, err := e.sched.store.ActiveThreadBatch(sctx, th.ID); err == nil {
		if ownerName := agentNames[batch.OwnerAgentID]; ownerName != "" {
			if bt := prompt.BuildBatchContext(batch, ownerName); strings.TrimSpace(bt) != "" {
				fmt.Fprintf(&b, "当前批次约束：\n%s\n\n", boundRunes(bt, dagTaskMemoryRunes))
			}
		}
	}
	if msgs, err := e.sched.store.ListThreadMessages(sctx, th.ID, 30); err == nil {
		for i := len(msgs) - 1; i >= 0; i-- {
			if msgs[i].AuthorType == "human" && strings.TrimSpace(msgs[i].Content) != "" {
				fmt.Fprintf(&b, "最近的人类指令：\n%s\n\n", boundRunes(msgs[i].Content, dagTaskHumanRunes))
				break
			}
		}
	}
	if strings.TrimSpace(depResults) != "" && depResults != "（无前置任务）" {
		fmt.Fprintf(&b, "以下是前置任务的结果，请在此基础上完成本任务：\n\n%s\n\n", depResults)
	}
	if budget > 0 {
		fmt.Fprintf(&b, "[系统: 本线程已用 %d/%d 步]\n", turnsUsed, budget)
	}
	b.WriteString("完成后直接输出任务结果文本。本任务不支持交棒或批次操作，结尾的 action 块会被忽略。")
	return b.String(), nil
}

// integrateGraph merges the graph's successful write-task branches in
// deterministic topological order inside a managed integration
// worktree, re-runs the channel's verification on the merged tree, and
// fast-forwards the parent workspace only when the merge is clean, the
// verification passes, and the parent is untouched. Every stop
// condition preserves the integration worktree and task branches for
// human recovery — nothing is force-pushed or auto-resolved. Returns a
// bounded report appended to the graph summary.
func (e *dagEngine) integrateGraph(tasks []store.DagTask) string {
	s := e.sched
	ctx := context.Background()

	var writeTasks []store.DagTask
	for _, t := range tasks {
		if t.Access == "write" && t.Status == "succeeded" && t.TaskBranch != "" {
			writeTasks = append(writeTasks, t)
		}
	}
	if len(writeTasks) == 0 {
		return "\n\n集成：无隔离写任务产出（降级任务的改动保留在父工作区）。"
	}
	// All isolated tasks share the same fixed base; a mismatch means the
	// parent moved mid-graph — stop for humans.
	baseSHA := writeTasks[0].BaseSHA
	for _, t := range writeTasks[1:] {
		if t.BaseSHA != baseSHA {
			e.setIntegrationStatus(writeTasks, "manual_required")
			return fmt.Sprintf("\n\n集成：中止 —— 任务基准 SHA 不一致（%s vs %s），需人工处理。", baseSHA, t.BaseSHA)
		}
	}
	branches := topoWriteBranches(writeTasks)

	th, err := s.store.GetThread(ctx, e.threadID)
	if err != nil {
		return "\n\n集成：中止 —— 无法读取线程。"
	}
	ch, err := s.store.GetChannel(ctx, th.ChannelID)
	if err != nil {
		return "\n\n集成：中止 —— 无法读取频道。"
	}
	exec, err := s.nodeExecutorFor(e.nodeID)
	if err != nil {
		e.setIntegrationStatus(writeTasks, "failed")
		return fmt.Sprintf("\n\n集成：失败 —— %v", err)
	}

	res, err := exec.IntegrateTaskGraph(ctx, workspace.IntegrationRequest{
		ParentWS: th.WorkspacePath,
		GraphID:  e.graphID,
		BaseSHA:  baseSHA,
		Branches: branches,
	})
	if err != nil {
		if errors.Is(err, workspace.ErrTaskWorktreeUnsupported) {
			e.setIntegrationStatus(writeTasks, "unsupported")
			return "\n\n集成：执行节点不支持工作区集成，任务分支已保留。"
		}
		e.setIntegrationStatus(writeTasks, "failed")
		return fmt.Sprintf("\n\n集成：失败 —— %v", err)
	}

	switch res.Status {
	case "exists":
		e.setIntegrationStatus(writeTasks, "manual_required")
		return "\n\n集成：中止 —— " + res.Reason
	case "failed":
		e.setIntegrationStatus(writeTasks, "failed")
		return "\n\n集成：失败 —— " + res.Reason
	case "conflict":
		e.setIntegrationStatus(writeTasks, "conflict")
		return fmt.Sprintf("\n\n集成：冲突 —— %s，冲突文件：%s。集成工作区与任务分支均已保留，请人工处理。",
			res.Reason, boundRunes(strings.Join(res.Conflicts, ", "), 500))
	case "no_changes":
		e.setIntegrationStatus(writeTasks, "integrated")
		_ = exec.ReleaseIntegrationWorktree(ctx, res)
		return "\n\n集成：无变更（任务分支均为祖先提交）。"
	}

	// Merged cleanly: re-run the channel's verification on THIS tree —
	// a success recorded for a different workspace version must never
	// be reused as proof here.
	if verr := e.verifyIntegration(ctx, exec, ch, res.Path); verr != "" {
		e.setIntegrationStatus(writeTasks, "verify_failed")
		return "\n\n集成：验证失败 —— " + boundRunes(verr, 500) + "。集成工作区已保留。"
	}

	if err := exec.UpdateParentWorkspace(ctx, th.WorkspacePath, baseSHA, res.HEAD); err != nil {
		e.setIntegrationStatus(writeTasks, "blocked_parent")
		return fmt.Sprintf("\n\n集成：父工作区未更新 —— %v。集成工作区与成果已保留。", err)
	}
	e.setIntegrationStatus(writeTasks, "integrated")
	_ = exec.ReleaseIntegrationWorktree(ctx, res)
	return fmt.Sprintf("\n\n集成：完成 —— %d 个任务分支已合并，父工作区快进至 %s。",
		len(writeTasks), res.HEAD[:min(12, len(res.HEAD))])
}

// verifyIntegration runs the channel's enabled verify tasks inside the
// integration worktree. Returns "" on success or a failure description.
// Runs are sequential and bounded — integration is a single gate, not
// a batch.
func (e *dagEngine) verifyIntegration(ctx context.Context, exec node.Executor, ch store.Channel, wsPath string) string {
	tasks := ch.EnabledVerifyTasks()
	if len(tasks) == 0 {
		return ""
	}
	for _, vt := range tasks {
		timeout := vt.TimeoutSec
		if timeout <= 0 {
			timeout = 300
		}
		res, err := exec.RunCommand(ctx, wsPath, vt.Command, timeout)
		if err != nil {
			return fmt.Sprintf("%s: %v", vt.Name, err)
		}
		if res.ExitCode != 0 {
			return fmt.Sprintf("%s: exit %d — %s", vt.Name, res.ExitCode,
				boundRunes(res.OutputTail, 300))
		}
	}
	return ""
}

// topoWriteBranches orders write-task branches so every task's write
// dependencies merge before it (Kahn over the write-task subgraph,
// declaration order as tiebreak — deterministic).
func topoWriteBranches(tasks []store.DagTask) []string {
	writeIDs := make(map[string]bool, len(tasks))
	for _, t := range tasks {
		writeIDs[t.ID] = true
	}
	indeg := make(map[string]int, len(tasks))
	dependents := make(map[string][]string, len(tasks))
	for _, t := range tasks {
		deps, err := store.DagTaskDeps(t)
		if err != nil {
			continue
		}
		for _, d := range deps {
			if writeIDs[d] {
				indeg[t.ID]++
				dependents[d] = append(dependents[d], t.ID)
			}
		}
	}
	var out []string
	placed := make(map[string]bool, len(tasks))
	for len(out) < len(tasks) {
		progressed := false
		for _, t := range tasks {
			if placed[t.ID] || indeg[t.ID] > 0 {
				continue
			}
			placed[t.ID] = true
			out = append(out, t.TaskBranch)
			for _, dep := range dependents[t.ID] {
				indeg[dep]--
			}
			progressed = true
		}
		if !progressed {
			// Cycle among write tasks shouldn't happen (graph validated);
			// append the rest in declaration order rather than drop them.
			for _, t := range tasks {
				if !placed[t.ID] {
					placed[t.ID] = true
					out = append(out, t.TaskBranch)
				}
			}
		}
	}
	return out
}

func (e *dagEngine) setIntegrationStatus(tasks []store.DagTask, status string) {
	ctx := context.Background()
	for _, t := range tasks {
		if err := e.sched.store.SetDagTaskIntegrationStatus(ctx, e.graphID, t.ID, status); err != nil {
			e.sched.logger.Warn("dag integration status update failed",
				"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
				"err", logging.Redact(err.Error()))
		}
	}
}

// markTasksNotIntegrated labels successful write tasks of a
// failed/cancelled graph so their preserved branches are visibly
// un-integrated.
func (e *dagEngine) markTasksNotIntegrated(tasks []store.DagTask) {
	var wt []store.DagTask
	for _, t := range tasks {
		if t.Access == "write" && t.Status == "succeeded" && t.TaskBranch != "" {
			wt = append(wt, t)
		}
	}
	e.setIntegrationStatus(wt, "not_integrated")
}

// buildDagSummary renders the bounded per-task digest used both for the
// graph row and the coordinator-facing aggregation message.
func buildDagSummary(tasks []store.DagTask) string {
	var b strings.Builder
	for _, t := range tasks {
		line := fmt.Sprintf("- [%s] %s（%s）：%s", t.ID, t.AgentName, t.Status, t.Access)
		switch t.Status {
		case "succeeded":
			res := strings.TrimSpace(t.Result)
			if res == "" {
				res = "（无文本结果）"
			}
			line += " — " + boundRunes(res, 300)
		case "failed", "cancelled", "skipped":
			if t.Error != "" {
				line += " — " + boundRunes(t.Error, 200)
			}
		}
		if t.StartedAt > 0 && t.FinishedAt > t.StartedAt {
			line += fmt.Sprintf("（耗时 %ds）", t.FinishedAt-t.StartedAt)
		}
		b.WriteString(line)
		b.WriteString("\n")
		if b.Len() > dagSummaryRunes {
			break
		}
	}
	return boundRunes(b.String(), dagSummaryRunes)
}

// dagTaskSpec converts a persisted dispatch payload into dag.Spec — used
// by the protocol layer (P2-1C) when a dispatch action is accepted.
func dagSpecFromDispatch(d *prompt.ActionDispatch) dag.Spec {
	spec := dag.Spec{Tasks: make([]dag.TaskSpec, 0, len(d.Tasks))}
	for _, t := range d.Tasks {
		spec.Tasks = append(spec.Tasks, dag.TaskSpec{
			ID:    t.ID,
			Agent: t.Agent,
			Goal:  t.Goal,
			Deps:  t.Deps,
		})
	}
	return spec
}

// dispatchGraph validates a dispatch action into a persisted graph and
// launches its engine. The WHOLE graph is rejected on any validation
// problem — nothing partially runs. routableAgents must already be
// filtered to agents enabled on the thread's node, which doubles as the
// node-availability check.
func (s *Scheduler) dispatchGraph(ctx context.Context, th store.Thread, dispatcher store.Agent, routableAgents []store.Agent, act *prompt.ActionBlock) (graphID string, taskCount int, err error) {
	if act == nil || act.Dispatch == nil {
		return "", 0, fmt.Errorf("dispatch action carries no task graph")
	}
	resolve := func(ref string) (string, string, bool, error) {
		ref = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(ref), "@"))
		if a := findAgentByID(ref, routableAgents); a.ID != "" {
			return a.ID, a.Name, a.Mode == "plan", nil
		}
		if a := findAgentByName(ref, routableAgents); a.ID != "" {
			return a.ID, a.Name, a.Mode == "plan", nil
		}
		return "", "", false, fmt.Errorf("agent %q is not enabled on node %s", ref, node.NormalizeNodeID(th.NodeID))
	}
	g, err := dag.Validate(dagSpecFromDispatch(act.Dispatch), resolve, dag.Options{})
	if err != nil {
		return "", 0, err
	}

	// A newer dispatch supersedes the thread's current graph: stop its
	// engine first so in-flight task turns abort before the store-level
	// supersede marks remaining rows cancelled.
	if e := s.dagEngineFor(th.ID); e != nil {
		e.cancel()
	}

	graphID = fmt.Sprintf("dag-%d", time.Now().UnixNano())
	row := store.TaskGraph{
		ID:                 graphID,
		ThreadID:           th.ID,
		CoordinatorAgentID: dispatcher.ID,
		Status:             "active",
	}
	tasks := make([]store.DagTask, 0, len(g.Tasks))
	for _, t := range g.Tasks {
		tasks = append(tasks, store.DagTask{
			GraphID:   graphID,
			ThreadID:  th.ID,
			ID:        t.ID,
			Goal:      t.Goal,
			AgentID:   t.AgentID,
			AgentName: t.AgentName,
			Access:    t.Access,
			Deps:      marshalDeps(t.Deps),
			Status:    "pending",
		})
	}
	if err := s.store.CreateTaskGraph(ctx, row, tasks); err != nil {
		return "", 0, fmt.Errorf("persist graph: %w", err)
	}
	s.launchTaskGraph(ctx, th.ID, graphID)
	return graphID, len(tasks), nil
}

// postDAGNotice persists a system note into the thread history AND mirrors
// it to Discord — dispatch outcomes must survive in context, not just as
// ephemeral notices.
func (s *Scheduler) postDAGNotice(ctx context.Context, th store.Thread, text string) {
	_, _, _ = s.store.InsertMessage(ctx, store.Message{
		ThreadID:   th.ID,
		AuthorType: "system",
		AuthorID:   "dag",
		Kind:       "speech",
		Content:    "（系统提示）" + text,
	})
	if m := s.getMessenger(); m != nil {
		_ = m.SendSystemMessage(ctx, th, text)
	}
}

// marshalDeps encodes dependency ids for the deps JSON column.
func marshalDeps(deps []string) string {
	if len(deps) == 0 {
		return "[]"
	}
	b, err := json.Marshal(deps)
	if err != nil {
		return "[]"
	}
	return string(b)
}
