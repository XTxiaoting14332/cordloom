package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/activity"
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

// dagEngineDrainTimeout bounds how long a superseding dispatch or reset
// waits for the previous engine's in-flight tasks to fully exit (turn
// abort + artifact commit + worktree release) before allowing new work
// that could conflict with it. A var so tests can shrink it.
var dagEngineDrainTimeout = 2 * time.Minute

// dagNodePauseRetry is how long a claimed task waits before returning to
// 'pending' when its node is paused for a coordinated upgrade or
// unreachable — long enough to avoid claim churn, short enough to resume
// promptly. A var so tests can shrink it.
var dagNodePauseRetry = 15 * time.Second

// dagRemoteOpTimeout bounds remote executor calls that must still run
// while the engine drains (artifact commit, worktree release). It is
// deliberately independent of the engine context: pause/cancel must not
// strand committed work, but a wedged node must never pin engine exit —
// an unbounded call here is what left graphs unable to drain.
// A var so tests can shrink it.
var dagRemoteOpTimeout = 10 * time.Minute

// remoteOpCtx returns a bounded background context for remote executor
// calls that preserve task artifacts during engine drain.
func (e *dagEngine) remoteOpCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), dagRemoteOpTimeout)
}

// effectiveTurnTimeout resolves the per-turn wall-clock budget shared by
// serial turns and DAG task/review turns: the test override wins, then
// the turn_timeout_min setting (default 15m); <=0 disables the cap.
func (s *Scheduler) effectiveTurnTimeout(ctx context.Context) time.Duration {
	if s.turnTimeout > 0 {
		return s.turnTimeout
	}
	if timeoutMin := s.store.GetSettingInt(ctx, "turn_timeout_min", 15); timeoutMin > 0 {
		return time.Duration(timeoutMin) * time.Minute
	}
	return 0
}

var errTaskReportedFailure = errors.New("task reported failure")

// errDagTurnUnsent marks a DAG turn error that proves the remote turn
// never began: either session preparation died on a lost worker
// connection before the turn was dispatched (session RPCs carry no turn
// side effects, so even an in-flight disconnect there is retryable) or
// the run_turn request itself was rejected before any bytes reached the
// worker (node.ErrTurnNotSent). Only the two dispatch sites wrap this
// sentinel — infrastructure failures around them (worktree prepare,
// verify probes, store errors) never qualify, and possibly-delivered
// outcomes (node.ErrTurnOutcomeUnknown and friends) keep their
// outcome_unknown freeze instead of being requeued.
var errDagTurnUnsent = errors.New("dag turn provably never reached the node")

// dagNotSentConnCaused reports whether a node.ErrTurnNotSent verdict was
// caused by the worker connection dropping before the send — as opposed
// to the turn's own deadline or a cancel killing the send. The transport
// preserves the pre-send abort cause in the wrap chain: a send killed by
// context wraps context.DeadlineExceeded or context.Canceled, while a
// connection closed before the write reports ErrNodeOffline with no
// context cause. The verdict must be read from runErr itself — never
// from turnCtx.Err() sampled after RunTurn returns — because the turn
// deadline can land in the return window and would otherwise
// reclassify a disconnect the node already reported as a timeout.
func dagNotSentConnCaused(err error) bool {
	return !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled)
}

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

	// baseMu guards the graph's single pinned base SHA: resolved once on
	// the execution node and persisted on the graph row so every task
	// worktree and the integration start from the same committed HEAD
	// even if the parent moves mid-graph.
	baseMu   sync.Mutex
	baseSHA  string
	baseDone bool

	// nodeWSMu/nodeWS cache the node-local workspace prepared for each
	// foreign execution node: every cross-node task on the same node
	// reuses one PrepareWorkspace result instead of re-running workspace
	// creation per task (Manager.Prepare is idempotent, but the RPC and
	// setup work are still wasted).
	nodeWSMu sync.Mutex
	nodeWS   map[string]string

	// writeDepMu/writeDeps cache each task's transitive-write-dependency
	// verdict — it decides whether cross-node assignment is even allowed
	// (write result branches only exist in the workspace node's repo).
	writeDepMu sync.Mutex
	writeDeps  map[string]bool

	// tasksWg tracks in-flight runTask goroutines. The engine only
	// releases graph ownership (unregister + close(done)) after every
	// task has fully exited — including worktree commit/release — so a
	// superseding graph or reset can never overlap live task work.
	tasksWg sync.WaitGroup

	// verifySeq guarantees unique worktree/branch names for per-task
	// background review verification runs within one engine lifetime.
	verifySeq atomic.Uint64

	// offlineNoticeOnce bounds the one-time "node offline, deferring"
	// notice to a single post per engine — without it a graph parked on
	// a dead node would cycle silently with no human-visible signal.
	offlineNoticeOnce sync.Once

	mu     sync.Mutex
	active map[string]bool
	// turnDelivery maps task IDs to the delivery marker of their
	// in-flight RunTurn. The node transport marks it Sent inside the
	// same critical section that passes the connection's closed check
	// — the exact write boundary — so the node-offline scan can tell
	// "RunTurn entered but the request provably never reached the wire"
	// apart from "delivery was attempted". A plain dispatched flag set
	// at RunTurn entry could not: it claimed delivery before the closed
	// check ran, freezing provably-unsent turns on same-generation
	// disconnects.
	turnDelivery  map[string]*runtime.TurnDelivery
	approvalWaits map[string]bool // guarded by s.mu; keeps tc.waitingApproval accurate across parallel cards
	stopReason    string          // "", "pause", "cancel", "outcome_unknown"
	pauseReason   string
	finished      chan struct{}
	done          chan struct{}

	progress *dagProgress
}

func (e *dagEngine) markPause(reason string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopReason == "cancel" || e.stopReason == "outcome_unknown" {
		return false
	}
	e.stopReason = "pause"
	e.pauseReason = reason
	return true
}

func (e *dagEngine) markCancel() {
	e.mu.Lock()
	e.stopReason = "cancel"
	e.mu.Unlock()
}

func (e *dagEngine) markOutcomeUnknown() {
	e.mu.Lock()
	if e.stopReason == "" {
		e.stopReason = "outcome_unknown"
	}
	e.mu.Unlock()
}

func (e *dagEngine) isPausing() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stopReason == "pause"
}

// beginTurnDelivery registers a fresh delivery marker for taskID's
// upcoming RunTurn and returns it for TurnMeta.TurnDelivery. The
// record exists for exactly the window the engine drives the runtime
// turn; the node transport marks it Sent at the wire boundary,
// synchronized with the connection's closed check.
func (e *dagEngine) beginTurnDelivery(taskID string) *runtime.TurnDelivery {
	d := runtime.NewTurnDelivery()
	e.mu.Lock()
	if e.turnDelivery == nil {
		e.turnDelivery = make(map[string]*runtime.TurnDelivery)
	}
	e.turnDelivery[taskID] = d
	e.mu.Unlock()
	return d
}

// endTurnDelivery clears taskID's delivery record once RunTurn
// resolved — success or error, the engine's own error handling now
// owns the outcome.
func (e *dagEngine) endTurnDelivery(taskID string) {
	e.mu.Lock()
	delete(e.turnDelivery, taskID)
	e.mu.Unlock()
}

// turnPreDispatch reports whether a LIVE engine goroutine is actively
// driving taskID and its runtime turn has not provably crossed the node
// send boundary yet. Only then is a node-offline event provably
// pre-delivery for this task: session RPCs carry no turn side effects
// and the run_turn frame was never written. Turns already marked sent,
// finished tasks, and tasks no live engine owns keep the conservative
// outcome_unknown freeze.
func (e *dagEngine) turnPreDispatch(taskID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.active[taskID] {
		return false
	}
	d, ok := e.turnDelivery[taskID]
	return !ok || !d.Sent()
}

func (e *dagEngine) getPauseReason() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if strings.TrimSpace(e.pauseReason) == "" {
		return "用户执行 !pause"
	}
	return e.pauseReason
}

func parseDagTaskCheckpoint(raw string) store.DagTaskCheckpoint {
	var cp store.DagTaskCheckpoint
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return cp
	}
	_ = json.Unmarshal([]byte(raw), &cp)
	return cp
}

func marshalDagTaskCheckpoint(cp store.DagTaskCheckpoint) string {
	b, err := json.Marshal(cp)
	if err != nil {
		return ""
	}
	return string(b)
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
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
		sched:     s,
		ctx:       ectx,
		cancel:    cancel,
		threadID:  threadID,
		graphID:   graphID,
		nodeID:    nodeID,
		ctrl:      &threadCtrl{},
		active:    make(map[string]bool),
		nodeWS:    make(map[string]string),
		writeDeps: make(map[string]bool),
		finished:  make(chan struct{}, 1),
		done:      make(chan struct{}),
	}

	g, err := s.store.GetTaskGraph(ctx, graphID)
	if err != nil {
		g = store.TaskGraph{ID: graphID, ThreadID: threadID, Status: "active"}
	}
	progress := newDagProgress(s, th, g)

	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		cancel()
		progress.stop()
		return
	}
	e.progress = progress
	s.dagEngines[threadID] = e
	progress.startLocked()
	s.wg.Add(1)
	s.mu.Unlock()
	activity.Touch()

	go func() {
		defer s.wg.Done()
		e.run()
	}()
}

func (e *dagEngine) stopProgress() {
	if e != nil && e.progress != nil {
		e.progress.stop()
	}
}

func (e *dagEngine) setProgressPhase(phase string) {
	if e != nil && e.progress != nil {
		e.progress.setPhase(phase)
	}
}

func (e *dagEngine) setTaskApprovalWait(key string, waiting bool) {
	s := e.sched
	s.mu.Lock()
	if waiting {
		if e.approvalWaits == nil {
			e.approvalWaits = make(map[string]bool)
		}
		e.approvalWaits[key] = true
	} else {
		delete(e.approvalWaits, key)
	}
	anyWaiting := len(e.approvalWaits) > 0
	if tc := s.threads[e.threadID]; tc != nil {
		tc.waitingApproval = anyWaiting
		if anyWaiting {
			tc.waitReason = "等待人类审批"
		} else {
			tc.waitReason = ""
		}
	}
	s.mu.Unlock()
}

func (s *Scheduler) unregisterDagEngine(threadID string, e *dagEngine) {
	s.mu.Lock()
	if s.dagEngines[threadID] == e {
		delete(s.dagEngines, threadID)
	}
	s.mu.Unlock()
	activity.Touch()
	// An engine that just drained an outcome_unknown freeze leaves the
	// thread eligible for automatic node-reconnect recovery — rescan now
	// that the thread is no longer engine-owned. This also covers a
	// worker that reconnected while the engine was still tearing down.
	s.ResumeOutcomeUnknownThreads(context.Background())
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
		e.markCancel()
		e.cancel()
	}
}

// run is the engine loop: reload state, skip blocked tasks, launch the
// ready frontier, wait for completions, finalize once.
func (e *dagEngine) run() {
	defer close(e.done)
	defer e.sched.unregisterDagEngine(e.threadID, e)
	defer e.stopProgress()
	// Registered last → runs first: the engine does not release graph
	// ownership until every in-flight task goroutine has exited (turn
	// abort, artifact commit, worktree release all included).
	defer func() {
		e.tasksWg.Wait()
		if e.isPausing() {
			if _, err := e.sched.store.ReleaseUnstartedDagTasks(context.Background(), e.graphID); err != nil {
				e.sched.logger.Warn("dag release unstarted tasks on pause failed",
					"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
			}
		}
	}()

	for {
		if e.ctx.Err() != nil {
			e.stopProgress()
			if e.isPausing() {
				return
			}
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
		if g.Status == "paused" {
			e.stopProgress()
			return
		}
		if g.Status != "active" {
			e.stopProgress()
			// The graph reached a terminal state outside this engine's own
			// finalize (external cancel, supersede, store-side transition).
			// Cancel the engine context so in-flight task turns abort
			// promptly instead of lingering until the per-turn timeout;
			// their guarded finishes are rejected as state conflicts.
			e.cancel()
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
			} else {
				e.progress.markTasksTerminal(blocked)
			}
			continue
		}

		// Launch the ready frontier. MarkDagTaskReady's guarded UPDATE is
		// the claim: a racing/duplicate engine can never start a task twice.
		for _, id := range view.ReadyTasks() {
			if e.isPausing() || e.ctx.Err() != nil {
				break
			}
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
			e.progress.requestRender()
			e.mu.Lock()
			e.active[id] = true
			e.mu.Unlock()
			e.tasksWg.Add(1)
			e.sched.wg.Add(1)
			go func() {
				defer e.sched.wg.Done()
				e.runTask(task)
			}()
		}

		// All tasks terminal but graph still active: finalize exactly once
		// via the guarded graph transition.
		if view.AllTerminal() {
			if e.isPausing() || e.ctx.Err() != nil {
				continue
			}
			final := string(view.FinalStatus())
			summary := buildDagSummary(tasks)
			if final == "done" {
				report, integrated, aborted := e.integrateGraph(tasks)
				if aborted {
					// The engine was cancelled mid-integration (stop,
					// reset, supersede, shutdown). Do NOT finalize — the
					// loop head observes ctx.Done and cancels the graph.
					continue
				}
				if !integrated {
					// Conflict, verify failure, parent drift, or any
					// other stop condition: surface the integration reason at
					// the top so truncated UI views never hide why the graph
					// did not reach a clean integrated state.
					if trimmed := strings.TrimSpace(report); trimmed != "" {
						summary = trimmed + "\n\n" + summary
					}
					final = "failed"
				} else {
					summary += report
				}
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
	defer e.tasksWg.Done()
	activity.Touch()
	defer func() {
		e.mu.Lock()
		delete(e.active, t.ID)
		e.mu.Unlock()
		activity.Touch()
		select {
		case e.finished <- struct{}{}:
		default:
		}
	}()

	// Resolve the execution node and claim ready -> assigned atomically:
	// the guarded UPDATE persists node, reason, capability snapshot and
	// lease in one shot, so a task can never be claimed by two nodes and
	// every assignment stays auditable. Assignment failure fails the task
	// while still 'ready' — dependents skip and the graph reports why.
	sctx := context.Background()
	prevCP := parseDagTaskCheckpoint(t.PauseCheckpoint)
	if e.isPausing() || e.ctx.Err() != nil {
		if e.isPausing() {
			_ = e.sched.store.ReleaseDagTaskReady(sctx, e.graphID, t.ID)
		}
		return
	}
	th, err := e.sched.store.GetThread(sctx, e.threadID)
	if err != nil {
		e.finishTask(t, "failed", "", "node assignment: load thread: "+err.Error())
		return
	}
	e.sched.assignMu.Lock()
	_, assign, claimedTask, err := e.claimDagTaskAgentAndNode(sctx, th, t, e.taskHasWriteDeps(t))
	if err != nil {
		e.sched.assignMu.Unlock()
		if errors.Is(err, errNodePaused) || errors.Is(err, errNodeOffline) {
			// Node paused for a coordinated upgrade or temporarily
			// unreachable: this is a defer, not a failure. Back off
			// briefly (the task stays 'ready' meanwhile so no duplicate
			// launches), then return it to 'pending' for the next
			// engine pass — unattended recovery resumes once the node
			// is schedulable again.
			if errors.Is(err, errNodeOffline) {
				e.notifyOfflineDefer()
			}
			select {
			case <-e.ctx.Done():
			case <-time.After(dagNodePauseRetry):
			}
			if rerr := e.sched.store.ReleaseDagTaskReady(context.Background(), e.graphID, t.ID); rerr != nil && !isStoreConflict(rerr) {
				e.sched.logger.Warn("dag paused-node requeue failed",
					"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID, "err", logging.Redact(rerr.Error()))
			} else {
				e.progress.taskReleased(t.ID)
			}
			return
		}
		e.finishTask(t, "failed", "", "node assignment: "+err.Error())
		return
	}
	e.sched.assignMu.Unlock()
	t = claimedTask
	taskNode := assign.nodeID
	e.progress.taskAssigned(t.ID, t.AgentName)

	// Claim assigned -> running with the run id before any fallible
	// work, so every later error path can still reach a guarded
	// terminal finish.
	if e.isPausing() {
		_ = e.sched.store.ReleaseDagTaskAssigned(sctx, e.graphID, t.ID)
		return
	}
	runID := nextRunID()
	if err := e.sched.store.StartDagTask(e.ctx, e.graphID, t.ID, ""); err != nil {
		if e.isPausing() {
			_ = e.sched.store.ReleaseDagTaskAssigned(sctx, e.graphID, t.ID)
		}
		return // graph/task moved on (e.g. bulk cancel or pause)
	}
	e.progress.taskAssigned(t.ID, t.AgentName)

	// Resume directly into per-task review if the previous hard pause
	// captured a completed write phase awaiting review. The checkpoint
	// is only written after the write turn succeeded, so Phase=="in_review"
	// is authoritative even when the executor produced no text — an empty
	// WriteResult must not fall through and replay the finished write turn.
	if prevCP.Phase == "in_review" &&
		t.Access == "write" && strings.TrimSpace(t.ReviewerAgentID) != "" {
		e.runTaskReview(t, prevCP.WriteResult)
		return
	}

	// Execute the write/read turn inside a scoped closure so its execution slot
	// and shared workspace lock are ALWAYS released before entering per-task
	// review (prevents deadlock when max_concurrent_runs == 1).
	result, runErr, handled := func() (string, error, bool) {
		if e.isPausing() {
			_ = e.sched.store.PauseDagTaskCheckpoint(sctx, e.graphID, t.ID, []string{"running"}, t.PauseCheckpoint, "", "", "")
			return "", nil, true
		}
		var timing dagTurnTiming
		wsPrepStart := time.Now()
		tw, sharedWS, prepErr := e.prepareTaskWorktree(t, taskNode, runID)
		timing.wsPrepDur = time.Since(wsPrepStart)
		switch {
		case prepErr == nil:
			// isolated
		case e.isPausing():
			_ = e.sched.store.PauseDagTaskCheckpoint(sctx, e.graphID, t.ID, []string{"running"}, t.PauseCheckpoint, "", "", "")
			return "", nil, true
		case errors.Is(prepErr, workspace.ErrTaskMergeConflict):
			e.finishTask(t, "failed", "", prepErr.Error())
			return "", nil, true
		case errors.Is(prepErr, workspace.ErrTaskWorktreeUnsupported) && e.canDegradeToShared(taskNode):
			// degrade to shared workspace below
		default:
			e.finishTask(t, "failed", "", "task workspace prepare: "+prepErr.Error())
			return "", nil, true
		}
		isolated := tw != nil
		timing.wsIsolated = isolated

		if !isolated {
			lockStart := time.Now()
			if t.Access == "write" {
				e.wsMu.Lock()
				defer e.wsMu.Unlock()
			} else {
				e.wsMu.RLock()
				defer e.wsMu.RUnlock()
			}
			timing.wsLockUsed = true
			timing.wsLockWait = time.Since(lockStart)
		}

		queueWait, slotConn, err := e.sched.acquireSlotBound(e.ctx, e.ctrl, e.threadID, t.AgentID, taskNode, false)
		timing.queueWait = queueWait
		if err != nil {
			if e.isPausing() {
				if tw != nil {
					if exec, eerr := e.sched.nodeExecutorFor(taskNode); eerr == nil {
						rctx, rcancel := e.remoteOpCtx()
						_, _ = exec.ReleaseTaskWorktree(rctx, *tw)
						rcancel()
					}
				}
				_ = e.sched.store.PauseDagTaskCheckpoint(sctx, e.graphID, t.ID, []string{"running"}, t.PauseCheckpoint, "", "", "")
			}
			return "", nil, true
		}
		// The slot grant, advertised cap and delivery entry must all
		// describe the same connection generation: the worker may have
		// reconnected or dropped between the cap read and now. Nothing
		// has been delivered yet, so a stale entry hands the slot back
		// and parks the claim to 'pending' — the next pass re-claims with
		// a fresh node snapshot and re-acquires under the live cap. The
		// same applies when the entry verifies but the persisted claim
		// snapshot still names an older generation: delivering there
		// would let that dead connection's late offline event freeze a
		// task that actually finished on the live one.
		entry, eerr := e.sched.turnEntryForSlot(taskNode, slotConn)
		recoverable := errors.Is(eerr, errSlotNodeOffline) || errors.Is(eerr, errSlotConnReplaced)
		if eerr == nil && !e.dagTurnConnCurrent(t.ID, "running", slotConn) {
			recoverable = true
		}
		if recoverable || eerr != nil {
			e.sched.releaseSlot(taskNode)
			wsPath, branch := "", ""
			if tw != nil {
				wsPath, branch = tw.Path, tw.Branch
				e.releaseUndeliveredTaskWorktree(tw, taskNode)
			}
			if recoverable {
				// Nothing was delivered, but a hard pause may have
				// persisted 'paused' in the check-then-write window:
				// the ordered write then keeps the pause-shaped
				// checkpoint instead of the plain requeue one.
				cpRunID := ""
				if cur, cerr := e.sched.store.GetDagTask(sctx, e.graphID, t.ID); cerr == nil {
					cpRunID = cur.RunID
				}
				e.requeueDagTurnForConn(t.ID, "running", t.PauseCheckpoint,
					marshalDagTaskCheckpoint(e.runningPauseCheckpoint(t, taskNode, dagPauseRecovery{
						WorkspacePath: wsPath,
						TaskBranch:    branch,
						RunID:         cpRunID,
					}, prevCP)))
			}
			return "", nil, true
		}
		defer e.sched.releaseSlot(taskNode)

		wsOverride := sharedWS
		if tw != nil {
			wsOverride = tw.Path
			// Persist the graph base SHA (not rework parent commit SHA) so
			// integrateGraph's base consistency check always accepts rework.
			wsRecStart := time.Now()
			err := e.sched.store.SetDagTaskWorkspace(context.Background(), e.graphID, t.ID,
				e.ensureBaseSHA(), tw.Branch, tw.Path)
			timing.wsPrepDur += time.Since(wsRecStart)
			if err != nil {
				_ = e.finishTaskWorktree(t, tw, false, taskNode)
				e.finishTask(t, "failed", "", "record task workspace: "+err.Error())
				return "", nil, true
			}
		} else {
			e.sched.logger.Warn("dag task worktree unavailable; using shared workspace",
				"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID)
		}

		result, runtimeSID, runErr := e.executeTask(t, runID, wsOverride, taskNode, prevCP, timing, entry)

		if runErr != nil && isOutcomeUnknown(runErr) && (e.ctx.Err() == nil || e.isPausing()) {
			if tw != nil {
				_ = e.finishTaskWorktree(t, tw, false, taskNode)
			}
			e.finishTask(t, "outcome_unknown", "", "outcome_unknown: "+runErr.Error())
			e.handleDagOutcomeUnknown(runErr, runID)
			return "", nil, true
		}
		if runErr != nil && e.ctx.Err() == nil && !e.isPausing() && errors.Is(runErr, errDagTurnUnsent) {
			// The turn provably never reached the node — session
			// preparation died on a lost connection or the run_turn
			// request was rejected before any bytes were written — so
			// no remote side effects exist. Hand the slot back (the
			// deferred release below), release the worktree and park
			// the claim to 'pending': the next pass re-claims on the
			// live connection generation and re-acquires under its
			// advertised cap. Possibly-delivered outcomes never reach
			// here — they froze above or keep their normal handling.
			wsPath, branch := "", ""
			if tw != nil {
				wsPath, branch = tw.Path, tw.Branch
				e.releaseUndeliveredTaskWorktree(tw, taskNode)
			}
			cpRunID := ""
			if cur, cerr := e.sched.store.GetDagTask(sctx, e.graphID, t.ID); cerr == nil {
				cpRunID = cur.RunID
			}
			e.requeueDagTurnForConn(t.ID, "running", t.PauseCheckpoint,
				marshalDagTaskCheckpoint(e.runningPauseCheckpoint(t, taskNode, dagPauseRecovery{
					RuntimeSID:    runtimeSID,
					WorkspacePath: wsPath,
					TaskBranch:    branch,
					RunID:         cpRunID,
					PartialResult: result,
				}, prevCP)))
			return "", nil, true
		}
		if runErr != nil && e.isPausing() {
			var resSHA, chgSum, intStatus, wsPath, branch string
			if tw != nil {
				wsPath = tw.Path
				branch = tw.Branch
				exec, eerr := e.sched.nodeExecutorFor(taskNode)
				if eerr == nil {
					if t.Access == "write" {
						commitMsg := fmt.Sprintf("dag task %s (%s) paused checkpoint", t.ID, t.AgentName)
						if e.sched.gitCoAuthorEnabled(sctx) {
							commitMsg = workspace.EnsureCoAuthorTrailer(commitMsg)
						}
						ropCtx, ropCancel := e.remoteOpCtx()
						commit, cerr := exec.CommitTaskWorktree(ropCtx, *tw, commitMsg)
						ropCancel()
						if cerr != nil {
							if isOutcomeUnknown(cerr) {
								_ = e.finishTaskWorktree(t, tw, false, taskNode)
								e.finishTask(t, "outcome_unknown", "", "outcome_unknown: "+cerr.Error())
								e.handleDagOutcomeUnknown(cerr, runID)
								return "", nil, true
							}
							intStatus = "preserved"
							rctx, rcancel := e.remoteOpCtx()
							_, _ = exec.ReleaseTaskWorktree(rctx, *tw)
							rcancel()
						} else {
							resSHA = commit.SHA
							chgSum = commit.Summary
							intStatus = "paused"
							rctx, rcancel := e.remoteOpCtx()
							_, _ = exec.ReleaseTaskWorktree(rctx, *tw)
							rcancel()
						}
					} else {
						rctx, rcancel := e.remoteOpCtx()
						_, _ = exec.ReleaseTaskWorktree(rctx, *tw)
						rcancel()
					}
				} else {
					intStatus = "preserved"
				}
			}
			cpRunID := ""
			if cur, cerr := e.sched.store.GetDagTask(sctx, e.graphID, t.ID); cerr == nil {
				cpRunID = cur.RunID
			}
			cp := e.runningPauseCheckpoint(t, taskNode, dagPauseRecovery{
				RuntimeSID:    runtimeSID,
				WorkspacePath: wsPath,
				TaskBranch:    branch,
				RunID:         cpRunID,
				ResultSHA:     resSHA,
				ChangeSummary: chgSum,
				PartialResult: result,
			}, prevCP)
			if perr := e.sched.store.PauseDagTaskCheckpoint(sctx, e.graphID, t.ID, []string{"running"},
				marshalDagTaskCheckpoint(cp), resSHA, chgSum, intStatus); perr != nil && !isStoreConflict(perr) {
				e.sched.logger.Warn("dag task pause checkpoint failed",
					"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID, "err", logging.Redact(perr.Error()))
			}
			return "", nil, true
		}

		var artErr error
		if tw != nil {
			artErr = e.finishTaskWorktree(t, tw, runErr == nil, taskNode)
		}
		if artErr != nil && runErr == nil {
			runErr = artErr
		}

		switch {
		case runErr != nil && isOutcomeUnknown(runErr) && (e.ctx.Err() == nil || e.isPausing()):
			e.finishTask(t, "outcome_unknown", "", "outcome_unknown: "+runErr.Error())
			e.handleDagOutcomeUnknown(runErr, runID)
			return "", nil, true
		case runErr != nil && e.ctx.Err() != nil:
			e.finishTask(t, "cancelled", result, runErr.Error())
			return "", nil, true
		case runErr != nil:
			e.finishTask(t, "failed", result, runErr.Error())
			return "", nil, true
		}
		return result, nil, false
	}()
	if handled || runErr != nil {
		return
	}

	if t.Access == "write" && strings.TrimSpace(t.ReviewerAgentID) != "" {
		if e.isPausing() {
			fresh, _ := e.sched.store.GetDagTask(sctx, e.graphID, t.ID)
			cp := store.DagTaskCheckpoint{
				Phase:         "in_review",
				WriteResult:   boundRunes(result, dagTaskResultRunes),
				ResultSHA:     fresh.ResultSHA,
				ChangeSummary: fresh.ChangeSummary,
				PauseCount:    prevCP.PauseCount + 1,
				PausedAt:      time.Now().Unix(),
				Reason:        e.getPauseReason(),
			}
			_ = e.sched.store.PauseDagTaskCheckpoint(sctx, e.graphID, t.ID, []string{"running"},
				marshalDagTaskCheckpoint(cp), "", "", "")
			return
		}
		e.runTaskReview(t, result)
		return
	}
	e.finishTask(t, "succeeded", result, "")
}

// dagPauseRecovery carries the per-attempt recovery details persisted
// into a Phase="running" pause checkpoint.
type dagPauseRecovery struct {
	RuntimeSID    string
	WorkspacePath string
	TaskBranch    string
	RunID         string
	ResultSHA     string
	ChangeSummary string
	PartialResult string
}

// runningPauseCheckpoint builds the Phase="running" recovery checkpoint
// persisted when a hard pause interrupts the write turn — shared by the
// isPausing branch and the ordered requeue fallback so a pause that wins
// the persisted-state ordering records the same recovery info (run and
// session ids, worktree coordinates, committed artifacts).
func (e *dagEngine) runningPauseCheckpoint(t store.DagTask, taskNode string, rec dagPauseRecovery, prevCP store.DagTaskCheckpoint) store.DagTaskCheckpoint {
	return store.DagTaskCheckpoint{
		Phase:         "running",
		RunID:         rec.RunID,
		SessionID:     rec.RuntimeSID,
		AssignedNode:  taskNode,
		WorkspacePath: rec.WorkspacePath,
		TaskBranch:    rec.TaskBranch,
		ResultSHA:     firstNonEmpty(rec.ResultSHA, t.ResultSHA),
		ChangeSummary: firstNonEmpty(rec.ChangeSummary, t.ChangeSummary),
		PartialResult: boundRunes(strings.TrimSpace(rec.PartialResult), 1000),
		PauseCount:    prevCP.PauseCount + 1,
		PausedAt:      time.Now().Unix(),
		Reason:        e.getPauseReason(),
	}
}

func (e *dagEngine) runTaskReview(t store.DagTask, writeResult string) {
	sctx := context.Background()
	prevCP := parseDagTaskCheckpoint(t.PauseCheckpoint)
	// Every physical review/verify worktree recreation needs a unique
	// identity: ReleaseTaskWorktree always keeps the generated branch,
	// so reusing a TaskID after an undelivered-turn requeue or pause
	// resume would fail `git worktree add -b`. The retry/pause counters
	// stay in the name for readability; this per-call token guarantees
	// uniqueness across claims and engine restarts.
	reviewAttemptID := nextRunID()
	reviewCheckpointJSON := func(fresh store.DagTask, revNode, reason string) string {
		cp := store.DagTaskCheckpoint{
			Phase:         "in_review",
			AssignedNode:  revNode,
			WriteResult:   boundRunes(writeResult, dagTaskResultRunes),
			ResultSHA:     fresh.ResultSHA,
			ChangeSummary: fresh.ChangeSummary,
			PauseCount:    prevCP.PauseCount + 1,
			PausedAt:      time.Now().Unix(),
			Reason:        reason,
		}
		return marshalDagTaskCheckpoint(cp)
	}
	saveReviewPause := func(fresh store.DagTask, revNode string) bool {
		if perr := e.sched.store.PauseDagTaskCheckpoint(sctx, e.graphID, fresh.ID, []string{"in_review"},
			reviewCheckpointJSON(fresh, revNode, e.getPauseReason()), "", "", ""); perr != nil {
			if !isStoreConflict(perr) {
				e.sched.logger.Warn("dag review pause checkpoint failed",
					"component", "scheduler", "graph_id", e.graphID, "task_id", fresh.ID, "err", logging.Redact(perr.Error()))
			}
			return false
		}
		return true
	}
	// requeueLiveReview parks a still-live in_review claim back to
	// 'pending' with a fresh checkpoint — used when the review turn
	// provably never reached the node (connection swap, deferred node).
	// The write is ordered against the graph's persisted status inside
	// one transaction: a graph already 'paused' keeps the real pause
	// reason while a live graph records the requeue cause — the phase
	// and write result are identical either way. The guarded update is
	// the claim: a task frozen by node-loss bookkeeping, finished, or
	// moved on is left untouched and never reported as requeued.
	requeueLiveReview := func(taskID, revNode, reason string) {
		cur, ok := e.dagTaskLive(taskID, "in_review")
		if !ok {
			return
		}
		if dagReviewRequeueEvalHook != nil {
			dagReviewRequeueEvalHook()
		}
		if err := e.sched.store.PauseDagTaskCheckpointForGraphState(sctx, e.graphID, taskID,
			[]string{"in_review"},
			reviewCheckpointJSON(cur, revNode, reason),
			reviewCheckpointJSON(cur, revNode, e.getPauseReason())); err != nil {
			if !isStoreConflict(err) {
				e.sched.logger.Warn("dag review requeue failed",
					"component", "scheduler", "graph_id", e.graphID, "task_id", taskID,
					"err", logging.Redact(err.Error()))
			}
			return
		}
		e.progress.taskRequeued(taskID)
	}
	if err := e.sched.store.MarkDagTaskInReview(sctx, e.graphID, t.ID); err != nil {
		if !isStoreConflict(err) {
			e.finishTask(t, "failed", writeResult, "enter review: "+err.Error())
		}
		return
	}
	e.progress.taskEnteringReview(t.ID)
	fresh, err := e.sched.store.GetDagTask(sctx, e.graphID, t.ID)
	if err != nil {
		e.finishTask(t, "failed", writeResult, "review load task: "+err.Error())
		return
	}
	if e.isPausing() {
		saveReviewPause(fresh, "")
		return
	}
	th, err := e.sched.store.GetThread(sctx, e.threadID)
	if err != nil {
		e.finishTask(fresh, "failed", writeResult, "review load thread: "+err.Error())
		return
	}
	reviewer, err := e.resolveReviewerAgent(sctx, fresh)
	if err != nil {
		e.finishTask(fresh, "failed", writeResult, "resolve reviewer: "+err.Error())
		return
	}
	e.progress.taskAssigned(fresh.ID, reviewer.Name)

	// Confine review to workspace node when reviewing a committed task SHA.
	revNode := e.nodeID
	if strings.TrimSpace(fresh.ResultSHA) == "" && strings.TrimSpace(fresh.AssignedNode) != "" {
		revNode = fresh.AssignedNode
	}
	revSynthetic := store.DagTask{ID: fresh.ID + "-rev", Access: "read", NodeHint: revNode}
	assign, aerr := e.sched.assignDagTaskNode(sctx, th, revSynthetic, reviewer, false)
	if aerr != nil {
		if e.isPausing() {
			saveReviewPause(fresh, revNode)
			return
		}
		if errors.Is(aerr, errNodeOffline) || errors.Is(aerr, errNodePaused) {
			// The review node is only temporarily unschedulable and the
			// review turn was never delivered: park the claim with the
			// in_review checkpoint so a later pass retries the review
			// instead of failing a task whose write phase committed.
			requeueLiveReview(fresh.ID, revNode, "审查节点暂不可用，已重新排队")
			return
		}
		e.finishTask(fresh, "failed", writeResult, "review node assignment: "+aerr.Error())
		return
	}
	revNode = assign.nodeID

	verifyTasks := enabledVerifyTasks(fresh.VerifyTasks)
	hasVerify := len(verifyTasks) > 0
	expectedSHA := strings.TrimSpace(fresh.ResultSHA)
	expectedRetry := fresh.RetryCount
	boundNode := node.NormalizeNodeID(th.NodeID)

	var (
		verifyExec     node.Executor
		verifyTW       *workspace.TaskWorktree
		verifyStartVer string
		verifyCtx      context.Context
		verifyCancel   context.CancelFunc
		verifyDone     chan struct{}
		verifyMu       sync.Mutex
		verifyState    = "running"
		verifyReport   string
		verifyOK       = true
		verifyNotice   *dagReviewVerifyNotice
	)
	if hasVerify {
		if e.sched.workflow == nil {
			e.finishTask(fresh, "failed", writeResult, "review verify infra: workflow manager unavailable")
			return
		}
		if th.WorkspaceType != "worktree" || strings.TrimSpace(th.WorkspacePath) == "" {
			e.finishTask(fresh, "failed", writeResult, "review verify infra: task review verification requires a worktree workspace")
			return
		}
		if !isValidGitSHA(expectedSHA) {
			e.finishTask(fresh, "failed", writeResult, "review verify infra: missing or invalid ResultSHA for isolated verification")
			return
		}
		var vExecErr error
		verifyExec, vExecErr = e.sched.nodeExecutorFor(boundNode)
		if vExecErr != nil || verifyExec == nil {
			detail := "executor unavailable"
			if vExecErr != nil {
				detail = vExecErr.Error()
			}
			e.finishTask(fresh, "failed", writeResult, "review verify infra: "+detail)
			return
		}
		vseq := e.verifySeq.Add(1)
		vtw, vtwErr := verifyExec.PrepareTaskWorktree(e.ctx, workspace.TaskWorktreeRequest{
			ParentWS: th.WorkspacePath,
			GraphID:  e.graphID,
			TaskID:   fmt.Sprintf("%s-rv-%d-p%d-%d-%s", fresh.ID, fresh.RetryCount, prevCP.PauseCount, vseq, reviewAttemptID),
			BaseSHA:  expectedSHA,
		})
		if vtwErr != nil {
			if e.isPausing() {
				saveReviewPause(fresh, revNode)
				return
			}
			if e.ctx.Err() != nil {
				e.finishTask(fresh, "cancelled", writeResult, "review verify worktree prepare cancelled: "+vtwErr.Error())
				return
			}
			e.finishTask(fresh, "failed", writeResult, "review verify infra: prepare worktree: "+vtwErr.Error())
			return
		}
		verifyTW = &vtw
		if filepath.Clean(verifyTW.Path) == filepath.Clean(th.WorkspacePath) {
			vctx, vcancel := e.remoteOpCtx()
			_, _ = verifyExec.ReleaseTaskWorktree(vctx, *verifyTW)
			vcancel()
			e.finishTask(fresh, "failed", writeResult, "review verify infra: verification worktree matches parent workspace")
			return
		}

		verifyCtx, verifyCancel = context.WithCancel(e.ctx)
		verifyDone = make(chan struct{})
		// Guarantee the verification goroutine exits before releasing its worktree.
		defer func() {
			verifyCancel()
			<-verifyDone
			vctx, vcancel := e.remoteOpCtx()
			defer vcancel()
			if _, rerr := verifyExec.ReleaseTaskWorktree(vctx, *verifyTW); rerr != nil {
				e.sched.logger.Warn("dag review verify worktree release failed",
					"component", "scheduler", "graph_id", e.graphID, "task_id", fresh.ID,
					"err", logging.Redact(rerr.Error()))
			}
		}()

		vver, vverErr := verifyExec.WorkspaceVersion(verifyCtx, verifyTW.Path)
		vver = strings.TrimSpace(vver)
		if vverErr != nil || vver == "" {
			close(verifyDone)
			if e.isPausing() {
				saveReviewPause(fresh, revNode)
				return
			}
			if e.ctx.Err() != nil {
				e.finishTask(fresh, "cancelled", writeResult, "review verify version probe cancelled")
				return
			}
			detail := "empty workspace version"
			if vverErr != nil {
				detail = vverErr.Error()
			}
			e.finishTask(fresh, "failed", writeResult, "review verify infra: workspace version: "+detail)
			return
		}
		verifyStartVer = vver

		ch, chErr := e.sched.store.GetChannel(sctx, th.ChannelID)
		if chErr != nil {
			close(verifyDone)
			e.finishTask(fresh, "failed", writeResult, "review verify infra: load channel: "+chErr.Error())
			return
		}

		verifyNotice = &dagReviewVerifyNotice{
			Tasks:     verifyTasks,
			ResultSHA: expectedSHA,
			Version:   verifyStartVer,
			Snapshot: func() (string, string) {
				verifyMu.Lock()
				defer verifyMu.Unlock()
				return verifyState, verifyReport
			},
		}
		verifyOK = false
		go func() {
			defer close(verifyDone)
			report, ok := e.sched.workflow.VerifyDagReview(verifyCtx, th, ch, verifyTW.Path, verifyTasks)
			state := "passed"
			switch {
			case verifyCtx.Err() != nil:
				state = "cancelled"
			case !ok:
				state = "failed"
			case strings.Contains(report, "可选验证未通过"):
				state = "optional_failed"
			}
			verifyMu.Lock()
			verifyReport = report
			verifyOK = ok
			verifyState = state
			verifyMu.Unlock()
		}()
	}

	// Execute the reviewer turn inside a scoped closure so its agent slot and
	// review worktree are released before waiting for slower background checks.
	revClean, revErr, revHandled := func() (string, error, bool) {
		queueWait, slotConn, serr := e.sched.acquireSlotBound(e.ctx, e.ctrl, e.threadID, reviewer.ID, revNode, false)
		if serr != nil {
			if e.isPausing() {
				saveReviewPause(fresh, revNode)
			}
			return "", serr, true
		}
		// Same connection-generation contract as the write turn: the
		// slot, cap and delivery entry must agree, and the persisted
		// claim snapshot must still name that generation — otherwise a
		// dead connection's late offline event could freeze a review
		// that actually completed on the live one. Nothing was delivered
		// yet, so a stale generation parks the claim back to 'pending'
		// with the full in_review checkpoint for a fresh re-claim.
		entry, eerr := e.sched.turnEntryForSlot(revNode, slotConn)
		recoverable := errors.Is(eerr, errSlotNodeOffline) || errors.Is(eerr, errSlotConnReplaced)
		if eerr == nil && !e.dagTurnConnCurrent(fresh.ID, "in_review", slotConn) {
			recoverable = true
		}
		if recoverable || eerr != nil {
			e.sched.releaseSlot(revNode)
			if recoverable {
				requeueLiveReview(fresh.ID, revNode, "审查回合未送达节点，已重新排队")
			}
			return "", nil, true
		}
		defer e.sched.releaseSlot(revNode)

		timing := dagTurnTiming{queueWait: queueWait}
		revWS := ""
		var revTW *workspace.TaskWorktree
		var exec node.Executor
		var execErr error
		if entry != nil {
			exec = entry
		} else {
			exec, execErr = e.sched.nodeExecutorFor(revNode)
		}
		if execErr == nil && strings.TrimSpace(th.WorkspacePath) != "" && th.WorkspaceType == "worktree" {
			revBase := strings.TrimSpace(fresh.ResultSHA)
			var mergeBranches []string
			var expectedHeads map[string]string
			if revBase == "" {
				revBase = e.ensureBaseSHA()
				mergeBranches, expectedHeads, _ = e.dependencyMergeRefs(fresh)
			}
			wsPrepStart := time.Now()
			tw, twErr := exec.PrepareTaskWorktree(e.ctx, workspace.TaskWorktreeRequest{
				ParentWS:      th.WorkspacePath,
				GraphID:       e.graphID,
				TaskID:        fmt.Sprintf("%s-rev-%d-p%d-%s", fresh.ID, fresh.RetryCount, prevCP.PauseCount, reviewAttemptID),
				BaseSHA:       revBase,
				MergeBranches: mergeBranches,
				ExpectedHeads: expectedHeads,
			})
			timing.wsPrepDur += time.Since(wsPrepStart)
			if twErr == nil {
				revTW = &tw
				revWS = tw.Path
				timing.wsIsolated = true
				defer func() {
					rctx, rcancel := e.remoteOpCtx()
					defer rcancel()
					_, _ = exec.ReleaseTaskWorktree(rctx, *revTW)
				}()
			} else if hasVerify {
				if e.isPausing() {
					saveReviewPause(fresh, revNode)
					return "", twErr, true
				}
				if e.ctx.Err() != nil {
					return "", e.ctx.Err(), false
				}
				return "", fmt.Errorf("prepare isolated review worktree: %w", twErr), false
			}
		}
		if hasVerify && (revTW == nil ||
			filepath.Clean(revTW.Path) == filepath.Clean(verifyTW.Path) ||
			filepath.Clean(revTW.Path) == filepath.Clean(th.WorkspacePath)) {
			return "", fmt.Errorf("isolated review worktree unavailable"), false
		}
		if revWS == "" {
			lockStart := time.Now()
			e.wsMu.RLock()
			timing.wsLockUsed = true
			timing.wsLockWait = time.Since(lockStart)
			defer e.wsMu.RUnlock()
			if revNode != e.nodeID && execErr == nil {
				wsPathStart := time.Now()
				if ch, cerr := e.sched.store.GetChannel(sctx, th.ChannelID); cerr == nil {
					revWS, _ = e.nodeWorkspace(e.ctx, revNode, ch)
				}
				timing.wsPrepDur += time.Since(wsPathStart)
			}
		}

		clean, err := e.executeReviewTurnWithVerify(fresh, reviewer, writeResult, revWS, revNode, timing, verifyNotice, entry)
		return clean, err, false
	}()
	if revHandled {
		return
	}

	revRejected := errors.Is(revErr, errTaskReportedFailure)
	if hasVerify {
		// Abort background checks early on unrecoverable reviewer errors, pause,
		// cancel, or outcome_unknown; otherwise let both complete before joining.
		if (revErr != nil && !revRejected) || e.isPausing() || e.ctx.Err() != nil {
			verifyCancel()
		}
		<-verifyDone
		verifyMu.Lock()
		vReport := verifyReport
		vOK := verifyOK
		verifyMu.Unlock()
		verifyReport = vReport
		verifyOK = vOK
	}

	switch {
	case isOutcomeUnknown(revErr) && (e.ctx.Err() == nil || e.isPausing()):
		e.finishTask(fresh, "outcome_unknown", "", "outcome_unknown: "+revErr.Error())
		// The review turn's run id was persisted via SetDagTaskRunID —
		// re-read the task so the freeze attribution checks the REVIEW
		// run's 'online' verdict, not the write turn's.
		revRunID := ""
		if rt, terr := e.sched.store.GetDagTask(sctx, e.graphID, fresh.ID); terr == nil {
			revRunID = rt.RunID
		}
		e.handleDagOutcomeUnknown(revErr, revRunID)
		return
	case e.isPausing():
		saveReviewPause(fresh, revNode)
		return
	case e.ctx.Err() != nil:
		errMsg := ""
		if revErr != nil {
			errMsg = revErr.Error()
		} else if strings.TrimSpace(verifyReport) != "" {
			errMsg = verifyReport
		} else {
			errMsg = e.ctx.Err().Error()
		}
		e.finishTask(fresh, "cancelled", revClean, errMsg)
		return
	case revErr != nil && errors.Is(revErr, errDagTurnUnsent):
		// The review turn provably never reached the node (session
		// preparation lost the connection, or the run_turn request was
		// rejected before any bytes were written): no remote side
		// effects exist, so the in_review claim parks back to 'pending'
		// with its checkpoint intact — the committed write phase is
		// never replayed and the review retries on the live connection.
		// Reaching this case means the engine is not pausing and ctx is
		// live (earlier cases returned otherwise).
		requeueLiveReview(fresh.ID, revNode, "审查回合未投递，已重新排队")
		return
	case revErr != nil && !revRejected:
		errMsg := fmt.Sprintf("review failed (attempt %d/%d): %v", fresh.RetryCount+1, fresh.MaxRetries+1, revErr)
		if hasVerify && !verifyOK && strings.TrimSpace(verifyReport) != "" {
			errMsg += "; " + boundRunes(strings.TrimSpace(verifyReport), 180)
		}
		e.finishTask(fresh, "failed", revClean, errMsg)
		return
	}

	if hasVerify {
		// Reject stale or drifted results before allowing either pass or rework.
		endVer, vverErr := verifyExec.WorkspaceVersion(e.ctx, verifyTW.Path)
		endVer = strings.TrimSpace(endVer)
		if vverErr != nil || endVer == "" || endVer != verifyStartVer {
			msg := "review verify stale: workspace version drifted or could not be re-verified"
			if vverErr != nil {
				msg += ": " + vverErr.Error()
			}
			e.finishTask(fresh, "failed", revClean, msg)
			return
		}
		latest, lerr := e.sched.store.GetDagTask(sctx, e.graphID, fresh.ID)
		if lerr != nil {
			e.finishTask(fresh, "failed", revClean, "review join load task: "+lerr.Error())
			return
		}
		if latest.Status != "in_review" {
			return
		}
		if latest.RetryCount != expectedRetry || strings.TrimSpace(latest.ResultSHA) != expectedSHA {
			e.finishTask(fresh, "failed", revClean, fmt.Sprintf(
				"review result stale (expected sha=%s retry=%d, got sha=%s retry=%d)",
				shortSHA(expectedSHA), expectedRetry, shortSHA(latest.ResultSHA), latest.RetryCount))
			return
		}
		if !verifyOK && isVerifyInfraFailure(verifyReport) {
			errMsg := "review verify infra: " + boundRunes(strings.TrimSpace(verifyReport), 400)
			if revRejected && strings.TrimSpace(revClean) != "" {
				errMsg += "; review: " + boundRunes(strings.TrimSpace(revClean), 150)
			}
			e.finishTask(fresh, "failed", revClean, errMsg)
			return
		}
	}

	if !revRejected && verifyOK {
		combined := writeResult
		if strings.TrimSpace(revClean) != "" {
			combined = strings.TrimSpace(combined) + "\n\n[审查通过] " + strings.TrimSpace(revClean)
		}
		if hasVerify && strings.TrimSpace(verifyReport) != "" {
			label := "[后台验证通过]"
			if strings.Contains(verifyReport, "可选验证未通过") {
				label = "[后台验证（含可选失败，不阻断）]"
			}
			combined = strings.TrimSpace(combined) + "\n\n" + label + "\n" + boundRunes(strings.TrimSpace(verifyReport), dagReviewVerifyNoticeReportRunes)
		}
		e.finishTask(fresh, "succeeded", combined, "")
		return
	}

	var feedback string
	if !hasVerify {
		feedback = boundRunes(strings.TrimSpace(revClean), 1000)
		if feedback == "" {
			feedback = revErr.Error()
		}
	} else {
		var parts []string
		if revRejected {
			revText := boundRunes(strings.TrimSpace(revClean), 600)
			if revText == "" {
				revText = revErr.Error()
			}
			parts = append(parts, "[审查未通过]\n"+revText)
		}
		if !verifyOK {
			parts = append(parts, "[后台验证未通过]\n"+boundRunes(strings.TrimSpace(verifyReport), 600))
		} else if strings.Contains(verifyReport, "可选验证未通过") {
			parts = append(parts, "[后台验证（可选未通过，供参考）]\n"+boundRunes(strings.TrimSpace(verifyReport), 300))
		}
		feedback = boundRunes(strings.Join(parts, "\n\n"), 1000)
	}

	if fresh.RetryCount < fresh.MaxRetries {
		if rerr := e.sched.store.RequeueDagTaskForRework(sctx, e.graphID, fresh.ID, feedback); rerr != nil {
			if !isStoreConflict(rerr) {
				e.finishTask(fresh, "failed", revClean, fmt.Sprintf("requeue rework: %v", rerr))
			}
			return
		}
		e.progress.taskRequeued(fresh.ID)
		select {
		case e.finished <- struct{}{}:
		default:
		}
		return
	}

	if !hasVerify {
		e.finishTask(fresh, "failed", revClean, fmt.Sprintf("review failed (attempt %d/%d): %v", fresh.RetryCount+1, fresh.MaxRetries+1, revErr))
		return
	}
	e.finishTask(fresh, "failed", revClean, fmt.Sprintf("review/verify failed (attempt %d/%d): %s", fresh.RetryCount+1, fresh.MaxRetries+1, boundRunes(feedback, 400)))
}

func (e *dagEngine) resolveReviewerAgent(ctx context.Context, t store.DagTask) (store.Agent, error) {
	ref := strings.TrimSpace(t.ReviewerAgentID)
	if !strings.EqualFold(ref, "auto") {
		a, err := e.sched.store.GetAgent(ctx, ref)
		if err != nil {
			return store.Agent{}, err
		}
		if !a.Enabled {
			return store.Agent{}, fmt.Errorf("reviewer %s is disabled", a.Name)
		}
		return a, nil
	}
	enabled, err := e.sched.store.ListAgents(ctx, true)
	if err != nil {
		return store.Agent{}, err
	}
	routable := e.sched.dispatchableAgents(e.nodeID, enabled)
	var fallback store.Agent
	for _, a := range routable {
		if a.Mode != "plan" {
			continue
		}
		lowerID := strings.ToLower(a.ID)
		lowerName := strings.ToLower(a.Name)
		if strings.Contains(lowerID, "review") || strings.Contains(lowerName, "review") || strings.Contains(a.Name, "审查") {
			return a, nil
		}
		if a.ID != t.AgentID && fallback.ID == "" {
			fallback = a
		} else if fallback.ID == "" {
			fallback = a
		}
	}
	if fallback.ID != "" {
		return fallback, nil
	}
	return store.Agent{}, fmt.Errorf("no enabled plan-mode reviewer agent available on node %s", e.nodeID)
}

// prepareTaskWorktree resolves the thread workspace's committed HEAD as
// the fixed base and asks the task's node for a managed worktree. Write
// dependencies' task branches are merged in (declared order) so the
// task starts from a tree containing their artifacts; read dependencies
// contribute results via the prompt only. runID is the claiming run's
// unique id and is appended to the worktree TaskID: ReleaseTaskWorktree
// always keeps the generated branch, so a re-claimed attempt (conn-swap
// requeue, pause resume, engine restart) that reused the same name would
// fail `git worktree add -b`. Returns the worktree plus the
// node-local shared workspace path to use when the task degrades (empty
// when the task runs on the workspace node — th.WorkspacePath already
// applies). Returns ErrTaskWorktreeUnsupported when the
// workspace/node cannot isolate.
func (e *dagEngine) prepareTaskWorktree(t store.DagTask, taskNode, runID string) (*workspace.TaskWorktree, string, error) {
	s := e.sched
	ctx := e.ctx
	th, err := s.store.GetThread(ctx, e.threadID)
	if err != nil {
		return nil, "", err
	}
	exec, err := s.nodeExecutorFor(taskNode)
	if err != nil {
		return nil, "", err
	}

	parentWS := strings.TrimSpace(th.WorkspacePath)
	sharedWS := ""
	var mergeBranches []string
	var expectedHeads map[string]string
	crossNode := taskNode != e.nodeID
	if crossNode {
		// Resolve the base verdict BEFORE any remote side effects. An
		// inconclusive probe must reject the task outright: with an
		// empty BaseSHA the remote PrepareTaskWorktree would resolve
		// the REMOTE parent's HEAD and silently run a different
		// version than the graph's pinned base. Only a confirmed
		// verdict (git SHA or confirmed non-git) may proceed.
		if _, definitive := e.resolveBaseSHA(); !definitive {
			return nil, "", fmt.Errorf("cross-node task on %s: workspace base probe inconclusive, refusing to schedule", taskNode)
		}
		ch, err := s.store.GetChannel(ctx, th.ChannelID)
		if err != nil {
			return nil, "", err
		}
		parentWS, err = e.nodeWorkspace(ctx, taskNode, ch)
		if err != nil {
			return nil, "", err
		}
		sharedWS = parentWS
	} else {
		if parentWS == "" {
			return nil, "", workspace.ErrTaskWorktreeUnsupported
		}
		prevCP := parseDagTaskCheckpoint(t.PauseCheckpoint)
		if (t.RetryCount > 0 || prevCP.PauseCount > 0) && strings.TrimSpace(t.ResultSHA) != "" {
			// Rework or resume builds on top of the previous committed attempt SHA,
			// which already contains the graph base and all dependency merges.
			mergeBranches = nil
			expectedHeads = nil
		} else {
			mergeBranches, expectedHeads, err = e.dependencyMergeRefs(t)
			if err != nil {
				return nil, "", err
			}
		}
	}
	if parentWS == "" {
		return nil, "", workspace.ErrTaskWorktreeUnsupported
	}
	if crossNode && sharedWS == "" {
		// Defensive: nodeWorkspace guarantees a path, but never let a
		// degraded cross-node turn fall back to the hub-local path.
		return nil, "", fmt.Errorf("no node-local workspace on %s", taskNode)
	}

	prevCP := parseDagTaskCheckpoint(t.PauseCheckpoint)
	wtTaskID := t.ID
	baseSHA := e.ensureBaseSHA()
	switch {
	case t.RetryCount > 0 && prevCP.PauseCount > 0:
		wtTaskID = fmt.Sprintf("%s-try-%d-p%d", t.ID, t.RetryCount, prevCP.PauseCount)
	case t.RetryCount > 0:
		wtTaskID = fmt.Sprintf("%s-try-%d", t.ID, t.RetryCount)
	case prevCP.PauseCount > 0:
		wtTaskID = fmt.Sprintf("%s-p%d", t.ID, prevCP.PauseCount)
	}
	// The run id is unique per claim and survives engine restarts, so
	// every physical worktree recreation gets a distinct branch/path
	// even when retry/pause counters are unchanged by a requeue.
	wtTaskID = fmt.Sprintf("%s-%s", wtTaskID, runID)
	if (t.RetryCount > 0 || prevCP.PauseCount > 0) && !crossNode && strings.TrimSpace(t.ResultSHA) != "" {
		baseSHA = strings.TrimSpace(t.ResultSHA)
	}

	tw, err := exec.PrepareTaskWorktree(ctx, workspace.TaskWorktreeRequest{
		ParentWS:      parentWS,
		GraphID:       e.graphID,
		TaskID:        wtTaskID,
		BaseSHA:       baseSHA,
		MergeBranches: mergeBranches,
		ExpectedHeads: expectedHeads,
	})
	if err != nil {
		if crossNode {
			switch e.baseSHAState() {
			case baseProbeGit:
				// On a git-backed graph the pinned base SHA is the
				// contract: a cross-node task that cannot get an
				// isolated worktree at that commit must fail, never
				// degrade to a shared directory whose tree may not
				// contain the base.
				return nil, "", fmt.Errorf("cross-node task worktree on git-backed graph: %w", err)
			case baseProbeUnknown:
				// The probe could not reach a verdict — we cannot prove
				// the workspace is non-git, so degrading to a shared
				// dir risks an inconsistent tree. Fail explicitly.
				return nil, "", fmt.Errorf("cross-node task worktree: base SHA probe inconclusive, refusing degrade: %w", err)
			}
			// Confirmed non-git: degrade is allowed, but the override
			// MUST carry the node-local workspace path — returning an
			// empty sharedWS would make executeTask fall back to the
			// hub-local th.WorkspacePath on a foreign node.
			if sharedWS == "" {
				return nil, "", fmt.Errorf("cross-node task on %s has no node-local workspace path", taskNode)
			}
			return nil, sharedWS, err
		}
		return nil, "", err
	}
	return &tw, sharedWS, nil
}

// taskHasWriteDeps reports whether the task's dependency closure
// contains a write-access task, cached per graph. On a store read
// failure it answers true — restricting to the workspace node is the
// safe direction.
func (e *dagEngine) taskHasWriteDeps(t store.DagTask) bool {
	e.writeDepMu.Lock()
	defer e.writeDepMu.Unlock()
	if v, ok := e.writeDeps[t.ID]; ok {
		return v
	}
	v := true // conservative default until proven otherwise
	if _, tasks, err := e.sched.store.GetTaskGraphWithTasks(context.Background(), e.graphID); err == nil {
		view := &dag.Graph{}
		for _, dt := range tasks {
			deps, _ := store.DagTaskDeps(dt)
			view.Tasks = append(view.Tasks, dag.Task{ID: dt.ID, Access: dt.Access, Deps: deps})
		}
		v = view.HasTransitiveWriteDep(t.ID)
	}
	e.writeDeps[t.ID] = v
	return v
}

// canDegradeToShared reports whether a task may run in its node's shared
// workspace when worktree isolation is unavailable. Same-node tasks keep
// the P2-1 degrade; cross-node tasks may only degrade on CONFIRMED
// non-git workspaces — on a git-backed graph the pinned base SHA is the
// consistency contract and a foreign shared directory cannot prove it
// holds that commit, and an inconclusive probe must fail rather than
// risk an inconsistent tree.
func (e *dagEngine) canDegradeToShared(taskNode string) bool {
	if taskNode == e.nodeID {
		return true
	}
	return e.baseSHAState() == baseProbeNonGit
}

// Base-probe verdicts: a confirmed non-git workspace is the ONLY state
// that permits cross-node shared-dir degrade. baseProbeGit means the
// pinned BaseSHA is authoritative; baseProbeUnknown means the probe
// failed transiently (node unreachable, transport error) and callers
// must not treat "" as confirmed non-git.
const (
	baseProbeUnknown = iota
	baseProbeNonGit
	baseProbeGit
)

// baseSHAState reports whether the workspace is git-backed, confirmed
// non-git, or unknown — atomically with the probe itself.
func (e *dagEngine) baseSHAState() int {
	sha, definitive := e.resolveBaseSHA()
	if sha != "" {
		return baseProbeGit
	}
	if definitive {
		return baseProbeNonGit
	}
	return baseProbeUnknown
}

// nodeWorkspace returns the thread's workspace path ON the given foreign
// node, preparing it at most once per graph per node. Concurrent tasks
// on the same node share the singleflight result; Manager.Prepare is
// idempotent so a second graph for the same thread reuses the existing
// worktree rather than recreating it.
func (e *dagEngine) nodeWorkspace(ctx context.Context, taskNode string, ch store.Channel) (string, error) {
	e.nodeWSMu.Lock()
	defer e.nodeWSMu.Unlock()
	if p, ok := e.nodeWS[taskNode]; ok {
		return p, nil
	}
	exec, err := e.sched.nodeExecutorFor(taskNode)
	if err != nil {
		return "", err
	}
	prep, err := exec.PrepareWorkspace(ctx, e.threadID, ch)
	if err != nil {
		return "", fmt.Errorf("prepare task-node workspace: %w", err)
	}
	p := strings.TrimSpace(prep.WorkspacePath)
	if p == "" {
		return "", fmt.Errorf("node %s returned an empty workspace path", taskNode)
	}
	e.nodeWS[taskNode] = p
	return p, nil
}

// ensureBaseSHA resolves the graph's single fixed base commit — the
// parent workspace's committed HEAD — once, persists it on the graph
// row, and returns it for every task worktree request. An empty result
// means the workspace is not git-backed; tasks then degrade to the
// shared workspace as before. Resolution is retried by later tasks
// after transient failures.
func (e *dagEngine) ensureBaseSHA() string {
	sha, _ := e.resolveBaseSHA()
	return sha
}

// resolveBaseSHA probes the parent workspace's HEAD under baseMu and
// reports (sha, definitive): definitive=false means the probe could not
// reach a verdict (transient node/transport failure) and a later task
// may retry — callers must NOT treat "" as confirmed non-git.
func (e *dagEngine) resolveBaseSHA() (string, bool) {
	e.baseMu.Lock()
	defer e.baseMu.Unlock()
	if e.baseDone {
		return e.baseSHA, true
	}
	if g, err := e.sched.store.GetTaskGraph(context.Background(), e.graphID); err == nil &&
		strings.TrimSpace(g.BaseSHA) != "" {
		e.baseSHA = strings.TrimSpace(g.BaseSHA)
		e.baseDone = true
		return e.baseSHA, true
	}
	th, err := e.sched.store.GetThread(context.Background(), e.threadID)
	if err != nil {
		// A store read failure is inconclusive — never confirmed non-git.
		return "", false
	}
	if strings.TrimSpace(th.WorkspacePath) == "" {
		e.baseDone = true
		return "", true
	}
	exec, err := e.sched.nodeExecutorFor(e.nodeID)
	if err != nil {
		return "", false // transient: let a later task retry
	}
	res, err := exec.RunCommand(e.ctx, th.WorkspacePath, "git rev-parse HEAD", 30)
	if err != nil || res.TimedOut {
		// Transport failure or command timeout: inconclusive, retry on
		// the next task — a timeout is NOT a non-git verdict.
		return "", false
	}
	if res.ExitCode != 0 {
		e.baseDone = true // definitive answer: confirmed non-git
		return "", true
	}
	sha := strings.TrimSpace(strings.SplitN(res.OutputTail, "\n", 2)[0])
	if sha == "" {
		return "", false // exit 0 with no SHA cannot confirm the repo type
	}
	e.baseDone = true
	if err := e.sched.store.SetTaskGraphBaseSHA(context.Background(), e.graphID, sha); err != nil {
		e.sched.logger.Warn("dag graph base persist failed",
			"component", "scheduler", "graph_id", e.graphID,
			"err", logging.Redact(err.Error()))
	}
	e.baseSHA = sha
	return sha, true
}

// dependencyMergeRefs walks the task's transitive dependency closure and
// returns the merge branches (declaration order, deduplicated) plus the
// expected tip SHA recorded for each. Only succeeded write tasks with a
// committed branch contribute — read tasks pass results via the prompt.
// Store read failures propagate; on a git-backed graph (pinned base
// resolved) a succeeded write dependency without a recorded branch is
// an error — its artifacts would be silently missing from this task's
// tree. On non-git workspaces the whole graph degrades to the shared
// workspace, where deps are visible directly, so refs stay empty.
func (e *dagEngine) dependencyMergeRefs(t store.DagTask) ([]string, map[string]string, error) {
	_, tasks, err := e.sched.store.GetTaskGraphWithTasks(context.Background(), e.graphID)
	if err != nil {
		return nil, nil, fmt.Errorf("load graph tasks: %w", err)
	}
	gitBacked := e.ensureBaseSHA() != ""
	byID := make(map[string]store.DagTask, len(tasks))
	for _, dt := range tasks {
		byID[dt.ID] = dt
	}
	// Collect the reachable dependency set (any depth).
	reach := make(map[string]bool)
	stack := make([]string, 0, 8)
	if deps, derr := store.DagTaskDeps(t); derr == nil {
		stack = append(stack, deps...)
	}
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if reach[id] {
			continue
		}
		reach[id] = true
		if dt, ok := byID[id]; ok {
			if deps, derr := store.DagTaskDeps(dt); derr == nil {
				stack = append(stack, deps...)
			}
		}
	}
	var branches []string
	heads := make(map[string]string)
	for _, dt := range tasks { // declaration order = deterministic merge order
		if !reach[dt.ID] || dt.Access != "write" || dt.Status != "succeeded" {
			continue
		}
		if dt.TaskBranch == "" {
			if gitBacked {
				return nil, nil, fmt.Errorf("dependency %s succeeded without an isolated branch; artifacts unavailable", dt.ID)
			}
			continue
		}
		branches = append(branches, dt.TaskBranch)
		if dt.ResultSHA != "" {
			heads[dt.TaskBranch] = dt.ResultSHA
		}
	}
	return branches, heads, nil
}

// finishTaskWorktree commits a successful WRITE task's changes on its
// branch, records the artifact fields, and releases the worktree. Read
// tasks are never committed — unexpected modifications stay uncommitted
// and the kept worktree preserves them for humans. Commit or artifact
// persistence failures are returned so the task fails instead of
// reporting a result whose artifacts were never recorded; every
// preservation step degrades to "kept for humans", never dropped work.
func (e *dagEngine) finishTaskWorktree(t store.DagTask, tw *workspace.TaskWorktree, succeeded bool, taskNode string) error {
	s := e.sched
	ctx, cancel := e.remoteOpCtx()
	defer cancel()
	exec, err := s.nodeExecutorFor(taskNode)
	if err != nil {
		return fmt.Errorf("task worktree finish: %w", err)
	}
	switch {
	case succeeded && t.Access == "write":
		commitMsg := fmt.Sprintf("dag task %s (%s)", t.ID, t.AgentName)
		if s.gitCoAuthorEnabled(ctx) {
			commitMsg = workspace.EnsureCoAuthorTrailer(commitMsg)
		}
		commit, err := exec.CommitTaskWorktree(ctx, *tw, commitMsg)
		if err != nil {
			_ = s.store.SetDagTaskArtifacts(ctx, e.graphID, t.ID, "", "", "commit_failed")
			return fmt.Errorf("commit task worktree: %w", err)
		}
		if err := s.store.SetDagTaskArtifacts(ctx, e.graphID, t.ID,
			commit.SHA, commit.Summary, "pending"); err != nil {
			return fmt.Errorf("record task artifacts: %w", err)
		}
	case !succeeded:
		// Failed/cancelled turns may hold partial work — record that the
		// workspace was preserved untouched for recovery.
		_ = s.store.SetDagTaskArtifacts(ctx, e.graphID, t.ID, "", "", "preserved")
	}
	rel, err := exec.ReleaseTaskWorktree(ctx, *tw)
	if err != nil {
		s.logger.Warn("dag task worktree release failed",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
			"err", logging.Redact(err.Error()))
		return nil
	}
	if rel.Kept {
		s.logger.Info("dag task worktree kept for recovery",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID,
			"reason", rel.Reason, "path", tw.Path)
	}
	// A succeeded read task whose worktree was kept dirty modified files
	// it was not allowed to change — flag the anomaly instead of letting
	// it look like a clean read.
	if succeeded && t.Access == "read" {
		status := "none"
		if rel.Kept {
			status = "preserved"
		}
		_ = s.store.SetDagTaskArtifacts(ctx, e.graphID, t.ID, "", "", status)
	}
	return nil
}

// releaseUndeliveredTaskWorktree releases the attempt worktree for a turn
// that provably never reached the node. Unlike finishTaskWorktree it
// records no artifacts: the task keeps its committed baseline
// (ResultSHA/ChangeSummary) and recovery checkpoint so the next claim —
// a rework after review, a pause resume, or another conn-swap requeue —
// builds on the last real commit instead of silently restarting from the
// graph base. ReleaseTaskWorktree still refuses dirty trees and always
// keeps the generated branch.
func (e *dagEngine) releaseUndeliveredTaskWorktree(tw *workspace.TaskWorktree, taskNode string) {
	if tw == nil {
		return
	}
	exec, err := e.sched.nodeExecutorFor(taskNode)
	if err != nil {
		return
	}
	rctx, rcancel := e.remoteOpCtx()
	_, _ = exec.ReleaseTaskWorktree(rctx, *tw)
	rcancel()
}

// handleDagOutcomeUnknown freezes the parent thread exactly like the
// serial outcome_unknown path, then stops the engine: remaining tasks
// are cancelled by cancelGraph's bulk update and the graph never
// aggregates into a coordinator turn, so nothing auto-continues while
// the remote result is unverified.
func (e *dagEngine) handleDagOutcomeUnknown(runErr error, runID string) {
	s := e.sched
	ctx := context.Background()
	// The node-offline path may already have frozen this thread — only
	// notify once so operators don't see duplicate warnings.
	alreadyFrozen := false
	if cur, err := s.store.GetThread(ctx, e.threadID); err == nil && cur.Status == "outcome_unknown" {
		alreadyFrozen = true
	}
	// Attribute the freeze like the serial path: only an in-flight
	// disconnect (request written, conn dropped before the response)
	// makes it auto-resumable; a worker-side ambiguous outcome on a live
	// connection stays unattributed and keeps the manual path. The graph
	// id pins recovery to exactly this graph — no timestamp guessing.
	causeNode, lostConn := s.outcomeFreezeCause(runErr, "")
	cause, kind, ref := "", "", ""
	if causeNode != "" {
		cause = "node"
	}
	// A persisted 'online' verdict on the implicated run is
	// authoritative over the error chain: the worker answered on a live
	// connection before any disconnect, so this freeze is an online
	// anomaly — the marker must not claim disconnect proof the run
	// itself denies (the run-level scope guard would refuse the resume
	// anyway, but the marker should tell the truth).
	if runID != "" {
		if oc, _, _, oerr := s.store.RunOutcomeAttribution(ctx, runID); oerr == nil && oc == store.OutcomeCauseOnline {
			cause, causeNode, lostConn = store.OutcomeCauseOnline, "", ""
		}
	}
	if e.graphID != "" {
		kind, ref = "graphs", e.graphID
	}
	_ = s.store.MarkThreadOutcomeUnknown(ctx, e.threadID, cause, causeNode, lostConn, kind, ref)
	if th, err := s.store.GetThread(ctx, e.threadID); err == nil && !alreadyFrozen {
		if m := s.getMessenger(); m != nil {
			if causeNode != "" {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 任务图执行期间执行节点断线，任务结果未知（`outcome_unknown`），已暂停自动调度；执行节点恢复连接后将自动解除保护并唤醒派发者核对进度继续。也可发送 `!confirm`（标记已生效并继续）或 `!reset` 后重新派发，或在 WebUI 处理。错误：%v", runErr))
			} else {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 任务图执行期间出现「执行结果未知（`outcome_unknown`）」，未确认远端是否已执行完成。为避免重复执行副作用，已暂停自动调度；该状态不会因重连自动恢复，请核实远端进度后发送 `!confirm`（标记已生效并继续）或 `!reset` 后重新派发，或在 WebUI 处理。错误：%v", runErr))
			}
		}
	}
	e.markOutcomeUnknown()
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
	e.progress.taskTerminal(t.ID)
}

// executeTask runs the single runtime turn for a task and returns the
// result text. It never touches the parent thread's session, message
// cursor, or chain state.
//
// Store bookkeeping deliberately uses a detached context: once the
// engine is cancelled (stop/reset/shutdown/outcome_unknown) in-flight
// tasks must still record run/task terminal state, exactly like the
// serial path's post-turn writes.
func (e *dagEngine) executeTask(t store.DagTask, runID, wsOverride, taskNode string, prevCP store.DagTaskCheckpoint, timing dagTurnTiming, entries ...node.Executor) (string, string, error) {
	sessPrepStart := time.Now()
	mt := &turnMetrics{}
	mt.setQueue(timing.queueWait)
	s := e.sched
	ctx := e.ctx
	sctx := context.Background()

	th, err := s.store.GetThread(sctx, e.threadID)
	if err != nil {
		return "", "", err
	}
	ch, err := s.store.GetChannel(sctx, th.ChannelID)
	if err != nil {
		return "", "", err
	}
	agent, err := s.store.GetAgent(sctx, t.AgentID)
	if err != nil {
		return "", "", fmt.Errorf("agent %s: %w", t.AgentID, err)
	}
	if !agent.Enabled {
		return "", "", fmt.Errorf("agent %s is disabled", agent.Name)
	}

	// Turn budget: reserve one turn atomically (check+increment in a
	// single UPDATE) so concurrent frontier tasks can never overshoot
	// the thread budget. The reservation stands even if the turn later
	// fails or is cancelled — a possibly-delivered remote turn must
	// still count.
	budget := s.effectiveTurnBudget(sctx, th, ch)
	reservedTurns, ok, err := s.store.ReserveThreadTurn(sctx, th.ID, budget)
	if err != nil {
		return "", "", fmt.Errorf("reserve turn: %w", err)
	}
	if !ok {
		return "", "", fmt.Errorf("thread turn budget exhausted (%d/%d)", reservedTurns, budget)
	}
	turnsUsed := reservedTurns

	// The runtime must come from the executor entry the slot was granted
	// against — never re-resolved by node ID, which could silently land
	// the turn on a replacement connection. entries is empty only for
	// direct unit-test callers; the engine always passes the verified
	// entry (nil when no node manager exists).
	var entry node.Executor
	if len(entries) > 0 {
		entry = entries[0]
	}
	runtimeLookup := s.dagRuntimeLookup(entry)
	rt, ok := runtimeLookup(agent.Runtime)
	if !ok {
		return "", "", fmt.Errorf("node %s has no runtime %q", taskNode, agent.Runtime)
	}

	enabledAgents, err := s.store.ListAgents(sctx, true)
	if err != nil {
		return "", "", err
	}
	agentNames := make(map[string]string, len(enabledAgents))
	for _, a := range enabledAgents {
		agentNames[a.ID] = a.Name
	}
	routableAgents := filterAgentsByRuntimeAvailability(enabledAgents, func(runtimeID string) bool {
		_, exists := runtimeLookup(runtimeID)
		return exists
	})

	sysPrompt := prompt.AssembleSystemPromptWithOptions(agent, routableAgents, ch.ChannelPrompt, prompt.SystemPromptOptions{
		MaxConcurrentRuns: s.effectiveMaxConcurrent(sctx, taskNode),
	})
	fingerprint := strings.Join([]string{
		sysPrompt, agent.Runtime, taskNode, th.WorkspacePath,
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
	coAuthorEnabled := s.gitCoAuthorEnabled(sctx)
	// Session ensure/resume runs on the engine context: pause, stop,
	// supersede and shutdown must abort a wedged remote ensure instead of
	// pinning the task goroutine (and therefore engine drain) forever. The
	// same per-turn budget bounds it during normal running.
	sessCtx := runtime.WithGitCoAuthorEnabled(ctx, coAuthorEnabled)
	if ensureTimeout := s.effectiveTurnTimeout(sctx); ensureTimeout > 0 {
		var cancelEnsure context.CancelFunc
		sessCtx, cancelEnsure = context.WithTimeout(sessCtx, ensureTimeout)
		defer cancelEnsure()
	}
	candidateSID := ""
	if sessErr == nil && sess.RuntimeSessionID != "" {
		candidateSID = sess.RuntimeSessionID
	} else if strings.TrimSpace(prevCP.SessionID) != "" {
		candidateSID = strings.TrimSpace(prevCP.SessionID)
	}
	canResume := false
	sessEnsureStart := time.Now()
	if candidateSID != "" {
		if resumer, ok := rt.(runtime.SessionResumer); ok {
			canResume = true
			if sessionPrepareEvalHook != nil {
				sessionPrepareEvalHook()
			}
			if resumed, rErr := resumer.ResumeSession(sessCtx, candidateSID, agent, rtThread, sysPrompt); rErr == nil && resumed != "" {
				runtimeSID = resumed
				needEnsure = false
			}
		}
	}
	if needEnsure {
		if sessionPrepareEvalHook != nil {
			sessionPrepareEvalHook()
		}
		sid, err := rt.EnsureSession(sessCtx, agent, rtThread, sysPrompt)
		if err != nil {
			// Session preparation is pre-delivery: the run_turn was
			// never dispatched, so the reservation provably bought no
			// turn delivery. The refund is decoupled from ctx liveness
			// and requeueability — a hard pause or cancel that killed
			// the engine context mid-prepare must not leak the
			// reservation either — and always runs on the detached
			// store context. Only a live engine may requeue.
			if turnSessionConnInvalid(err) || ctx.Err() != nil {
				_ = s.store.RefundThreadTurn(sctx, th.ID)
			}
			if ctx.Err() == nil && turnSessionConnInvalid(err) {
				return "", "", fmt.Errorf("%w: %w", errDagTurnUnsent, err)
			}
			return "", "", fmt.Errorf("ensure session: %w", err)
		}
		runtimeSID = sid
	}
	sessionEnsureDur := time.Since(sessEnsureStart)

	promptBuildStart := time.Now()
	depResults, err := e.dependencyResults(t)
	if err != nil {
		return "", runtimeSID, err
	}
	turnPrompt, err := e.buildTaskPrompt(sctx, th, ch, t, depResults, turnsUsed, budget, agentNames)
	if err != nil {
		return "", runtimeSID, err
	}
	promptBuildDur := time.Since(promptBuildStart)

	contextPath := "incremental"
	rebuildReason := ""
	if needEnsure {
		contextPath = "rebuild"
		switch {
		case candidateSID == "":
			rebuildReason = "new_session"
		case !canResume:
			rebuildReason = "resume_unsupported"
		default:
			rebuildReason = "resume_failed"
		}
	}
	setDagContextMetrics(mt, sysPrompt, turnPrompt, contextPath, rebuildReason)

	startedAt := time.Now()
	sessionPrepDur := startedAt.Sub(sessPrepStart)
	mt.setPrepare(timing.wsPrepDur + sessionPrepDur)
	logw := newRunLogWriter(s.logDir, runID, th, agent, 0, false, startedAt, s.logger)
	defer logw.close()
	if err := s.store.CreateRun(sctx, store.Run{
		ID:        runID,
		ThreadID:  th.ID,
		AgentID:   agent.ID,
		Status:    "running",
		StartedAt: startedAt.Unix(),
		LogPath:   logw.path,
	}); err != nil {
		return "", runtimeSID, fmt.Errorf("record run: %w", err)
	}
	if err := s.store.SetDagTaskRunID(sctx, e.graphID, t.ID, runID); err != nil && !isStoreConflict(err) {
		s.logger.Warn("dag task run_id link failed",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID, "run_id", runID,
			"err", logging.Redact(err.Error()))
	}

	// Per-turn timeout mirrors runRuntimeWithProgress; expiry cancels the
	// runtime session so remote work does not linger.
	turnProg := e.progress.beginTurn(t.ID, agent.Name, false)
	defer turnProg.close()
	defer e.setTaskApprovalWait(runID, false)
	var turnDone atomic.Bool
	delivery := e.beginTurnDelivery(t.ID)
	turnCtx := runtime.WithTurnMeta(ctx, runtime.TurnMeta{
		RunID:              runID,
		ThreadID:           th.ID,
		GitCoAuthorEnabled: &coAuthorEnabled,
		OnMCPPrepare:       mt.setMCP,
		TurnDelivery:       delivery,
		PreDispatch:        preRunTurnPreDispatchHook,
		IsBypass: func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			if tc := s.threads[e.threadID]; tc != nil {
				return tc.bypassApproval
			}
			return false
		},
		BypassState: func() (bool, uint64) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if tc := s.threads[e.threadID]; tc != nil {
				return tc.bypassApproval, tc.bypassSeq
			}
			return false, 0
		},
		OnApprovalWait: func(waiting bool) {
			if turnDone.Load() {
				return
			}
			mt.onApprovalWait(waiting, time.Now())
			e.setTaskApprovalWait(runID, waiting)
			turnProg.setApproval(waiting)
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
	if turnTimeout := s.effectiveTurnTimeout(sctx); turnTimeout > 0 {
		turnCtx, cancelTurn = context.WithTimeout(turnCtx, turnTimeout)
	}
	var evStats dagTurnEvents
	var runStart time.Time
	onEvent := func(ev runtime.Event) {
		logw.event(ev)
		now := time.Now()
		if ev.Kind == "text" {
			mt.markFirstEvent(now, runStart)
		}
		evStats.record(ev, now, runStart)
		turnProg.onEvent(ev)
	}
	runStart = time.Now()
	// Structured verdict: a worker-attested outcome_unknown on a live
	// connection persists the 'online' human-confirmation verdict the
	// moment the response is read — before RunTurn returns, before
	// cancelTurn/rt.Cancel cleanup and before the finalize write — so a
	// crash in that window still leaves the protection on the run row.
	verdict := &runTurnVerdictState{}
	turnCtx = node.WithRunTurnVerdict(turnCtx, s.watchRunTurnVerdict(runID, verdict))
	if preRunTurnEvalHook != nil {
		preRunTurnEvalHook()
	}
	reply, runErr := rt.RunTurn(turnCtx, runtimeSID, turnPrompt, onEvent)
	turnDone.Store(true)
	e.setTaskApprovalWait(runID, false)
	e.endTurnDelivery(t.ID)
	cancelTurn()
	// Single end timestamp for duration_ms, runtime_ms and approval-wait close.
	runEnd := time.Now()
	durationMs := runEnd.Sub(startedAt).Milliseconds()
	mt.setRuntime(runEnd.Sub(startedAt))
	mt.closeApprovalWait(runEnd)
	onlineAnomaly := false
	finalizeRun := func(runStatus, errMsg string) {
		logw.finish(runStatus, errMsg, durationMs)
		logw.close()
		rc := store.RunCompletion{
			ID: runID, ThreadID: th.ID, Status: runStatus, Action: "dag_task",
			ErrMsg: errMsg, EndedAt: runEnd.Unix(), DurationMs: durationMs,
		}
		if runStatus == "outcome_unknown" {
			// Persist the same freeze proof the serial path records
			// atomically with the terminal status: an in-flight
			// disconnect is auto-resumable, a worker-side ambiguous
			// outcome stays unattributed for the manual path. The
			// startup audit and the auto-resume scope guard read
			// these columns back after a crash. OutcomeExplicit makes
			// the verdict final: if the node-offline callback stamped
			// 'node' on this still-running row in the window between
			// the worker's online outcome_unknown response and this
			// commit, an unattributed verdict must overwrite it —
			// preserve-on-empty would resurrect the wrong proof.
			if onlineAnomaly {
				// The worker answered on a live connection: 'online'
				// requires human confirmation and is never
				// auto-resumable — even when the pre-finalize mark
				// failed, this write is the second chance and
				// completeRunTx keeps an earlier 'online' sticky.
				rc.OutcomeCause = store.OutcomeCauseOnline
			} else {
				causeNode, lostConn := s.outcomeFreezeCause(runErr, taskNode)
				rc.OutcomeNode, rc.OutcomeLostConn = causeNode, lostConn
				if causeNode != "" {
					rc.OutcomeCause = "node"
				}
			}
			rc.OutcomeExplicit = true
		}
		_ = s.store.CompleteRunDetailed(sctx, rc)
		snap := mt.snapshot()
		_ = s.store.SetRunMetrics(sctx, runID, snap)
		s.logDagRunFinished("dag_task", th.ID, e.graphID, t.ID, runID, agent, taskNode,
			runStatus, durationMs, ctx.Err() != nil, e.isPausing(), errMsg,
			timing, sessionPrepDur, sessionEnsureDur, promptBuildDur, snap, evStats.snapshot())
	}

	if runErr != nil {
		// The verdict callback already persisted 'online' at response
		// time; this retries a failed write BEFORE rt.Cancel and the
		// finalize below, so the protection lands ahead of every
		// cleanup and terminal write. The structured verdict — not the
		// surfaced error — decides whether this is a trusted online
		// anomaly: a turn timeout or a bounded-delivery expiry must not
		// downgrade it to 'failed'.
		onlineAnomaly = s.turnOnlineAnomaly(runID, verdict, runErr)
		_ = rt.Cancel(runtimeSID)
		runStatus := "failed"
		if (isOutcomeUnknown(runErr) || onlineAnomaly) && (ctx.Err() == nil || e.isPausing()) {
			runStatus = "outcome_unknown"
		} else if e.isPausing() {
			runStatus = "interrupted"
			// Persist the runtime session so resume can reattach when supported.
			if runtimeSID != "" {
				_ = s.store.UpsertSession(sctx, store.Session{
					AgentID:          agent.ID,
					ThreadID:         scope,
					RuntimeSessionID: runtimeSID,
					PromptHash:       pHash,
					LastSeenMsgID:    0,
				})
			}
		}
		effErr := runErr
		if runStatus == "outcome_unknown" && onlineAnomaly {
			// The trusted anomaly always supplies its own attested
			// text — even when the surfaced error already reads
			// outcome_unknown — so task/thread terminal state agrees
			// with the run's structured judgment.
			effErr = verdict.anomalyError(runErr)
		}
		finalizeRun(runStatus, effErr.Error())
		// node.ErrTurnNotSent proves the run_turn request never reached
		// the wire, so the turn produced no remote side effects: the
		// reservation is refunded exactly once and — only while the
		// engine context is still live AND the not-sent verdict was
		// caused by connection loss rather than the turn's own
		// deadline/cancel — the claim can safely requeue, the same
		// contract the serial path applies. The cause is read from
		// runErr's wrap chain (dagNotSentConnCaused), never from
		// turnCtx.Err() sampled after RunTurn returns: a deadline
		// landing in the return window must not reclassify a
		// disconnect the node already reported, while a send genuinely
		// killed by the turn deadline keeps the normal "runtime turn"
		// failure path with the deadline cause preserved in the wrap
		// chain — requeueing that would loop claim→timeout→requeue
		// forever. The refund is decoupled from ctx liveness: a hard
		// pause or cancel that killed the engine context mid-flight
		// must not leak the reservation either. Every possibly-delivered
		// outcome keeps its existing freeze/failure handling below.
		if errors.Is(runErr, node.ErrTurnNotSent) {
			_ = s.store.RefundThreadTurn(sctx, th.ID)
			if ctx.Err() == nil && dagNotSentConnCaused(runErr) {
				return reply, runtimeSID, fmt.Errorf("%w: %w", errDagTurnUnsent, runErr)
			}
		}
		return reply, runtimeSID, fmt.Errorf("runtime turn: %w", effErr)
	}
	// Action blocks are protocol for the serial chain; inside a task they
	// carry no scheduling meaning — strip them and keep the result text.
	clean, _, _, _ := prompt.ParseAction(reply)
	if strings.TrimSpace(clean) == "" {
		clean = reply
	}
	if reason, failed := parseTaskFailureMarker(clean); failed {
		finalizeRun("failed", "TASK_FAILED: "+reason)
		return clean, runtimeSID, fmt.Errorf("%w: %s", errTaskReportedFailure, reason)
	}
	finalizeRun("done", "")

	// Persist the task-scoped session for forensics; tasks are one-shot so
	// LastSeenMsgID stays 0 — the task prompt is self-contained.
	_ = s.store.UpsertSession(sctx, store.Session{
		AgentID:          agent.ID,
		ThreadID:         scope,
		RuntimeSessionID: runtimeSID,
		PromptHash:       pHash,
		LastSeenMsgID:    0,
	})

	return clean, runtimeSID, nil
}

func (e *dagEngine) executeReviewTurn(t store.DagTask, reviewer store.Agent, writeResult, wsOverride, taskNode string, timing dagTurnTiming) (string, error) {
	return e.executeReviewTurnWithVerify(t, reviewer, writeResult, wsOverride, taskNode, timing, nil, nil)
}

func (e *dagEngine) executeReviewTurnWithVerify(t store.DagTask, reviewer store.Agent, writeResult, wsOverride, taskNode string, timing dagTurnTiming, verifyNotice *dagReviewVerifyNotice, entry node.Executor) (string, error) {
	sessPrepStart := time.Now()
	mt := &turnMetrics{}
	mt.setQueue(timing.queueWait)
	s := e.sched
	ctx := e.ctx
	sctx := context.Background()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	th, err := s.store.GetThread(sctx, e.threadID)
	if err != nil {
		return "", fmt.Errorf("load thread: %w", err)
	}
	ch, err := s.store.GetChannel(sctx, th.ChannelID)
	if err != nil {
		return "", fmt.Errorf("load channel: %w", err)
	}
	if !reviewer.Enabled {
		return "", fmt.Errorf("reviewer %s is disabled", reviewer.Name)
	}

	budget := s.effectiveTurnBudget(sctx, th, ch)
	reservedTurns, ok, err := s.store.ReserveThreadTurn(sctx, th.ID, budget)
	if err != nil {
		return "", fmt.Errorf("reserve turn: %w", err)
	}
	if !ok {
		return "", fmt.Errorf("thread turn budget exhausted (%d/%d)", reservedTurns, budget)
	}

	// Same connection-generation contract as the write turn: the runtime
	// comes from the slot-verified entry, never a fresh node-ID lookup.
	runtimeLookup := s.dagRuntimeLookup(entry)
	rt, ok := runtimeLookup(reviewer.Runtime)
	if !ok {
		return "", fmt.Errorf("node %s has no runtime %q", taskNode, reviewer.Runtime)
	}
	enabledAgents, err := s.store.ListAgents(sctx, true)
	if err != nil {
		return "", err
	}
	routableAgents := filterAgentsByRuntimeAvailability(enabledAgents, func(runtimeID string) bool {
		_, exists := runtimeLookup(runtimeID)
		return exists
	})
	sysPrompt := prompt.AssembleSystemPromptWithOptions(reviewer, routableAgents, ch.ChannelPrompt, prompt.SystemPromptOptions{
		MaxConcurrentRuns: s.effectiveMaxConcurrent(sctx, taskNode),
	})

	scope := dagSessionScope(e.threadID, e.graphID, fmt.Sprintf("%s-rev-%d", t.ID, t.RetryCount))
	rtThread := th
	rtThread.ID = scope
	if wsOverride != "" {
		rtThread.WorkspacePath = wsOverride
	}
	coAuthorEnabled := s.gitCoAuthorEnabled(sctx)
	// Review session ensure runs on the engine context with the per-turn
	// budget — same drain guarantee as the write turn.
	revSessCtx := runtime.WithGitCoAuthorEnabled(ctx, coAuthorEnabled)
	if ensureTimeout := s.effectiveTurnTimeout(sctx); ensureTimeout > 0 {
		var cancelEnsure context.CancelFunc
		revSessCtx, cancelEnsure = context.WithTimeout(revSessCtx, ensureTimeout)
		defer cancelEnsure()
	}
	sessEnsureStart := time.Now()
	if sessionPrepareEvalHook != nil {
		sessionPrepareEvalHook()
	}
	runtimeSID, err := rt.EnsureSession(revSessCtx, reviewer, rtThread, sysPrompt)
	if err != nil {
		// Same pre-delivery contract as the write turn: session
		// preparation dying on a lost connection means the review
		// turn was never dispatched, so the in_review claim can
		// safely requeue instead of failing a committed write phase.
		// The reservation is refunded — nothing was delivered — and
		// the refund is decoupled from ctx liveness exactly like the
		// write path: pause/cancel mid-prepare must not leak it.
		if turnSessionConnInvalid(err) || ctx.Err() != nil {
			_ = s.store.RefundThreadTurn(sctx, th.ID)
		}
		if ctx.Err() == nil && turnSessionConnInvalid(err) {
			return "", fmt.Errorf("%w: %w", errDagTurnUnsent, err)
		}
		return "", fmt.Errorf("ensure review session: %w", err)
	}
	sessionEnsureDur := time.Since(sessEnsureStart)

	promptBuildStart := time.Now()
	reviewPrompt := e.buildTaskReviewPromptWithVerify(ctx, th, t, writeResult, wsOverride, taskNode, reservedTurns, budget, verifyNotice)
	promptBuildDur := time.Since(promptBuildStart)

	setDagContextMetrics(mt, sysPrompt, reviewPrompt, "rebuild", "new_session")

	runID := nextRunID()
	startedAt := time.Now()
	sessionPrepDur := startedAt.Sub(sessPrepStart)
	mt.setPrepare(timing.wsPrepDur + sessionPrepDur)
	logw := newRunLogWriter(s.logDir, runID, th, reviewer, 0, false, startedAt, s.logger)
	defer logw.close()
	if err := s.store.CreateRun(sctx, store.Run{
		ID:        runID,
		ThreadID:  th.ID,
		AgentID:   reviewer.ID,
		Status:    "running",
		StartedAt: startedAt.Unix(),
		LogPath:   logw.path,
	}); err != nil {
		return "", fmt.Errorf("record review run: %w", err)
	}
	if err := s.store.SetDagTaskRunID(sctx, e.graphID, t.ID, runID); err != nil && !isStoreConflict(err) {
		s.logger.Warn("dag review run_id link failed",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID, "run_id", runID,
			"err", logging.Redact(err.Error()))
	}

	turnProg := e.progress.beginTurn(t.ID, reviewer.Name, true)
	defer turnProg.close()
	defer e.setTaskApprovalWait(runID, false)
	var turnDone atomic.Bool
	delivery := e.beginTurnDelivery(t.ID)
	turnCtx := runtime.WithTurnMeta(ctx, runtime.TurnMeta{
		RunID:              runID,
		ThreadID:           th.ID,
		GitCoAuthorEnabled: &coAuthorEnabled,
		OnMCPPrepare:       mt.setMCP,
		TurnDelivery:       delivery,
		PreDispatch:        preRunTurnPreDispatchHook,
		OnApprovalWait: func(waiting bool) {
			if turnDone.Load() {
				return
			}
			mt.onApprovalWait(waiting, time.Now())
			e.setTaskApprovalWait(runID, waiting)
			turnProg.setApproval(waiting)
			if waiting {
				s.logger.Info("dag review run waiting for approval",
					"component", "scheduler",
					"thread_id", th.ID,
					"run_id", runID,
					"task_id", t.ID,
					"agent_id", reviewer.ID,
				)
				_ = s.store.UpdateRunStatus(sctx, runID, "waiting_approval", 0)
			} else {
				_ = s.store.UpdateRunStatus(sctx, runID, "running", 0)
			}
		},
	})
	cancelTurn := context.CancelFunc(func() {})
	if turnTimeout := s.effectiveTurnTimeout(sctx); turnTimeout > 0 {
		turnCtx, cancelTurn = context.WithTimeout(turnCtx, turnTimeout)
	}
	var evStats dagTurnEvents
	var runStart time.Time
	onEvent := func(ev runtime.Event) {
		logw.event(ev)
		now := time.Now()
		if ev.Kind == "text" {
			mt.markFirstEvent(now, runStart)
		}
		evStats.record(ev, now, runStart)
		turnProg.onEvent(ev)
	}
	runStart = time.Now()
	// Same structured verdict as the task turn: an online-attested
	// outcome_unknown persists 'online' before RunTurn returns and
	// before cancel/finalize, for review turns too.
	verdict := &runTurnVerdictState{}
	turnCtx = node.WithRunTurnVerdict(turnCtx, s.watchRunTurnVerdict(runID, verdict))
	if preRunTurnEvalHook != nil {
		preRunTurnEvalHook()
	}
	reply, runErr := rt.RunTurn(turnCtx, runtimeSID, reviewPrompt, onEvent)
	turnDone.Store(true)
	e.setTaskApprovalWait(runID, false)
	e.endTurnDelivery(t.ID)
	cancelTurn()
	// Single end timestamp for duration_ms, runtime_ms and approval-wait close.
	runEnd := time.Now()
	durationMs := runEnd.Sub(startedAt).Milliseconds()
	mt.setRuntime(runEnd.Sub(startedAt))
	mt.closeApprovalWait(runEnd)
	onlineAnomaly := false
	finalizeRun := func(runStatus, errMsg string) {
		logw.finish(runStatus, errMsg, durationMs)
		logw.close()
		rc := store.RunCompletion{
			ID: runID, ThreadID: th.ID, Status: runStatus, Action: "dag_review",
			ErrMsg: errMsg, EndedAt: runEnd.Unix(), DurationMs: durationMs,
		}
		if runStatus == "outcome_unknown" {
			// Same freeze proof as the task turn: the startup audit
			// and auto-resume scope guard distinguish disconnect
			// interruptions from online anomalies by these columns.
			// OutcomeExplicit keeps an unattributed verdict from
			// inheriting a racing offline callback's 'node' stamp.
			if onlineAnomaly {
				rc.OutcomeCause = store.OutcomeCauseOnline
			} else {
				causeNode, lostConn := s.outcomeFreezeCause(runErr, taskNode)
				rc.OutcomeNode, rc.OutcomeLostConn = causeNode, lostConn
				if causeNode != "" {
					rc.OutcomeCause = "node"
				}
			}
			rc.OutcomeExplicit = true
		}
		_ = s.store.CompleteRunDetailed(sctx, rc)
		snap := mt.snapshot()
		_ = s.store.SetRunMetrics(sctx, runID, snap)
		s.logDagRunFinished("dag_review", th.ID, e.graphID, t.ID, runID, reviewer, taskNode,
			runStatus, durationMs, ctx.Err() != nil, e.isPausing(), errMsg,
			timing, sessionPrepDur, sessionEnsureDur, promptBuildDur, snap, evStats.snapshot())
	}

	if runErr != nil {
		// Persist-before-cancel, same as the task turn: retry a failed
		// 'online' mark before rt.Cancel and the finalize write. The
		// structured verdict decides the anomaly — a turn timeout or a
		// bounded-delivery expiry must not downgrade it to 'failed'.
		onlineAnomaly = s.turnOnlineAnomaly(runID, verdict, runErr)
		_ = rt.Cancel(runtimeSID)
		runStatus := "failed"
		if (isOutcomeUnknown(runErr) || onlineAnomaly) && (ctx.Err() == nil || e.isPausing()) {
			runStatus = "outcome_unknown"
		} else if e.isPausing() {
			runStatus = "interrupted"
		}
		effErr := runErr
		if runStatus == "outcome_unknown" && onlineAnomaly {
			effErr = verdict.anomalyError(runErr)
		}
		finalizeRun(runStatus, effErr.Error())
		// Same provably-undelivered contract as the write turn:
		// node.ErrTurnNotSent requeues on a live engine and always
		// refunds the reservation — the refund is decoupled from ctx
		// liveness so a pause/cancel mid-flight cannot leak it. The
		// requeue additionally requires the not-sent verdict to have
		// been caused by connection loss (read from runErr's wrap
		// chain, never from turnCtx.Err() after RunTurn returns): a
		// turn whose own deadline killed the pre-send write is a
		// timeout, not a recoverable connection failure, and must
		// fail through the normal path instead of requeueing forever —
		// while a disconnect already reported by the node stays
		// requeueable even when the turn deadline lands in the return
		// window. Every possibly-delivered outcome keeps the
		// outcome_unknown freeze below.
		if errors.Is(runErr, node.ErrTurnNotSent) {
			_ = s.store.RefundThreadTurn(sctx, th.ID)
			if ctx.Err() == nil && dagNotSentConnCaused(runErr) {
				return "", fmt.Errorf("%w: %w", errDagTurnUnsent, runErr)
			}
		}
		return "", fmt.Errorf("review turn: %w", effErr)
	}
	clean, _, _, _ := prompt.ParseAction(reply)
	if strings.TrimSpace(clean) == "" {
		clean = reply
	}
	if reason, failed := parseTaskFailureMarker(clean); failed {
		finalizeRun("failed", "TASK_FAILED: "+reason)
		return clean, fmt.Errorf("%w: %s", errTaskReportedFailure, reason)
	}
	finalizeRun("done", "")
	return clean, nil
}

// claimDagTaskAgentAndNode resolves the executing agent (picking the least-busy
// capable candidate when the task carries an agent pool) and atomically claims
// both agent and execution node under assignMu.
func (e *dagEngine) claimDagTaskAgentAndNode(ctx context.Context, th store.Thread, t store.DagTask, hasWriteDeps bool) (store.Agent, dagAssignment, store.DagTask, error) {
	cp := parseDagTaskCheckpoint(t.PauseCheckpoint)
	// A persisted in_review continuation routes straight into
	// runTaskReview — the pool claimant runs NO turn, so the resolved
	// reviewer owns the upcoming execution and its runtime is what the
	// node must advertise. Judging capability by each candidate's own
	// runtime would reject a claim the reviewer can serve (e.g. a
	// plan-only member whose runtime the node does not advertise once
	// the write-capable members are disabled). Genuine rework or an
	// interrupted write still executes on the claimant, so those keep
	// per-candidate capability checks — "真正返工禁止 plan 执行" is
	// enforced by writeTurnPending below, unchanged.
	reviewContinuation := cp.Phase == "in_review" && strings.TrimSpace(t.ReviewerAgentID) != ""
	var reviewAgent store.Agent
	if reviewContinuation {
		var rerr error
		reviewAgent, rerr = e.resolveReviewerAgent(ctx, t)
		if rerr != nil {
			return store.Agent{}, dagAssignment{}, t, fmt.Errorf("resolve in_review reviewer: %w", rerr)
		}
	}
	// capabilityAgent picks whose runtime gates node selection for this
	// claim: the reviewer when the claim will only run the review turn
	// (write-committed in_review continuation), the claimant otherwise.
	capabilityAgent := func(cand store.Agent, access string) store.Agent {
		if reviewContinuation && access == "write" {
			return reviewAgent
		}
		return cand
	}

	pool, perr := store.DagTaskAgentPool(t)
	if perr != nil || len(pool) == 0 {
		agent, err := e.sched.store.GetAgent(ctx, t.AgentID)
		if err != nil {
			return store.Agent{}, dagAssignment{}, t, fmt.Errorf("load agent: %w", err)
		}
		assign, err := e.sched.assignDagTaskNode(ctx, th, t, capabilityAgent(agent, t.Access), hasWriteDeps)
		if err != nil {
			return store.Agent{}, dagAssignment{}, t, err
		}
		if err := e.sched.store.ClaimDagTaskNode(ctx, e.graphID, t.ID, assign.nodeID, assign.reason, assign.snapshot); err != nil {
			return store.Agent{}, dagAssignment{}, t, err
		}
		return agent, assign, t, nil
	}

	graphTasks, _ := e.sched.store.ListDagTasks(ctx, e.graphID)
	activeByAgent := make(map[string]int, len(pool))
	for _, gt := range graphTasks {
		if gt.ID == t.ID || gt.AgentID == "" {
			continue
		}
		switch gt.Status {
		case "assigned", "running", "in_review":
			activeByAgent[gt.AgentID]++
		}
	}
	nodeSlots := make(map[string]int)
	if cands, _, err := e.sched.dagNodeCandidates(ctx); err == nil {
		for _, c := range cands {
			nodeSlots[c.info.ID] = c.activeSlot
		}
	}

	// A task whose persisted state proves write-phase work is already
	// owed must keep write access on re-claim: downgrading it to "read"
	// for a plan-mode candidate would route runTask past the review
	// branch — skipping the pending review and replaying committed
	// write work. Only fresh claims let the pool negotiate access by
	// agent mode.
	writeCommitted := dagTaskWriteCommitted(t)
	// writeTurnPending is stricter than writeCommitted: it reports
	// whether THIS re-claim will itself execute a write turn — review
	// rework or an interrupted write phase resuming — which only
	// write-capable agents may run, so plan candidates are skipped
	// entirely rather than winning the claim and running write work
	// under read-only permissions. The decision keys on the task's
	// persisted Access and checkpoint phase rather than
	// ReviewFeedback alone: review_feedback is never cleared, so it
	// still holds the rejected round's notes while the task sits
	// "in_review" — but that checkpoint proves the write phase already
	// committed and only review remains, so plan candidates stay
	// eligible there and keep write access via writeCommitted. A
	// "running" checkpoint only owes a write turn when Access is
	// "write"; on a read task it is an interrupted read turn plan
	// candidates may resume. Real rework (feedback, no committed
	// checkpoint) or an interrupted write still excludes plan.
	writeTurnPending := false
	if cp.Phase != "in_review" && t.Access == "write" {
		writeTurnPending = strings.TrimSpace(t.ReviewFeedback) != "" || cp.Phase != ""
	}
	var bestAgent store.Agent
	var bestAssign dagAssignment
	var bestTask store.DagTask
	bestActiveAgent := 1 << 30
	bestNodeSlot := 1 << 30
	found := false
	sawPaused := false
	sawOffline := false
	var lastErr error

	for _, candID := range pool {
		candAgent, err := e.sched.store.GetAgent(ctx, candID)
		if err != nil || !candAgent.Enabled {
			if err != nil {
				lastErr = err
			}
			continue
		}
		candTask := t
		candTask.Access = "write"
		if candAgent.Mode == "plan" {
			if writeTurnPending {
				continue
			}
			if !writeCommitted {
				candTask.Access = "read"
			}
		}
		assign, aerr := e.sched.assignDagTaskNode(ctx, th, candTask, capabilityAgent(candAgent, candTask.Access), hasWriteDeps)
		if aerr != nil {
			if errors.Is(aerr, errNodePaused) {
				sawPaused = true
			}
			if errors.Is(aerr, errNodeOffline) {
				sawOffline = true
			}
			lastErr = aerr
			continue
		}
		agLoad := activeByAgent[candAgent.ID]
		ndLoad := nodeSlots[assign.nodeID]
		if !found || agLoad < bestActiveAgent || (agLoad == bestActiveAgent && ndLoad < bestNodeSlot) {
			bestAgent = candAgent
			bestAssign = assign
			bestTask = candTask
			bestTask.AgentID = candAgent.ID
			bestTask.AgentName = candAgent.Name
			bestActiveAgent = agLoad
			bestNodeSlot = ndLoad
			found = true
		}
	}
	if !found {
		if sawPaused {
			return store.Agent{}, dagAssignment{}, t, fmt.Errorf("%w: no unpaused pool agent", errNodePaused)
		}
		if sawOffline {
			return store.Agent{}, dagAssignment{}, t, fmt.Errorf("%w: no pool agent reachable on an online node", errNodeOffline)
		}
		if lastErr != nil {
			return store.Agent{}, dagAssignment{}, t, lastErr
		}
		return store.Agent{}, dagAssignment{}, t, fmt.Errorf("no enabled pool agent available")
	}

	if err := e.sched.store.ClaimDagTaskAgent(ctx, e.graphID, t.ID, bestAgent.ID, bestAgent.Name, bestTask.Access); err != nil {
		return store.Agent{}, dagAssignment{}, t, err
	}
	if err := e.sched.store.ClaimDagTaskNode(ctx, e.graphID, t.ID, bestAssign.nodeID, bestAssign.reason, bestAssign.snapshot); err != nil {
		return store.Agent{}, dagAssignment{}, t, err
	}
	return bestAgent, bestAssign, bestTask, nil
}

// dagTaskWriteCommitted reports whether the task's persisted state
// proves write-phase work is already owed: an "in_review" checkpoint
// means the write turn committed and only review remains, a "running"
// checkpoint means the write turn was interrupted mid-flight and must
// re-run with write semantics, and review feedback means a rejected
// write awaits rework. Re-claiming any of these as "read" would skip
// the pending review or silently drop the write contract.
func dagTaskWriteCommitted(t store.DagTask) bool {
	if t.Access != "write" {
		return false
	}
	if cp := parseDagTaskCheckpoint(t.PauseCheckpoint); cp.Phase != "" {
		return true
	}
	return strings.TrimSpace(t.ReviewFeedback) != ""
}

func parseTaskFailureMarker(clean string) (string, bool) {
	lines := strings.Split(strings.TrimSpace(clean), "\n")
	if len(lines) == 0 {
		return "", false
	}
	check := func(line string) (string, bool) {
		trimmed := strings.TrimSpace(line)
		const prefix = "TASK_FAILED:"
		if len(trimmed) < len(prefix) || !strings.EqualFold(trimmed[:len(prefix)], prefix) {
			return "", false
		}
		reason := strings.TrimSpace(trimmed[len(prefix):])
		if reason == "" {
			reason = "task reported failure"
		}
		return reason, true
	}
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		if reason, ok := check(line); ok {
			return reason, true
		}
		break
	}
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.TrimSpace(lines[i]) == "" {
			continue
		}
		if reason, ok := check(lines[i]); ok {
			return reason, true
		}
		break
	}
	return "", false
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
	if status == "cancelled" {
		if _, err := e.sched.store.CancelActiveTaskGraphByID(ctx, e.graphID, summary); err != nil {
			e.sched.logger.Warn("dag graph cancel rejected",
				"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
		}
		return
	}
	if err := e.sched.store.SetTaskGraphStatus(ctx, e.graphID, []string{"active"}, status, summary); err != nil {
		e.sched.logger.Warn("dag graph cancel rejected",
			"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
		return
	}
	if _, err := e.sched.store.CancelDagTasksBulk(ctx, e.graphID); err != nil {
		e.sched.logger.Warn("dag bulk cancel failed",
			"component", "scheduler", "graph_id", e.graphID, "err", logging.Redact(err.Error()))
	}
}

// notifyOfflineDefer posts a one-time notice the first time a task in
// this graph defers because its required node is unreachable. The defer
// itself is silent retry bookkeeping; without a visible signal a graph
// parked on a dead node looks identical to slow progress.
func (e *dagEngine) notifyOfflineDefer() {
	e.offlineNoticeOnce.Do(func() {
		ctx := context.Background()
		th, err := e.sched.store.GetThread(ctx, e.threadID)
		if err != nil {
			return
		}
		if m := e.sched.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "⚠️ 任务图存在等待执行节点恢复的任务：节点离线期间不会失败重试，节点重连后自动继续调度。若长时间未恢复，请检查对应机器上的 `agent-channel worker` 是否运行。")
		}
	})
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
	// A thread frozen by outcome_unknown (serial turn or node loss) must
	// never auto-continue: the summary message stays for forensics and
	// the human recovery commands own what happens next.
	if cur, err := e.sched.store.GetThread(ctx, e.threadID); err == nil && cur.Status == "outcome_unknown" {
		return
	}
	if g.AutoReport && g.Status == "done" && e.tryAutoReport(ctx, g, tasks, summary, coordID) {
		return
	}
	e.sched.triggerChainForMessage(e.threadID, agent.ID, msg.ID)
}

func (e *dagEngine) tryAutoReport(ctx context.Context, g store.TaskGraph, tasks []store.DagTask, summary, coordID string) bool {
	th, err := e.sched.store.GetThread(ctx, e.threadID)
	if err != nil {
		return false
	}
	ch, err := e.sched.store.GetChannel(ctx, th.ChannelID)
	if err != nil {
		return false
	}

	// Never skip the coordinator when a human sent new instructions while the
	// graph was running.
	if humans, err := e.sched.store.ListMessagesSince(ctx, e.threadID, 0, "human"); err == nil && len(humans) > 0 {
		if coordSess, serr := e.sched.store.GetSession(ctx, coordID, e.threadID); serr == nil && coordSess.LastSeenMsgID > 0 {
			for _, hm := range humans {
				if hm.ID > coordSess.LastSeenMsgID {
					return false
				}
			}
		} else {
			for _, hm := range humans {
				if hm.CreatedAt > g.CreatedAt {
					return false
				}
			}
		}
	}

	if e.sched.workflow != nil {
		if passed, detail := e.sched.workflow.RequiredGate(ctx, th, ch); !passed {
			if m := e.sched.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("任务图「%s」已完成，但因必需验证未通过暂不自动结单：%s。已交回规划者处理。", g.ID, detail))
			}
			return false
		}
	}

	_ = e.sched.store.UpdateThreadStatus(ctx, e.threadID, "done")
	e.sched.applyActionBatch(ctx, th, ch, &prompt.ActionBatch{
		Status:   "done",
		Progress: "任务图自动验收完成",
	}, "")
	if m := e.sched.getMessenger(); m != nil {
		_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("任务图「%s」已全部完成并集成通过，已自动结单：\n\n%s", g.ID, summary))
	}

	pushRunID := g.ID
	for i := len(tasks) - 1; i >= 0; i-- {
		if strings.TrimSpace(tasks[i].RunID) != "" {
			pushRunID = tasks[i].RunID
			break
		}
	}
	e.sched.startBackgroundGitReportPush(th, ch, pushRunID, summary)
	return true
}

// triggerChainForMessage starts a serial chain turn for an agent on an
// existing thread message — the same bookkeeping HandleHumanMessage does,
// minus routing (the caller already resolved the target).
func (s *Scheduler) triggerChainForMessage(threadID, agentID string, msgID int64) {
	s.triggerChain(threadID, agentID, msgID, false)
}

// triggerOutcomeWake registers a chain for a persisted auto-resume wake.
// Unlike triggerChainForMessage it never queues pendingChain — the wake
// record itself is the durable continuation, refired by sweeps until
// runChain's guarded start claims it.
func (s *Scheduler) triggerOutcomeWake(threadID, agentID string, msgID int64) {
	s.triggerChain(threadID, agentID, msgID, true)
}

func (s *Scheduler) triggerChain(threadID, agentID string, msgID int64, claimWake bool) {
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return
	}
	tc := s.getOrCreateThreadLocked(threadID)
	if claimWake && tc.stopInProgress {
		// A !stop is being evaluated: registering now could slip a
		// recovery turn past the stop decision. The wake record stays
		// pending — StopThread's exit rescan either refuses it against
		// the new boundary or, when the stop found nothing, refires it.
		s.mu.Unlock()
		return
	}
	if tc.running || tc.cleaning || s.updateDraining || s.writesFrozen {
		// The chain is mid-turn — or update entry protection is engaged —
		// so queue an explicit continuation instead of humanPending: the
		// followup path only scans human messages and would drop this
		// system-triggered resume. runChain's defer consumes pendingChain
		// exactly once when the chain ends; ResumePendingChains fires
		// drain-deferred triggers after an aborted switch. Outcome wakes
		// skip pendingChain: their durable wake_pending record refires
		// through ResumeOutcomeUnknownThreads instead.
		if !claimWake {
			tc.pendingChain = &pendingChainTrigger{agentID: agentID, msgID: msgID}
		}
		s.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(context.Background())
	tc.running = true
	tc.cancel = cancel
	tc.doneCh = make(chan struct{})
	tc.consecutiveAgentID = ""
	tc.consecutiveCount = 0
	tc.dispatchRetryAgent = ""
	tc.dispatchRetryCount = 0
	tc.lastPromptMsgID = msgID
	tc.claimWake = claimWake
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
	if s.nodeExecOverride != nil {
		return s.nodeExecOverride(nodeID)
	}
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

// dagRuntimeLookup binds runtime resolution to the executor entry the
// execution slot was granted against — the same contract executeSingleTurn
// keeps by using entry.Runtime. It must NEVER fall back to a fresh
// node-ID lookup here: that could silently bind the turn to a replacement
// connection whose cap the slot was not accounted against. A nil entry
// means there is no node manager at all, so turns run on the in-process
// runtime set.
func (s *Scheduler) dagRuntimeLookup(entry node.Executor) func(string) (runtime.Runtime, bool) {
	if entry != nil {
		return entry.Runtime
	}
	return func(name string) (runtime.Runtime, bool) {
		rt, ok := s.runtimes[name]
		return rt, ok
	}
}

// dagTaskLive returns the fresh task row while it is still in status —
// proof a not-yet-delivered turn was not frozen, finished, or moved by
// disconnect bookkeeping while its connection generation was checked.
func (e *dagEngine) dagTaskLive(taskID, status string) (store.DagTask, bool) {
	cur, err := e.sched.store.GetDagTask(context.Background(), e.graphID, taskID)
	if err != nil || cur.Status != status {
		return store.DagTask{}, false
	}
	return cur, true
}

// dagTurnConnCurrent reports whether the task is still live AND its
// persisted claim snapshot names connID — the connection generation the
// execution slot was granted against. Delivering on any other generation
// would leave the claim pointing at a dead connection whose late offline
// event could freeze a task that actually completed on the live one; the
// caller must requeue so the next claim re-snapshots the live conn.
func (e *dagEngine) dagTurnConnCurrent(taskID, status, connID string) bool {
	cur, ok := e.dagTaskLive(taskID, status)
	if !ok {
		return false
	}
	return dagSnapshotConnID(cur.NodeSnapshot) == connID
}

// dagReviewRequeueEvalHook, when non-nil, runs inside the in_review
// requeue path after the liveness probe and before the guarded
// checkpoint save — tests use it to move the task in that exact window
// and prove a checkpoint conflict is never reported as a requeue.
// Always nil outside tests.
var dagReviewRequeueEvalHook func()

// dagRequeueEvalHook, when non-nil, runs inside the write-turn requeue
// path after the liveness probe and before the graph-ordered checkpoint
// write — tests use it to persist 'paused' in that exact window and
// prove the requeue can never overwrite the recovery state a hard pause
// requires. Always nil outside tests.
var dagRequeueEvalHook func()

// requeueDagTurnForConn parks a live, not-yet-delivered DAG turn back to
// 'pending' after its connection generation went stale, so the next
// engine pass re-claims it with a fresh node snapshot on the live
// connection and re-acquires the slot under that connection's cap. The
// write is ordered against the graph's persisted status inside one
// transaction: a graph already persisted 'paused' — PauseTaskGraph
// commits before marking the engine — always wins and receives the
// pause-shaped checkpoint, while a live graph records the plain requeue
// checkpoint. The guarded update is the claim: a task already frozen by
// handleNodeOffline, finished, or moved on is left untouched and never
// revived.
func (e *dagEngine) requeueDagTurnForConn(taskID, status, requeueCheckpoint, pauseCheckpoint string) {
	if _, ok := e.dagTaskLive(taskID, status); !ok {
		return
	}
	if dagRequeueEvalHook != nil {
		dagRequeueEvalHook()
	}
	if err := e.sched.store.PauseDagTaskCheckpointForGraphState(context.Background(), e.graphID, taskID,
		[]string{status}, requeueCheckpoint, pauseCheckpoint); err != nil {
		if !isStoreConflict(err) {
			e.sched.logger.Warn("dag conn-swap requeue failed",
				"component", "scheduler", "graph_id", e.graphID, "task_id", taskID,
				"err", logging.Redact(err.Error()))
		}
		return
	}
	e.progress.taskRequeued(taskID)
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
	if t.RetryCount > 0 && strings.TrimSpace(t.ReviewFeedback) != "" {
		fmt.Fprintf(&b, "【第 %d 次返工】上次实现被审查打回，请基于当前分支已有改动针对以下问题直接修复并验证：\n%s\n\n", t.RetryCount, strings.TrimSpace(t.ReviewFeedback))
	}
	if cp := parseDagTaskCheckpoint(t.PauseCheckpoint); cp.PausedAt > 0 || cp.Phase != "" {
		phaseLabel := "执行阶段"
		if cp.Phase == "in_review" {
			phaseLabel = "审查阶段"
		}
		fmt.Fprintf(&b, "【断点恢复】本任务上次在「%s」被暂停中断（第 %d 次暂停", phaseLabel, max(1, cp.PauseCount))
		if strings.TrimSpace(cp.Reason) != "" {
			fmt.Fprintf(&b, "，原因：%s", strings.TrimSpace(cp.Reason))
		}
		b.WriteString("）。\n")
		if strings.TrimSpace(cp.ResultSHA) != "" {
			short := cp.ResultSHA
			if len(short) > 12 {
				short = short[:12]
			}
			fmt.Fprintf(&b, "- 上次中断前的改动已保存至提交 `%s`，当前工作区已基于该提交继续。\n", short)
		} else if strings.TrimSpace(cp.WorkspacePath) != "" {
			fmt.Fprintf(&b, "- 上次未提交的工作区已保留在 `%s`，请先核对已有文件再继续。\n", strings.TrimSpace(cp.WorkspacePath))
		}
		if strings.TrimSpace(cp.ChangeSummary) != "" {
			fmt.Fprintf(&b, "- 上次变更摘要：\n%s\n", boundRunes(strings.TrimSpace(cp.ChangeSummary), 1000))
		}
		if strings.TrimSpace(cp.PartialResult) != "" {
			fmt.Fprintf(&b, "- 上次已产生的阶段输出：\n%s\n", boundRunes(strings.TrimSpace(cp.PartialResult), 1000))
		}
		b.WriteString("请从断点处继续完成剩余工作，避免重复已完成的操作。\n\n")
	}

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
	b.WriteString("完成后直接输出任务结果文本。本任务不支持交棒或批次操作，结尾的 action 块会被忽略。\n若发现阻塞问题、审查不通过或验证失败，请在回复首行写 TASK_FAILED: <原因>（将使本子任务标记失败并交回规划者处理）。")
	return b.String(), nil
}

// integrateGraph merges the graph's successful write-task branches in
// deterministic topological order inside a managed integration
// worktree, re-runs the channel's verification on the merged tree, and
// fast-forwards the parent workspace only when the merge is clean, the
// verification passes, and the parent is untouched. Every stop
// condition preserves the integration worktree and task branches for
// human recovery — nothing is force-pushed or auto-resolved.
//
// It returns (report, integrated, aborted): integrated is true only
// when the merged result was verified AND the parent fast-forwarded
// (or there was nothing to merge); aborted is true when the engine's
// lifecycle context was cancelled mid-integration, in which case the
// caller must not finalize the graph — the loop head cancels it.
// All node calls run on e.ctx so !stop/!reset/shutdown/supersede abort
// integration and verification instead of letting them update the
// parent afterwards.
func (e *dagEngine) integrateGraph(tasks []store.DagTask) (string, bool, bool) {
	s := e.sched
	ctx := e.ctx

	var writeTasks []store.DagTask
	for _, t := range tasks {
		if t.Access == "write" && t.Status == "succeeded" && t.TaskBranch != "" {
			writeTasks = append(writeTasks, t)
		}
	}
	if len(writeTasks) == 0 {
		return "\n\n集成：无隔离写任务产出（降级任务的改动保留在父工作区）。", true, false
	}
	// The graph-pinned base is authoritative; every task's recorded base
	// must match it — drift means the parent moved mid-graph.
	baseSHA := ""
	if g, err := s.store.GetTaskGraph(context.Background(), e.graphID); err == nil {
		baseSHA = strings.TrimSpace(g.BaseSHA)
	}
	if baseSHA == "" {
		baseSHA = writeTasks[0].BaseSHA
	}
	for _, t := range writeTasks {
		if t.BaseSHA != "" && baseSHA != "" && t.BaseSHA != baseSHA {
			e.setIntegrationStatus(writeTasks, "manual_required")
			return fmt.Sprintf("\n\n集成：中止 —— 任务基准 SHA 不一致（%s vs %s），需人工处理。", baseSHA, t.BaseSHA), false, false
		}
	}
	branches, expectedHeads := topoWriteBranches(writeTasks)

	th, err := s.store.GetThread(context.Background(), e.threadID)
	if err != nil {
		return "\n\n集成：中止 —— 无法读取线程。", false, false
	}
	ch, err := s.store.GetChannel(context.Background(), th.ChannelID)
	if err != nil {
		return "\n\n集成：中止 —— 无法读取频道。", false, false
	}
	exec, err := s.nodeExecutorFor(e.nodeID)
	if err != nil {
		e.setIntegrationStatus(writeTasks, "failed")
		return fmt.Sprintf("\n\n集成：失败 —— %v", err), false, false
	}

	if ctx.Err() != nil {
		return "", false, true
	}
	e.setProgressPhase("integrating")
	res, err := exec.IntegrateTaskGraph(ctx, workspace.IntegrationRequest{
		ParentWS:      th.WorkspacePath,
		GraphID:       e.graphID,
		BaseSHA:       baseSHA,
		Branches:      branches,
		ExpectedHeads: expectedHeads,
	})
	if err != nil {
		if ctx.Err() != nil {
			return "", false, true
		}
		if errors.Is(err, workspace.ErrTaskWorktreeUnsupported) {
			e.setIntegrationStatus(writeTasks, "unsupported")
			e.setProgressPhase("integration_failed")
			return "\n\n集成：执行节点不支持工作区集成，任务分支已保留。", false, false
		}
		e.setIntegrationStatus(writeTasks, "failed")
		e.setProgressPhase("integration_failed")
		return fmt.Sprintf("\n\n集成：失败 —— %v", err), false, false
	}

	switch res.Status {
	case "exists":
		e.setIntegrationStatus(writeTasks, "manual_required")
		e.setProgressPhase("integration_failed")
		return "\n\n集成：中止 —— " + res.Reason, false, false
	case "failed":
		e.setIntegrationStatus(writeTasks, "failed")
		e.setProgressPhase("integration_failed")
		return "\n\n集成：失败 —— " + res.Reason, false, false
	case "conflict":
		e.setIntegrationStatus(writeTasks, "conflict")
		e.setProgressPhase("integration_failed")
		return fmt.Sprintf("\n\n集成：冲突 —— %s，冲突文件：%s。集成工作区与任务分支均已保留，请人工处理。",
			res.Reason, boundRunes(strings.Join(res.Conflicts, ", "), 500)), false, false
	case "no_changes":
		e.setIntegrationStatus(writeTasks, "integrated")
		rctx, rcancel := e.remoteOpCtx()
		_ = exec.ReleaseIntegrationWorktree(rctx, res)
		rcancel()
		return "\n\n集成：无变更（任务分支均为祖先提交）。", true, false
	}

	// Merged cleanly: re-run the channel's verification on THIS tree —
	// persisted as workflow runs on the real thread so the required
	// gate recognizes them once the parent reaches the same version.
	vreport, vok := e.verifyIntegration(ctx, th, ch, res.Path)
	if !vok {
		e.setIntegrationStatus(writeTasks, "verify_failed")
		if ctx.Err() != nil {
			return "", false, true
		}
		e.setProgressPhase("integration_failed")
		return "\n\n集成：验证失败 —— " + boundRunes(vreport, 800) + "。集成工作区已保留。", false, false
	}

	// Ownership + lifecycle re-check before touching the parent: the
	// graph must still be active and the engine not cancelled — a
	// superseding dispatch or !stop during merge/verify must never let
	// this stale integration write the parent workspace.
	if ctx.Err() != nil {
		return "", false, true
	}
	e.setProgressPhase("integrating")
	if cur, gerr := s.store.GetTaskGraph(context.Background(), e.graphID); gerr != nil || cur.Status != "active" {
		e.setIntegrationStatus(writeTasks, "manual_required")
		e.setProgressPhase("integration_failed")
		return "\n\n集成：中止 —— 任务图已不再活跃，成果保留待人工处理。", false, false
	}
	if err := exec.UpdateParentWorkspace(ctx, th.WorkspacePath, baseSHA, res.HEAD); err != nil {
		if ctx.Err() != nil {
			return "", false, true
		}
		e.setIntegrationStatus(writeTasks, "blocked_parent")
		e.setProgressPhase("integration_failed")
		return fmt.Sprintf("\n\n集成：父工作区未更新 —— %v。集成工作区与成果已保留。", err), false, false
	}
	e.setIntegrationStatus(writeTasks, "integrated")
	rctx, rcancel := e.remoteOpCtx()
	_ = exec.ReleaseIntegrationWorktree(rctx, res)
	rcancel()
	report := fmt.Sprintf("\n\n集成：完成 —— %d 个任务分支已合并，父工作区快进至 %s。",
		len(writeTasks), res.HEAD[:min(12, len(res.HEAD))])
	if strings.TrimSpace(vreport) != "" {
		report += "\n集成验证：\n" + boundRunes(vreport, 800)
	}
	return report, true, false
}

// verifyIntegration runs the channel's enabled verify tasks inside the
// integration worktree through the workflow manager, so results persist
// as WorkflowRun rows on the real parent thread keyed to the merged
// tree's version — RequiredGate reuses them after the parent
// fast-forwards instead of demanding a second run. Returns (report, ok);
// ok=false means a required task failed or verification could not run.
func (e *dagEngine) verifyIntegration(ctx context.Context, th store.Thread, ch store.Channel, wsPath string) (string, bool) {
	var extra []store.VerifyTask
	if g, err := e.sched.store.GetTaskGraph(context.Background(), e.graphID); err == nil {
		extra = g.VerifyTasks
	}
	if len(ch.EnabledVerifyTasks()) == 0 && len(extra) == 0 {
		return "", true
	}
	if e.sched.workflow == nil {
		return "集成验证：验证管理器不可用", false
	}
	e.setProgressPhase("verifying")
	return e.sched.workflow.VerifyWorkspaceExtra(ctx, th, ch, wsPath, "dag_integration", extra)
}

// topoWriteBranches orders write-task branches so every task's write
// dependencies merge before it (Kahn over the write-task subgraph,
// declaration order as tiebreak — deterministic). It also returns the
// recorded result SHA per branch so integration can refuse drifted
// artifacts.
func topoWriteBranches(tasks []store.DagTask) ([]string, map[string]string) {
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
	heads := make(map[string]string, len(tasks))
	placed := make(map[string]bool, len(tasks))
	for len(out) < len(tasks) {
		progressed := false
		for _, t := range tasks {
			if placed[t.ID] || indeg[t.ID] > 0 {
				continue
			}
			placed[t.ID] = true
			out = append(out, t.TaskBranch)
			if t.ResultSHA != "" {
				heads[t.TaskBranch] = t.ResultSHA
			}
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
					if t.ResultSHA != "" {
						heads[t.TaskBranch] = t.ResultSHA
					}
				}
			}
		}
	}
	return out, heads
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
	if len(tasks) > 0 {
		e.progress.requestRender()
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

// BoardTaskInput is one task card submitted either by an AI dispatch action or
// by a human via the WebUI task board API.
type BoardTaskInput struct {
	ID         string                    `json:"id"`
	Agent      string                    `json:"agent,omitempty"`
	Pool       []string                  `json:"pool,omitempty"`
	Goal       string                    `json:"goal"`
	Deps       []string                  `json:"deps,omitempty"`
	Node       string                    `json:"node,omitempty"`
	Review     bool                      `json:"review,omitempty"`
	Reviewer   string                    `json:"reviewer,omitempty"`
	MaxRetries int                       `json:"max_retries,omitempty"`
	Verify     []prompt.ActionVerifyTask `json:"verify,omitempty"`
}

// SubmitBoardRequest creates a new task graph or incrementally appends cards
// to the thread's currently active task graph.
type SubmitBoardRequest struct {
	Tasks              []BoardTaskInput   `json:"tasks"`
	AutoReport         bool               `json:"auto_report,omitempty"`
	Append             bool               `json:"append,omitempty"`
	ReplacePaused      bool               `json:"replace_paused,omitempty"`
	CoordinatorAgentID string             `json:"coordinator_agent_id,omitempty"`
	Verify             []store.VerifyTask `json:"verify,omitempty"`
}

// SubmitBoardResult reports the persisted graph and card count.
type SubmitBoardResult struct {
	GraphID   string `json:"graph_id"`
	TaskCount int    `json:"task_count"`
	Appended  bool   `json:"appended"`
}

// dispatchGraph validates a dispatch action into a persisted graph and
// launches/appends to the thread's engine.
func (s *Scheduler) dispatchGraph(ctx context.Context, th store.Thread, dispatcher store.Agent, _ []store.Agent, act *prompt.ActionBlock) (graphID string, taskCount int, err error) {
	if act == nil || act.Dispatch == nil {
		return "", 0, dag.WrapInvalidSpec(fmt.Errorf("dispatch action carries no task graph"))
	}
	tasks := make([]BoardTaskInput, 0, len(act.Dispatch.Tasks))
	for _, dt := range act.Dispatch.Tasks {
		tasks = append(tasks, BoardTaskInput{
			ID:         dt.ID,
			Agent:      dt.Agent,
			Pool:       dt.Pool,
			Goal:       dt.Goal,
			Deps:       dt.Deps,
			Node:       dt.Node,
			Review:     dt.Review,
			Reviewer:   dt.Reviewer,
			MaxRetries: dt.MaxRetries,
			Verify:     dt.Verify,
		})
	}
	verifyTasks, verr := prompt.ActionVerifyToStore(act.Dispatch.Verify)
	if verr != nil {
		return "", 0, dag.WrapInvalidSpec(fmt.Errorf("invalid verify config: %w", verr))
	}
	res, err := s.SubmitBoardTasks(ctx, th.ID, SubmitBoardRequest{
		Tasks:              tasks,
		AutoReport:         act.Dispatch.AutoReport,
		Append:             act.Dispatch.Append,
		ReplacePaused:      act.Dispatch.ReplacePaused,
		CoordinatorAgentID: dispatcher.ID,
		Verify:             verifyTasks,
	})
	return res.GraphID, res.TaskCount, err
}

// SubmitBoardTasks validates, persists, and schedules a batch of task cards onto
// threadID, either creating a new active task graph or appending to the live one.
func (s *Scheduler) SubmitBoardTasks(ctx context.Context, threadID string, req SubmitBoardRequest) (SubmitBoardResult, error) {
	if len(req.Tasks) == 0 {
		return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("dispatch action carries no task graph"))
	}
	s.mu.Lock()
	shuttingDown := s.shuttingDown
	draining := s.updateDraining || s.writesFrozen
	cleaning := false
	if tc, ok := s.threads[threadID]; ok {
		cleaning = tc.cleaning
	}
	s.mu.Unlock()
	if shuttingDown || draining {
		return SubmitBoardResult{}, fmt.Errorf("scheduler is draining or shutting down")
	}
	if cleaning {
		return SubmitBoardResult{}, fmt.Errorf("storage cleanup in progress for thread %s; retry shortly", threadID)
	}
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return SubmitBoardResult{}, err
	}
	if th.Status == "outcome_unknown" {
		return SubmitBoardResult{}, fmt.Errorf("thread %s is waiting on outcome_unknown confirmation", threadID)
	}
	var pausedGraphID string
	if pg, pgErr := s.store.PausedTaskGraph(ctx, th.ID); pgErr == nil {
		if !req.ReplacePaused {
			return SubmitBoardResult{}, fmt.Errorf("%w: 当前线程存在已暂停的任务图 %s，默认拒绝新建或追加任务图。请先发送 !resume 恢复，或发送 !stop 强制清除（若需由 Agent 清除并重建，请在 dispatch 中显式设置 replace_paused: true）", store.ErrGraphPaused, pg.ID)
		}
		pausedGraphID = pg.ID
	} else if req.ReplacePaused && !req.Append && errors.Is(pgErr, store.ErrNotFound) {
		if ag, agErr := s.store.ActiveTaskGraph(ctx, th.ID); agErr == nil {
			return SubmitBoardResult{}, fmt.Errorf("%w: 任务图 %s 已在运行中（可能已被恢复），未执行替换", ErrTaskGraphConflict, ag.ID)
		}
	}
	ch, err := s.store.GetChannel(ctx, th.ChannelID)
	if err != nil {
		return SubmitBoardResult{}, err
	}
	enabledAgents, err := s.store.ListAgents(ctx, true)
	if err != nil {
		return SubmitBoardResult{}, err
	}
	bound := node.NormalizeNodeID(th.NodeID)
	routableAgents := s.dispatchableAgents(bound, enabledAgents)

	unionSet := routableAgents
	if nm := s.getNodeMgr(); nm != nil {
		seen := make(map[string]bool, len(enabledAgents))
		unionSet = make([]store.Agent, 0, len(enabledAgents))
		for _, info := range nm.ListNodes() {
			if !info.Online {
				continue
			}
			avail, aerr := s.availableAgentsOnNode(info.ID, enabledAgents)
			if aerr != nil {
				continue
			}
			for _, a := range avail {
				if !seen[a.ID] {
					seen[a.ID] = true
					unionSet = append(unionSet, a)
				}
			}
		}
	}
	resolveOne := func(ref string) (store.Agent, error) {
		ref = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(ref), "@"))
		if a := findAgentByID(ref, unionSet); a.ID != "" {
			return a, nil
		}
		if a := findAgentByName(ref, unionSet); a.ID != "" {
			return a, nil
		}
		return store.Agent{}, fmt.Errorf("agent %q is not enabled on any online node", ref)
	}

	var activeGraph store.TaskGraph
	var existingTasks []store.DagTask
	var liveEngine *dagEngine
	if req.Append && pausedGraphID == "" {
		if ag, agErr := s.store.ActiveTaskGraph(ctx, th.ID); agErr == nil {
			if le := s.dagEngineFor(th.ID); le != nil && le.graphID == ag.ID {
				if et, etErr := s.store.ListDagTasks(ctx, ag.ID); etErr == nil {
					activeGraph = ag
					existingTasks = et
					liveEngine = le
				}
			}
		}
	}

	usedIDs := make(map[string]bool, len(existingTasks)+len(req.Tasks))
	for _, et := range existingTasks {
		usedIDs[et.ID] = true
	}
	normalized := make([]BoardTaskInput, len(req.Tasks))
	autoIdx := 1
	for i, dt := range req.Tasks {
		dt.ID = strings.TrimSpace(dt.ID)
		if dt.ID == "" {
			for {
				cand := fmt.Sprintf("card-%d", autoIdx)
				autoIdx++
				if !usedIDs[cand] {
					dt.ID = cand
					break
				}
			}
		}
		usedIDs[dt.ID] = true
		dt.Agent = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(dt.Agent), "@"))
		dt.Goal = strings.TrimSpace(dt.Goal)
		dt.Reviewer = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(dt.Reviewer), "@"))
		if len(dt.Pool) > 0 {
			cleanPool := make([]string, 0, len(dt.Pool))
			seenP := make(map[string]bool, len(dt.Pool))
			for _, p := range dt.Pool {
				p = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(p), "@"))
				if p == "" || seenP[p] {
					continue
				}
				seenP[p] = true
				cleanPool = append(cleanPool, p)
			}
			dt.Pool = cleanPool
		}
		if dt.Agent == "" && len(dt.Pool) == 0 {
			dt.Agent = "auto"
		}
		if dt.MaxRetries < 0 {
			dt.MaxRetries = 0
		} else if dt.MaxRetries > 3 {
			dt.MaxRetries = 3
		}
		if (dt.Review || dt.Reviewer != "") && dt.MaxRetries == 0 {
			dt.MaxRetries = 2
		}
		normalized[i] = dt
	}

	if liveEngine != nil && len(existingTasks)+len(normalized) > store.MaxTotalBoardTasks {
		return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task board would exceed %d cards", store.MaxTotalBoardTasks))
	}

	poolsByIndex := make(map[int][]store.Agent)
	poolsByTaskID := make(map[string][]store.Agent)
	reviewerByTaskID := make(map[string]string)
	retriesByTaskID := make(map[string]int)
	verifyByTaskID := make(map[string][]store.VerifyTask)
	nodeHints := make(map[string]string, len(normalized))

	for i, dt := range normalized {
		nodeHints[dt.ID] = normalizeNodeHint(dt.Node)
		if len(dt.Pool) > 0 {
			members := make([]store.Agent, 0, len(dt.Pool))
			seenMember := make(map[string]bool, len(dt.Pool))
			for _, ref := range dt.Pool {
				a, aerr := resolveOne(ref)
				if aerr != nil {
					return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %q pool: %w", dt.ID, aerr))
				}
				if !seenMember[a.ID] {
					seenMember[a.ID] = true
					members = append(members, a)
				}
			}
			poolsByIndex[i] = members
			poolsByTaskID[dt.ID] = members
		} else if strings.EqualFold(dt.Agent, "auto") {
			var members []store.Agent
			for _, a := range unionSet {
				if a.Mode != "plan" {
					members = append(members, a)
				}
			}
			if len(members) == 0 {
				members = append(members, unionSet...)
			}
			if len(members) == 0 {
				return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %q auto pool has no enabled agents on online nodes", dt.ID))
			}
			poolsByIndex[-1] = members
			poolsByTaskID[dt.ID] = members
		}
		if dt.Reviewer != "" && !strings.EqualFold(dt.Reviewer, "auto") {
			ra, rerr := resolveOne(dt.Reviewer)
			if rerr != nil {
				return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %q reviewer: %w", dt.ID, rerr))
			}
			reviewerByTaskID[dt.ID] = ra.ID
			retriesByTaskID[dt.ID] = dt.MaxRetries
		} else if dt.Review || strings.EqualFold(dt.Reviewer, "auto") {
			reviewerByTaskID[dt.ID] = "auto"
			retriesByTaskID[dt.ID] = dt.MaxRetries
		}
		if len(dt.Verify) > 0 {
			stVerify, verr := prompt.ActionVerifyToStore(dt.Verify)
			if verr != nil {
				return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %q verify: %w", dt.ID, verr))
			}
			if reviewerByTaskID[dt.ID] == "" {
				return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %q verify requires single-card review (review=true or reviewer)", dt.ID))
			}
			verifyByTaskID[dt.ID] = stVerify
		}
	}

	existingByRef := make(map[string]store.DagTask, len(existingTasks))
	combinedSpec := dag.Spec{Tasks: make([]dag.TaskSpec, 0, len(existingTasks)+len(normalized))}
	for _, et := range existingTasks {
		sentinel := "__existing__:" + et.ID
		existingByRef[sentinel] = et
		deps, _ := store.DagTaskDeps(et)
		combinedSpec.Tasks = append(combinedSpec.Tasks, dag.TaskSpec{
			ID:    et.ID,
			Agent: sentinel,
			Goal:  et.Goal,
			Deps:  deps,
		})
	}
	for i, dt := range normalized {
		agentRef := dt.Agent
		if len(dt.Pool) > 0 {
			agentRef = fmt.Sprintf("__pool__:%d", i)
		}
		combinedSpec.Tasks = append(combinedSpec.Tasks, dag.TaskSpec{
			ID:    dt.ID,
			Agent: agentRef,
			Goal:  dt.Goal,
			Deps:  dt.Deps,
		})
	}

	resolve := func(ref string) (string, string, bool, error) {
		if et, ok := existingByRef[ref]; ok {
			return et.AgentID, et.AgentName, et.Access == "read", nil
		}
		ref = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(ref), "@"))
		if strings.HasPrefix(ref, "__pool__:") {
			idxStr := strings.TrimPrefix(ref, "__pool__:")
			var idx int
			if _, serr := fmt.Sscanf(idxStr, "%d", &idx); serr == nil {
				if members := poolsByIndex[idx]; len(members) > 0 {
					allRead := true
					for _, a := range members {
						if a.Mode != "plan" {
							allRead = false
							break
						}
					}
					return "", "自动认领", allRead, nil
				}
			}
			return "", "", false, fmt.Errorf("pool is empty")
		}
		if strings.EqualFold(ref, "auto") {
			members := poolsByIndex[-1]
			if len(members) == 0 {
				return "", "", false, fmt.Errorf("no enabled agents available for auto claiming")
			}
			allRead := true
			for _, a := range members {
				if a.Mode != "plan" {
					allRead = false
					break
				}
			}
			return "", "自动认领", allRead, nil
		}
		a, err := resolveOne(ref)
		if err != nil {
			return "", "", false, err
		}
		return a.ID, a.Name, a.Mode == "plan", nil
	}

	valOpts := dag.Options{}
	if liveEngine != nil {
		valOpts.MaxTasks = store.MaxTotalBoardTasks
	}
	g, err := dag.Validate(combinedSpec, resolve, valOpts)
	if err != nil {
		return SubmitBoardResult{}, err
	}

	existingSet := make(map[string]bool, len(existingTasks))
	for _, et := range existingTasks {
		existingSet[et.ID] = true
	}
	var validatedNew []dag.Task
	for _, t := range g.Tasks {
		if existingSet[t.ID] {
			continue
		}
		validatedNew = append(validatedNew, t)
		if len(verifyByTaskID[t.ID]) > 0 && t.Access != "write" {
			return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %s verify is only allowed for write tasks (got %s)", t.ID, t.Access))
		}
		hint := nodeHints[t.ID]
		if hint != "" && hint != dagAutoNodeHint && hint != bound && g.HasTransitiveWriteDep(t.ID) {
			return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %s depends on write tasks whose result branches only exist on workspace node %s; pin it there or use \"auto\"", t.ID, bound))
		}
		poolMembers := poolsByTaskID[t.ID]
		switch {
		case hint == "":
			if len(poolMembers) > 0 {
				okAny := false
				for _, pm := range poolMembers {
					if findAgentByID(pm.ID, routableAgents).ID != "" {
						okAny = true
						break
					}
				}
				if !okAny {
					return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %s pool has no agent available on node %s", t.ID, bound))
				}
			} else if findAgentByID(t.AgentID, routableAgents).ID == "" {
				return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %s agent %q is not available on node %s", t.ID, t.AgentName, bound))
			}
		case hint != dagAutoNodeHint:
			if cands, _, cerr := s.dagNodeCandidates(ctx); cerr == nil {
				var info *node.NodeInfo
				for i := range cands {
					if cands[i].info.ID == hint {
						cp := cands[i].info
						info = &cp
						break
					}
				}
				if info == nil {
					return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %s pins unknown or offline node %q", t.ID, hint))
				}
				if len(poolMembers) > 0 {
					var lastCapErr error
					okAny := false
					for _, pm := range poolMembers {
						tt := store.DagTask{ID: t.ID, Access: t.Access}
						if cerr := checkDagNodeCapability(*info, tt, pm, bound); cerr == nil {
							okAny = true
							break
						} else {
							lastCapErr = cerr
						}
					}
					if !okAny {
						return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %s pool: %w", t.ID, lastCapErr))
					}
				} else {
					agent, aerr := s.store.GetAgent(ctx, t.AgentID)
					if aerr != nil {
						return SubmitBoardResult{}, aerr
					}
					tt := store.DagTask{ID: t.ID, Access: t.Access}
					if cerr := checkDagNodeCapability(*info, tt, agent, bound); cerr != nil {
						return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("task %s: %w", t.ID, cerr))
					}
				}
			}
		}
	}

	buildPersistedTasks := func(graphID string) []store.DagTask {
		out := make([]store.DagTask, 0, len(validatedNew))
		for _, t := range validatedNew {
			var poolIDs []string
			for _, pm := range poolsByTaskID[t.ID] {
				poolIDs = append(poolIDs, pm.ID)
			}
			out = append(out, store.DagTask{
				GraphID:         graphID,
				ThreadID:        th.ID,
				ID:              t.ID,
				Goal:            t.Goal,
				AgentID:         t.AgentID,
				AgentName:       t.AgentName,
				AgentPool:       marshalDeps(poolIDs),
				Access:          t.Access,
				Deps:            marshalDeps(t.Deps),
				ReviewerAgentID: reviewerByTaskID[t.ID],
				MaxRetries:      retriesByTaskID[t.ID],
				NodeHint:        nodeHints[t.ID],
				Status:          "pending",
				VerifyTasks:     verifyByTaskID[t.ID],
			})
		}
		return out
	}

	if len(req.Verify) > 0 {
		if len(req.Verify) > prompt.MaxDynamicVerifyTasks {
			return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("at most %d dynamic verify tasks allowed, got %d", prompt.MaxDynamicVerifyTasks, len(req.Verify)))
		}
		seenNames := make(map[string]bool, len(req.Verify))
		for i := range req.Verify {
			v := &req.Verify[i]
			v.Name = strings.TrimSpace(v.Name)
			v.Command = strings.TrimSpace(v.Command)
			if v.Name == "" || len(v.Name) > 64 {
				return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("verify[%d]: invalid name %q", i, v.Name))
			}
			if seenNames[v.Name] {
				return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("verify: duplicate name %q", v.Name))
			}
			seenNames[v.Name] = true
			if v.Command == "" || len(v.Command) > 4096 {
				return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("verify[%d] (%s): invalid command", i, v.Name))
			}
			v.Enabled = true
			if v.Trigger == "" {
				v.Trigger = "always"
			}
		}
	}
	if liveEngine != nil {
		if len(req.Verify) > 0 {
			merged := append([]store.VerifyTask(nil), activeGraph.VerifyTasks...)
			seenName := make(map[string]bool, len(merged))
			seenCmd := make(map[string]bool, len(merged))
			for _, t := range merged {
				seenName[t.Name] = true
				seenCmd[strings.TrimSpace(t.Command)] = true
			}
			for _, t := range req.Verify {
				if seenName[t.Name] || seenCmd[strings.TrimSpace(t.Command)] {
					continue
				}
				if len(merged) >= prompt.MaxDynamicVerifyTasks {
					return SubmitBoardResult{}, dag.WrapInvalidSpec(fmt.Errorf("at most %d dynamic verify tasks allowed on one graph", prompt.MaxDynamicVerifyTasks))
				}
				merged = append(merged, t)
				seenName[t.Name] = true
				seenCmd[strings.TrimSpace(t.Command)] = true
			}
			if err := s.store.UpdateTaskGraphVerifyTasks(ctx, activeGraph.ID, merged); err != nil {
				return SubmitBoardResult{}, fmt.Errorf("update graph verify tasks: %w", err)
			}
		}
		newRows := buildPersistedTasks(activeGraph.ID)
		if err := s.store.AppendDagTasks(ctx, activeGraph.ID, newRows); err != nil {
			return SubmitBoardResult{}, fmt.Errorf("append board tasks: %w", err)
		}
		liveEngine.progress.requestRender()
		select {
		case liveEngine.finished <- struct{}{}:
		default:
		}
		return SubmitBoardResult{
			GraphID:   activeGraph.ID,
			TaskCount: len(newRows),
			Appended:  true,
		}, nil
	}

	if pausedGraphID != "" {
		if e := s.dagEngineFor(th.ID); e != nil {
			if !e.isPausing() {
				return SubmitBoardResult{}, fmt.Errorf("%w: 任务图 %s 已在运行中，未执行替换", ErrTaskGraphConflict, e.graphID)
			}
			wctx, wcancel := context.WithTimeout(ctx, dagEngineDrainTimeout)
			select {
			case <-e.done:
			case <-wctx.Done():
				wcancel()
				return SubmitBoardResult{}, fmt.Errorf("paused task graph is still draining; retry shortly")
			}
			wcancel()
		}
	} else if e := s.dagEngineFor(th.ID); e != nil {
		e.cancel()
		wctx, wcancel := context.WithTimeout(ctx, dagEngineDrainTimeout)
		select {
		case <-e.done:
		case <-wctx.Done():
			wcancel()
			return SubmitBoardResult{}, fmt.Errorf("previous task graph is still draining; retry shortly")
		}
		wcancel()
	}

	coordID := strings.TrimSpace(req.CoordinatorAgentID)
	if coordID == "" {
		coordID = ch.DefaultAgentID
	}
	if coordID == "" && len(routableAgents) > 0 {
		coordID = routableAgents[0].ID
	}

	graphID := fmt.Sprintf("dag-%d", time.Now().UnixNano())
	row := store.TaskGraph{
		ID:                 graphID,
		ThreadID:           th.ID,
		CoordinatorAgentID: coordID,
		Status:             "active",
		AutoReport:         req.AutoReport,
		VerifyTasks:        req.Verify,
	}
	tasks := buildPersistedTasks(graphID)
	if pausedGraphID != "" {
		if err := s.store.ReplacePausedTaskGraph(ctx, pausedGraphID, row, tasks); err != nil {
			if errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrNotFound) {
				return SubmitBoardResult{}, fmt.Errorf("%w: 任务图 %s 状态已变化（可能已被恢复或取消），未执行替换", ErrTaskGraphConflict, pausedGraphID)
			}
			return SubmitBoardResult{}, fmt.Errorf("replace paused graph: %w", err)
		}
	} else if err := s.store.CreateTaskGraph(ctx, row, tasks); err != nil {
		return SubmitBoardResult{}, fmt.Errorf("persist graph: %w", err)
	}
	s.launchTaskGraph(ctx, th.ID, graphID)
	return SubmitBoardResult{
		GraphID:   graphID,
		TaskCount: len(tasks),
		Appended:  false,
	}, nil
}

// Sentinel errors returned by PauseTaskGraph and ResumeTaskGraph.
var (
	ErrNoActiveTaskGraph       = errors.New("当前没有运行中的任务图")
	ErrTaskGraphAlreadyPaused  = errors.New("当前任务图已处于暂停状态")
	ErrNoPausedTaskGraph       = errors.New("当前没有已暂停的任务图")
	ErrTaskGraphAlreadyRunning = errors.New("当前任务图正在运行中")
	ErrTaskGraphConflict       = errors.New("任务图状态已变化，操作冲突")
)

// PauseGraphResult summarizes the persisted state after hard-pausing a DAG.
type PauseGraphResult struct {
	GraphID              string
	Succeeded            int
	Pending              int
	Checkpointed         int
	OutcomeUnknown       int
	ThreadOutcomeUnknown bool
}

// ResumeGraphResult summarizes the graph state when resuming a paused DAG.
type ResumeGraphResult struct {
	GraphID        string
	Succeeded      int
	Pending        int
	Checkpointed   int
	OutcomeUnknown int
}

// PauseTaskGraph hard-pauses the thread's active task graph: persists status='paused'
// first so concurrent finalize/dispatch cannot race it, signals the live engine to
// abort in-flight turns and save checkpoints, releases unstarted tasks back to pending,
// and waits for draining to finish.
func (s *Scheduler) PauseTaskGraph(ctx context.Context, threadID, reason string) (PauseGraphResult, error) {
	ag, err := s.store.ActiveTaskGraph(ctx, threadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if pg, perr := s.store.PausedTaskGraph(ctx, threadID); perr == nil {
				return PauseGraphResult{GraphID: pg.ID}, ErrTaskGraphAlreadyPaused
			}
			return PauseGraphResult{}, ErrNoActiveTaskGraph
		}
		return PauseGraphResult{}, err
	}
	if err := s.store.SetTaskGraphStatus(ctx, ag.ID, []string{"active"}, "paused", "任务图已暂停"); err != nil {
		if errors.Is(err, store.ErrConflict) {
			if pg, perr := s.store.PausedTaskGraph(ctx, threadID); perr == nil && pg.ID == ag.ID {
				return PauseGraphResult{GraphID: pg.ID}, ErrTaskGraphAlreadyPaused
			}
			return PauseGraphResult{}, ErrTaskGraphConflict
		}
		return PauseGraphResult{}, err
	}

	if e := s.dagEngineFor(threadID); e != nil && e.graphID == ag.ID {
		if e.markPause(reason) {
			e.cancel()
		}
		waitCtx, cancelWait := context.WithTimeout(ctx, dagEngineDrainTimeout)
		select {
		case <-e.done:
		case <-waitCtx.Done():
			cancelWait()
			return PauseGraphResult{GraphID: ag.ID}, fmt.Errorf("暂停等待在途任务收尾超时：%w", waitCtx.Err())
		}
		cancelWait()
	} else {
		_, _ = s.store.ReleaseUnstartedDagTasks(context.Background(), ag.ID)
	}

	res := PauseGraphResult{GraphID: ag.ID}
	if tasks, terr := s.store.ListDagTasks(context.Background(), ag.ID); terr == nil {
		for _, t := range tasks {
			switch t.Status {
			case "succeeded":
				res.Succeeded++
			case "pending":
				res.Pending++
				if cp := parseDagTaskCheckpoint(t.PauseCheckpoint); cp.PausedAt > 0 || cp.Phase != "" {
					res.Checkpointed++
				}
			case "outcome_unknown":
				res.OutcomeUnknown++
			}
		}
	}
	if th, terr := s.store.GetThread(context.Background(), threadID); terr == nil && th.Status == "outcome_unknown" {
		res.ThreadOutcomeUnknown = true
	}
	return res, nil
}

// ResumeTaskGraph transitions a paused graph back to active and immediately
// launches its engine without waiting for the 30s poll interval. Refuses to
// auto-resume while the thread is guarded by outcome_unknown.
func (s *Scheduler) ResumeTaskGraph(ctx context.Context, threadID string) (ResumeGraphResult, error) {
	s.mu.Lock()
	shuttingDown := s.shuttingDown
	draining := s.updateDraining || s.writesFrozen
	tc := s.threads[threadID]
	runningSerial := tc != nil && tc.running
	cleaning := tc != nil && tc.cleaning
	s.mu.Unlock()
	if shuttingDown || draining {
		return ResumeGraphResult{}, fmt.Errorf("系统正在升级或关闭，暂不可恢复任务图")
	}
	if cleaning {
		return ResumeGraphResult{}, fmt.Errorf("工作区正在执行清理，请稍后重试")
	}

	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return ResumeGraphResult{}, err
	}
	if th.Status == "outcome_unknown" {
		return ResumeGraphResult{}, fmt.Errorf("当前 Thread 处于「执行结果未知（`outcome_unknown`）」保护状态，暂停的任务不能自动续跑；请先核实远端状态并发送 `!confirm` 或 `!reset`")
	}
	if runningSerial {
		return ResumeGraphResult{}, fmt.Errorf("当前 Thread 有串行回合正在执行中，请等待完成或停止后再恢复任务图")
	}

	pg, err := s.store.PausedTaskGraph(ctx, threadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if ag, aerr := s.store.ActiveTaskGraph(ctx, threadID); aerr == nil {
				return ResumeGraphResult{GraphID: ag.ID}, ErrTaskGraphAlreadyRunning
			}
			return ResumeGraphResult{}, ErrNoPausedTaskGraph
		}
		return ResumeGraphResult{}, err
	}
	if e := s.dagEngineFor(threadID); e != nil {
		return ResumeGraphResult{GraphID: pg.ID}, fmt.Errorf("上一任务图引擎仍在退出中，请稍后重试")
	}

	if err := s.store.SetTaskGraphStatus(ctx, pg.ID, []string{"paused"}, "active", pg.Summary); err != nil {
		if errors.Is(err, store.ErrConflict) {
			return ResumeGraphResult{GraphID: pg.ID}, ErrTaskGraphConflict
		}
		return ResumeGraphResult{}, err
	}
	// Defensive: clear any stray ready/assigned rows before launching.
	_, _ = s.store.ReleaseUnstartedDagTasks(ctx, pg.ID)

	res := ResumeGraphResult{GraphID: pg.ID}
	if tasks, terr := s.store.ListDagTasks(ctx, pg.ID); terr == nil {
		for _, t := range tasks {
			switch t.Status {
			case "succeeded":
				res.Succeeded++
			case "pending":
				res.Pending++
				if cp := parseDagTaskCheckpoint(t.PauseCheckpoint); cp.PausedAt > 0 || cp.Phase != "" {
					res.Checkpointed++
				}
			case "outcome_unknown":
				res.OutcomeUnknown++
			}
		}
	}
	s.launchTaskGraph(ctx, threadID, pg.ID)
	return res, nil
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
