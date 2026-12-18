package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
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
	// dagNodePauseRetry is how long a claimed task waits before returning
	// to 'pending' when its node is paused for a coordinated upgrade —
	// long enough to avoid claim churn, short enough to resume promptly.
	dagNodePauseRetry = 15 * time.Second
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

	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		cancel()
		return
	}
	s.dagEngines[threadID] = e
	s.mu.Unlock()
	activity.Touch()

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
	activity.Touch()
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
	// Registered last → runs first: the engine does not release graph
	// ownership until every in-flight task goroutine has exited (turn
	// abort, artifact commit, worktree release all included).
	defer e.tasksWg.Wait()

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
				summary += report
				if !integrated {
					// Conflict, verify failure, parent drift, or any
					// other stop condition: the graph did NOT reach a
					// clean integrated state — it must not report done.
					final = "failed"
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
	th, err := e.sched.store.GetThread(sctx, e.threadID)
	if err != nil {
		e.finishTask(t, "failed", "", "node assignment: load thread: "+err.Error())
		return
	}
	e.sched.assignMu.Lock()
	_, assign, claimedTask, err := e.claimDagTaskAgentAndNode(sctx, th, t, e.taskHasWriteDeps(t))
	if err != nil {
		e.sched.assignMu.Unlock()
		if errors.Is(err, errNodePaused) {
			// Node paused for a coordinated upgrade: this is a defer,
			// not a failure. Back off briefly (the task stays 'ready'
			// meanwhile so no duplicate launches), then return it to
			// 'pending' for the next engine pass.
			select {
			case <-e.ctx.Done():
			case <-time.After(dagNodePauseRetry):
			}
			if rerr := e.sched.store.ReleaseDagTaskReady(context.Background(), e.graphID, t.ID); rerr != nil && !isStoreConflict(rerr) {
				e.sched.logger.Warn("dag paused-node requeue failed",
					"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID, "err", logging.Redact(rerr.Error()))
			}
			return
		}
		e.finishTask(t, "failed", "", "node assignment: "+err.Error())
		return
	}
	e.sched.assignMu.Unlock()
	t = claimedTask
	taskNode := assign.nodeID

	// Claim assigned -> running with the run id before any fallible
	// work, so every later error path can still reach a guarded
	// terminal finish.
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
	tw, sharedWS, prepErr := e.prepareTaskWorktree(t, taskNode)
	switch {
	case prepErr == nil:
		// isolated
	case errors.Is(prepErr, workspace.ErrTaskMergeConflict):
		e.finishTask(t, "failed", "", prepErr.Error())
		return
	case errors.Is(prepErr, workspace.ErrTaskWorktreeUnsupported) && e.canDegradeToShared(taskNode):
		// degrade to shared workspace below — same-node tasks always may
		// (P2-1 semantics); cross-node tasks only when the graph is not
		// git-backed, where no pinned base SHA makes the shared tree
		// authoritative.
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

	queueWait, err := e.sched.acquireSlot(e.ctx, e.ctrl, e.threadID, t.AgentID, taskNode)
	_ = queueWait // slot wait is reflected in run duration; per-stage metrics land with P2-1C
	if err != nil {
		// acquireSlot only fails on engine cancellation; cancelGraph's bulk
		// update moves the still-'ready' row to cancelled.
		return
	}
	defer e.sched.releaseSlot(taskNode)

	wsOverride := sharedWS // node-local parent path for cross-node degraded tasks
	if tw != nil {
		wsOverride = tw.Path
		// The worktree coordinates MUST be persisted before the turn
		// runs: without them a successful write task would have no
		// recorded branch and integration could silently skip its
		// artifacts. On persistence failure preserve the worktree and
		// fail the task instead of running untracked.
		if err := e.sched.store.SetDagTaskWorkspace(context.Background(), e.graphID, t.ID,
			tw.BaseSHA, tw.Branch, tw.Path); err != nil {
			_ = e.finishTaskWorktree(t, tw, false, taskNode)
			e.finishTask(t, "failed", "", "record task workspace: "+err.Error())
			return
		}
	} else {
		e.sched.logger.Warn("dag task worktree unavailable; using shared workspace",
			"component", "scheduler", "graph_id", e.graphID, "task_id", t.ID)
	}

	result, runErr := e.executeTask(t, runID, wsOverride, taskNode)

	// Persist the task artifact: commit whatever the turn produced on
	// its branch (successful WRITE turns only — a failed/cancelled turn
	// may hold partial work that must NOT be committed as a result, and
	// a read task's unexpected modifications are never committed as
	// write artifacts), record SHA + change summary, then release the
	// worktree. Release keeps dirty/uncommitted trees for human
	// recovery; the branch always survives. A commit or artifact-record
	// failure fails the task so dependents never build on unverified
	// output and integration never sees a half-recorded result.
	var artErr error
	if tw != nil {
		artErr = e.finishTaskWorktree(t, tw, runErr == nil, taskNode)
	}
	if artErr != nil && runErr == nil {
		runErr = artErr
	}

	switch {
	case runErr != nil && isOutcomeUnknown(runErr) && e.ctx.Err() == nil:
		// The remote side may have executed the turn but the result was
		// never observed. Like the serial path this must freeze the
		// thread for human verification — never auto-continue or replay
		// the graph as a normal failure. The task itself lands on
		// outcome_unknown (terminal) rather than 'failed' so operators
		// can distinguish "ran but result lost" from a clean failure.
		e.finishTask(t, "outcome_unknown", "", "outcome_unknown: "+runErr.Error())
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
// contribute results via the prompt only. Returns the worktree plus the
// node-local shared workspace path to use when the task degrades (empty
// when the task runs on the workspace node — th.WorkspacePath already
// applies). Returns ErrTaskWorktreeUnsupported when the
// workspace/node cannot isolate.
func (e *dagEngine) prepareTaskWorktree(t store.DagTask, taskNode string) (*workspace.TaskWorktree, string, error) {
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
		// Cross-node task: th.WorkspacePath is a path on the workspace
		// node and means nothing here — reuse (or prepare once) the
		// thread workspace on the task's node so worktrees and degraded
		// turns get a real local path. The hub path is NEVER sent to a
		// foreign node: a task with no valid node-local workspace fails
		// explicitly instead of running against a meaningless path.
		// Dependency write-branches live in the workspace node's repo
		// and cannot be merged remotely; tasks that need their
		// file-level artifacts are pinned to the workspace node by the
		// allocator, and read-only dependencies still reach the task
		// through the prompt.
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
		// Dependency artifacts: every succeeded write task reachable
		// through the dep chain contributes its result branch —
		// transitively, so a write→read→write chain still hands the
		// leaf the root artifacts. Each branch carries its recorded
		// result SHA; the node refuses to merge a branch whose tip
		// drifted. Deps that ran degraded (no branch) contribute
		// nothing to the tree — their text results still arrive via
		// the prompt. On a git-backed graph a missing dependency
		// artifact is a hard failure, never a silent skip.
		mergeBranches, expectedHeads, err = e.dependencyMergeRefs(t)
		if err != nil {
			return nil, "", err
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

	tw, err := exec.PrepareTaskWorktree(ctx, workspace.TaskWorktreeRequest{
		ParentWS:      parentWS,
		GraphID:       e.graphID,
		TaskID:        t.ID,
		BaseSHA:       e.ensureBaseSHA(),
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
	res, err := exec.RunCommand(context.Background(), th.WorkspacePath, "git rev-parse HEAD", 30)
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
	ctx := context.Background()
	exec, err := s.nodeExecutorFor(taskNode)
	if err != nil {
		return fmt.Errorf("task worktree finish: %w", err)
	}
	switch {
	case succeeded && t.Access == "write":
		commit, err := exec.CommitTaskWorktree(ctx, *tw,
			fmt.Sprintf("dag task %s (%s)", t.ID, t.AgentName))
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

// handleDagOutcomeUnknown freezes the parent thread exactly like the
// serial outcome_unknown path, then stops the engine: remaining tasks
// are cancelled by cancelGraph's bulk update and the graph never
// aggregates into a coordinator turn, so nothing auto-continues while
// the remote result is unverified.
func (e *dagEngine) handleDagOutcomeUnknown(runErr error) {
	s := e.sched
	ctx := context.Background()
	// The node-offline path may already have frozen this thread — only
	// notify once so operators don't see duplicate warnings.
	alreadyFrozen := false
	if cur, err := s.store.GetThread(ctx, e.threadID); err == nil && cur.Status == "outcome_unknown" {
		alreadyFrozen = true
	}
	_ = s.store.UpdateThreadStatus(ctx, e.threadID, "outcome_unknown")
	if th, err := s.store.GetThread(ctx, e.threadID); err == nil && !alreadyFrozen {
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
func (e *dagEngine) executeTask(t store.DagTask, runID, wsOverride, taskNode string) (string, error) {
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

	rt, err := s.runtimeForNode(taskNode, agent.Runtime)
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
	routableAgents := s.dispatchableAgents(taskNode, enabledAgents)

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
		BypassState: func() (bool, uint64) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if tc := s.threads[e.threadID]; tc != nil {
				return tc.bypassApproval, tc.bypassSeq
			}
			return false, 0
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
	// Action blocks are protocol for the serial chain; inside a task they
	// carry no scheduling meaning — strip them and keep the result text.
	clean, _, _, _ := prompt.ParseAction(reply)
	if strings.TrimSpace(clean) == "" {
		clean = reply
	}
	if reason, failed := parseTaskFailureMarker(clean); failed {
		_ = s.store.CompleteRun(sctx, runID, "failed", "dag_task", "TASK_FAILED: "+reason, "", endedAt.Unix(), durationMs)
		return clean, fmt.Errorf("task reported failure: %s", reason)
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

	return clean, nil
}

// claimDagTaskAgentAndNode resolves the executing agent (picking the least-busy
// capable candidate when the task carries an agent pool) and atomically claims
// both agent and execution node under assignMu.
func (e *dagEngine) claimDagTaskAgentAndNode(ctx context.Context, th store.Thread, t store.DagTask, hasWriteDeps bool) (store.Agent, dagAssignment, store.DagTask, error) {
	pool, perr := store.DagTaskAgentPool(t)
	if perr != nil || len(pool) == 0 {
		agent, err := e.sched.store.GetAgent(ctx, t.AgentID)
		if err != nil {
			return store.Agent{}, dagAssignment{}, t, fmt.Errorf("load agent: %w", err)
		}
		assign, err := e.sched.assignDagTaskNode(ctx, th, t, agent, hasWriteDeps)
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
	if cands, err := e.sched.dagNodeCandidates(ctx); err == nil {
		for _, c := range cands {
			nodeSlots[c.info.ID] = c.activeSlot
		}
	}

	var bestAgent store.Agent
	var bestAssign dagAssignment
	var bestTask store.DagTask
	bestActiveAgent := 1 << 30
	bestNodeSlot := 1 << 30
	found := false
	sawPaused := false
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
			candTask.Access = "read"
		}
		assign, aerr := e.sched.assignDagTaskNode(ctx, th, candTask, candAgent, hasWriteDeps)
		if aerr != nil {
			if errors.Is(aerr, errNodePaused) {
				sawPaused = true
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
	e.sched.mu.Lock()
	canPush := !e.sched.shuttingDown
	if canPush {
		e.sched.wg.Add(1)
	}
	e.sched.mu.Unlock()
	if canPush {
		go func() {
			defer e.sched.wg.Done()
			e.sched.handleGitReportPush(context.Background(), th, ch, pushRunID, summary)
		}()
	}
	return true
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
	if tc.running || s.updateDraining || s.writesFrozen {
		// The chain is mid-turn — or update entry protection is engaged —
		// so queue an explicit continuation instead of humanPending: the
		// followup path only scans human messages and would drop this
		// system-triggered resume. runChain's defer consumes pendingChain
		// exactly once when the chain ends; ResumePendingChains fires
		// drain-deferred triggers after an aborted switch.
		tc.pendingChain = &pendingChainTrigger{agentID: agentID, msgID: msgID}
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
			return "\n\n集成：执行节点不支持工作区集成，任务分支已保留。", false, false
		}
		e.setIntegrationStatus(writeTasks, "failed")
		return fmt.Sprintf("\n\n集成：失败 —— %v", err), false, false
	}

	switch res.Status {
	case "exists":
		e.setIntegrationStatus(writeTasks, "manual_required")
		return "\n\n集成：中止 —— " + res.Reason, false, false
	case "failed":
		e.setIntegrationStatus(writeTasks, "failed")
		return "\n\n集成：失败 —— " + res.Reason, false, false
	case "conflict":
		e.setIntegrationStatus(writeTasks, "conflict")
		return fmt.Sprintf("\n\n集成：冲突 —— %s，冲突文件：%s。集成工作区与任务分支均已保留，请人工处理。",
			res.Reason, boundRunes(strings.Join(res.Conflicts, ", "), 500)), false, false
	case "no_changes":
		e.setIntegrationStatus(writeTasks, "integrated")
		_ = exec.ReleaseIntegrationWorktree(context.Background(), res)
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
		return "\n\n集成：验证失败 —— " + boundRunes(vreport, 800) + "。集成工作区已保留。", false, false
	}

	// Ownership + lifecycle re-check before touching the parent: the
	// graph must still be active and the engine not cancelled — a
	// superseding dispatch or !stop during merge/verify must never let
	// this stale integration write the parent workspace.
	if ctx.Err() != nil {
		return "", false, true
	}
	if cur, gerr := s.store.GetTaskGraph(context.Background(), e.graphID); gerr != nil || cur.Status != "active" {
		e.setIntegrationStatus(writeTasks, "manual_required")
		return "\n\n集成：中止 —— 任务图已不再活跃，成果保留待人工处理。", false, false
	}
	if err := exec.UpdateParentWorkspace(ctx, th.WorkspacePath, baseSHA, res.HEAD); err != nil {
		if ctx.Err() != nil {
			return "", false, true
		}
		e.setIntegrationStatus(writeTasks, "blocked_parent")
		return fmt.Sprintf("\n\n集成：父工作区未更新 —— %v。集成工作区与成果已保留。", err), false, false
	}
	e.setIntegrationStatus(writeTasks, "integrated")
	_ = exec.ReleaseIntegrationWorktree(context.Background(), res)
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
	if e.sched.workflow == nil {
		return "集成验证：验证管理器不可用", false
	}
	return e.sched.workflow.VerifyWorkspace(ctx, th, ch, wsPath, "dag_integration")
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
	for i, t := range d.Tasks {
		agentRef := t.Agent
		if len(t.Pool) > 0 {
			agentRef = fmt.Sprintf("__pool__:%d", i)
		}
		spec.Tasks = append(spec.Tasks, dag.TaskSpec{
			ID:    t.ID,
			Agent: agentRef,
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
	// Agent resolution spans every online node, not just the thread's:
	// tasks may be pinned or auto-scheduled onto remote workers. Per-task
	// node hints are enforced below — thread-bound tasks still require
	// thread-node availability, explicit pins are capability-checked
	// against their target, and 'auto' defers to assign-time selection.
	unionSet := routableAgents
	if nm := s.getNodeMgr(); nm != nil {
		if enabled, err := s.store.ListAgents(ctx, true); err == nil {
			seen := make(map[string]bool, len(enabled))
			unionSet = make([]store.Agent, 0, len(enabled))
			for _, info := range nm.ListNodes() {
				if !info.Online {
					continue
				}
				avail, err := s.availableAgentsOnNode(info.ID, enabled)
				if err != nil {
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
	poolsByIndex := make(map[int][]store.Agent)
	poolsByTaskID := make(map[string][]store.Agent)
	for i, dt := range act.Dispatch.Tasks {
		tid := strings.TrimSpace(dt.ID)
		if len(dt.Pool) > 0 {
			members := make([]store.Agent, 0, len(dt.Pool))
			seenMember := make(map[string]bool, len(dt.Pool))
			for _, ref := range dt.Pool {
				a, aerr := resolveOne(ref)
				if aerr != nil {
					return "", 0, fmt.Errorf("task %q pool: %w", tid, aerr)
				}
				if !seenMember[a.ID] {
					seenMember[a.ID] = true
					members = append(members, a)
				}
			}
			if len(members) > 0 {
				poolsByIndex[i] = members
				poolsByTaskID[tid] = members
			}
		} else if strings.EqualFold(strings.TrimSpace(dt.Agent), "auto") {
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
				return "", 0, fmt.Errorf("task %q auto pool has no enabled agents on online nodes", tid)
			}
			poolsByIndex[-1] = members
			poolsByTaskID[tid] = members
		}
	}
	resolve := func(ref string) (string, string, bool, error) {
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
	g, err := dag.Validate(dagSpecFromDispatch(act.Dispatch), resolve, dag.Options{})
	if err != nil {
		return "", 0, err
	}

	nodeHints := make(map[string]string, len(act.Dispatch.Tasks))
	for _, dt := range act.Dispatch.Tasks {
		nodeHints[strings.TrimSpace(dt.ID)] = normalizeNodeHint(dt.Node)
	}
	// Per-hint enforcement: thread-bound tasks must be servable on the
	// thread's node; explicit pins are capability-checked now so a bad
	// pin rejects the whole dispatch instead of failing mid-graph. A pin
	// to a foreign node is additionally rejected up front when the task
	// transitively depends on write tasks — their result branches only
	// exist in the workspace node's repository, so no foreign node can
	// prove it holds the same artifacts ('auto' is allowed: the
	// allocator confines such tasks to the workspace node).
	bound := node.NormalizeNodeID(th.NodeID)
	for _, t := range g.Tasks {
		hint := nodeHints[t.ID]
		if hint != "" && hint != dagAutoNodeHint && hint != bound && g.HasTransitiveWriteDep(t.ID) {
			return "", 0, fmt.Errorf("task %s depends on write tasks whose result branches only exist on workspace node %s; pin it there or use \"auto\"", t.ID, bound)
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
					return "", 0, fmt.Errorf("task %s pool has no agent available on node %s", t.ID, node.NormalizeNodeID(th.NodeID))
				}
			} else if findAgentByID(t.AgentID, routableAgents).ID == "" {
				return "", 0, fmt.Errorf("task %s agent %q is not available on node %s", t.ID, t.AgentName, node.NormalizeNodeID(th.NodeID))
			}
		case hint != dagAutoNodeHint:
			if cands, cerr := s.dagNodeCandidates(ctx); cerr == nil {
				var info *node.NodeInfo
				for i := range cands {
					if cands[i].info.ID == hint {
						cp := cands[i].info
						info = &cp
						break
					}
				}
				if info == nil {
					return "", 0, fmt.Errorf("task %s pins unknown or offline node %q", t.ID, hint)
				}
				if len(poolMembers) > 0 {
					var lastCapErr error
					okAny := false
					for _, pm := range poolMembers {
						tt := store.DagTask{ID: t.ID, Access: t.Access}
						if cerr := checkDagNodeCapability(*info, tt, pm, node.NormalizeNodeID(th.NodeID)); cerr == nil {
							okAny = true
							break
						} else {
							lastCapErr = cerr
						}
					}
					if !okAny {
						return "", 0, fmt.Errorf("task %s pool: %w", t.ID, lastCapErr)
					}
				} else {
					agent, aerr := s.store.GetAgent(ctx, t.AgentID)
					if aerr != nil {
						return "", 0, aerr
					}
					tt := store.DagTask{ID: t.ID, Access: t.Access}
					if cerr := checkDagNodeCapability(*info, tt, agent, node.NormalizeNodeID(th.NodeID)); cerr != nil {
						return "", 0, fmt.Errorf("task %s: %w", t.ID, cerr)
					}
				}
			}
		}
	}

	// A newer dispatch supersedes the thread's current graph: stop its
	// engine and WAIT — bounded — for in-flight task goroutines to fully
	// exit (worktree commit/release included) before the store-level
	// supersede. e.done only closes after the engine's tasksWg drains,
	// so a timeout means old task work may still be live: refuse to
	// start a conflicting new graph rather than overlap it.
	if e := s.dagEngineFor(th.ID); e != nil {
		e.cancel()
		wctx, wcancel := context.WithTimeout(ctx, dagEngineDrainTimeout)
		select {
		case <-e.done:
		case <-wctx.Done():
			wcancel()
			return "", 0, fmt.Errorf("previous task graph is still draining; retry shortly")
		}
		wcancel()
	}

	graphID = fmt.Sprintf("dag-%d", time.Now().UnixNano())
	row := store.TaskGraph{
		ID:                 graphID,
		ThreadID:           th.ID,
		CoordinatorAgentID: dispatcher.ID,
		Status:             "active",
		AutoReport:         act.Dispatch.AutoReport,
	}
	tasks := make([]store.DagTask, 0, len(g.Tasks))
	for _, t := range g.Tasks {
		var poolIDs []string
		for _, pm := range poolsByTaskID[t.ID] {
			poolIDs = append(poolIDs, pm.ID)
		}
		tasks = append(tasks, store.DagTask{
			GraphID:   graphID,
			ThreadID:  th.ID,
			ID:        t.ID,
			Goal:      t.Goal,
			AgentID:   t.AgentID,
			AgentName: t.AgentName,
			AgentPool: marshalDeps(poolIDs),
			Access:    t.Access,
			Deps:      marshalDeps(t.Deps),
			NodeHint:  nodeHints[t.ID],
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
