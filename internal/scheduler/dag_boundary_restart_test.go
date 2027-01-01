package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// dag_boundary_restart_test.go — the DAG counterpart of the !stop-boundary
// restart regressions (scheduler_stop_regression_test.go) pushed through a
// REAL hub kill, reusing the hard_restart_test.go subprocess machinery.
//
// The window under test: a human !stop lands while DAG work is in flight.
// StopThread persists the stop boundary — the system note plus
// MarkThreadStopBoundary (cancel_seq AND runs.boundary_covered = 1) — but
// the DAG cancellation (engine cancelGraph -> CancelActiveTaskGraphByID)
// and the in-flight turns' terminal run states are still uncommitted when
// the hub process is SIGKILLed. At kill time the database therefore holds:
//
//	threads.cancel_seq      = boundary committed
//	runs.boundary_covered   = 1 on every pre-stop run
//	runs.outcome_cause      = 'online' verdicts already received
//	dag_tasks               = 'running' / 'in_review', graphs 'active'
//	runs                    = 'running', never finalized
//	thread_outcomes         = no freeze marker
//
// Covered shapes: a 'running' execution turn (th-run/g-run/ta) and an
// 'in_review' review turn (th-rev/g-rev/t1, whose run_id points at the
// reviewer run). th-frozen carries an already-frozen DAG round seeded
// BEFORE the kill — the control proving !stop cannot downgrade a guard.
//
// Desired post-restart state (what the fix must deliver):
//
//   - boundary-covered old rounds are decided work: the covered dag_tasks
//     resolve 'cancelled' (the operator's cancel completes), their runs
//     stay 'interrupted' with the 'online' attribution preserved for
//     forensics — never upgraded to outcome_unknown, never auto_resumed,
//     never re-executed;
//   - neither covered thread re-freezes: status stays 'open', no
//     thread_outcomes marker, wake_pending = 0, no auto-resume notice,
//     no recovery execution;
//   - NEW post-boundary work keeps full protection: a fresh graph whose
//     turn is lost to a real worker disconnect freezes 'node' and
//     auto-resumes exactly once on reconnect; a fresh graph whose turn
//     answers outcome_unknown on a live connection freezes 'online' and
//     stays frozen across every scan;
//   - the pre-frozen th-frozen keeps outcome_unknown even after a real
//     !stop — the boundary is recorded but the guard is never downgraded.
//
// On the unfixed baseline RecoverOnStartup's DAG sweep upgrades the
// covered running/in_review tasks to outcome_unknown and freezes both
// threads 'startup'/'graphs' — decided work the human already stopped is
// re-guarded as if it were a fresh anomaly, and the 'online'-attributed
// runs then veto every later freeze's auto-resume on those threads. This
// test therefore FAILS on the baseline by design; the post-fix pass is
// verified by the integration gate.
//
// File protocol inside CORDLOOM_DBR_DIR (same style as hard_restart):
//
//	ready          crash child -> parent: boundary committed, park for kill
//	covered.json   crash child -> resume child/parent: covered run ids
//	result.json    resume child -> parent: post-restart observations
//	<phase>.log    child's stdout+stderr

const (
	dbrEnvHelper = "CORDLOOM_DBR_HELPER"
	dbrEnvPhase  = "CORDLOOM_DBR_PHASE"
	dbrEnvDir    = "CORDLOOM_DBR_DIR"

	dbrPhaseCrash  = "dbr-crash"
	dbrPhaseResume = "dbr-resume"
)

// dbrIDs names every persisted row the scenario seeds so the crash child,
// resume child and parent assert on the same identities.
const (
	dbrThreadRun    = "th-run"
	dbrThreadRev    = "th-rev"
	dbrThreadFrz    = "th-frozen"
	dbrGraphRun     = "g-run"
	dbrGraphRev     = "g-rev"
	dbrGraphFrz     = "g-frz"
	dbrGraphNew     = "g-new"
	dbrGraphOnline  = "g-ol"
	dbrTaskRun      = "ta"
	dbrTaskRev      = "t1"
	dbrTaskFrz      = "tf"
	dbrTaskNew      = "tb"
	dbrTaskOnline   = "to"
	dbrRunFrz       = "run-frz"
	dbrAgentRemoter = "remoter"
	dbrAgentWriter  = "writer"
	dbrAgentRView   = "rview"
	dbrAgentOnliner = "onliner"
	dbrAgentCoord   = "dcoord"
	dbrNode         = "node-a"
)

// TestSchedulerDagBoundaryRestartHelper is the re-exec entry point — the
// dbrSpawn counterpart of TestSchedulerHardRestartHelper.
func TestSchedulerDagBoundaryRestartHelper(t *testing.T) {
	if os.Getenv(dbrEnvHelper) != "1" {
		return
	}
	os.Exit(dbrHelperMain())
}

func dbrHelperMain() int {
	dir := os.Getenv(dbrEnvDir)
	switch os.Getenv(dbrEnvPhase) {
	case dbrPhaseCrash:
		return dbrCrashMain(dir)
	case dbrPhaseResume:
		return dbrResumeMain(dir)
	}
	fmt.Fprintf(os.Stderr, "dbr helper: unknown phase %q\n", os.Getenv(dbrEnvPhase))
	return 2
}

// dbrSpawn launches the test binary re-executed as a helper process —
// hrSpawn with the dbr env contract.
func dbrSpawn(t *testing.T, dir, phase, tag string) *hrProc {
	t.Helper()
	logPath := filepath.Join(dir, tag+".log")
	logf, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("dbr log file: %v", err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestSchedulerDagBoundaryRestartHelper$")
	cmd.Env = append(os.Environ(),
		dbrEnvHelper+"=1",
		dbrEnvPhase+"="+phase,
		dbrEnvDir+"="+dir,
	)
	cmd.Stdout = logf
	cmd.Stderr = logf
	if err := cmd.Start(); err != nil {
		_ = logf.Close()
		t.Fatalf("spawn dbr %s helper: %v", phase, err)
	}
	p := &hrProc{cmd: cmd, done: make(chan error, 1)}
	go func() { p.done <- cmd.Wait() }()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Kill()
			select {
			case <-p.done:
			case <-time.After(5 * time.Second):
			}
		}
		_ = logf.Close()
	})
	return p
}

// ---------------------------------------------------------------------------
// crash-phase child: real hub + real worker RPC + file SQLite
// ---------------------------------------------------------------------------

// dbrCrashHandler parks the two in-flight target turns: the 'running'
// execution turn on th-run (agent remoter) and the 'in_review' review turn
// on th-rev (agent rview — the writer turn completes normally first so the
// task reaches review). Each parked turn closes its entered channel, then
// waits forever: the parent's SIGKILL lands while the turn, the DAG
// cancellation and the run finalize are all still uncommitted.
func dbrCrashHandler(dir string, enteredRun, enteredRev chan<- struct{}) runtime.MockHandler {
	var runOnce, revOnce sync.Once
	park := func(tctx context.Context, ch chan<- struct{}, once *sync.Once, mark string) (string, error) {
		once.Do(func() { close(ch) })
		_ = os.WriteFile(filepath.Join(dir, "entered-"+mark), []byte("parked"), 0o600)
		deadline := time.Now().Add(10 * time.Minute)
		for {
			select {
			case <-tctx.Done():
				return "", tctx.Err()
			default:
			}
			if time.Now().After(deadline) {
				return "", fmt.Errorf("dbr crash park timeout")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		switch agent.ID {
		case dbrAgentWriter:
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte("feat\n"), 0o644); err != nil {
				return "", err
			}
			return "实现完成", nil
		case dbrAgentRView:
			return park(tctx, enteredRev, &revOnce, "rev")
		case dbrAgentRemoter:
			return park(tctx, enteredRun, &runOnce, "run")
		default:
			return reportHandler(tctx, agent, th, init, prompt, onEvent)
		}
	}
}

// dbrCoveredRunIDs is the covered.json payload shared crash -> resume ->
// parent: the run ids the stop boundary covered, per thread.
type dbrCoveredRunIDs struct {
	Run string `json:"run"`
	Rev string `json:"rev"`
}

func dbrCrashMain(dir string) int {
	fail := func(format string, args ...any) int {
		fmt.Fprintf(os.Stderr, "dbr-crash: "+format+"\n", args...)
		return 1
	}
	ctx := context.Background()
	dbPath := filepath.Join(dir, "db", "test.db")

	st, err := store.Open(dbPath)
	if err != nil {
		return fail("open store: %v", err)
	}
	cfg := &config.Config{
		Defaults: config.Defaults{
			// Two task turns must hold node slots concurrently (the exec
			// turn parks while the review turn is still being set up).
			MaxConcurrentRuns:  4,
			MaxIdleACPProcs:    1,
			TurnBudget:         50,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		return fail("seed: %v", err)
	}
	repo := filepath.Join(dir, "repo")
	if err := hrGitInit(repo); err != nil {
		return fail("git repo: %v", err)
	}

	mkThread := func(id, wsPath, wsType string) error {
		if err := st.CreateThread(ctx, store.Thread{
			ID: id, ChannelID: "ch-1", DiscordThreadID: "dth-" + id, Title: id,
			WorkspacePath: wsPath, WorkspaceType: wsType, Status: "open", TurnBudget: 50,
		}); err != nil {
			return err
		}
		return st.UpdateThreadNodeID(ctx, id, dbrNode)
	}
	if err := mkThread(dbrThreadRun, filepath.Join(dir, "ws-"+dbrThreadRun), "empty"); err != nil {
		return fail("thread run: %v", err)
	}
	if err := mkThread(dbrThreadRev, repo, "dir"); err != nil {
		return fail("thread rev: %v", err)
	}
	if err := mkThread(dbrThreadFrz, filepath.Join(dir, "ws-"+dbrThreadFrz), "empty"); err != nil {
		return fail("thread frozen: %v", err)
	}
	// Every thread stays bound to node-a: WRITE tasks may only run on the
	// workspace node, and the auto-resume coordinator wake resolves its
	// runtime on the same node — dcoord advertises remote-mock there.
	for _, a := range []store.Agent{
		{ID: dbrAgentRemoter, Name: dbrAgentRemoter, Runtime: "remote-mock", Mode: "accept-edits", Enabled: true},
		{ID: dbrAgentWriter, Name: dbrAgentWriter, Runtime: "remote-mock", Mode: "accept-edits", Enabled: true},
		{ID: dbrAgentRView, Name: dbrAgentRView, Runtime: "remote-mock", Mode: "plan", Enabled: true},
		{ID: dbrAgentOnliner, Name: dbrAgentOnliner, Runtime: "remote-mock", Mode: "plan", Enabled: true},
		{ID: dbrAgentCoord, Name: dbrAgentCoord, Runtime: "remote-mock", Mode: "plan", Enabled: true},
	} {
		if err := st.CreateAgent(ctx, a); err != nil {
			return fail("agent %s: %v", a.ID, err)
		}
	}

	// th-frozen: an already-frozen DAG round awaiting MANUAL handling —
	// the same shape freezeGraphUnknown leaves for an unattributed
	// freeze: human trigger, outcome_unknown task+run, 'graphs' marker
	// with NO cause. Unattributed freezes never auto-resume on any
	// reconnect, so this control survives the crash child's own worker
	// online event and isolates exactly what a later !stop must not
	// downgrade.
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: dbrThreadFrz, AuthorType: "human", AuthorID: "human", Kind: "speech",
		Content: "@remoter FRZ-ORIGIN",
	}); err != nil {
		return fail("frz message: %v", err)
	}
	frzTask := store.DagTask{
		GraphID: dbrGraphFrz, ThreadID: dbrThreadFrz, ID: dbrTaskFrz,
		Goal: "冻结任务", AgentID: dbrAgentRemoter, AgentName: dbrAgentRemoter,
		Access: "read", Deps: "[]", Status: "outcome_unknown",
		RunID: dbrRunFrz, FinishedAt: time.Now().Unix(),
	}
	if err := st.CreateTaskGraph(ctx,
		store.TaskGraph{ID: dbrGraphFrz, ThreadID: dbrThreadFrz, CoordinatorAgentID: dbrAgentCoord, Status: "active"},
		[]store.DagTask{frzTask}); err != nil {
		return fail("frz graph: %v", err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: dbrRunFrz, ThreadID: dbrThreadFrz, AgentID: dbrAgentRemoter,
		Status: "running", StartedAt: time.Now().Unix(),
	}); err != nil {
		return fail("frz run: %v", err)
	}
	if err := st.MarkDagRunOutcomeUnknown(ctx, dbrRunFrz, "ambiguous worker outcome", "", "", ""); err != nil {
		return fail("frz run outcome: %v", err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, dbrThreadFrz, "", "", "", "graphs", dbrGraphFrz); err != nil {
		return fail("frz freeze: %v", err)
	}

	// Live graphs: th-run's exec turn parks 'running'; th-rev's write turn
	// completes and its review turn parks 'in_review'.
	ta := store.DagTask{
		GraphID: dbrGraphRun, ThreadID: dbrThreadRun, ID: dbrTaskRun,
		Goal: "DBR-RUN-TASK", AgentID: dbrAgentRemoter, AgentName: dbrAgentRemoter,
		Access: "read", Deps: "[]", Status: "pending",
	}
	if err := st.CreateTaskGraph(ctx,
		store.TaskGraph{ID: dbrGraphRun, ThreadID: dbrThreadRun, CoordinatorAgentID: dbrAgentCoord, Status: "active"},
		[]store.DagTask{ta}); err != nil {
		return fail("run graph: %v", err)
	}
	t1 := store.DagTask{
		GraphID: dbrGraphRev, ThreadID: dbrThreadRev, ID: dbrTaskRev,
		Goal: "DBR-REV-TASK", AgentID: dbrAgentWriter, AgentName: dbrAgentWriter,
		Access: "write", Deps: "[]", Status: "pending",
		ReviewerAgentID: dbrAgentRView, MaxRetries: 1,
	}
	if err := st.CreateTaskGraph(ctx,
		store.TaskGraph{ID: dbrGraphRev, ThreadID: dbrThreadRev, CoordinatorAgentID: dbrAgentCoord, Status: "active"},
		[]store.DagTask{t1}); err != nil {
		return fail("rev graph: %v", err)
	}

	// Hub + worker infra — identical wiring to hardRestartCrashMain.
	localRT := newRecRuntime(reportHandler)
	enteredRun := make(chan struct{})
	enteredRev := make(chan struct{})
	remoteRT := newRecRuntime(dbrCrashHandler(dir, enteredRun, enteredRev))
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": localRT}, coord, fm, filepath.Join(dir, "runlogs"))
	wsMgr := workspace.NewManager(filepath.Join(dir, "ws-mgr"))
	sched.SetWorkspaceManager(wsMgr)
	local := node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"mock": localRT})
	mgr := node.NewManager(local, nil, "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	sched.SetNodeManager(mgr)

	w, err := node.NewWorker(node.WorkerConfig{
		HubURL:          "ws" + strings.TrimPrefix(srv.URL, "http"),
		Token:           "tok",
		NodeID:          dbrNode,
		WorkspaceRoot:   filepath.Join(dir, "ws-"+dbrNode),
		Runtimes:        map[string]runtime.Runtime{"remote-mock": remoteRT},
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		return fail("worker: %v", err)
	}
	wctx, wcancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(wctx) }()
	defer func() {
		wcancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
		w.Shutdown()
		srv.Close()
		mgr.Shutdown()
	}()

	onlineDeadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := mgr.Get(dbrNode); err == nil {
			break
		}
		select {
		case err := <-done:
			return fail("worker exited before online: %v", err)
		default:
		}
		if time.Now().After(onlineDeadline) {
			return fail("worker never came online")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Launch both engines; their frontier tasks claim node-a and park in
	// the worker handler.
	sched.launchTaskGraph(ctx, dbrThreadRun, dbrGraphRun)
	sched.launchTaskGraph(ctx, dbrThreadRev, dbrGraphRev)

	waitEntered := func(ch chan struct{}, mark string) bool {
		deadline := time.Now().Add(120 * time.Second)
		for {
			select {
			case <-ch:
				return true
			case err := <-done:
				fmt.Fprintf(os.Stderr, "dbr-crash: worker exited while waiting %s: %v\n", mark, err)
				return false
			default:
			}
			if time.Now().After(deadline) {
				return false
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !waitEntered(enteredRun, "run") {
		return fail("exec turn never parked")
	}
	if !waitEntered(enteredRev, "rev") {
		return fail("review turn never parked")
	}

	// Both turns are provably in flight: stamp the 'online' anomaly verdict
	// on each run exactly like the live verdict path does while the turn
	// is still running (persisted before finalize, durable side record
	// included).
	covered := dbrCoveredRunIDs{}
	for _, tc := range []struct {
		graph string
		task  string
		into  *string
	}{
		{dbrGraphRun, dbrTaskRun, &covered.Run},
		{dbrGraphRev, dbrTaskRev, &covered.Rev},
	} {
		tk, err := st.GetDagTask(ctx, tc.graph, tc.task)
		if err != nil {
			return fail("task %s/%s: %v", tc.graph, tc.task, err)
		}
		if tk.RunID == "" {
			return fail("task %s/%s has no run_id (status %s)", tc.graph, tc.task, tk.Status)
		}
		applied, err := st.MarkRunOutcomeOnline(ctx, tk.RunID, "ambiguous worker outcome")
		if err != nil || !applied {
			return fail("MarkRunOutcomeOnline %s = applied %v err %v", tk.RunID, applied, err)
		}
		*tc.into = tk.RunID
	}
	if raw, err := json.Marshal(covered); err == nil {
		_ = os.WriteFile(filepath.Join(dir, "covered.json"), raw, 0o600)
	}

	// The human boundary — the exact persisted effects of StopThread,
	// in its own order: the system note lands first (below the boundary),
	// then MarkThreadStopBoundary pins cancel_seq AND flips every existing
	// run's boundary_covered to 1. The engine cancel and the turn/run
	// finalize are deliberately NOT invoked: the SIGKILL lands in the
	// window where the boundary is committed but the DAG cancellation and
	// terminal states are not.
	for _, tid := range []string{dbrThreadRun, dbrThreadRev} {
		if _, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID: tid, AuthorType: "system", AuthorID: "system", Kind: "speech",
			Content: "（系统提示）人类执行了 !stop/停止操作：运行中的回合、后台验证任务、任务图及当前活动批次均已终止或取消。请勿假设此前任务仍在运行；如需继续请等待新的人工指令或批次下发。",
		}); err != nil {
			return fail("stop note %s: %v", tid, err)
		}
		if err := st.MarkThreadStopBoundary(ctx, tid); err != nil {
			return fail("stop boundary %s: %v", tid, err)
		}
	}

	// Everything the window needs is committed: tell the parent it may
	// verify and kill us. Park until SIGTERM/SIGINT — explicit signal set,
	// same reason as the hard_restart crash child (async-preemption
	// SIGURG must not end the park).
	hrWriteSignal(filepath.Join(dir, "ready"))
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	select {
	case <-sig:
		return 0
	case <-time.After(15 * time.Minute):
		return fail("park timeout")
	}
}

// ---------------------------------------------------------------------------
// resume-phase child: fresh hub + fresh worker on the reopened database
// ---------------------------------------------------------------------------

// dbrResult is everything the resume child observed — the parent's
// assertions run against this plus its own store reads.
type dbrResult struct {
	Err                     string `json:"err,omitempty"`
	RecoverMerged           int    `json:"recover_merged"`
	RecoverInterruptedRuns  int    `json:"recover_interrupted_runs"`
	RecoverInterruptedGraph int    `json:"recover_interrupted_graphs"`

	// Phase-A snapshot: covered threads right after restart recovery and
	// reconnect scans, BEFORE any new work is dispatched.
	RunThreadStatus string `json:"run_thread_status"`
	RunFrozen       bool   `json:"run_frozen"`
	RunWakePending  bool   `json:"run_wake_pending"`
	RunTaskStatus   string `json:"run_task_status"`
	RunGraphStatus  string `json:"run_graph_status"`
	RunRunStatus    string `json:"run_run_status"`
	RunRunCause     string `json:"run_run_cause"`
	RevThreadStatus string `json:"rev_thread_status"`
	RevFrozen       bool   `json:"rev_frozen"`
	RevWakePending  bool   `json:"rev_wake_pending"`
	RevTaskStatus   string `json:"rev_task_status"`
	RevGraphStatus  string `json:"rev_graph_status"`
	RevRunStatus    string `json:"rev_run_status"`
	RevRunCause     string `json:"rev_run_cause"`

	// th-frozen control: seeded freeze + real !stop after restart.
	FrzThreadStatus string `json:"frz_thread_status"`
	FrzTaskStatus   string `json:"frz_task_status"`
	FrzRunStatus    string `json:"frz_run_status"`
	FrzWakePending  bool   `json:"frz_wake_pending"`
	FrzStopApplied  bool   `json:"frz_stop_applied"`

	// Phase B: post-boundary new round lost to a real worker disconnect.
	NewPhaseErr      string `json:"new_phase_err,omitempty"`
	NewFreezeCause   string `json:"new_freeze_cause"`
	NewFreezeKind    string `json:"new_freeze_kind"`
	NewFreezeRef     string `json:"new_freeze_ref"`
	NewThreadStatus  string `json:"new_thread_status"`
	NewTaskStatus    string `json:"new_task_status"`
	NewRunStatus     string `json:"new_run_status"`
	NewWakePending   bool   `json:"new_wake_pending"`
	NewResumeNotices int    `json:"new_resume_notices"`

	// Phase C: post-boundary online anomaly on th-rev.
	OlPhaseErr      string `json:"ol_phase_err,omitempty"`
	OlThreadStatus  string `json:"ol_thread_status"`
	OlTaskStatus    string `json:"ol_task_status"`
	OlRunStatus     string `json:"ol_run_status"`
	OlRunCause      string `json:"ol_run_cause"`
	OlWakePending   bool   `json:"ol_wake_pending"`
	OlFrozenRescans bool   `json:"ol_frozen_rescans"`

	// Final controls re-read after every phase.
	FrzFinalStatus string `json:"frz_final_status"`
	FrzFinalTask   string `json:"frz_final_task"`
	FrzFinalWake   bool   `json:"frz_final_wake"`

	RemoteTurns      int `json:"remote_turns"`
	LocalTurns       int `json:"local_turns"`
	RunResumeNotices int `json:"run_resume_notices"`
	RevResumeNotices int `json:"rev_resume_notices"`
	FrzResumeNotices int `json:"frz_resume_notices"`
	PendingVerdicts  int `json:"pending_verdicts"`
}

// dbrPoll polls cond until it holds or the timeout elapses — the
// child-process counterpart of the *testing.T wait helpers.
func dbrPoll(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(25 * time.Millisecond)
	}
	return cond()
}

// dbrThreadView reads the freeze/wake view of one thread.
func dbrThreadView(st *store.Store, tid string) (status string, frozen bool, wake bool) {
	ctx := context.Background()
	if th, err := st.GetThread(ctx, tid); err == nil {
		status = th.Status
	}
	if list, err := st.ListOutcomeUnknownThreads(ctx); err == nil {
		for _, ft := range list {
			if ft.ID == tid {
				frozen = true
			}
		}
	}
	if wk, err := st.GetOutcomeWake(ctx, tid); err == nil {
		wake = wk.WakePending
	}
	return status, frozen, wake
}

// dbrTaskGraphView reads one dag task + its parent graph status.
func dbrTaskGraphView(st *store.Store, graphID, taskID string) (taskStatus, graphStatus string) {
	ctx := context.Background()
	if tk, err := st.GetDagTask(ctx, graphID, taskID); err == nil {
		taskStatus = tk.Status
	}
	if g, err := st.GetTaskGraph(ctx, graphID); err == nil {
		graphStatus = g.Status
	}
	return taskStatus, graphStatus
}

// dbrRunView reads one run's status + 'online' attribution flag.
func dbrRunView(st *store.Store, runID string) (status, cause string) {
	ctx := context.Background()
	if r, err := st.GetRun(ctx, runID); err == nil {
		status = r.Status
	}
	if oc, _, _, err := st.RunOutcomeAttribution(ctx, runID); err == nil {
		cause = oc
	}
	return status, cause
}

func dbrResumeMain(dir string) int {
	out := dbrResult{}
	fail := func(err error) int {
		out.Err = err.Error()
		if raw, merr := json.Marshal(out); merr == nil {
			_ = os.WriteFile(filepath.Join(dir, "result.json"), raw, 0o600)
		}
		fmt.Fprintf(os.Stderr, "dbr-resume: %v\n", err)
		return 1
	}
	ctx := context.Background()
	dbPath := filepath.Join(dir, "db", "test.db")

	st, err := store.Open(dbPath)
	if err != nil {
		return fail(fmt.Errorf("open store: %w", err))
	}
	// Daemon-boot sequence: startup recovery before any hub worker exists.
	res, err := st.RecoverOnStartup(ctx)
	if err != nil {
		return fail(fmt.Errorf("recover: %w", err))
	}
	out.RecoverMerged = res.MergedOnlineVerdicts
	out.RecoverInterruptedRuns = res.InterruptedRuns
	out.RecoverInterruptedGraph = res.InterruptedTaskGraphs

	// Resume-side worker runtime: the phase-B disconnect turn parks once
	// (parkArmed) so the parent-of-this-child — the test itself — can drop
	// the worker connection mid-turn; the phase-C turn answers
	// outcome_unknown on the live connection; everything else reports.
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	var parkArmed atomic.Bool
	remoteRT := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		switch agent.ID {
		case dbrAgentWriter:
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte("feat\n"), 0o644); err != nil {
				return "", err
			}
			return "实现完成", nil
		case dbrAgentOnliner:
			return "", fmt.Errorf("%w: DBR-ONLINE-ANOMALY", runtime.ErrOutcomeUnknown)
		case dbrAgentRemoter:
			if parkArmed.CompareAndSwap(true, false) {
				enteredOnce.Do(func() { close(entered) })
				select {
				case <-release:
					return reportHandler(tctx, agent, th, init, prompt, onEvent)
				case <-tctx.Done():
					return "", tctx.Err()
				case <-time.After(90 * time.Second):
					return "", fmt.Errorf("dbr resume park timeout")
				}
			}
			return reportHandler(tctx, agent, th, init, prompt, onEvent)
		default:
			return reportHandler(tctx, agent, th, init, prompt, onEvent)
		}
	})

	localRT := newRecRuntime(reportHandler)
	fm := &sqMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": localRT}, coord, fm, filepath.Join(dir, "runlogs2"))
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	}()
	wsMgr := workspace.NewManager(filepath.Join(dir, "ws-mgr2"))
	sched.SetWorkspaceManager(wsMgr)
	local := node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"mock": localRT})
	mgr := node.NewManager(local, nil, "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	sched.SetNodeManager(mgr)
	defer func() {
		srv.Close()
		mgr.Shutdown()
		_ = st.CheckpointAndClose()
	}()

	// Phase D pre-worker: a REAL !stop on the already-frozen DAG thread.
	// The boundary is recorded but the unattributed guard must never be
	// downgraded — and no reconnect scan may ever lift it.
	out.FrzStopApplied = sched.StopThread(ctx, dbrThreadFrz)

	w, err := node.NewWorker(node.WorkerConfig{
		HubURL:          "ws" + strings.TrimPrefix(srv.URL, "http"),
		Token:           "tok",
		NodeID:          dbrNode,
		WorkspaceRoot:   filepath.Join(dir, "ws-"+dbrNode+"-r"),
		Runtimes:        map[string]runtime.Runtime{"remote-mock": remoteRT},
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		return fail(fmt.Errorf("worker: %w", err))
	}
	wctx, wcancel := context.WithCancel(ctx)
	wdone := make(chan error, 1)
	go func() { wdone <- w.Run(wctx) }()
	defer func() {
		wcancel()
		select {
		case <-wdone:
		case <-time.After(3 * time.Second):
		}
		w.Shutdown()
	}()

	if !dbrPoll(30*time.Second, func() bool {
		_, err := mgr.Get(dbrNode)
		return err == nil
	}) {
		return fail(fmt.Errorf("worker never came online"))
	}

	// The node-online callback already ran its resume scan; repeat it so
	// every chance to wrongly lift a guard is exercised.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	// Give any (wrongly) fired wake turn time to reach an executor.
	time.Sleep(time.Second)

	// ---- Phase A: covered-state snapshot -------------------------------
	var covered dbrCoveredRunIDs
	if raw, err := os.ReadFile(filepath.Join(dir, "covered.json")); err == nil {
		_ = json.Unmarshal(raw, &covered)
	}
	out.RunThreadStatus, out.RunFrozen, out.RunWakePending = dbrThreadView(st, dbrThreadRun)
	out.RunTaskStatus, out.RunGraphStatus = dbrTaskGraphView(st, dbrGraphRun, dbrTaskRun)
	if covered.Run != "" {
		out.RunRunStatus, out.RunRunCause = dbrRunView(st, covered.Run)
	}
	out.RevThreadStatus, out.RevFrozen, out.RevWakePending = dbrThreadView(st, dbrThreadRev)
	out.RevTaskStatus, out.RevGraphStatus = dbrTaskGraphView(st, dbrGraphRev, dbrTaskRev)
	if covered.Rev != "" {
		out.RevRunStatus, out.RevRunCause = dbrRunView(st, covered.Rev)
	}
	out.FrzThreadStatus, _, out.FrzWakePending = dbrThreadView(st, dbrThreadFrz)
	out.FrzTaskStatus, _ = dbrTaskGraphView(st, dbrGraphFrz, dbrTaskFrz)
	if stt, cause := dbrRunView(st, dbrRunFrz); cause != "" || stt != "" {
		out.FrzRunStatus = stt
	}

	// ---- Phase B: post-boundary new round -> real disconnect -> resume --
	// A fresh graph on th-run is NEW undecided work (boundary_covered=0):
	// its turn parks, the worker is killed mid-turn for real, the thread
	// freezes 'node', and the reconnect must auto-resume exactly once.
	// Like every real dispatch, the round is preceded by a human
	// instruction consumed by the (already finished) coordinator turn —
	// without it the freeze head would sit AT the old !stop boundary and
	// the resume guard could never distinguish new work from covered work.
	parkArmed.Store(true)
	dispatch := func(threadID, runID, content string) error {
		m, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID: threadID, AuthorType: "human", AuthorID: "human", Kind: "speech",
			Content: content,
		})
		if err != nil {
			return err
		}
		return st.CreateRun(ctx, store.Run{
			ID: runID, ThreadID: threadID, AgentID: dbrAgentCoord,
			TriggerMsgID: m.ID, Status: "done",
			StartedAt: time.Now().Unix(), EndedAt: time.Now().Unix(),
		})
	}
	if err := dispatch(dbrThreadRun, "run-dispatch-new", "@dcoord DBR-NEW-ROUND"); err != nil {
		out.NewPhaseErr = fmt.Sprintf("dispatch message: %v", err)
	} else if err := st.CreateTaskGraph(ctx,
		store.TaskGraph{ID: dbrGraphNew, ThreadID: dbrThreadRun, CoordinatorAgentID: dbrAgentCoord, Status: "active"},
		[]store.DagTask{{
			GraphID: dbrGraphNew, ThreadID: dbrThreadRun, ID: dbrTaskNew,
			Goal: "DBR-NEW-TASK", AgentID: dbrAgentRemoter, AgentName: dbrAgentRemoter,
			Access: "read", Deps: "[]", Status: "pending",
		}}); err != nil {
		out.NewPhaseErr = fmt.Sprintf("create g-new: %v", err)
	} else {
		sched.launchTaskGraph(ctx, dbrThreadRun, dbrGraphNew)
		if !dbrPoll(20*time.Second, func() bool {
			select {
			case <-entered:
				return true
			default:
				return false
			}
		}) {
			out.NewPhaseErr = "new-round turn never reached the worker"
		} else {
			// Real disconnect: kill the worker while its turn request is
			// genuinely in flight.
			wcancel()
			select {
			case <-wdone:
			case <-time.After(5 * time.Second):
			}
			w.Shutdown()
			if !dbrPoll(15*time.Second, func() bool {
				th, err := st.GetThread(ctx, dbrThreadRun)
				return err == nil && th.Status == "outcome_unknown"
			}) {
				out.NewPhaseErr = "th-run did not freeze after the real disconnect"
			} else {
				// Freeze marker while it still names this freeze.
				if list, err := st.ListOutcomeUnknownThreads(ctx); err == nil {
					for _, ft := range list {
						if ft.ID == dbrThreadRun {
							out.NewFreezeCause, out.NewFreezeKind, out.NewFreezeRef = ft.Cause, ft.CauseKind, ft.CauseRef
						}
					}
				}
				// Release the parked handler (its turn ctx is already
				// dead) and reconnect on a newer connection generation.
				select {
				case <-release:
				default:
					close(release)
				}
				w2, err := node.NewWorker(node.WorkerConfig{
					HubURL:          "ws" + strings.TrimPrefix(srv.URL, "http"),
					Token:           "tok",
					NodeID:          dbrNode,
					WorkspaceRoot:   filepath.Join(dir, "ws-"+dbrNode+"-r2"),
					Runtimes:        map[string]runtime.Runtime{"remote-mock": remoteRT},
					MaxConcurrent:   0,
					ApprovalTimeout: time.Minute,
				})
				if err != nil {
					out.NewPhaseErr = fmt.Sprintf("worker2: %v", err)
				} else {
					wctx2, wcancel2 := context.WithCancel(ctx)
					wdone2 := make(chan error, 1)
					go func() { wdone2 <- w2.Run(wctx2) }()
					defer func() {
						wcancel2()
						select {
						case <-wdone2:
						case <-time.After(3 * time.Second):
						}
						w2.Shutdown()
					}()
					if dbrPoll(30*time.Second, func() bool {
						_, err := mgr.Get(dbrNode)
						return err == nil
					}) {
						for i := 0; i < 3; i++ {
							sched.ResumeOutcomeUnknownThreads(ctx)
							time.Sleep(150 * time.Millisecond)
						}
						// The DAG freeze wakes the coordinator once every
						// implicated node is back; the interrupted task
						// itself is never silently re-run.
						if !dbrPoll(30*time.Second, func() bool {
							th, err := st.GetThread(ctx, dbrThreadRun)
							return err == nil && th.Status == "done"
						}) {
							out.NewPhaseErr = "th-run did not auto-resume after reconnect"
						}
					} else {
						out.NewPhaseErr = "worker2 never came online"
					}
				}
			}
		}
	}
	out.NewThreadStatus, _, out.NewWakePending = dbrThreadView(st, dbrThreadRun)
	out.NewTaskStatus, _ = dbrTaskGraphView(st, dbrGraphNew, dbrTaskNew)
	if tk, err := st.GetDagTask(ctx, dbrGraphNew, dbrTaskNew); err == nil {
		out.NewRunStatus, _ = dbrRunView(st, tk.RunID)
	}
	out.NewResumeNotices = fm.systemCount(dbrThreadRun, "已自动解除")

	// ---- Phase C: post-boundary online anomaly still freezes -----------
	// Another fresh graph on th-rev: its turn answers outcome_unknown on
	// a LIVE connection — new work the historical boundary never covered,
	// so the full online-anomaly protection must engage and hold. Same
	// dispatch-message shape as phase B: a real new round always carries
	// a human trigger above the old boundary.
	if err := dispatch(dbrThreadRev, "run-dispatch-ol", "@dcoord DBR-ONLINE-ROUND"); err != nil {
		out.OlPhaseErr = fmt.Sprintf("dispatch message: %v", err)
	} else if err := st.CreateTaskGraph(ctx,
		store.TaskGraph{ID: dbrGraphOnline, ThreadID: dbrThreadRev, CoordinatorAgentID: dbrAgentCoord, Status: "active"},
		[]store.DagTask{{
			GraphID: dbrGraphOnline, ThreadID: dbrThreadRev, ID: dbrTaskOnline,
			Goal: "DBR-ONLINE-TASK", AgentID: dbrAgentOnliner, AgentName: dbrAgentOnliner,
			Access: "read", Deps: "[]", Status: "pending",
		}}); err != nil {
		out.OlPhaseErr = fmt.Sprintf("create g-ol: %v", err)
	} else {
		sched.launchTaskGraph(ctx, dbrThreadRev, dbrGraphOnline)
		if !dbrPoll(20*time.Second, func() bool {
			tk, err := st.GetDagTask(ctx, dbrGraphOnline, dbrTaskOnline)
			return err == nil && tk.Status == "outcome_unknown"
		}) {
			out.OlPhaseErr = "post-boundary online anomaly did not freeze"
		} else {
			for i := 0; i < 3; i++ {
				sched.ResumeOutcomeUnknownThreads(ctx)
				time.Sleep(150 * time.Millisecond)
			}
		}
	}
	out.OlThreadStatus, out.OlFrozenRescans, out.OlWakePending = dbrThreadView(st, dbrThreadRev)
	out.OlTaskStatus, _ = dbrTaskGraphView(st, dbrGraphOnline, dbrTaskOnline)
	if tk, err := st.GetDagTask(ctx, dbrGraphOnline, dbrTaskOnline); err == nil && tk.RunID != "" {
		out.OlRunStatus, out.OlRunCause = dbrRunView(st, tk.RunID)
	}

	// ---- Phase D final: the pre-frozen control survived everything -----
	out.FrzFinalStatus, _, out.FrzFinalWake = dbrThreadView(st, dbrThreadFrz)
	out.FrzFinalTask, _ = dbrTaskGraphView(st, dbrGraphFrz, dbrTaskFrz)

	// ---- counts ---------------------------------------------------------
	_, _, _, remoteTurns := remoteRT.snapshot()
	out.RemoteTurns = len(remoteTurns)
	_, _, _, localTurns := localRT.snapshot()
	out.LocalTurns = len(localTurns)
	out.RunResumeNotices = fm.systemCount(dbrThreadRun, "已自动解除")
	out.RevResumeNotices = fm.systemCount(dbrThreadRev, "已自动解除")
	out.FrzResumeNotices = fm.systemCount(dbrThreadFrz, "已自动解除")
	if pv, err := st.PendingOnlineVerdicts(); err == nil {
		out.PendingVerdicts = len(pv)
	}

	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return fail(fmt.Errorf("marshal result: %w", err))
	}
	if err := os.WriteFile(filepath.Join(dir, "result.json"), raw, 0o600); err != nil {
		return fail(fmt.Errorf("write result: %w", err))
	}
	return 0
}

// ---------------------------------------------------------------------------
// parent-side driver
// ---------------------------------------------------------------------------

// TestSchedulerDagBoundaryRestartRegression reproduces the committed-
// boundary/uncommitted-DAG-cancel kill window end to end and asserts the
// desired guarded state after a real restart + reconnect.
func TestSchedulerDagBoundaryRestartRegression(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")

	// Phase 1: crash child boots real hub + worker on file SQLite.
	proc := dbrSpawn(t, dir, dbrPhaseCrash, "crash")
	alive := proc.alive
	hrWaitFor(t, "crash helper ready", 180*time.Second,
		func() bool { return hrFileExists(filepath.Join(dir, "ready")) }, alive)

	// Crash-window proof through a separate read connection: the boundary
	// committed (cancel_seq advanced, boundary_covered=1, 'online'
	// verdicts stamped) while the DAG cancellation and turn terminal
	// states did NOT — tasks still running/in_review, runs still
	// 'running', graphs still 'active', no freeze marker.
	lockDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open lock conn: %v", err)
	}
	lockDB.SetMaxOpenConns(1)
	if _, err := lockDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatalf("lock busy_timeout: %v", err)
	}
	readDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open read conn: %v", err)
	}
	readDB.SetMaxOpenConns(1)
	if _, err := readDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatalf("read busy_timeout: %v", err)
	}
	releaseLocks := func() {
		_ = lockDB.Close()
		_ = readDB.Close()
	}

	var covered dbrCoveredRunIDs
	if raw, err := os.ReadFile(filepath.Join(dir, "covered.json")); err != nil {
		t.Fatalf("covered.json: %v", err)
	} else if err := json.Unmarshal(raw, &covered); err != nil {
		t.Fatalf("parse covered.json: %v", err)
	}
	if covered.Run == "" || covered.Rev == "" {
		t.Fatalf("covered run ids missing: %+v", covered)
	}

	inflight := map[string]bool{"running": true, "queued": true, "waiting_approval": true}
	for _, rid := range []string{covered.Run, covered.Rev} {
		var status, cause string
		var coveredFlag int64
		if err := readDB.QueryRowContext(ctx,
			`SELECT status, COALESCE(outcome_cause, ''), COALESCE(boundary_covered, -1) FROM runs WHERE id = ?`, rid,
		).Scan(&status, &cause, &coveredFlag); err != nil {
			t.Fatalf("read covered run %s: %v", rid, err)
		}
		if !inflight[status] {
			t.Fatalf("covered run %s already terminal pre-kill: %s — crash window missed", rid, status)
		}
		if cause != store.OutcomeCauseOnline {
			t.Fatalf("covered run %s outcome_cause = %q, want 'online' — verdict window missed", rid, cause)
		}
		if coveredFlag != 1 {
			t.Fatalf("covered run %s boundary_covered = %d, want 1 — stop boundary missing", rid, coveredFlag)
		}
	}
	for _, tc := range []struct {
		tid, gid, task, wantTask string
	}{
		{dbrThreadRun, dbrGraphRun, dbrTaskRun, "running"},
		{dbrThreadRev, dbrGraphRev, dbrTaskRev, "in_review"},
	} {
		var thStatus string
		var cancelSeq int64
		if err := readDB.QueryRowContext(ctx,
			`SELECT status, cancel_seq FROM threads WHERE id = ?`, tc.tid,
		).Scan(&thStatus, &cancelSeq); err != nil {
			t.Fatalf("read thread %s: %v", tc.tid, err)
		}
		if thStatus == "outcome_unknown" || thStatus == "stopped" {
			t.Fatalf("thread %s already %s pre-kill — terminal state committed, window missed", tc.tid, thStatus)
		}
		if cancelSeq <= 0 {
			t.Fatalf("thread %s cancel_seq = %d — stop boundary missing", tc.tid, cancelSeq)
		}
		var taskStatus string
		if err := readDB.QueryRowContext(ctx,
			`SELECT status FROM dag_tasks WHERE graph_id = ? AND id = ?`, tc.gid, tc.task,
		).Scan(&taskStatus); err != nil {
			t.Fatalf("read dag task %s/%s: %v", tc.gid, tc.task, err)
		}
		if taskStatus != tc.wantTask {
			t.Fatalf("dag task %s/%s = %s pre-kill, want %s — DAG cancel committed, window missed", tc.gid, tc.task, taskStatus, tc.wantTask)
		}
		var graphStatus string
		if err := readDB.QueryRowContext(ctx,
			`SELECT status FROM task_graphs WHERE id = ?`, tc.gid).Scan(&graphStatus); err != nil {
			t.Fatalf("read graph %s: %v", tc.gid, err)
		}
		if graphStatus != "active" {
			t.Fatalf("graph %s = %s pre-kill, want active — DAG cancel committed, window missed", tc.gid, graphStatus)
		}
		var frozen int
		if err := readDB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM thread_outcomes WHERE thread_id = ?`, tc.tid,
		).Scan(&frozen); err != nil {
			t.Fatalf("read freeze markers %s: %v", tc.tid, err)
		}
		if frozen != 0 {
			t.Fatalf("thread %s freeze marker committed pre-kill — window missed", tc.tid)
		}
	}
	releaseLocks()

	// The actual crash: SIGKILL the hub subprocess — no store close, no
	// goroutine drain, exactly a daemon dying between the boundary commit
	// and the DAG cancel/turn finalize commits.
	if err := proc.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill crash helper: %v", err)
	}
	if werr := proc.wait(); werr == nil {
		t.Fatal("crash helper exited cleanly — it was not killed mid-window")
	} else {
		var exitErr *exec.ExitError
		if !errors.As(werr, &exitErr) || exitErr.ExitCode() != -1 {
			t.Fatalf("crash helper did not die by signal: %v", werr)
		}
	}

	// Phase 2: a brand-new process reopens the SAME database and runs the
	// daemon-boot sequence plus post-restart phases; result.json carries
	// every observation.
	proc2 := dbrSpawn(t, dir, dbrPhaseResume, "resume")
	resPath := filepath.Join(dir, "result.json")
	hrWaitFor(t, "resume result.json", 300*time.Second,
		func() bool { return hrFileExists(resPath) }, proc2.alive)
	if werr := proc2.wait(); werr != nil {
		t.Fatalf("resume helper failed: %v\n--- resume.log ---\n%s", werr, hrLogTail(dir, "resume", 60))
	}
	raw, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatalf("read result.json: %v", err)
	}
	var res dbrResult
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatalf("parse result.json: %v\n%s", err, raw)
	}
	if res.Err != "" {
		t.Fatalf("resume helper reported error: %s\n--- resume.log ---\n%s", res.Err, hrLogTail(dir, "resume", 60))
	}

	// The durable verdict records merged exactly once, ahead of the
	// interrupted/startup sweeps.
	if res.RecoverMerged != 2 {
		t.Fatalf("MergedOnlineVerdicts = %d, want 2 — both covered runs' verdicts must merge", res.RecoverMerged)
	}

	// ---- covered old rounds: decided work, never upgraded/re-frozen ----
	if res.RunThreadStatus != "open" {
		t.Fatalf("th-run after restart = %s, want open (!stop boundary must veto the freeze)", res.RunThreadStatus)
	}
	if res.RunFrozen {
		t.Fatal("th-run re-froze — boundary-covered DAG work was upgraded")
	}
	if res.RunWakePending {
		t.Fatal("th-run wake_pending set for boundary-covered work")
	}
	if res.RunTaskStatus != "cancelled" || res.RunGraphStatus != "cancelled" {
		t.Fatalf("covered exec task/graph = %s/%s, want cancelled/cancelled", res.RunTaskStatus, res.RunGraphStatus)
	}
	if res.RunRunStatus != "interrupted" || res.RunRunCause != store.OutcomeCauseOnline {
		t.Fatalf("covered exec run = %s cause %q, want interrupted/'online' preserved", res.RunRunStatus, res.RunRunCause)
	}
	if res.RevThreadStatus != "open" {
		t.Fatalf("th-rev after restart = %s, want open (!stop boundary must veto the freeze)", res.RevThreadStatus)
	}
	if res.RevFrozen {
		t.Fatal("th-rev re-froze — boundary-covered review work was upgraded")
	}
	if res.RevWakePending {
		t.Fatal("th-rev wake_pending set for boundary-covered work")
	}
	if res.RevTaskStatus != "cancelled" || res.RevGraphStatus != "cancelled" {
		t.Fatalf("covered review task/graph = %s/%s, want cancelled/cancelled", res.RevTaskStatus, res.RevGraphStatus)
	}
	if res.RevRunStatus != "interrupted" || res.RevRunCause != store.OutcomeCauseOnline {
		t.Fatalf("covered review run = %s cause %q, want interrupted/'online' preserved", res.RevRunStatus, res.RevRunCause)
	}

	// ---- th-frozen control: !stop recorded the boundary, guard held ----
	if !res.FrzStopApplied {
		t.Fatal("!stop on the frozen thread reported nothing to stop")
	}
	if res.FrzThreadStatus != "outcome_unknown" || res.FrzFinalStatus != "outcome_unknown" {
		t.Fatalf("th-frozen = %s -> %s, want outcome_unknown throughout (!stop must not downgrade)", res.FrzThreadStatus, res.FrzFinalStatus)
	}
	if res.FrzTaskStatus != "outcome_unknown" || res.FrzFinalTask != "outcome_unknown" {
		t.Fatalf("th-frozen task = %s -> %s, want outcome_unknown throughout", res.FrzTaskStatus, res.FrzFinalTask)
	}
	if res.FrzRunStatus != "outcome_unknown" {
		t.Fatalf("th-frozen run = %s, want outcome_unknown", res.FrzRunStatus)
	}
	if res.FrzWakePending || res.FrzFinalWake {
		t.Fatal("th-frozen wake armed — frozen DAG round auto-resumed despite !stop")
	}

	// ---- phase B: the NEW post-boundary round recovered for real -------
	if res.NewPhaseErr != "" {
		t.Fatalf("phase B (new-round disconnect recovery): %s", res.NewPhaseErr)
	}
	if res.NewFreezeCause != "node" || res.NewFreezeKind != "graphs" || res.NewFreezeRef != dbrGraphNew {
		t.Fatalf("new-round freeze marker = (%q,%q,%q), want (node,graphs,%s)",
			res.NewFreezeCause, res.NewFreezeKind, res.NewFreezeRef, dbrGraphNew)
	}
	if res.NewThreadStatus != "done" {
		t.Fatalf("th-run after new-round recovery = %s, want done", res.NewThreadStatus)
	}
	if res.NewTaskStatus != "outcome_unknown" {
		t.Fatalf("new task tb = %s — interrupted DAG work must never be silently re-run", res.NewTaskStatus)
	}
	if res.NewRunStatus != "auto_resumed" {
		t.Fatalf("new-round run = %s, want auto_resumed (freeze resolved, work never re-executed)", res.NewRunStatus)
	}
	if res.NewWakePending {
		t.Fatal("new-round wake still pending after recovery")
	}
	if res.NewResumeNotices != 1 {
		t.Fatalf("auto-resume notices for th-run = %d, want exactly 1", res.NewResumeNotices)
	}

	// ---- phase C: post-boundary online anomaly kept full protection ----
	if res.OlPhaseErr != "" {
		t.Fatalf("phase C (post-boundary online anomaly): %s", res.OlPhaseErr)
	}
	if res.OlThreadStatus != "outcome_unknown" || !res.OlFrozenRescans {
		t.Fatalf("th-rev = %s (frozen_after_rescans=%v), want outcome_unknown held across scans", res.OlThreadStatus, res.OlFrozenRescans)
	}
	if res.OlTaskStatus != "outcome_unknown" {
		t.Fatalf("online-anomaly task to = %s, want outcome_unknown", res.OlTaskStatus)
	}
	if res.OlRunStatus != "outcome_unknown" || res.OlRunCause != store.OutcomeCauseOnline {
		t.Fatalf("online-anomaly run = %s cause %q, want outcome_unknown/'online'", res.OlRunStatus, res.OlRunCause)
	}
	if res.OlWakePending {
		t.Fatal("online-anomaly wake armed — must stay on the manual path")
	}
	if res.RevResumeNotices != 0 {
		t.Fatalf("th-rev auto-resume notices = %d, want 0 (online anomaly never auto-resumes)", res.RevResumeNotices)
	}
	if res.FrzResumeNotices != 0 {
		t.Fatalf("th-frozen auto-resume notices = %d, want 0", res.FrzResumeNotices)
	}

	// Exactly three remote executions ever reached the post-restart
	// worker: the lost new round, its coordinator wake turn, and the
	// online-anomaly probe — never the covered old rounds. No local
	// turn runs either: every graph's coordinator is the remote dcoord.
	if res.RemoteTurns != 3 {
		t.Fatalf("post-restart remote turns = %d, want exactly 3 (disconnect round + coordinator wake + online probe)", res.RemoteTurns)
	}
	if res.LocalTurns != 0 {
		t.Fatalf("post-restart local turns = %d, want 0 (no local-runtime work may fire)", res.LocalTurns)
	}

	// Independent re-verification on the parent's own store connection.
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })

	// The covered runs' durable verdict records merged at boot; the only
	// record allowed to remain pending is the post-boundary phase-C
	// anomaly awaiting the NEXT restart — never a covered run's.
	pv, err := st2.PendingOnlineVerdicts()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range pv {
		if v.RunID == covered.Run || v.RunID == covered.Rev {
			t.Fatalf("covered run %s still has an unmerged verdict record", v.RunID)
		}
	}

	// Covered rows keep their decided terminal state + 'online' forensics.
	for _, rid := range []string{covered.Run, covered.Rev} {
		run, err := st2.GetRun(ctx, rid)
		if err != nil {
			t.Fatal(err)
		}
		if run.Status != "interrupted" {
			t.Fatalf("parent view: covered run %s = %s, want interrupted", rid, run.Status)
		}
		if oc, _, _, err := st2.RunOutcomeAttribution(ctx, rid); err != nil || oc != store.OutcomeCauseOnline {
			t.Fatalf("parent view: covered run %s attribution = %q (err %v), want 'online'", rid, oc, err)
		}
	}
	for _, tc := range []struct{ gid, task string }{
		{dbrGraphRun, dbrTaskRun},
		{dbrGraphRev, dbrTaskRev},
	} {
		tk, err := st2.GetDagTask(ctx, tc.gid, tc.task)
		if err != nil {
			t.Fatal(err)
		}
		if tk.Status != "cancelled" {
			t.Fatalf("parent view: covered task %s/%s = %s, want cancelled", tc.gid, tc.task, tk.Status)
		}
	}
	for _, gid := range []string{dbrGraphRun, dbrGraphRev, dbrGraphFrz, dbrGraphNew, dbrGraphOnline} {
		g, err := st2.GetTaskGraph(ctx, gid)
		if err != nil {
			t.Fatal(err)
		}
		if g.Status != "cancelled" {
			t.Fatalf("parent view: graph %s = %s, want cancelled", gid, g.Status)
		}
	}

	// Thread-level truth: th-run recovered 'done', th-rev + th-frozen stay
	// frozen, and the frozen list contains exactly the two protected
	// threads — never the boundary-covered th-run.
	thRun, err := st2.GetThread(ctx, dbrThreadRun)
	if err != nil {
		t.Fatal(err)
	}
	if thRun.Status != "done" {
		t.Fatalf("parent view: th-run = %s, want done", thRun.Status)
	}
	thRev, err := st2.GetThread(ctx, dbrThreadRev)
	if err != nil {
		t.Fatal(err)
	}
	if thRev.Status != "outcome_unknown" {
		t.Fatalf("parent view: th-rev = %s, want outcome_unknown", thRev.Status)
	}
	thFrz, err := st2.GetThread(ctx, dbrThreadFrz)
	if err != nil {
		t.Fatal(err)
	}
	if thFrz.Status != "outcome_unknown" {
		t.Fatalf("parent view: th-frozen = %s, want outcome_unknown", thFrz.Status)
	}
	frozen := mustListFrozen(t, st2)
	frozenIDs := map[string]bool{}
	for _, ft := range frozen {
		frozenIDs[ft.ID] = true
	}
	if frozenIDs[dbrThreadRun] {
		t.Fatal("parent view: boundary-covered th-run is frozen")
	}
	if !frozenIDs[dbrThreadRev] || !frozenIDs[dbrThreadFrz] {
		t.Fatalf("parent view: frozen list = %v, want th-rev + th-frozen", frozenIDs)
	}
	for _, tid := range []string{dbrThreadRun, dbrThreadRev, dbrThreadFrz} {
		if wk, err := st2.GetOutcomeWake(ctx, tid); err != nil || wk.WakePending {
			t.Fatalf("parent view: %s wake_pending = %v (err %v)", tid, wk.WakePending, err)
		}
	}

	// No covered thread may hold an auto-resume notice; the only pending
	// verdict record is the phase-C anomaly's, merged on the next boot.
	msgs, err := st2.ListThreadMessages(ctx, dbrThreadRev, 200)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if strings.Contains(m.Content, "已自动解除") {
			t.Fatalf("parent view: th-rev auto-resume note persisted: %q", m.Content)
		}
	}
}
