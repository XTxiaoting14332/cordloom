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

// hard_restart_test.go — the REAL crash-window regression for the
// online-anomaly verdict path. Unlike the in-process tests that simulate
// a crash with CheckpointAndClose, this test runs the hub, a real
// worker RPC connection and a file-backed SQLite store inside an
// independent OS process. The parent test:
//
//  1. lets the child boot a fresh hub + worker and seed the scenario,
//  2. releases the turn and waits until the worker-side runtime is
//     provably parked inside the target turn (run row committed, no
//     verdict yet),
//  3. takes the SQLite WRITE lock itself (BEGIN IMMEDIATE on a second
//     connection), then releases the worker to answer outcome_unknown,
//  4. waits for the independent <db>.online-verdicts record to land and
//     verifies through a separate read connection that the main-db
//     'online' attribution, the terminal run state AND the thread/task
//     freeze have NOT committed — the exact window a daemon kill used
//     to lose,
//  5. SIGKILLs the child outright — no graceful store close, no waiting
//     for goroutines — and only then reopens the same database file.
//
// A second child process then performs the daemon-restart sequence a
// real boot runs (store.Open + RecoverOnStartup + fresh hub + fresh
// worker + resume scans) and reports everything it observed; the parent
// re-verifies the same invariants on its own store connection.
//
// Covered turn shapes: the serial chain turn, a DAG task turn, and the
// DAG review turn — all three share the same WithRunTurnVerdict /
// turnOnlineAnomaly wiring, so the review case proves the shared path
// end to end. Controls for plain turn timeout and manual !stop already
// live in verdict_integration_test.go / verdict_restart_test.go.
//
// Synchronization is entirely file-based inside CORDLOOM_HR_DIR:
//
//	ready           child -> parent: hub+worker online, scenario seeded
//	go              parent -> child: trigger the target turn
//	worker_entered  worker handler -> parent: target turn is parked
//	release_turn    parent -> worker: answer outcome_unknown
//	result.json     resume child -> parent: post-restart observations
//	<phase>.log     child's stdout+stderr

const (
	hrEnvHelper   = "CORDLOOM_HR_HELPER"
	hrEnvPhase    = "CORDLOOM_HR_PHASE"
	hrEnvDir      = "CORDLOOM_HR_DIR"
	hrEnvScenario = "CORDLOOM_HR_SCENARIO"

	hrPhaseCrash  = "crash"
	hrPhaseResume = "resume"

	// hrVerdictDirSuffix mirrors store's <dbPath>.online-verdicts side
	// log directory (unexported there; the name is part of the on-disk
	// contract this test asserts against).
	hrVerdictDirSuffix = ".online-verdicts"
)

// hrGraphTask maps a scenario to the DAG graph/task ids the child seeds
// and the parent asserts on. The serial scenario has neither.
func hrGraphTask(scenario string) (graphID, taskID string) {
	switch scenario {
	case "dag":
		return "g-hr", "ta"
	case "review":
		return "g-rev", "t1"
	}
	return "", ""
}

// TestSchedulerHardRestartHelper is the re-exec entry point. Ordinary
// `go test` runs treat it as a no-op; only a parent that sets
// CORDLOOM_HR_HELPER=1 gets the helper body, which never returns — it
// exits via os.Exit so deferred test cleanup cannot mask a crash.
func TestSchedulerHardRestartHelper(t *testing.T) {
	if os.Getenv(hrEnvHelper) != "1" {
		return
	}
	os.Exit(hardRestartHelperMain())
}

func hardRestartHelperMain() int {
	dir := os.Getenv(hrEnvDir)
	scenario := os.Getenv(hrEnvScenario)
	switch os.Getenv(hrEnvPhase) {
	case hrPhaseCrash:
		return hardRestartCrashMain(dir, scenario)
	case hrPhaseResume:
		return hardRestartResumeMain(dir, scenario)
	}
	fmt.Fprintf(os.Stderr, "hr helper: unknown phase %q\n", os.Getenv(hrEnvPhase))
	return 2
}

// hrProc is a spawned helper process. done receives cmd.Wait()'s result
// exactly once from a dedicated goroutine, so callers can observe child
// death without racing ProcessState (which only Wait populates).
type hrProc struct {
	cmd  *exec.Cmd
	done chan error
}

// hrSpawn launches the test binary re-executed as a helper process with
// stdout+stderr captured to <dir>/<tag>.log. The child is killed by
// t.Cleanup if still running.
func hrSpawn(t *testing.T, dir, phase, scenario, tag string) *hrProc {
	t.Helper()
	logPath := filepath.Join(dir, tag+".log")
	logf, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("hr log file: %v", err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestSchedulerHardRestartHelper$")
	cmd.Env = append(os.Environ(),
		hrEnvHelper+"=1",
		hrEnvPhase+"="+phase,
		hrEnvDir+"="+dir,
		hrEnvScenario+"="+scenario,
	)
	cmd.Stdout = logf
	cmd.Stderr = logf
	if err := cmd.Start(); err != nil {
		_ = logf.Close()
		t.Fatalf("spawn hr %s helper: %v", phase, err)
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

// alive reports whether the child process is still running.
func (p *hrProc) alive() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// wait blocks until the child exits and returns Wait's result.
func (p *hrProc) wait() error { return <-p.done }

func hrFileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func hrWriteSignal(path string) {
	_ = os.WriteFile(path, []byte("go"), 0o600)
}

// hrWaitFor polls cond until it holds, the child dies, or the timeout
// elapses.
func hrWaitFor(t *testing.T, what string, timeout time.Duration, cond func() bool, alive func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if alive != nil && !alive() {
			t.Fatalf("hr helper exited while waiting for %s", what)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func hrLogTail(dir, tag string, n int) string {
	raw, err := os.ReadFile(filepath.Join(dir, tag+".log"))
	if err != nil {
		return ""
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// ---------------------------------------------------------------------------
// crash-phase child: real hub + real worker RPC + file SQLite
// ---------------------------------------------------------------------------

// hrCrashHandler is the worker-side runtime for the crash child. The
// target turn writes worker_entered, then parks until the parent drops
// release_turn — at that point the run row is committed and NOTHING
// verdict-related exists yet. It then answers runtime.ErrOutcomeUnknown,
// which the real worker encodes as the outcome_unknown RPC error code.
//
// serial/dag: the single remote turn is the target.
// review: only the reviewer turn (agent rview) is the target; the
// writer turn produces the artifact the review would verify.
func hrCrashHandler(dir, scenario string) runtime.MockHandler {
	var gated atomic.Int32
	return func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		target := scenario != "review" || agent.ID == "rview"
		if !target {
			if agent.ID == "writer" {
				if err := os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte("feat\n"), 0o644); err != nil {
					return "", err
				}
				return "实现完成", nil
			}
			return reportHandler(tctx, agent, th, init, prompt, onEvent)
		}
		if gated.Add(1) != 1 {
			return reportHandler(tctx, agent, th, init, prompt, onEvent)
		}
		hrWriteSignal(filepath.Join(dir, "worker_entered"))
		release := filepath.Join(dir, "release_turn")
		deadline := time.Now().Add(120 * time.Second)
		for {
			if hrFileExists(release) {
				return "", fmt.Errorf("%w: HR-ONLINE-ANOMALY-%s", runtime.ErrOutcomeUnknown, strings.ToUpper(scenario))
			}
			if err := tctx.Err(); err != nil {
				return "", err
			}
			if time.Now().After(deadline) {
				return "", fmt.Errorf("hr crash gate timeout")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// hrGitInit builds the minimal git repo a 'write'-access DAG task needs
// for its worktree flow — the child-process equivalent of
// gitRepoForDagTest.
func hrGitInit(dir string) error {
	run := func(args ...string) error {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("git %v: %v\n%s", args, err, out)
		}
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "seed.txt"), []byte("seed\n"), 0o644); err != nil {
		return err
	}
	for _, step := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.email", "test@test"},
		{"config", "user.name", "test"},
		{"add", "-A"},
		{"commit", "-m", "init"},
	} {
		if err := run(step...); err != nil {
			return err
		}
	}
	return nil
}

func hardRestartCrashMain(dir, scenario string) int {
	fail := func(format string, args ...any) int {
		fmt.Fprintf(os.Stderr, "hr-crash: "+format+"\n", args...)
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
			MaxConcurrentRuns:  1,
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
	wsPath := filepath.Join(dir, "thread-ws")
	wsType := "empty"
	if scenario == "review" {
		repo := filepath.Join(dir, "repo")
		if err := hrGitInit(repo); err != nil {
			return fail("git repo: %v", err)
		}
		wsPath, wsType = repo, "dir"
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", Title: "hr",
		WorkspacePath: wsPath, WorkspaceType: wsType, Status: "open", TurnBudget: 50,
	}); err != nil {
		return fail("create thread: %v", err)
	}

	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(hrCrashHandler(dir, scenario))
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
		NodeID:          "node-a",
		WorkspaceRoot:   filepath.Join(dir, "ws-node-a"),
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
		if _, err := mgr.Get("node-a"); err == nil {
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

	seedAgent := func(id, mode string) error {
		return st.CreateAgent(ctx, store.Agent{ID: id, Name: id, Runtime: "remote-mock", Mode: mode, Enabled: true})
	}
	systemNote := func(tag string) error {
		_, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID: "th-1", AuthorType: "system", AuthorID: "dag", Kind: "speech",
			Content: "TASK-HR-" + tag,
		})
		return err
	}
	mkGraph := func(gid string, tasks ...store.DagTask) error {
		g := store.TaskGraph{ID: gid, ThreadID: "th-1", CoordinatorAgentID: "planner", Status: "active"}
		for i := range tasks {
			tasks[i].GraphID = gid
			tasks[i].ThreadID = "th-1"
			if tasks[i].Status == "" {
				tasks[i].Status = "pending"
			}
			if tasks[i].Deps == "" {
				tasks[i].Deps = "[]"
			}
			if tasks[i].Access == "" {
				tasks[i].Access = "write"
			}
		}
		return st.CreateTaskGraph(ctx, g, tasks)
	}

	graphID, _ := hrGraphTask(scenario)
	switch scenario {
	case "serial":
		if err := seedAgent("remoter", "accept-edits"); err != nil {
			return fail("seed agent: %v", err)
		}
		if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
			return fail("bind node: %v", err)
		}
		if err := systemNote("SERIAL-ORIGIN"); err != nil {
			return fail("seed note: %v", err)
		}
	case "dag":
		if err := seedAgent("remoter", "accept-edits"); err != nil {
			return fail("seed agent: %v", err)
		}
		if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
			return fail("bind node: %v", err)
		}
		if err := systemNote("DAG-ORIGIN"); err != nil {
			return fail("seed note: %v", err)
		}
		if err := mkGraph("g-hr", dagTask("ta", "remoter", "remoter", "read", "分析任务")); err != nil {
			return fail("seed graph: %v", err)
		}
	case "review":
		if err := seedAgent("writer", "accept-edits"); err != nil {
			return fail("seed writer: %v", err)
		}
		if err := seedAgent("rview", "plan"); err != nil {
			return fail("seed reviewer: %v", err)
		}
		if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
			return fail("bind node: %v", err)
		}
		if err := systemNote("REVIEW-ORIGIN"); err != nil {
			return fail("seed note: %v", err)
		}
		task := dagTask("t1", "writer", "writer", "write", "实现功能")
		task.ReviewerAgentID = "rview"
		if err := mkGraph("g-rev", task); err != nil {
			return fail("seed graph: %v", err)
		}
	default:
		return fail("unknown scenario %q", scenario)
	}

	// Everything is seeded and the worker is online: tell the parent it
	// may take the write lock and release the turn.
	hrWriteSignal(filepath.Join(dir, "ready"))

	goPath := filepath.Join(dir, "go")
	goDeadline := time.Now().Add(120 * time.Second)
	for !hrFileExists(goPath) {
		select {
		case err := <-done:
			return fail("worker exited before go: %v", err)
		default:
		}
		if time.Now().After(goDeadline) {
			return fail("go signal timeout")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Trigger the target work. The turn runs asynchronously; the worker
	// handler parks and writes worker_entered before answering.
	switch scenario {
	case "serial":
		if err := sched.HandleHumanMessage(ctx, "th-1", "@remoter 执行 HR-SERIAL-TASK", "m-hr-1"); err != nil {
			fmt.Fprintf(os.Stderr, "hr-crash: trigger serial: %v\n", err)
		}
	default:
		sched.launchTaskGraph(ctx, "th-1", graphID)
	}

	// Park until the parent kills us. SIGKILL is uncatchable and is the
	// whole point; SIGTERM/SIGINT get a clean-ish exit for manual runs.
	// The signal set MUST be explicit: a bare Notify(sig) relays every
	// signal, including the runtime's async-preemption SIGURG, which
	// would end this park (and the whole crash window) at random.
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

// hrRunResult is one run row plus its persisted outcome attribution.
type hrRunResult struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	AgentID    string `json:"agent_id"`
	Action     string `json:"action"`
	Cause      string `json:"cause"`
	CauseNode  string `json:"cause_node"`
	LostConn   string `json:"lost_conn"`
	TriggerMsg int64  `json:"trigger_msg_id"`
}

// hrResult is everything the resume child observed after the restart —
// the parent's assertions run against this plus its own store reads.
type hrResult struct {
	Err                     string        `json:"err,omitempty"`
	RecoverMerged           int           `json:"recover_merged"`
	RecoverInterruptedRuns  int           `json:"recover_interrupted_runs"`
	RecoverInterruptedGraph int           `json:"recover_interrupted_graphs"`
	RecoverFrozenWakeRuns   int           `json:"recover_frozen_wake_runs"`
	RecoverRearmedWakes     int           `json:"recover_rearmed_wakes"`
	ThreadStatus            string        `json:"thread_status"`
	FreezeCause             string        `json:"freeze_cause"`
	FreezeKind              string        `json:"freeze_kind"`
	FreezeRef               string        `json:"freeze_ref"`
	FreezeHead              int64         `json:"freeze_head"`
	WakePending             bool          `json:"wake_pending"`
	Runs                    []hrRunResult `json:"runs"`
	DagTaskStatus           string        `json:"dag_task_status"`
	GraphStatus             string        `json:"graph_status"`
	RemoteTurns             int           `json:"remote_turns"`
	LocalTurns              int           `json:"local_turns"`
	AutoResumeMsgs          int           `json:"auto_resume_msgs"`
	AutoResumeNotices       int           `json:"auto_resume_notices"`
	FreezeNotices           int           `json:"freeze_notices"`
	PendingVerdicts         int           `json:"pending_verdicts"`
}

func hardRestartResumeMain(dir, scenario string) int {
	fail := func(err error) int {
		res := hrResult{Err: err.Error()}
		if raw, merr := json.Marshal(res); merr == nil {
			_ = os.WriteFile(filepath.Join(dir, "result.json"), raw, 0o600)
		}
		fmt.Fprintf(os.Stderr, "hr-resume: %v\n", err)
		return 1
	}
	ctx := context.Background()
	dbPath := filepath.Join(dir, "db", "test.db")
	graphID, taskID := hrGraphTask(scenario)

	st, err := store.Open(dbPath)
	if err != nil {
		return fail(fmt.Errorf("open store: %w", err))
	}
	// The daemon-boot sequence: startup recovery runs inside the fresh
	// process before any hub worker exists.
	res, err := st.RecoverOnStartup(ctx)
	if err != nil {
		return fail(fmt.Errorf("recover: %w", err))
	}

	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": localRT}, coord, fm, filepath.Join(dir, "runlogs2"))
	wsMgr := workspace.NewManager(filepath.Join(dir, "ws-mgr2"))
	sched.SetWorkspaceManager(wsMgr)
	local := node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"mock": localRT})
	mgr := node.NewManager(local, nil, "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	sched.SetNodeManager(mgr)

	w, err := node.NewWorker(node.WorkerConfig{
		HubURL:          "ws" + strings.TrimPrefix(srv.URL, "http"),
		Token:           "tok",
		NodeID:          "node-a",
		WorkspaceRoot:   filepath.Join(dir, "ws-node-a2"),
		Runtimes:        map[string]runtime.Runtime{"remote-mock": remoteRT},
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		return fail(fmt.Errorf("worker: %w", err))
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
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
		_ = st.CheckpointAndClose()
	}()

	onlineDeadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := mgr.Get("node-a"); err == nil {
			break
		}
		select {
		case err := <-done:
			return fail(fmt.Errorf("worker exited before online: %w", err))
		default:
		}
		if time.Now().After(onlineDeadline) {
			return fail(fmt.Errorf("worker never came online"))
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The node-online callback already ran its resume scan; repeat it so
	// every chance to wrongly lift the guard is exercised.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	// Give any (wrongly) fired wake turn time to reach the worker.
	time.Sleep(time.Second)

	out := hrResult{
		RecoverMerged:           res.MergedOnlineVerdicts,
		RecoverInterruptedRuns:  res.InterruptedRuns,
		RecoverInterruptedGraph: res.InterruptedTaskGraphs,
		RecoverFrozenWakeRuns:   res.FrozenWakeRuns,
		RecoverRearmedWakes:     res.RearmedOutcomeWakes,
	}
	if th, err := st.GetThread(ctx, "th-1"); err == nil {
		out.ThreadStatus = th.Status
	}
	if frozen, err := st.ListOutcomeUnknownThreads(ctx); err == nil {
		for _, ft := range frozen {
			if ft.ID == "th-1" {
				out.FreezeCause, out.FreezeKind, out.FreezeRef = ft.Cause, ft.CauseKind, ft.CauseRef
				out.FreezeHead = ft.OutcomeHead
			}
		}
	}
	if wk, err := st.GetOutcomeWake(ctx, "th-1"); err == nil {
		out.WakePending = wk.WakePending
	}
	runs, err := st.ListRuns(ctx, "th-1", 50)
	if err != nil {
		return fail(fmt.Errorf("list runs: %w", err))
	}
	for _, r := range runs {
		cause, causeNode, lostConn, aerr := st.RunOutcomeAttribution(ctx, r.ID)
		if aerr != nil {
			return fail(fmt.Errorf("run attribution %s: %w", r.ID, aerr))
		}
		out.Runs = append(out.Runs, hrRunResult{
			ID: r.ID, Status: r.Status, AgentID: r.AgentID, Action: r.Action,
			Cause: cause, CauseNode: causeNode, LostConn: lostConn,
			TriggerMsg: r.TriggerMsgID,
		})
	}
	if graphID != "" {
		if g, err := st.GetTaskGraph(ctx, graphID); err == nil {
			out.GraphStatus = g.Status
		}
		if tk, err := st.GetDagTask(ctx, graphID, taskID); err == nil {
			out.DagTaskStatus = tk.Status
		}
	}
	msgs, err := st.ListThreadMessages(ctx, "th-1", 200)
	if err != nil {
		return fail(fmt.Errorf("list messages: %w", err))
	}
	for _, m := range msgs {
		if strings.Contains(m.Content, "已自动解除") {
			out.AutoResumeMsgs++
		}
	}
	if pv, err := st.PendingOnlineVerdicts(); err == nil {
		out.PendingVerdicts = len(pv)
	}
	_, _, _, remoteTurns := remoteRT.snapshot()
	out.RemoteTurns = len(remoteTurns)
	_, _, _, localTurns := localRT.snapshot()
	out.LocalTurns = len(localTurns)
	out.AutoResumeNotices = fm.countSystem("已自动解除")
	out.FreezeNotices = fm.countSystemExcept("outcome_unknown", "已恢复连接")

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
// parent-side scenario driver
// ---------------------------------------------------------------------------

// TestOnlineVerdictHardRestartCrashWindow is the subprocess crash-window
// regression described at the top of this file. Each subtest runs the
// full sequence: parked worker -> parent-held SQLite write lock ->
// outcome_unknown verdict -> durable side record with every main-db
// write still uncommitted -> SIGKILL -> reopen -> fresh hub + worker ->
// guarded-state assertions.
func TestOnlineVerdictHardRestartCrashWindow(t *testing.T) {
	for _, scenario := range []string{"serial", "dag", "review"} {
		t.Run(scenario, func(t *testing.T) {
			hrRunScenario(t, scenario)
		})
	}
}

func hrRunScenario(t *testing.T, scenario string) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	graphID, taskID := hrGraphTask(scenario)

	// Phase 1: the crash child boots a real hub + worker on file SQLite.
	proc := hrSpawn(t, dir, hrPhaseCrash, scenario, "crash")
	alive := proc.alive
	hrWaitFor(t, "crash helper ready", 90*time.Second,
		func() bool { return hrFileExists(filepath.Join(dir, "ready")) }, alive)

	// Release the trigger, then wait until the worker-side runtime is
	// provably parked inside the target turn: the run row is committed
	// and no verdict exists yet.
	hrWriteSignal(filepath.Join(dir, "go"))
	hrWaitFor(t, "worker_entered", 90*time.Second,
		func() bool { return hrFileExists(filepath.Join(dir, "worker_entered")) }, alive)

	// Take the database WRITE lock from the parent: every main-db write
	// the hub attempts from here on — the 'online' attribution UPDATE,
	// the paired finalize and the freeze — queues behind this
	// transaction. Reads still see the last committed snapshot (WAL).
	lockDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open lock conn: %v", err)
	}
	lockDB.SetMaxOpenConns(1)
	if _, err := lockDB.Exec("PRAGMA busy_timeout=15000"); err != nil {
		t.Fatalf("lock busy_timeout: %v", err)
	}
	if _, err := lockDB.Exec("BEGIN IMMEDIATE"); err != nil {
		t.Fatalf("acquire write lock: %v", err)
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
		if _, err := lockDB.Exec("ROLLBACK"); err != nil {
			t.Errorf("release write lock: %v", err)
		}
		_ = lockDB.Close()
		_ = readDB.Close()
	}

	// The worker now answers outcome_unknown on the live connection.
	hrWriteSignal(filepath.Join(dir, "release_turn"))

	// The independent verdict record must land while EVERY main-db
	// write is still blocked behind the parent's transaction.
	verdictDir := dbPath + hrVerdictDirSuffix
	var verdictRunIDs []string
	hrWaitFor(t, "online verdict record", 30*time.Second, func() bool {
		ents, err := os.ReadDir(verdictDir)
		if err != nil {
			return false
		}
		verdictRunIDs = verdictRunIDs[:0]
		for _, e := range ents {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(verdictDir, e.Name()))
			if err != nil {
				continue
			}
			var rec struct {
				V     int    `json:"v"`
				RunID string `json:"run_id"`
			}
			if err := json.Unmarshal(raw, &rec); err != nil || rec.RunID == "" {
				continue
			}
			verdictRunIDs = append(verdictRunIDs, rec.RunID)
		}
		return len(verdictRunIDs) > 0
	}, alive)
	if len(verdictRunIDs) != 1 {
		t.Fatalf("verdict records = %v, want exactly 1", verdictRunIDs)
	}
	crashedRunID := verdictRunIDs[0]

	// Crash-window proof: through a separate read connection the run is
	// still in flight with NO 'online' attribution, the thread is not
	// frozen, no freeze/wake marker exists, and DAG state is untouched.
	inflight := map[string]bool{"queued": true, "running": true, "waiting_approval": true}
	var runStatus, runCause string
	if err := readDB.QueryRowContext(ctx,
		`SELECT status, COALESCE(outcome_cause, '') FROM runs WHERE id = ?`, crashedRunID,
	).Scan(&runStatus, &runCause); err != nil {
		t.Fatalf("read crashed run: %v", err)
	}
	if !inflight[runStatus] {
		t.Fatalf("run %s already terminal pre-kill: %s — crash window missed", crashedRunID, runStatus)
	}
	if runCause == "online" {
		t.Fatalf("'online' attribution committed pre-kill — crash window missed")
	}
	var thStatus string
	if err := readDB.QueryRowContext(ctx,
		`SELECT status FROM threads WHERE id = 'th-1'`).Scan(&thStatus); err != nil {
		t.Fatalf("read thread: %v", err)
	}
	if thStatus == "outcome_unknown" {
		t.Fatalf("thread freeze committed pre-kill — crash window missed")
	}
	var marked int
	if err := readDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM thread_outcomes
		WHERE thread_id = 'th-1' AND (head > 0 OR cause <> '' OR wake_pending <> 0)`,
	).Scan(&marked); err != nil {
		t.Fatalf("read freeze markers: %v", err)
	}
	if marked != 0 {
		t.Fatalf("freeze/wake marker committed pre-kill — crash window missed")
	}
	if graphID != "" {
		var taskStatus, graphStatus string
		if err := readDB.QueryRowContext(ctx,
			`SELECT status FROM dag_tasks WHERE graph_id = ? AND id = ?`, graphID, taskID,
		).Scan(&taskStatus); err != nil {
			t.Fatalf("read dag task: %v", err)
		}
		if err := readDB.QueryRowContext(ctx,
			`SELECT status FROM task_graphs WHERE id = ?`, graphID).Scan(&graphStatus); err != nil {
			t.Fatalf("read graph: %v", err)
		}
		if taskStatus == "outcome_unknown" || taskStatus == "done" || taskStatus == "failed" || taskStatus == "cancelled" {
			t.Fatalf("dag task %s already terminal pre-kill: %s — crash window missed", taskID, taskStatus)
		}
		if graphStatus != "active" {
			t.Fatalf("graph already terminal pre-kill: %s — crash window missed", graphStatus)
		}
	}
	var preKillRuns int
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM runs WHERE thread_id = 'th-1'`).Scan(&preKillRuns); err != nil {
		t.Fatalf("count runs: %v", err)
	}

	// The actual crash: SIGKILL the hub subprocess. No store close, no
	// goroutine drain — exactly a daemon dying mid-finalize.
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
	releaseLocks()

	// Phase 2: a brand-new process reopens the SAME database file and
	// runs the daemon-boot sequence — store.Open, RecoverOnStartup,
	// fresh hub, fresh worker — then reports what it observed.
	proc2 := hrSpawn(t, dir, hrPhaseResume, scenario, "resume")
	resPath := filepath.Join(dir, "result.json")
	hrWaitFor(t, "resume result.json", 180*time.Second,
		func() bool { return hrFileExists(resPath) },
		proc2.alive)
	if werr := proc2.wait(); werr != nil {
		t.Fatalf("resume helper failed: %v\n--- resume.log ---\n%s", werr, hrLogTail(dir, "resume", 40))
	}
	raw, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatalf("read result.json: %v", err)
	}
	var res hrResult
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatalf("parse result.json: %v\n%s", err, raw)
	}
	if res.Err != "" {
		t.Fatalf("resume helper reported error: %s\n--- resume.log ---\n%s", res.Err, hrLogTail(dir, "resume", 40))
	}

	// The durable record merged exactly once, ahead of the
	// interrupted/startup sweeps.
	if res.RecoverMerged != 1 {
		t.Fatalf("MergedOnlineVerdicts = %d, want 1 — side record must merge before attribution sweeps", res.RecoverMerged)
	}

	// The crashed turn stays outcome_unknown with 'online' attribution;
	// no resume spawned new runs.
	var crashed *hrRunResult
	for i := range res.Runs {
		if res.Runs[i].ID == crashedRunID {
			crashed = &res.Runs[i]
		}
	}
	if crashed == nil {
		t.Fatalf("crashed run %s missing after restart: %+v", crashedRunID, res.Runs)
	}
	if crashed.Status != "outcome_unknown" {
		t.Fatalf("crashed run after restart = %s, want outcome_unknown", crashed.Status)
	}
	if crashed.Cause != store.OutcomeCauseOnline || crashed.CauseNode != "" || crashed.LostConn != "" {
		t.Fatalf("crashed run attribution = (%q,%q,%q), want (%q,\"\",\"\")",
			crashed.Cause, crashed.CauseNode, crashed.LostConn, store.OutcomeCauseOnline)
	}
	if len(res.Runs) != preKillRuns {
		t.Fatalf("run count changed across restart: %d -> %d — auto-execution spawned runs", preKillRuns, len(res.Runs))
	}

	// Thread frozen, never auto-resumed.
	if res.ThreadStatus != "outcome_unknown" {
		t.Fatalf("thread after restart = %s, want outcome_unknown", res.ThreadStatus)
	}
	if res.WakePending {
		t.Fatal("wake_pending set for an online anomaly")
	}

	// DAG task + review round share the same guard: the task stays
	// outcome_unknown inside the cancelled graph.
	if graphID != "" {
		if res.DagTaskStatus != "outcome_unknown" {
			t.Fatalf("dag task %s after restart = %s, want outcome_unknown", taskID, res.DagTaskStatus)
		}
		if res.GraphStatus != "cancelled" {
			t.Fatalf("graph after restart = %s, want cancelled (daemon-restart sweep)", res.GraphStatus)
		}
		// The thread marker carries the honest restart attribution
		// ('startup' — the daemon did restart); the run-level 'online'
		// verdict is what the scope guard enforces against.
		if res.FreezeCause != "startup" || res.FreezeKind != "graphs" {
			t.Fatalf("dag freeze marker = (%q,%q), want (startup,graphs)", res.FreezeCause, res.FreezeKind)
		}
	} else {
		// Serial freeze: the orphan audit propagates the run's 'online'
		// verdict onto the marker itself.
		if res.FreezeCause != store.OutcomeCauseOnline || res.FreezeKind != "run" || res.FreezeRef != crashedRunID {
			t.Fatalf("serial freeze marker = (%q,%q,%q), want (%q,run,%s)",
				res.FreezeCause, res.FreezeKind, res.FreezeRef, store.OutcomeCauseOnline, crashedRunID)
		}
	}

	// No auto-execution, no recovery note, no notification, no leftover
	// verdict records.
	if res.RemoteTurns != 0 {
		t.Fatalf("fresh worker executed %d turns — online anomaly was auto-run", res.RemoteTurns)
	}
	if res.LocalTurns != 0 {
		t.Fatalf("coordinator ran %d turns — recovery note was dispatched", res.LocalTurns)
	}
	if res.AutoResumeMsgs != 0 {
		t.Fatalf("%d persisted messages carry the auto-resume notice", res.AutoResumeMsgs)
	}
	if res.AutoResumeNotices != 0 {
		t.Fatalf("%d auto-resume notices sent", res.AutoResumeNotices)
	}
	if res.FreezeNotices != 0 {
		t.Fatalf("%d freeze notices re-sent after restart", res.FreezeNotices)
	}
	if res.PendingVerdicts != 0 {
		t.Fatalf("%d verdict records left after committed merge", res.PendingVerdicts)
	}

	// Independent re-verification on the parent's own store connection:
	// the child's result.json is a report, this is the ground truth.
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "outcome_unknown" {
		t.Fatalf("parent view: thread = %s, want outcome_unknown", th2.Status)
	}
	run2, err := st2.GetRun(ctx, crashedRunID)
	if err != nil {
		t.Fatal(err)
	}
	if run2.Status != "outcome_unknown" {
		t.Fatalf("parent view: run = %s, want outcome_unknown", run2.Status)
	}
	if oc, _, _, err := st2.RunOutcomeAttribution(ctx, crashedRunID); err != nil || oc != store.OutcomeCauseOnline {
		t.Fatalf("parent view: run attribution = %q (err %v), want 'online'", oc, err)
	}
	if wk, err := st2.GetOutcomeWake(ctx, "th-1"); err != nil || wk.WakePending {
		t.Fatalf("parent view: wake_pending = %v (err %v)", wk.WakePending, err)
	}
	if graphID != "" {
		tk2, err := st2.GetDagTask(ctx, graphID, taskID)
		if err != nil {
			t.Fatal(err)
		}
		if tk2.Status != "outcome_unknown" {
			t.Fatalf("parent view: dag task = %s, want outcome_unknown", tk2.Status)
		}
	}
	frozen := mustListFrozen(t, st2)
	found := false
	for _, ft := range frozen {
		if ft.ID == "th-1" {
			found = true
		}
	}
	if !found {
		t.Fatal("parent view: th-1 missing from frozen outcome threads")
	}
	msgs, err := st2.ListThreadMessages(ctx, "th-1", 200)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if strings.Contains(m.Content, "已自动解除") {
			t.Fatalf("parent view: auto-resume note persisted: %q", m.Content)
		}
	}
	if pv, err := st2.PendingOnlineVerdicts(); err != nil || len(pv) != 0 {
		t.Fatalf("parent view: pending verdicts = %v (err %v)", pv, err)
	}
}
