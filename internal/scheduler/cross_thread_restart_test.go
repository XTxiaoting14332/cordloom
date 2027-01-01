package scheduler

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// cross_thread_restart_test.go — the CROSS-THREAD crash-window
// regression for the online-anomaly verdict path. hard_restart_test.go
// proves one thread's verdict survives a hub kill; this test proves the
// same durability holds while ANOTHER thread's automatic outcome_unknown
// resume is in flight and blocked on the same database write lock:
//
//  1. thread A (th-a, bound to node-b) sits frozen 'outcome_unknown' with
//     'startup' attribution — fully eligible for AutoResumeUnknownOutcome,
//     but node-b is still offline so no scan can resolve it yet,
//  2. node-a's worker parks th-b's turn, the parent takes the SQLite
//     WRITE lock (BEGIN IMMEDIATE), then releases the turn: the worker
//     answers a REAL matched outcome_unknown verdict — the durable
//     <db>.online-verdicts record lands while the runs.outcome_cause
//     UPDATE is still queued behind the parent's transaction,
//  3. the parent verifies through a separate read connection that
//     th-b's main-db attribution and freeze have NOT committed, then
//     brings node-b online: th-a's freeze becomes resolvable and the
//     resume scan enters AutoResumeUnknownOutcome, where it parks on the
//     held write lock — proven by an on-demand goroutine dump showing
//     the scheduler goroutine inside the store call while th-a is still
//     frozen with no wake committed (a commit is impossible under the
//     held lock, so "inside the call" IS "blocked"),
//  4. SIGKILL, reopen, fresh hub + both workers reconnected: th-b must
//     stay outcome_unknown with 'online' attribution, wake_pending=0,
//     no recovery note, no notice and no auto-execution — while th-a
//     auto-resumes normally, proving its disconnect recovery is not
//     collateral damage of the concurrent anomaly.
//
// Ordering is forced by the store's own serialization: B's verdict
// record (verdictMu.Lock inside recordOnlineVerdict) can only land
// before A's AutoResumeUnknownOutcome takes verdictMu.RLock, so the
// parent releases B's turn first and only then connects node-b. Every
// step is gated on file signals inside CORDLOOM_XT_DIR — no sleep-based
// synchronization:
//
//	ready          crash child -> parent: seeded, no workers yet
//	go_a           parent -> crash child: start node-a's worker
//	node_a_online  crash child -> parent: node-a registered
//	go_b           parent -> crash child: trigger th-b's turn
//	worker_entered_b worker handler -> parent: turn parked pre-verdict
//	release_b      parent -> worker: answer outcome_unknown
//	online_b       parent -> crash child: start node-b's worker + resume
//	dump-N         parent -> crash child: write stacks-N.txt
//	stacks-N.txt   crash child -> parent: goroutine dump N
//	result.json    resume child -> parent: post-restart observations
//	<phase>.log    child's stdout+stderr

const (
	xtEnvHelper = "CORDLOOM_XT_HELPER"
	xtEnvPhase  = "CORDLOOM_XT_PHASE"
	xtEnvDir    = "CORDLOOM_XT_DIR"

	xtPhaseCrash  = "crash"
	xtPhaseResume = "resume"
)

// TestSchedulerCrossThreadHelper is the re-exec entry point, the
// cross-thread counterpart of TestSchedulerHardRestartHelper.
func TestSchedulerCrossThreadHelper(t *testing.T) {
	if os.Getenv(xtEnvHelper) != "1" {
		return
	}
	os.Exit(crossThreadHelperMain())
}

func crossThreadHelperMain() int {
	dir := os.Getenv(xtEnvDir)
	switch os.Getenv(xtEnvPhase) {
	case xtPhaseCrash:
		return crossThreadCrashMain(dir)
	case xtPhaseResume:
		return crossThreadResumeMain(dir)
	}
	fmt.Fprintf(os.Stderr, "xt helper: unknown phase %q\n", os.Getenv(xtEnvPhase))
	return 2
}

// xtSpawn launches the test binary re-executed as a cross-thread helper
// process — the same real-subprocess pattern as hrSpawn, with its own
// env prefix and helper entry point.
func xtSpawn(t *testing.T, dir, phase, tag string) *hrProc {
	t.Helper()
	logPath := filepath.Join(dir, tag+".log")
	logf, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("xt log file: %v", err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestSchedulerCrossThreadHelper$")
	cmd.Env = append(os.Environ(),
		xtEnvHelper+"=1",
		xtEnvPhase+"="+phase,
		xtEnvDir+"="+dir,
	)
	cmd.Stdout = logf
	cmd.Stderr = logf
	if err := cmd.Start(); err != nil {
		_ = logf.Close()
		t.Fatalf("spawn xt %s helper: %v", phase, err)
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

// xtWaitSignal polls for a file signal inside the helper's sync dir.
func xtWaitSignal(dir, name string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for !hrFileExists(filepath.Join(dir, name)) {
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for %s", name)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

// xtCrashTurnHandler is the node-a worker-side runtime for the crash
// child: th-b's turn writes worker_entered_b, then parks until the
// parent drops release_b — at that point the run row is committed and
// NOTHING verdict-related exists yet — and finally answers
// runtime.ErrOutcomeUnknown, which the real worker encodes as the
// outcome_unknown RPC error code on the live connection.
func xtCrashTurnHandler(dir string) runtime.MockHandler {
	var gated atomic.Int32
	return func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		if agent.ID != "agent-b" || th.ID != "th-b" || gated.Add(1) != 1 {
			return reportHandler(tctx, agent, th, init, prompt, onEvent)
		}
		hrWriteSignal(filepath.Join(dir, "worker_entered_b"))
		release := filepath.Join(dir, "release_b")
		deadline := time.Now().Add(120 * time.Second)
		for {
			if hrFileExists(release) {
				return "", fmt.Errorf("%w: XT-B-ONLINE-ANOMALY", runtime.ErrOutcomeUnknown)
			}
			if err := tctx.Err(); err != nil {
				return "", err
			}
			if time.Now().After(deadline) {
				return "", fmt.Errorf("xt crash gate timeout")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// xtWorker is one spawned worker process-side connection with its
// cancel/done pair for orderly cleanup.
type xtWorker struct {
	w      *node.Worker
	cancel context.CancelFunc
	done   chan error
}

// xtStartWorker connects a worker to the hub and blocks until the hub
// registers the node — the crash child's on-demand variant of the
// boot-time worker setup in hard_restart_test.go.
func xtStartWorker(ctx context.Context, mgr *node.Manager, srv *httptest.Server, dir, nodeID string, rts map[string]runtime.Runtime) (*xtWorker, error) {
	w, err := node.NewWorker(node.WorkerConfig{
		HubURL:          "ws" + strings.TrimPrefix(srv.URL, "http"),
		Token:           "tok",
		NodeID:          nodeID,
		WorkspaceRoot:   filepath.Join(dir, "ws-"+nodeID),
		Runtimes:        rts,
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		return nil, err
	}
	wctx, wcancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(wctx) }()
	xw := &xtWorker{w: w, cancel: wcancel, done: done}

	onlineDeadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := mgr.Get(nodeID); err == nil {
			return xw, nil
		}
		select {
		case err := <-done:
			return nil, fmt.Errorf("worker %s exited before online: %v", nodeID, err)
		default:
		}
		if time.Now().After(onlineDeadline) {
			return nil, fmt.Errorf("worker %s never came online", nodeID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (xw *xtWorker) shutdown() {
	xw.cancel()
	select {
	case <-xw.done:
	case <-time.After(3 * time.Second):
	}
	xw.w.Shutdown()
}

// xtSeedFrozenThreadA writes the exact state a daemon-restart freeze
// leaves behind for a serial turn: a persisted human trigger, an
// outcome_unknown run carrying 'startup' freeze proof, and the
// 'startup'-attributed freeze marker — via the same store calls the
// live freeze paths use.
func xtSeedFrozenThreadA(ctx context.Context, st *store.Store, dir string) error {
	msg, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-a", AuthorType: "human", AuthorID: "human", Kind: "speech",
		Content: "XT-A-ORIGIN",
	})
	if err != nil {
		return fmt.Errorf("seed th-a message: %w", err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-a-xt", ThreadID: "th-a", AgentID: "agent-a",
		TriggerMsgID: msg.ID, Status: "outcome_unknown", StartedAt: 1,
	}); err != nil {
		return fmt.Errorf("seed th-a run: %w", err)
	}
	if err := st.CompleteRunDetailed(ctx, store.RunCompletion{
		ID: "run-a-xt", ThreadID: "th-a", Status: "outcome_unknown",
		OutcomeCause: "startup", EndedAt: 1, DurationMs: 1,
	}); err != nil {
		return fmt.Errorf("seed th-a attribution: %w", err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-a", "startup", "", "", "run", "run-a-xt"); err != nil {
		return fmt.Errorf("freeze th-a: %w", err)
	}
	return nil
}

func crossThreadCrashMain(dir string) int {
	fail := func(format string, args ...any) int {
		fmt.Fprintf(os.Stderr, "xt-crash: "+format+"\n", args...)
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
	for _, a := range []store.Agent{
		{ID: "agent-a", Name: "agent-a", Runtime: "remote-mock-a", Mode: "accept-edits", Enabled: true},
		{ID: "agent-b", Name: "agent-b", Runtime: "remote-mock-b", Mode: "accept-edits", Enabled: true},
	} {
		if err := st.CreateAgent(ctx, a); err != nil {
			return fail("create agent %s: %v", a.ID, err)
		}
	}
	mkThread := func(id, discordID, nodeID string) error {
		if err := st.CreateThread(ctx, store.Thread{
			ID: id, ChannelID: "ch-1", DiscordThreadID: discordID, Title: "xt-" + id,
			WorkspacePath: filepath.Join(dir, "ws-"+id), WorkspaceType: "empty",
			Status: "open", TurnBudget: 50,
		}); err != nil {
			return err
		}
		return st.UpdateThreadNodeID(ctx, id, nodeID)
	}
	if err := mkThread("th-a", "dta", "node-b"); err != nil {
		return fail("thread th-a: %v", err)
	}
	if err := mkThread("th-b", "dtb", "node-a"); err != nil {
		return fail("thread th-b: %v", err)
	}
	// th-a is frozen BEFORE any worker exists: the freeze is real
	// persisted state, but node-b is offline so no resume scan can
	// resolve it — outcomeNodesReady requires every implicated node.
	if err := xtSeedFrozenThreadA(ctx, st, dir); err != nil {
		return fail("%v", err)
	}

	localRT := newRecRuntime(reportHandler)
	rtB := newRecRuntime(xtCrashTurnHandler(dir))
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": localRT}, coord, fm, filepath.Join(dir, "runlogs"))
	wsMgr := workspace.NewManager(filepath.Join(dir, "ws-mgr"))
	sched.SetWorkspaceManager(wsMgr)
	local := node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"mock": localRT})
	mgr := node.NewManager(local, nil, "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	sched.SetNodeManager(mgr)

	var workers []*xtWorker
	defer func() {
		for _, xw := range workers {
			xw.shutdown()
		}
		srv.Close()
		mgr.Shutdown()
	}()

	// Everything is seeded and NO worker is connected yet: tell the
	// parent it may start the scenario.
	hrWriteSignal(filepath.Join(dir, "ready"))

	// go_a: node-a comes up alone. Its online callback scans the frozen
	// set but th-a's node-b is still unreachable, so the freeze stays.
	if err := xtWaitSignal(dir, "go_a", 120*time.Second); err != nil {
		return fail("%v", err)
	}
	xw, err := xtStartWorker(ctx, mgr, srv, dir, "node-a", map[string]runtime.Runtime{"remote-mock-b": rtB})
	if err != nil {
		return fail("worker node-a: %v", err)
	}
	workers = append(workers, xw)
	hrWriteSignal(filepath.Join(dir, "node_a_online"))

	// go_b: th-b's turn runs to the gated worker handler and parks
	// pre-verdict — run row committed, nothing verdict-related yet.
	if err := xtWaitSignal(dir, "go_b", 120*time.Second); err != nil {
		return fail("%v", err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-b", "@agent-b 执行 XT-B-TASK", "m-xt-b"); err != nil {
		fmt.Fprintf(os.Stderr, "xt-crash: trigger th-b: %v\n", err)
	}

	// online_b: the parent has confirmed B's durable verdict record and
	// that no main-db attribution committed. node-b now connects, th-a's
	// freeze becomes resolvable, and the resume scan enters
	// AutoResumeUnknownOutcome — where the parent's write lock parks it.
	if err := xtWaitSignal(dir, "online_b", 120*time.Second); err != nil {
		return fail("%v", err)
	}
	xw, err = xtStartWorker(ctx, mgr, srv, dir, "node-b", map[string]runtime.Runtime{
		"remote-mock-a": newRecRuntime(reportHandler),
	})
	if err != nil {
		return fail("worker node-b: %v", err)
	}
	workers = append(workers, xw)
	// The node-online callback already runs the same scan; keep scanning
	// like the real event-driven paths do so every resume attempt
	// re-enters AutoResumeUnknownOutcome while the lock is held.
	go func() {
		for {
			sched.ResumeOutcomeUnknownThreads(context.Background())
			time.Sleep(200 * time.Millisecond)
		}
	}()

	// Answer on-demand goroutine dumps until the parent kills us.
	for i := 1; ; i++ {
		name := fmt.Sprintf("dump-%d", i)
		if err := xtWaitSignal(dir, name, 15*time.Minute); err != nil {
			return fail("%v", err)
		}
		var buf bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&buf, 2); err != nil {
			return fail("goroutine dump: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("stacks-%d.txt", i)), buf.Bytes(), 0o600); err != nil {
			return fail("write %s: %v", name, err)
		}
	}
}

// ---------------------------------------------------------------------------
// resume-phase child: fresh hub + fresh workers on the reopened database
// ---------------------------------------------------------------------------

// xtRunResult is one run row plus its persisted outcome attribution.
type xtRunResult struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	AgentID    string `json:"agent_id"`
	Cause      string `json:"cause"`
	CauseNode  string `json:"cause_node"`
	LostConn   string `json:"lost_conn"`
	TriggerMsg int64  `json:"trigger_msg_id"`
}

// xtResult is everything the resume child observed after the restart —
// the parent's assertions run against this plus its own store reads.
type xtResult struct {
	Err                     string        `json:"err,omitempty"`
	RecoverMerged           int           `json:"recover_merged"`
	RecoverInterruptedRuns  int           `json:"recover_interrupted_runs"`
	RecoverInterruptedGraph int           `json:"recover_interrupted_graphs"`
	RecoverFrozenWakeRuns   int           `json:"recover_frozen_wake_runs"`
	RecoverRearmedWakes     int           `json:"recover_rearmed_wakes"`
	ThreadAStatus           string        `json:"thread_a_status"`
	ThreadBStatus           string        `json:"thread_b_status"`
	FreezeBCause            string        `json:"freeze_b_cause"`
	FreezeBKind             string        `json:"freeze_b_kind"`
	FreezeBRef              string        `json:"freeze_b_ref"`
	FreezeBHead             int64         `json:"freeze_b_head"`
	WakeBPending            bool          `json:"wake_b_pending"`
	WakeBNotice             string        `json:"wake_b_notice"`
	RunsA                   []xtRunResult `json:"runs_a"`
	RunsB                   []xtRunResult `json:"runs_b"`
	SystemMsgsB             int           `json:"system_msgs_b"`
	AutoResumeMsgsB         int           `json:"auto_resume_msgs_b"`
	AutoResumeNotices       int           `json:"auto_resume_notices"`
	FreezeNotices           int           `json:"freeze_notices"`
	PendingVerdicts         int           `json:"pending_verdicts"`
	RemoteATurns            int           `json:"remote_a_turns"`
	RemoteBTurns            int           `json:"remote_b_turns"`
	LocalTurns              int           `json:"local_turns"`
}

func crossThreadResumeMain(dir string) int {
	fail := func(err error) int {
		res := xtResult{Err: err.Error()}
		if raw, merr := json.Marshal(res); merr == nil {
			_ = os.WriteFile(filepath.Join(dir, "result.json"), raw, 0o600)
		}
		fmt.Fprintf(os.Stderr, "xt-resume: %v\n", err)
		return 1
	}
	ctx := context.Background()
	dbPath := filepath.Join(dir, "db", "test.db")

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
	rtA := newRecRuntime(reportHandler)
	rtB := newRecRuntime(reportHandler)
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": localRT}, coord, fm, filepath.Join(dir, "runlogs2"))
	wsMgr := workspace.NewManager(filepath.Join(dir, "ws-mgr2"))
	sched.SetWorkspaceManager(wsMgr)
	local := node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"mock": localRT})
	mgr := node.NewManager(local, nil, "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	sched.SetNodeManager(mgr)

	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
		_ = st.CheckpointAndClose()
	}()

	// Both workers reconnect — the real daemon-restart shape. node-b's
	// online callback drives th-a's legitimate auto-resume; node-a's
	// must leave th-b's online-anomaly freeze untouched.
	for _, spec := range []struct {
		nodeID string
		rts    map[string]runtime.Runtime
	}{
		{"node-a", map[string]runtime.Runtime{"remote-mock-b": rtB}},
		{"node-b", map[string]runtime.Runtime{"remote-mock-a": rtA}},
	} {
		xw, err := xtStartWorker(ctx, mgr, srv, dir, spec.nodeID, spec.rts)
		if err != nil {
			return fail(fmt.Errorf("worker %s: %w", spec.nodeID, err))
		}
		defer xw.shutdown()
	}
	defer srv.Close()
	defer mgr.Shutdown()

	// The node-online callbacks already ran their resume scans; repeat
	// them so every chance to wrongly lift th-b's guard is exercised.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
		time.Sleep(150 * time.Millisecond)
	}

	// th-a's legitimate recovery is asynchronous (resolve -> wake ->
	// remote turn); wait for the thread to finish before snapshotting
	// so the report reflects the completed recovery, not a mid-flight
	// one. A frozen th-b is never waited on — it must stay frozen.
	deadline := time.Now().Add(45 * time.Second)
	for {
		th, err := st.GetThread(ctx, "th-a")
		if err == nil && th.Status == "done" {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	// Give any (wrongly) fired th-b wake turn time to reach the worker.
	time.Sleep(time.Second)

	out := xtResult{
		RecoverMerged:           res.MergedOnlineVerdicts,
		RecoverInterruptedRuns:  res.InterruptedRuns,
		RecoverInterruptedGraph: res.InterruptedTaskGraphs,
		RecoverFrozenWakeRuns:   res.FrozenWakeRuns,
		RecoverRearmedWakes:     res.RearmedOutcomeWakes,
	}
	if th, err := st.GetThread(ctx, "th-a"); err == nil {
		out.ThreadAStatus = th.Status
	}
	if th, err := st.GetThread(ctx, "th-b"); err == nil {
		out.ThreadBStatus = th.Status
	}
	if frozen, err := st.ListOutcomeUnknownThreads(ctx); err == nil {
		for _, ft := range frozen {
			if ft.ID == "th-b" {
				out.FreezeBCause, out.FreezeBKind, out.FreezeBRef = ft.Cause, ft.CauseKind, ft.CauseRef
				out.FreezeBHead = ft.OutcomeHead
			}
		}
	}
	if wk, err := st.GetOutcomeWake(ctx, "th-b"); err == nil {
		out.WakeBPending = wk.WakePending
		out.WakeBNotice = wk.WakeNotice
	}
	for _, spec := range []struct {
		tid string
		dst *[]xtRunResult
	}{
		{"th-a", &out.RunsA},
		{"th-b", &out.RunsB},
	} {
		runs, err := st.ListRuns(ctx, spec.tid, 50)
		if err != nil {
			return fail(fmt.Errorf("list runs %s: %w", spec.tid, err))
		}
		for _, r := range runs {
			cause, causeNode, lostConn, aerr := st.RunOutcomeAttribution(ctx, r.ID)
			if aerr != nil {
				return fail(fmt.Errorf("run attribution %s: %w", r.ID, aerr))
			}
			*spec.dst = append(*spec.dst, xtRunResult{
				ID: r.ID, Status: r.Status, AgentID: r.AgentID,
				Cause: cause, CauseNode: causeNode, LostConn: lostConn,
				TriggerMsg: r.TriggerMsgID,
			})
		}
	}
	msgs, err := st.ListThreadMessages(ctx, "th-b", 200)
	if err != nil {
		return fail(fmt.Errorf("list th-b messages: %w", err))
	}
	for _, m := range msgs {
		if m.AuthorType == "system" {
			out.SystemMsgsB++
		}
		if strings.Contains(m.Content, "已自动解除") {
			out.AutoResumeMsgsB++
		}
	}
	if pv, err := st.PendingOnlineVerdicts(); err == nil {
		out.PendingVerdicts = len(pv)
	}
	_, _, _, remoteATurns := rtA.snapshot()
	out.RemoteATurns = len(remoteATurns)
	_, _, _, remoteBTurns := rtB.snapshot()
	out.RemoteBTurns = len(remoteBTurns)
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

// xtStacksShowBlockedResume reports whether a goroutine dump contains a
// scheduler goroutine parked inside AutoResumeUnknownOutcome on a
// database/lock wait — the observable proof that thread A's resume is
// in flight and blocked, not merely slow or already resolved.
func xtStacksShowBlockedResume(stacks string) bool {
	for _, block := range strings.Split(stacks, "\n\n") {
		if !strings.Contains(block, "AutoResumeUnknownOutcome") {
			continue
		}
		for _, wait := range []string{"database/sql", "modernc.org/sqlite", "sync."} {
			if strings.Contains(block, wait) {
				return true
			}
		}
	}
	return false
}

// TestOnlineVerdictCrossThreadHardRestart is the subprocess
// cross-thread crash-window regression described at the top of this
// file: parked th-b turn -> parent-held SQLite write lock -> real
// matched outcome_unknown verdict -> durable side record with every
// main-db write still uncommitted -> node-b online -> th-a's
// AutoResumeUnknownOutcome observed blocked inside the store call ->
// SIGKILL -> reopen -> fresh hub + workers -> guarded-state assertions.
func TestOnlineVerdictCrossThreadHardRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")

	// Phase 1: the crash child seeds both threads but starts NO worker.
	proc := xtSpawn(t, dir, xtPhaseCrash, "crash")
	alive := proc.alive
	hrWaitFor(t, "crash helper ready", 90*time.Second,
		func() bool { return hrFileExists(filepath.Join(dir, "ready")) }, alive)

	// node-a only: th-a stays unresolvable while node-b is down.
	hrWriteSignal(filepath.Join(dir, "go_a"))
	hrWaitFor(t, "node_a_online", 90*time.Second,
		func() bool { return hrFileExists(filepath.Join(dir, "node_a_online")) }, alive)

	// Trigger th-b's turn and wait until the worker-side runtime is
	// provably parked inside it: run row committed, no verdict yet.
	hrWriteSignal(filepath.Join(dir, "go_b"))
	hrWaitFor(t, "worker_entered_b", 90*time.Second,
		func() bool { return hrFileExists(filepath.Join(dir, "worker_entered_b")) }, alive)

	// Take the database WRITE lock from the parent: every main-db write
	// the hub attempts from here on — B's 'online' attribution UPDATE,
	// the paired freeze and A's auto-resume commit — queues behind this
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
	// If the test fails while the write lock is held, release it so the
	// leaked connection cannot pin the temp DB for the rest of the run.
	t.Cleanup(func() {
		_, _ = lockDB.Exec("ROLLBACK")
		_ = lockDB.Close()
		_ = readDB.Close()
	})

	// The worker now answers outcome_unknown on the live connection.
	hrWriteSignal(filepath.Join(dir, "release_b"))

	// B's independent durable record must land while EVERY main-db
	// write is still blocked behind the parent's transaction — and
	// before A's resume can take verdictMu.RLock (which would stall
	// recordOnlineVerdict itself).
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
		t.Fatalf("verdict records = %v, want exactly 1 (th-b's run only)", verdictRunIDs)
	}
	crashedRunID := verdictRunIDs[0]

	// Crash-window proof for B through a separate read connection: the
	// run is still in flight with NO 'online' attribution committed and
	// th-b is not frozen — the exact state a daemon kill used to lose.
	inflight := map[string]bool{"queued": true, "running": true, "waiting_approval": true}
	var runBStatus, runBCause string
	if err := readDB.QueryRowContext(ctx,
		`SELECT status, COALESCE(outcome_cause, '') FROM runs WHERE id = ?`, crashedRunID,
	).Scan(&runBStatus, &runBCause); err != nil {
		t.Fatalf("read crashed run: %v", err)
	}
	if !inflight[runBStatus] {
		t.Fatalf("run %s already terminal pre-kill: %s — crash window missed", crashedRunID, runBStatus)
	}
	if runBCause == "online" {
		t.Fatalf("'online' attribution committed pre-kill — crash window missed")
	}
	var thBStatus string
	if err := readDB.QueryRowContext(ctx,
		`SELECT status FROM threads WHERE id = 'th-b'`).Scan(&thBStatus); err != nil {
		t.Fatalf("read th-b: %v", err)
	}
	if thBStatus == "outcome_unknown" {
		t.Fatalf("th-b freeze committed pre-kill — crash window missed")
	}

	// th-a must still be frozen with NO committed wake — its resume is
	// the write the parent's lock is holding back.
	var thAStatus string
	if err := readDB.QueryRowContext(ctx,
		`SELECT status FROM threads WHERE id = 'th-a'`).Scan(&thAStatus); err != nil {
		t.Fatalf("read th-a: %v", err)
	}
	if thAStatus != "outcome_unknown" {
		t.Fatalf("th-a = %s pre-kill, want outcome_unknown — freeze lost", thAStatus)
	}
	var wakeCommitted int
	if err := readDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM thread_outcomes
		WHERE thread_id = 'th-a' AND (head <= 0 OR wake_pending <> 0)`,
	).Scan(&wakeCommitted); err != nil {
		t.Fatalf("read th-a marker: %v", err)
	}
	if wakeCommitted != 0 {
		t.Fatalf("th-a wake/head marker committed pre-kill — auto-resume escaped the lock")
	}

	// node-b connects: th-a's freeze becomes resolvable and the resume
	// scan enters AutoResumeUnknownOutcome. B's record is already
	// durable, so verdictMu serialization can no longer strand it.
	hrWriteSignal(filepath.Join(dir, "online_b"))

	// Observable blocked evidence, never a sleep: request goroutine
	// dumps until one shows the scheduler goroutine parked inside
	// AutoResumeUnknownOutcome on a database/lock wait. Under the held
	// write lock the call cannot have committed — th-a still frozen —
	// so "inside the call" is "blocked".
	var stacksSeen bool
	dumpDeadline := time.Now().Add(120 * time.Second)
	for i := 1; time.Now().Before(dumpDeadline) && !stacksSeen; i++ {
		hrWriteSignal(filepath.Join(dir, fmt.Sprintf("dump-%d", i)))
		stacksPath := filepath.Join(dir, fmt.Sprintf("stacks-%d.txt", i))
		hrWaitFor(t, fmt.Sprintf("stacks-%d", i), 10*time.Second,
			func() bool { return hrFileExists(stacksPath) }, alive)
		raw, err := os.ReadFile(stacksPath)
		if err != nil {
			t.Fatalf("read %s: %v", stacksPath, err)
		}
		stacksSeen = xtStacksShowBlockedResume(string(raw))
	}
	if !stacksSeen {
		t.Fatalf("never observed AutoResumeUnknownOutcome blocked in a DB wait — th-a resume did not enter the store call")
	}

	// Re-verify the uncommitted window right before the kill: th-a is
	// still frozen, no wake persisted, B's run still carries no
	// committed 'online' attribution.
	if err := readDB.QueryRowContext(ctx,
		`SELECT status FROM threads WHERE id = 'th-a'`).Scan(&thAStatus); err != nil {
		t.Fatalf("re-read th-a: %v", err)
	}
	if thAStatus != "outcome_unknown" {
		t.Fatalf("th-a = %s at kill, want outcome_unknown — resume committed under the lock", thAStatus)
	}
	if err := readDB.QueryRowContext(ctx,
		`SELECT status, COALESCE(outcome_cause, '') FROM runs WHERE id = ?`, crashedRunID,
	).Scan(&runBStatus, &runBCause); err != nil {
		t.Fatalf("re-read crashed run: %v", err)
	}
	if runBCause == "online" || !inflight[runBStatus] {
		t.Fatalf("run %s attribution/status moved pre-kill: (%s,%q)", crashedRunID, runBStatus, runBCause)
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
	// fresh hub, fresh workers — then reports what it observed.
	proc2 := xtSpawn(t, dir, xtPhaseResume, "resume")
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
	var res xtResult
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

	// th-b's crashed turn stays outcome_unknown with 'online'
	// attribution; its thread froze on the anomaly and NOTHING about it
	// auto-resumed: no wake, no note, no notice, no new run.
	if res.ThreadBStatus != "outcome_unknown" {
		t.Fatalf("th-b after restart = %s, want outcome_unknown", res.ThreadBStatus)
	}
	if res.FreezeBCause != store.OutcomeCauseOnline || res.FreezeBKind != "run" || res.FreezeBRef != crashedRunID {
		t.Fatalf("th-b freeze marker = (%q,%q,%q), want (%q,run,%s)",
			res.FreezeBCause, res.FreezeBKind, res.FreezeBRef, store.OutcomeCauseOnline, crashedRunID)
	}
	if len(res.RunsB) != 1 {
		t.Fatalf("th-b runs after restart = %+v, want exactly the crashed run", res.RunsB)
	}
	bRun := res.RunsB[0]
	if bRun.ID != crashedRunID || bRun.Status != "outcome_unknown" {
		t.Fatalf("th-b run after restart = %+v, want %s outcome_unknown", bRun, crashedRunID)
	}
	if bRun.Cause != store.OutcomeCauseOnline || bRun.CauseNode != "" || bRun.LostConn != "" {
		t.Fatalf("th-b run attribution = (%q,%q,%q), want (%q,\"\",\"\")",
			bRun.Cause, bRun.CauseNode, bRun.LostConn, store.OutcomeCauseOnline)
	}
	if res.WakeBPending || res.WakeBNotice != "" {
		t.Fatalf("th-b wake persisted: pending=%v notice=%q — online anomaly must never auto-wake", res.WakeBPending, res.WakeBNotice)
	}
	if res.RemoteBTurns != 0 {
		t.Fatalf("node-a remote runtime executed %d turns — th-b's anomaly was auto-run", res.RemoteBTurns)
	}
	if res.LocalTurns != 0 {
		t.Fatalf("coordinator ran %d turns — a recovery note was dispatched for th-b", res.LocalTurns)
	}
	if res.SystemMsgsB != 0 || res.AutoResumeMsgsB != 0 {
		t.Fatalf("th-b gained %d system / %d auto-resume messages — recovery note leaked onto the anomaly thread",
			res.SystemMsgsB, res.AutoResumeMsgsB)
	}
	if res.AutoResumeNotices != 1 {
		t.Fatalf("auto-resume notices = %d, want exactly 1 (th-a's legitimate recovery only)", res.AutoResumeNotices)
	}
	if res.FreezeNotices != 0 {
		t.Fatalf("%d freeze notices sent after restart", res.FreezeNotices)
	}
	if res.PendingVerdicts != 0 {
		t.Fatalf("%d verdict records left after committed merge", res.PendingVerdicts)
	}

	// th-a's normal recovery is preserved: its 'startup' freeze
	// auto-resumed on node-b's reconnect — run auto_resumed, wake turn
	// executed on the remote runtime, thread finished done.
	if res.ThreadAStatus != "done" {
		t.Fatalf("th-a after restart = %s, want done (legitimate auto-resume preserved)", res.ThreadAStatus)
	}
	var runA, wakeRun *xtRunResult
	for i := range res.RunsA {
		r := &res.RunsA[i]
		if r.ID == "run-a-xt" {
			runA = r
		}
		if r.Status == "done" {
			wakeRun = r
		}
	}
	if runA == nil || runA.Status != "auto_resumed" {
		t.Fatalf("th-a frozen run = %+v, want auto_resumed", runA)
	}
	if wakeRun == nil {
		t.Fatalf("th-a has no completed wake run — auto-resume did not execute: %+v", res.RunsA)
	}
	if res.RemoteATurns == 0 {
		t.Fatal("node-b remote runtime never ran th-a's wake turn")
	}

	// Independent re-verification on the parent's own store connection:
	// the child's result.json is a report, this is the ground truth.
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	thB2, err := st2.GetThread(ctx, "th-b")
	if err != nil {
		t.Fatal(err)
	}
	if thB2.Status != "outcome_unknown" {
		t.Fatalf("parent view: th-b = %s, want outcome_unknown", thB2.Status)
	}
	runB2, err := st2.GetRun(ctx, crashedRunID)
	if err != nil {
		t.Fatal(err)
	}
	if runB2.Status != "outcome_unknown" {
		t.Fatalf("parent view: run = %s, want outcome_unknown", runB2.Status)
	}
	if oc, _, _, err := st2.RunOutcomeAttribution(ctx, crashedRunID); err != nil || oc != store.OutcomeCauseOnline {
		t.Fatalf("parent view: run attribution = %q (err %v), want 'online'", oc, err)
	}
	if wk, err := st2.GetOutcomeWake(ctx, "th-b"); err != nil || wk.WakePending {
		t.Fatalf("parent view: th-b wake_pending = %v (err %v)", wk.WakePending, err)
	}
	thA2, err := st2.GetThread(ctx, "th-a")
	if err != nil {
		t.Fatal(err)
	}
	if thA2.Status == "outcome_unknown" {
		t.Fatal("parent view: th-a still frozen — legitimate recovery did not happen")
	}
	runA2, err := st2.GetRun(ctx, "run-a-xt")
	if err != nil {
		t.Fatal(err)
	}
	if runA2.Status != "auto_resumed" {
		t.Fatalf("parent view: run-a-xt = %s, want auto_resumed", runA2.Status)
	}
	msgs, err := st2.ListThreadMessages(ctx, "th-b", 200)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if strings.Contains(m.Content, "已自动解除") {
			t.Fatalf("parent view: auto-resume note persisted on th-b: %q", m.Content)
		}
	}
	if pv, err := st2.PendingOnlineVerdicts(); err != nil || len(pv) != 0 {
		t.Fatalf("parent view: pending verdicts = %v (err %v)", pv, err)
	}
}
