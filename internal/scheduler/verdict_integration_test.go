package scheduler

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// TestSerialMatchedVerdictOutranksTurnTimeout is the matched+timeout
// regression: the worker's outcome_unknown reply is dequeued and its
// verdict persistence is still parked on a held DB write lock when the
// turn deadline fires. The bounded matched-delivery wait then expires
// and RunTurn surfaces the local ctx error — NOT the structured
// anomaly. The persisted verdict must still decide the outcome: the run
// and thread freeze as outcome_unknown with 'online' attribution, the
// surfaced error is rewritten to the attested anomaly, and nothing
// auto-resumes — a plain "turn timeout" failure would have been
// auto-retryable.
func TestSerialMatchedVerdictOutranksTurnTimeout(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	turnStarted := make(chan struct{})
	releaseTurn := make(chan struct{})
	var once, relOnce sync.Once
	openTurn := func() { relOnce.Do(func() { close(releaseTurn) }) }
	t.Cleanup(openTurn)
	remoteRT := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		once.Do(func() { close(turnStarted) })
		<-releaseTurn
		return "", fmt.Errorf("%w: VERDICT-TIMEOUT-MARKER", runtime.ErrOutcomeUnknown)
	})

	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "accept-edits")
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	fm := sched.getMessenger().(*fakeMessenger)

	// The turn deadline must land while the matched reply's verdict
	// write is still parked; the bounded delivery wait is shrunk so it
	// expires deterministically instead of waiting out the hook.
	sched.turnTimeout = 1500 * time.Millisecond
	restore := node.SetMatchedDeliveryTimeoutForTest(100 * time.Millisecond)
	t.Cleanup(restore)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@remoter 执行 VERDICT-TIMEOUT-TASK", "m-vt-1"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-turnStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("remote turn never started")
	}

	// Park every store write: the verdict record (a file, no DB lock)
	// still lands, but the 'online' UPDATE and everything after it
	// queue behind this transaction until the test releases it.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	rawDB.SetMaxOpenConns(1)
	if _, err := rawDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec("BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	releaseLock := func() {
		if _, err := rawDB.Exec("ROLLBACK"); err != nil {
			t.Errorf("release store lock: %v", err)
		}
	}

	// The worker now answers outcome_unknown on the live conn; the hub
	// dequeues the reply and the verdict write blocks on the lock —
	// delivering stays marked while the hooks run.
	openTurn()

	// Proof the independent record completed BEFORE the blocked DB
	// write: the side file exists even though no SQLite byte committed.
	deadline := time.Now().Add(5 * time.Second)
	for {
		pending, perr := st.PendingOnlineVerdicts()
		if perr == nil && len(pending) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("online verdict record never persisted: pending=%v err=%v", pending, perr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Wait out the turn deadline + bounded delivery wait, then release:
	// the scheduler's pre-finalize mark retry and the finalize itself
	// were queued behind the lock and now commit in order. The deadline
	// lands within turnTimeout+one tick of turn start; 2.5s covers the
	// latest possible expiry with margin.
	time.Sleep(2500 * time.Millisecond)
	releaseLock()

	// The freeze must settle as an ONLINE anomaly — never a timeout.
	waitThreadOutcomeUnknown(t, st, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) == 0 {
		t.Fatal("no run recorded")
	}
	run := runs[0]
	if run.Status != "outcome_unknown" {
		t.Fatalf("run status = %s, want outcome_unknown (timeout must not downgrade the matched anomaly)", run.Status)
	}
	if run.DurationMs < 1000 {
		t.Fatalf("run duration = %dms — the turn did not actually time out; test did not exercise the race", run.DurationMs)
	}
	if !strings.Contains(run.ErrorMsg, "VERDICT-TIMEOUT-MARKER") {
		t.Fatalf("run error lost the attested anomaly text: %q", run.ErrorMsg)
	}
	if strings.Contains(run.ErrorMsg, "turn timeout") || strings.Contains(run.ErrorMsg, "单回合已超时") {
		t.Fatalf("run error reports a plain timeout for a matched anomaly: %q", run.ErrorMsg)
	}
	cause, causeNode, lostConn, aerr := st.RunOutcomeAttribution(ctx, run.ID)
	if aerr != nil {
		t.Fatal(aerr)
	}
	if cause != store.OutcomeCauseOnline || causeNode != "" || lostConn != "" {
		t.Fatalf("run attribution = (%q,%q,%q), want (%q,\"\",\"\")", cause, causeNode, lostConn, store.OutcomeCauseOnline)
	}
	if wk, err := st.GetOutcomeWake(ctx, "th-1"); err == nil && wk.WakePending {
		t.Fatal("outcome wake armed for an online anomaly")
	}
	if !fm.hasSystem("不会因重连自动恢复") && !fm.hasSystem("outcome_unknown") {
		t.Fatal("freeze notice missing from messenger")
	}
	if fm.hasSystem("已自动解除") {
		t.Fatal("auto-resume notice sent for an online anomaly")
	}

	// The freeze is manual-confirm only: reconnecting the node and
	// re-scanning must never unlock or re-execute the turn.
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
		time.Sleep(100 * time.Millisecond)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread auto-resumed after node reconnect: %s", th.Status)
	}
	if n := runCount(t, st, "th-1"); n != 1 {
		t.Fatalf("resume spawned extra runs: %d total", n)
	}
	if _, _, _, turns := remoteRT.snapshot(); len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1 (no replay)", len(turns))
	}
}

// TestSerialOnlineVerdictUncommittedRestartKeepsProtection is the core
// crash-window regression for the SERIAL path: the worker's
// outcome_unknown verdict completes its independent durable record,
// then EVERY main-db write carrying the anomaly — the 'online'
// attribution UPDATE and the paired run+thread finalize — is rejected
// before it can commit. The daemon "dies" with only the side file as
// evidence. Reopening the same database file is the real uncommitted
// snapshot: nothing the blocked writes attempted ever reached disk.
// RecoverOnStartup must merge the record ahead of the
// interrupted/startup sweeps so the run lands outcome_unknown+'online',
// and a brand-new hub + worker must find thread, run and wake fully
// guarded — no auto-resume, no re-execution, no notice.
func TestSerialOnlineVerdictUncommittedRestartKeepsProtection(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "", fmt.Errorf("%w: SERIAL-UNCOMMITTED-MARKER", runtime.ErrOutcomeUnknown)
	})
	remoteRT2 := newRecRuntime(reportHandler)

	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, _ = startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "accept-edits")
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	fm := sched.getMessenger().(*fakeMessenger)

	// Any runs UPDATE that would stamp the 'online' verdict aborts:
	// MarkRunOutcomeOnline's attribution write, the finalize's paired
	// completion, and every retry all fail — exactly the state a daemon
	// crash leaves when it dies between the durable record and the
	// main-db commit. Disconnect bookkeeping never sets outcome_cause,
	// and thread/task freeze writes live on other tables, so they land.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if _, err := rawDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	const trig = "block_online_verdict_writes"
	if _, err := rawDB.Exec(`CREATE TRIGGER ` + trig + ` BEFORE UPDATE ON runs
		WHEN NEW.outcome_cause = 'online'
		BEGIN SELECT RAISE(ABORT, 'injected attribution block'); END`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = rawDB.Exec(`DROP TRIGGER IF EXISTS ` + trig) }()

	if err := sched.HandleHumanMessage(ctx, "th-1", "@remoter 执行 SERIAL-UNCOMMITTED-TASK", "m-su-1"); err != nil {
		t.Fatal(err)
	}

	// The freeze settles via the fallback path: the paired
	// run+thread completion rolled back, so the run row stays in
	// flight while the thread marker still lands.
	waitThreadOutcomeUnknown(t, st, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) == 0 {
		t.Fatal("no run recorded")
	}
	runID := runs[0].ID
	if runs[0].Status == "outcome_unknown" || runs[0].Status == "done" || runs[0].Status == "failed" {
		t.Fatalf("run finalized despite blocked writes: %s", runs[0].Status)
	}
	// The ONLY durable anomaly evidence is the independent record.
	pending, err := st.PendingOnlineVerdicts()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, p := range pending {
		if p.RunID == runID {
			found = true
		}
	}
	if !found {
		t.Fatalf("no durable verdict record for run %s — crash would lose the anomaly", runID)
	}
	if oc, _, _, err := st.RunOutcomeAttribution(ctx, runID); err != nil || oc == store.OutcomeCauseOnline {
		t.Fatalf("attribution committed despite blocked writes: cause=%q err=%v", oc, err)
	}
	if !fm.hasSystem("outcome_unknown") {
		t.Fatal("freeze notice missing from messenger")
	}

	// Simulate the crash: the store closes with every 'online' write
	// still uncommitted and the whole hub dies with the daemon.
	_ = st.CheckpointAndClose()
	_, _ = rawDB.Exec(`DROP TRIGGER IF EXISTS ` + trig)

	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	res, err := st2.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.MergedOnlineVerdicts != 1 {
		t.Fatalf("MergedOnlineVerdicts = %d, want 1 — the side record must merge before attribution sweeps", res.MergedOnlineVerdicts)
	}

	// The crashed state must read back fully guarded.
	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "outcome_unknown" {
		t.Fatalf("thread after restart = %s, want outcome_unknown", th2.Status)
	}
	run2, err := st2.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run2.Status != "outcome_unknown" {
		t.Fatalf("run after restart = %s, want outcome_unknown", run2.Status)
	}
	if oc, _, _, err := st2.RunOutcomeAttribution(ctx, runID); err != nil || oc != store.OutcomeCauseOnline {
		t.Fatalf("run attribution after restart = %q (err %v), want 'online'", oc, err)
	}
	if wk, err := st2.GetOutcomeWake(ctx, "th-1"); err == nil && wk.WakePending {
		t.Fatal("outcome wake armed for an online anomaly")
	}
	// The merged protection is committed: the record's job is done.
	if pending, err := st2.PendingOnlineVerdicts(); err != nil || len(pending) != 0 {
		t.Fatalf("verdict record not cleaned after committed merge: pending=%v err=%v", pending, err)
	}

	// Fresh scheduler on the reopened store, attached to a BRAND-NEW
	// hub whose worker dials only after SetNodeManager — the
	// node-online callback drives the resume scan by itself.
	fm2 := &fakeMessenger{}
	coord2 := approval.NewCoordinator(st2, nil)
	sched2 := New(st2, map[string]runtime.Runtime{"mock": localRT}, coord2, fm2, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched2.Shutdown(c)
	})
	sched2.SetWorkspaceManager(wsMgr)
	startFreshHubWorker(t, sched2, localRT, remoteRT2, "node-a")

	// Give the online callback and repeated scans every chance to fire;
	// the refusal is store-level, so the guarded state can only persist.
	for i := 0; i < 3; i++ {
		sched2.ResumeOutcomeUnknownThreads(ctx)
		time.Sleep(150 * time.Millisecond)
	}

	th3, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th3.Status != "outcome_unknown" {
		t.Fatalf("thread auto-resumed after restart: %s", th3.Status)
	}
	run3, err := st2.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run3.Status != "outcome_unknown" {
		t.Fatalf("run auto-resumed after restart: %s", run3.Status)
	}
	if n := runCount(t, st2, "th-1"); n != 1 {
		t.Fatalf("resume spawned extra runs: %d total", n)
	}
	if _, _, _, turns := remoteRT2.snapshot(); len(turns) != 0 {
		t.Fatalf("fresh worker executed %d turns — online anomaly was auto-run", len(turns))
	}
	if _, _, _, turns := localRT.snapshot(); len(turns) != 0 {
		t.Fatalf("coordinator ran %d turns — recovery note was dispatched", len(turns))
	}
	if _, _, _, turns := remoteRT.snapshot(); len(turns) != 1 {
		t.Fatalf("pre-crash worker turns = %d, want 1", len(turns))
	}
	if wk, err := st2.GetOutcomeWake(ctx, "th-1"); err == nil && wk.WakePending {
		t.Fatal("wake_pending set after restart scans")
	}
	msgs, err := st2.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if strings.Contains(m.Content, "已自动解除") {
			t.Fatalf("auto-resume notice persisted for an online anomaly: %q", m.Content)
		}
	}
	if fm2.hasSystem("已自动解除") || fm2.hasSystem("自动解除") {
		t.Fatal("auto-resume notice sent after restart")
	}
}

// TestDagOnlineVerdictManualStopWins is the human-boundary control on
// the DAG path: the worker's outcome_unknown verdict is already durable
// ('online' committed, independent record written) and the scheduler is
// parked inside rt.Cancel — the deterministic post-verdict/pre-finalize
// window — when !stop lands. The stop must win: the engine is cancelled,
// the task converges to cancelled (never outcome_unknown), the thread is
// stopped with no freeze marker and no wake, and new work runs at once.
func TestDagOnlineVerdictManualStopWins(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	var calls int32
	var mu sync.Mutex
	remoteRT := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			return "", fmt.Errorf("%w: DAG-STOP-MARKER", runtime.ErrOutcomeUnknown)
		}
		return reportHandler(tctx, agent, th, init, prompt, onEvent)
	})
	gate := &gatedCancelRuntime{
		Runtime: remoteRT,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var openOnce sync.Once
	openGate := func() { openOnce.Do(func() { close(gate.release) }) }
	t.Cleanup(openGate)

	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, _ = startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": gate}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	// A persisted message gives the freeze marker a non-zero head so
	// auto-resume scans cannot pass for the wrong reason.
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "system", AuthorID: "dag", Kind: "speech", Content: "TASK-STOP-ORIGIN",
	}); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-stop", "planner",
		dagTask("ta", "remoter", "remoter", "read", "分析任务"))
	sched.launchTaskGraph(ctx, "th-1", "g-stop")

	// The verdict is durable and the scheduler sits between it and the
	// finalize write: rt.Cancel is parked worker-side.
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("runtime.cancel never reached the parked worker runtime")
	}
	tasks := graphTasks(t, st, "g-stop")
	runID := tasks["ta"].RunID
	if runID == "" {
		t.Fatal("task ta has no run id")
	}
	if oc, _, _, err := st.RunOutcomeAttribution(ctx, runID); err != nil || oc != store.OutcomeCauseOnline {
		t.Fatalf("pre-stop run attribution = %q (err %v), want 'online' — verdict must be durable before the stop", oc, err)
	}

	// !stop while the finalize is still parked: the engine cancel is a
	// human boundary and outranks the attested anomaly.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!stop", "m-ds-1"); err != nil {
		t.Fatal(err)
	}
	openGate()

	// The graph converges to cancelled and the thread is stopped —
	// never frozen outcome_unknown.
	deadline := time.Now().Add(10 * time.Second)
	for {
		th, _ := st.GetThread(ctx, "th-1")
		g, _ := st.GetTaskGraph(ctx, "g-stop")
		tk, _ := st.GetDagTask(ctx, "g-stop", "ta")
		if th.Status != "outcome_unknown" && g.Status == "cancelled" && tk.Status != "outcome_unknown" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stop did not converge: thread=%s graph=%s task=%s", th.Status, g.Status, tk.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("!stop lost to a persisted online anomaly — thread froze outcome_unknown")
	}
	for _, ft := range mustListFrozen(t, st) {
		if ft.ID == "th-1" {
			t.Fatal("th-1 carried an outcome_unknown freeze marker after !stop")
		}
	}
	if wk, err := st.GetOutcomeWake(ctx, "th-1"); err == nil && wk.WakePending {
		t.Fatal("outcome wake armed after !stop")
	}
	waitIdle(t, sched, "th-1")

	// The thread is usable again: a fresh turn runs to completion.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@remoter 继续", "m-ds-2"); err != nil {
		t.Fatal(err)
	}
	waitThreadDone(t, st, "th-1")
	mu.Lock()
	got := calls
	mu.Unlock()
	if got != 2 {
		t.Fatalf("remote turns = %d, want 2 (stopped task + resumed work)", got)
	}
}

// waitThreadOutcomeUnknown polls until the thread reads outcome_unknown.
func waitThreadOutcomeUnknown(t *testing.T, st *store.Store, threadID string) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(10 * time.Second)
	for {
		th, err := st.GetThread(ctx, threadID)
		if err == nil && th.Status == "outcome_unknown" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("thread %s never froze outcome_unknown (status=%s)", threadID, th.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// mustListFrozen wraps ListOutcomeUnknownThreads for assertions.
func mustListFrozen(t *testing.T, st *store.Store) []store.FrozenOutcomeThread {
	t.Helper()
	out, err := st.ListOutcomeUnknownThreads(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return out
}
