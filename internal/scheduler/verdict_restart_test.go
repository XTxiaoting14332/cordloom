package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// gatedCancelRuntime wraps a runtime.Runtime and parks Cancel until the
// test opens the gate. The hub answers runtime.cancel only after the
// worker-side rt.Cancel returns, so a scheduler sitting inside
// rt.Cancel is parked exactly in the post-RunTurn/pre-finalize window —
// the test can then drop the connection there deterministically instead
// of racing sleeps. Only cancels issued after a turn completed engage
// the gate, so session/setup cancels pass straight through.
type gatedCancelRuntime struct {
	runtime.Runtime
	entered  chan struct{}
	release  chan struct{}
	turnDone atomic.Bool
	once     sync.Once
}

func (g *gatedCancelRuntime) RunTurn(ctx context.Context, sid, prompt string, onEvent func(runtime.Event)) (string, error) {
	reply, err := g.Runtime.RunTurn(ctx, sid, prompt, onEvent)
	g.turnDone.Store(true)
	return reply, err
}

func (g *gatedCancelRuntime) Cancel(sessionID string) error {
	if g.turnDone.Load() {
		g.once.Do(func() { close(g.entered) })
		select {
		case <-g.release:
		case <-time.After(15 * time.Second):
		}
	}
	return g.Runtime.Cancel(sessionID)
}

// TestDagOnlineVerdictCrashRestartKeepsProtection is the real-RPC
// regression for the scheduler verdict integration: the worker answers
// outcome_unknown on a LIVE connection (the verdict persists 'online'
// before RunTurn returns), the node-offline callback commits while the
// finalize write is blocked, and the daemon then dies. Recovery on a
// brand-new hub + worker must find the thread AND the run still guarded
// — no auto_resumed, no wake, no recovery note, no re-execution.
func TestDagOnlineVerdictCrashRestartKeepsProtection(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "", runtime.ErrOutcomeUnknown
	})
	gate := &gatedCancelRuntime{
		Runtime: remoteRT,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var openOnce sync.Once
	openGate := func() { openOnce.Do(func() { close(gate.release) }) }
	t.Cleanup(openGate)

	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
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

	// Block the terminal finalize write: any runs UPDATE that stamps an
	// action AND lands on outcome_unknown aborts — the run row stays
	// in-flight exactly like a daemon dying between the verdict and the
	// finalize commit. Disconnect bookkeeping (MarkRunOutcomeOnline,
	// MarkDagRunOutcomeUnknown) never sets action, so it still lands.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if _, err := rawDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	const trig = "block_dag_finalize"
	if _, err := rawDB.Exec(`CREATE TRIGGER ` + trig + ` BEFORE UPDATE ON runs
		WHEN NEW.action <> '' AND NEW.status = 'outcome_unknown'
		BEGIN SELECT RAISE(ABORT, 'injected finalize block'); END`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = rawDB.Exec(`DROP TRIGGER IF EXISTS ` + trig) }()

	// Any persisted message gives the freeze marker a non-zero head —
	// auto-resume scans skip head<=0 freezes, so without it the crash
	// test would pass for the wrong reason. A system note (not a human
	// message) keeps the thread free of unconsumed-human follow-ups.
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "system", AuthorID: "dag", Kind: "speech", Content: "TASK-UNKNOWN-ORIGIN",
	}); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-unknown", "planner",
		dagTask("ta", "remoter", "remoter", "read", "分析任务"))
	sched.launchTaskGraph(ctx, "th-1", "g-unknown")

	// The worker answered outcome_unknown on the live conn; the verdict
	// persisted 'online' before RunTurn returned, and rt.Cancel is now
	// parked worker-side — the scheduler sits between the response and
	// the finalize write.
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("runtime.cancel never reached the parked worker runtime")
	}

	// The online verdict is already durable BEFORE the disconnect.
	tasks := graphTasks(t, st, "g-unknown")
	runID := tasks["ta"].RunID
	if runID == "" {
		t.Fatal("task ta has no run id")
	}
	if oc, _, _, err := st.RunOutcomeAttribution(ctx, runID); err != nil || oc != store.OutcomeCauseOnline {
		t.Fatalf("pre-disconnect run attribution = %q (err %v), want 'online'", oc, err)
	}

	// Drop the connection inside the parked window: the offline
	// callback commits while the finalize write is trigger-blocked.
	stopDagWorker(t, workers[0])
	openGate()

	// The freeze must settle: thread + task outcome_unknown, engine gone.
	deadline := time.Now().Add(10 * time.Second)
	for {
		th, _ := st.GetThread(ctx, "th-1")
		tk, _ := st.GetDagTask(ctx, "g-unknown", "ta")
		if th.Status == "outcome_unknown" && tk.Status == "outcome_unknown" && sched.dagEngineFor("th-1") == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("freeze never settled: thread=%s task=%s", th.Status, tk.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Simulate the crash: the store closes with the finalize still
	// uncommitted and the whole hub dies with the daemon.
	_ = st.CheckpointAndClose()
	_, _ = rawDB.Exec(`DROP TRIGGER IF EXISTS ` + trig)

	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	if _, err := st2.RecoverOnStartup(ctx); err != nil {
		t.Fatal(err)
	}

	// The crashed state must read back fully guarded: thread frozen,
	// task frozen, run outcome_unknown (never finalized, never
	// auto_resumed) still carrying the 'online' verdict.
	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "outcome_unknown" {
		t.Fatalf("thread after restart = %s, want outcome_unknown", th2.Status)
	}
	tk2, err := st2.GetDagTask(ctx, "g-unknown", "ta")
	if err != nil {
		t.Fatal(err)
	}
	if tk2.Status != "outcome_unknown" {
		t.Fatalf("task after restart = %s, want outcome_unknown", tk2.Status)
	}
	run2, err := st2.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run2.Status != "outcome_unknown" {
		t.Fatalf("run after restart = %s, want outcome_unknown (never finalized)", run2.Status)
	}
	if oc, _, _, err := st2.RunOutcomeAttribution(ctx, runID); err != nil || oc != store.OutcomeCauseOnline {
		t.Fatalf("run attribution after restart = %q (err %v), want 'online'", oc, err)
	}
	if wk, err := st2.GetOutcomeWake(ctx, "th-1"); err == nil && wk.WakePending {
		t.Fatal("outcome wake armed for an online anomaly")
	}

	// Fresh scheduler on the reopened store, attached to a BRAND-NEW hub
	// whose worker dials only after SetNodeManager — the node-online
	// callback drives the resume scan by itself, exactly like a real
	// daemon restart.
	remoteRT2 := newRecRuntime(reportHandler)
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
	tk3, err := st2.GetDagTask(ctx, "g-unknown", "ta")
	if err != nil {
		t.Fatal(err)
	}
	if tk3.Status != "outcome_unknown" {
		t.Fatalf("task auto-advanced after restart: %s", tk3.Status)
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
}

// TestDagOnlineVerdictDropDuringPersistKeepsProtection is the
// matched-response-vs-close regression: the worker's outcome_unknown
// reply is dequeued by the hub and its 'online' verdict write is still
// in flight (parked on a test-held store lock) when the connection
// drops. The matched reply must still be delivered — RunTurn surfaces
// the genuine worker error, never a no-response disconnect — so the
// finalize persists 'online' protection and a fresh-hub restart keeps
// the thread and run guarded with no wake and no re-execution.
func TestDagOnlineVerdictDropDuringPersistKeepsProtection(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	turnStarted := make(chan struct{})
	releaseTurn := make(chan struct{})
	var once, relOnce sync.Once
	openTurn := func() { relOnce.Do(func() { close(releaseTurn) }) }
	t.Cleanup(openTurn)
	var calls atomic.Int32
	remoteRT := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		if calls.Add(1) == 1 {
			once.Do(func() { close(turnStarted) })
			<-releaseTurn
			return "", fmt.Errorf("%w: MARKER-ONLINE-ANOMALY-PROBE", runtime.ErrOutcomeUnknown)
		}
		return reportHandler(tctx, agent, th, init, prompt, onEvent)
	})
	// The replacement connection's runtime: any turn it records means
	// the online anomaly was wrongly auto-run.
	remoteRT2 := newRecRuntime(reportHandler)

	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	mgr, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "system", AuthorID: "dag", Kind: "speech", Content: "TASK-DROP-ORIGIN",
	}); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-drop", "planner",
		dagTask("ta", "remoter", "remoter", "read", "分析任务"))
	sched.launchTaskGraph(ctx, "th-1", "g-drop")

	// The worker turn is provably parked before it can answer.
	select {
	case <-turnStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("task turn never reached the worker")
	}

	// Baseline: a control RPC on the same connection answers while the
	// turn is parked — the worker handles requests concurrently.
	exec, err := mgr.Get("node-a")
	if err != nil {
		t.Fatalf("node-a not online: %v", err)
	}
	if _, err := exec.InspectLocalPath(ctx, t.TempDir()); err != nil {
		t.Fatalf("baseline control RPC failed: %v", err)
	}

	// Park the verdict's persistence: a second connection holds the
	// store's write lock, so MarkRunOutcomeOnline stays in flight until
	// the test releases it — the "attribution still pending" window.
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
	// dequeues the reply and the verdict write blocks on the lock.
	openTurn()

	// Proof the read loop is inside the verdict persistence: the
	// inspect response arrives on the wire but cannot be consumed
	// while the loop is parked, so the control call times out.
	ctlCtx, ctlCancel := context.WithTimeout(ctx, 800*time.Millisecond)
	_, ctlErr := exec.InspectLocalPath(ctlCtx, t.TempDir())
	ctlCancel()
	if !errors.Is(ctlErr, context.DeadlineExceeded) {
		t.Fatalf("control RPC during verdict persistence = %v, want deadline (read loop not parked)", ctlErr)
	}

	// Retire the connection generation while the verdict write is
	// still parked: kill the worker and dial a replacement under the
	// same node id. The hub registers the new conn and close()s the
	// old RemoteNode — rn.done fires while the matched reply is still
	// mid-delivery. A replaced node never fires the offline callback,
	// so the freeze can only come from the turn's own finalize.
	deadConn := workerConnID(t, workers[0])
	workers[0].cancel()
	select {
	case <-workers[0].done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}
	workers[0].worker.Shutdown()
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT2})
	deadline := time.Now().Add(5 * time.Second)
	for {
		if exec2, err := mgr.Get("node-a"); err == nil && exec2.Info().ConnID != deadConn {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replacement worker did not take over the connection")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Release the lock: the verdict lands, the matched response is
	// delivered across the retired connection, and the turn finalizes
	// as an online anomaly — never a no-response disconnect.
	releaseLock()

	// The freeze must settle: thread + task outcome_unknown.
	waitDagTaskFrozen(t, st, "th-1", "g-drop", "ta")

	tasks := graphTasks(t, st, "g-drop")
	runID := tasks["ta"].RunID
	if runID == "" {
		t.Fatal("task ta has no run id")
	}
	run, err := st.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "outcome_unknown" {
		t.Fatalf("run status = %s, want outcome_unknown", run.Status)
	}
	if oc, _, _, err := st.RunOutcomeAttribution(ctx, runID); err != nil || oc != store.OutcomeCauseOnline {
		t.Fatalf("run attribution = %q (err %v), want 'online'", oc, err)
	}
	// The delivered reply — not a disconnect — is what RunTurn
	// surfaced: the persisted error carries the worker's own text and
	// never the in-flight-disconnect wording.
	if !strings.Contains(run.ErrorMsg, "MARKER-ONLINE-ANOMALY-PROBE") {
		t.Fatalf("run error lost the worker's outcome text: %q", run.ErrorMsg)
	}
	if strings.Contains(run.ErrorMsg, "disconnected while") {
		t.Fatalf("run error reports a no-response disconnect for a matched reply: %q", run.ErrorMsg)
	}
	if wk, err := st.GetOutcomeWake(ctx, "th-1"); err == nil && wk.WakePending {
		t.Fatal("outcome wake armed for an online anomaly")
	}

	// Simulate the crash: the whole hub dies with the daemon.
	_ = st.CheckpointAndClose()

	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	if _, err := st2.RecoverOnStartup(ctx); err != nil {
		t.Fatal(err)
	}

	// The crashed state must read back fully guarded.
	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "outcome_unknown" {
		t.Fatalf("thread after restart = %s, want outcome_unknown", th2.Status)
	}
	tk2, err := st2.GetDagTask(ctx, "g-drop", "ta")
	if err != nil {
		t.Fatal(err)
	}
	if tk2.Status != "outcome_unknown" {
		t.Fatalf("task after restart = %s, want outcome_unknown", tk2.Status)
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
		t.Fatal("outcome wake armed after restart")
	}

	// Fresh scheduler on the reopened store, attached to a BRAND-NEW hub
	// whose worker dials only after SetNodeManager — the node-online
	// callback drives the resume scan by itself, like a real restart.
	remoteRT3 := newRecRuntime(reportHandler)
	fm2 := &fakeMessenger{}
	coord2 := approval.NewCoordinator(st2, nil)
	sched2 := New(st2, map[string]runtime.Runtime{"mock": localRT}, coord2, fm2, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched2.Shutdown(c)
	})
	sched2.SetWorkspaceManager(wsMgr)
	startFreshHubWorker(t, sched2, localRT, remoteRT3, "node-a")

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
	tk3, err := st2.GetDagTask(ctx, "g-drop", "ta")
	if err != nil {
		t.Fatal(err)
	}
	if tk3.Status != "outcome_unknown" {
		t.Fatalf("task auto-advanced after restart: %s", tk3.Status)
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
	if _, _, _, turns := remoteRT3.snapshot(); len(turns) != 0 {
		t.Fatalf("fresh worker executed %d turns — online anomaly was auto-run", len(turns))
	}
	if _, _, _, turns := remoteRT2.snapshot(); len(turns) != 0 {
		t.Fatalf("replacement worker executed %d turns — online anomaly was auto-run", len(turns))
	}
	if _, _, _, turns := localRT.snapshot(); len(turns) != 0 {
		t.Fatalf("coordinator ran %d turns — recovery note was dispatched", len(turns))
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
}

// waitDagTaskFrozen polls until the thread and the named task both read
// outcome_unknown — the settled state either the finalize path or the
// node-offline callback produces.
func waitDagTaskFrozen(t *testing.T, st *store.Store, threadID, graphID, taskID string) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(10 * time.Second)
	for {
		th, _ := st.GetThread(ctx, threadID)
		tk, _ := st.GetDagTask(ctx, graphID, taskID)
		if th.Status == "outcome_unknown" && tk.Status == "outcome_unknown" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("freeze never settled: thread=%s task=%s", th.Status, tk.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestDagTaskRealDisconnectAutoResumes is the control for the crash
// regression: a genuine mid-turn disconnect (no response ever arrives)
// must still auto-resume once the node is back — proving the 'online'
// protection did not break the 'node' disconnect path for DAG task
// turns.
func TestDagTaskRealDisconnectAutoResumes(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	turnStarted := make(chan struct{})
	release := make(chan struct{})
	var once, relOnce sync.Once
	openRelease := func() { relOnce.Do(func() { close(release) }) }
	t.Cleanup(openRelease)
	var calls atomic.Int32
	// Only the FIRST remote turn blocks — and it blocks on the test
	// gate, NOT ctx: the worker must never write a response for the
	// killed turn, so the hub sees a pure mid-flight disconnect. The
	// auto-resumed wake turn (which lands back on this node-bound
	// worker) completes normally.
	remoteRT := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		if calls.Add(1) == 1 {
			once.Do(func() { close(turnStarted) })
			<-release
			return "", context.Canceled
		}
		return reportHandler(tctx, agent, th, init, prompt, onEvent)
	})
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "system", AuthorID: "dag", Kind: "speech", Content: "TASK-DISC-ORIGIN",
	}); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-disc", "planner",
		dagTask("ta", "remoter", "remoter", "read", "分析任务"))
	sched.launchTaskGraph(ctx, "th-1", "g-disc")

	// The turn is provably in flight on the worker when the connection
	// drops — no response, no verdict, pure disconnect attribution.
	select {
	case <-turnStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("task turn never reached the worker")
	}
	stopDagWorker(t, workers[0])
	waitDagTaskFrozen(t, st, "th-1", "g-disc", "ta")
	openRelease()

	tasks := graphTasks(t, st, "g-disc")
	runID := tasks["ta"].RunID
	if runID == "" {
		t.Fatal("task ta has no run id")
	}

	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "done" {
		t.Fatalf("expected auto-resumed thread to finish done, got %s", th.Status)
	}
	// The interrupted task is never silently re-run or marked succeeded.
	tasks = graphTasks(t, st, "g-disc")
	if tasks["ta"].Status != "outcome_unknown" {
		t.Fatalf("task ta auto-advanced to %s", tasks["ta"].Status)
	}
	run, err := st.GetRun(ctx, runID)
	if err != nil || run.Status != "auto_resumed" {
		t.Fatalf("expected task run auto_resumed, got %+v err=%v", run, err)
	}
	// The thread's bound node is node-a, so the recovery wake runs on
	// this remote worker — its prompt carries the DAG resume brief.
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 2 {
		t.Fatalf("remote turns = %d, want killed turn + one resumed turn", len(turns))
	}
	last := turns[len(turns)-1].prompt
	for _, want := range []string{"g-disc", "outcome_unknown", "`ta`"} {
		if !strings.Contains(last, want) {
			t.Fatalf("recovery note missing %q, got:\n%s", want, last)
		}
	}
}

// TestDagReviewRealDisconnectAutoResumes is the same control for the
// DAG review turn: the write phase commits, the reviewer turn is lost
// to a real disconnect mid-flight, and the freeze must still
// auto-resume on reconnect — covering executeReviewTurnWithVerify's
// verdict/finalize wiring end to end.
func TestDagReviewRealDisconnectAutoResumes(t *testing.T) {
	ctx := context.Background()
	repo, _ := gitRepoForDagTest(t)
	localRT := newRecRuntime(reportHandler)
	reviewStarted := make(chan struct{})
	release := make(chan struct{})
	var once, relOnce sync.Once
	openRelease := func() { relOnce.Do(func() { close(release) }) }
	t.Cleanup(openRelease)
	var reviewCalls, writeCalls atomic.Int32
	remoteRT := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		if agent.ID == "rview" {
			// Only the FIRST review turn blocks — on the test gate, not
			// ctx, so the killed turn never writes a response. A resumed
			// wake that lands on the reviewer must complete.
			if reviewCalls.Add(1) == 1 {
				once.Do(func() { close(reviewStarted) })
				<-release
				return "", context.Canceled
			}
			return reportHandler(tctx, agent, th, init, prompt, onEvent)
		}
		// Only the FIRST writer turn is the DAG write task — it must
		// produce the file the review verifies. Resumed wake/repair
		// turns need a parseable action block to finish the thread.
		if writeCalls.Add(1) == 1 {
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte("feat\n"), 0o644); err != nil {
				return "", err
			}
			return "实现完成", nil
		}
		return reportHandler(tctx, agent, th, init, prompt, onEvent)
	})
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "writer", "remote-mock", "accept-edits")
	seedRemoteAgent(t, st, "rview", "remote-mock", "plan")
	seedGitThread(t, st, repo)
	if err := st.UpdateThreadNodeID(ctx, "th-git2", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-git2", AuthorType: "system", AuthorID: "dag", Kind: "speech", Content: "TASK-REV-ORIGIN",
	}); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "writer", "writer", "write", "实现功能")
	task.ReviewerAgentID = "rview"
	seedDagGraph(t, st, "th-git2", "g-rev", "planner", task)
	sched.launchTaskGraph(ctx, "th-git2", "g-rev")

	// The write turn completes and commits; the review turn is then
	// provably in flight when the connection drops.
	select {
	case <-reviewStarted:
	case <-time.After(15 * time.Second):
		t.Fatal("review turn never reached the worker")
	}
	stopDagWorker(t, workers[0])
	waitDagTaskFrozen(t, st, "th-git2", "g-rev", "t1")
	openRelease()

	tk, err := st.GetDagTask(ctx, "g-rev", "t1")
	if err != nil {
		t.Fatal(err)
	}
	reviewRunID := tk.RunID
	if reviewRunID == "" {
		t.Fatal("task t1 has no run id")
	}

	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	deadline := time.Now().Add(8 * time.Second)
	for {
		th, _ := st.GetThread(ctx, "th-git2")
		if th.Status == "done" {
			break
		}
		if time.Now().After(deadline) {
			runs, _ := st.ListRuns(ctx, "th-git2", 20)
			msgs, _ := st.ListThreadMessages(ctx, "th-git2", 50)
			t.Fatalf("thread th-git2 did not reach done (status=%s) runs=%+v msgs=%d", th.Status, runs, len(msgs))
		}
		time.Sleep(25 * time.Millisecond)
	}
	waitIdle(t, sched, "th-git2")

	th, err := st.GetThread(ctx, "th-git2")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "done" {
		t.Fatalf("expected auto-resumed thread to finish done, got %s", th.Status)
	}
	tk = graphTasks(t, st, "g-rev")["t1"]
	if tk.Status != "outcome_unknown" {
		t.Fatalf("task t1 auto-advanced to %s", tk.Status)
	}
	// The review run resumes; the committed write run stays done. The
	// recovery wake itself lands on a node-a-routable agent as a fresh
	// done run — exactly three task/wake runs total.
	reviewRun, err := st.GetRun(ctx, reviewRunID)
	if err != nil || reviewRun.Status != "auto_resumed" {
		t.Fatalf("expected review run auto_resumed, got %+v err=%v", reviewRun, err)
	}
	runs, err := st.ListRuns(ctx, "th-git2", 20)
	if err != nil {
		t.Fatal(err)
	}
	var done, autoResumed int
	for _, r := range runs {
		switch r.Status {
		case "done":
			done++
		case "auto_resumed":
			autoResumed++
		}
	}
	// write turn (done) + recovery wake (done) + review turn
	// (auto_resumed) — nothing else may have run.
	if done != 2 || autoResumed != 1 {
		t.Fatalf("run statuses = %d done / %d auto_resumed, want 2/1: %+v", done, autoResumed, runs)
	}
	// Remote turns: the committed write, the killed review, and exactly
	// one resumed wake turn — the review itself was never replayed.
	if _, _, _, turns := remoteRT.snapshot(); len(turns) != 3 {
		t.Fatalf("remote turns = %d, want write+killed review+one resumed turn", len(turns))
	}
}
