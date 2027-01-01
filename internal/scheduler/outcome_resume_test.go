package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// restartDagWorker replaces an already-stopped worker (stopDagWorker
// consumed its done channel) with a fresh connection generation,
// updating w in place so cleanup still applies. It returns once the hub
// sees the node online again.
func restartDagWorker(t *testing.T, ctx context.Context, w *dagNodeWorker, runtimes map[string]runtime.Runtime) {
	t.Helper()
	w2, err := node.NewWorker(node.WorkerConfig{
		HubURL:          "ws" + strings.TrimPrefix(w.server.URL, "http"),
		Token:           "tok",
		NodeID:          w.id,
		WorkspaceRoot:   filepath.Join(t.TempDir(), "ws-"+w.id+"-re"),
		Runtimes:        runtimes,
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		t.Fatalf("worker %s restart: %v", w.id, err)
	}
	wctx, wcancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w2.Run(wctx) }()
	w.cancel, w.done, w.worker = wcancel, done, w2

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := w.manager.Get(w.id); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker %s did not come back online", w.id)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// stopDagWorker cancels the worker and waits until the hub marks the node
// offline.
func stopDagWorker(t *testing.T, w *dagNodeWorker) {
	t.Helper()
	w.cancel()
	select {
	case <-w.done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}
	w.worker.Shutdown()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := w.manager.Get(w.id); err != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker %s still online after shutdown", w.id)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// workerConnID returns the live connection generation the hub assigned
// to a worker — the value freeze markers compare against on reconnect.
func workerConnID(t *testing.T, w *dagNodeWorker) string {
	t.Helper()
	exec, err := w.manager.Get(w.id)
	if err != nil {
		t.Fatalf("node %s not online: %v", w.id, err)
	}
	return exec.Info().ConnID
}

// freezeSerialUnknown puts a thread into the exact state a remote
// disconnect leaves behind: a persisted human trigger, an outcome_unknown
// run and a freeze marker — via the same store call the live freeze
// paths use. cause/causeNode/lostConn mirror MarkThreadOutcomeUnknown;
// kind/ref pin the interrupted work ('run' auto-fills the created run
// id, 'graphs' takes the graph id list joined by ',').
func freezeSerialUnknown(t *testing.T, st *store.Store, threadID, agentID, content, cause, causeNode, lostConn, kind, ref string) store.Message {
	t.Helper()
	ctx := context.Background()
	msg, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: threadID, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: content,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-lost-" + content, ThreadID: threadID, AgentID: agentID,
		TriggerMsgID: msg.ID, Status: "outcome_unknown",
	}); err != nil {
		t.Fatal(err)
	}
	// Persist the same freeze proof a real finalize writes atomically
	// with the terminal status: the auto-resume scope guard admits only
	// runs carrying 'node'/'startup' outcome attribution, so an
	// unattributed freeze (cause="") leaves the run unattributed too.
	oc, on, ol := "", "", ""
	switch cause {
	case "node":
		oc, on, ol = "node", causeNode, lostConn
	case "startup":
		oc = "startup"
	}
	if oc != "" {
		if err := st.CompleteRunDetailed(ctx, store.RunCompletion{
			ID: "run-lost-" + content, ThreadID: threadID, Status: "outcome_unknown",
			OutcomeCause: oc, OutcomeNode: on, OutcomeLostConn: ol,
			EndedAt: 1, DurationMs: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if kind == "run" && ref == "" {
		ref = "run-lost-" + content
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, threadID, cause, causeNode, lostConn, kind, ref); err != nil {
		t.Fatal(err)
	}
	return msg
}

// freezeGraphUnknown puts a thread into the state a DAG node-loss
// freeze leaves behind: a persisted human trigger, the graph's task
// runs frozen outcome_unknown (runIDs, via the same store call the
// node-loss path uses), and a 'graphs'-attributed freeze marker —
// WITHOUT the serial unknown run freezeSerialUnknown adds, which would
// be foreign work a graphs freeze does not cover.
func freezeGraphUnknown(t *testing.T, st *store.Store, threadID, agentID, content, cause, causeNode, lostConn, ref string, runIDs ...string) store.Message {
	t.Helper()
	ctx := context.Background()
	msg, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: threadID, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: content,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Mirror the node-loss path: each task run exists in-flight, then
	// MarkDagRunOutcomeUnknown flips it outcome_unknown WITH the same
	// persisted freeze proof the live path records — the auto-resume
	// scope guard admits only 'node'/'startup' run attribution.
	oc, on, ol := "", "", ""
	switch cause {
	case "node":
		oc, on, ol = "node", causeNode, lostConn
	case "startup":
		oc = "startup"
	}
	for _, rid := range runIDs {
		if err := st.CreateRun(ctx, store.Run{
			ID: rid, ThreadID: threadID, AgentID: agentID,
			Status: "running", StartedAt: 1,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.MarkDagRunOutcomeUnknown(ctx, rid, "node lost", oc, on, ol); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, threadID, cause, causeNode, lostConn, "graphs", ref); err != nil {
		t.Fatal(err)
	}
	return msg
}

// autoResumeStore resolves the thread's CURRENT freeze at the store
// layer — the same scan→commit path the scheduler's auto-resume takes:
// the live marker identity is read first and pinned into the
// transaction.
func autoResumeStore(t *testing.T, st *store.Store, threadID, note, agent, notice string) store.AutoResumeResult {
	t.Helper()
	ctx := context.Background()
	idn, err := st.FreezeIdentity(ctx, threadID)
	if err != nil {
		t.Fatal(err)
	}
	res, err := st.AutoResumeUnknownOutcome(ctx, threadID, idn, note, agent, notice, false)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// waitThreadDone polls until the auto-resumed chain finishes the thread
// (status 'done'), absorbing the async gap between the node-online
// callback and the woken turn.
func waitThreadDone(t *testing.T, st *store.Store, threadID string) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		th, err := st.GetThread(context.Background(), threadID)
		if err == nil && th.Status == "done" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("thread %s did not reach done (status=%s)", threadID, th.Status)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// TestAutoResumeUnknownOutcomeSerialRemoteNode proves the headline
// behaviour: a serial turn lost to a node disconnect resumes BY ITSELF
// once the node is back — guard lifted as a system action (never
// confirmed_done), the original agent woken with a verify-first note,
// and repeat scans deduplicated.
func TestAutoResumeUnknownOutcomeSerialRemoteNode(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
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

	// Node drops, THEN the disconnect outcome is persisted — the order a
	// real crash produces. The marker records the dead connection
	// generation so recovery can prove a NEWER conn took over.
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-REMOTE-LOST", "node", "node-a", deadConn, "run", "")

	// Scan while the node is still down: must not unlock anything.
	sched.ResumeOutcomeUnknownThreads(ctx)
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("resumed while node offline: %s", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-lost-TASK-REMOTE-LOST"); run.Status != "outcome_unknown" {
		t.Fatalf("run mutated while node offline: %s", run.Status)
	}

	// Node returns: the online callback drives the same scan and the
	// thread wakes the original agent with the recovery note.
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected resumed turn to finish done, got %s", th.Status)
	}
	run, err := st.GetRun(ctx, "run-lost-TASK-REMOTE-LOST")
	if err != nil || run.Status != "auto_resumed" {
		t.Fatalf("expected run auto_resumed (system attribution, not confirmed_done), got %+v err=%v", run, err)
	}

	// The woken turn ran on the remote node and saw the recovery brief.
	// (The rebuild window legitimately shows the interrupted instruction
	// as history — what must not happen is re-TRIGGERING on it.)
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) == 0 {
		t.Fatal("remote runtime never ran the resumed turn")
	}
	last := turns[len(turns)-1].prompt
	if !strings.Contains(last, "执行结果未知") || !strings.Contains(last, "核对") {
		t.Fatalf("resumed turn missing recovery note, got:\n%s", last)
	}

	// The resumed run is triggered by the system note, never by the
	// interrupted instruction's message.
	msgs, err := st.ListMessagesSince(ctx, "th-1", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	var noteID int64
	for _, m := range msgs {
		if m.AuthorType == "system" && strings.Contains(m.Content, "执行结果未知") {
			noteID = m.ID
		}
	}
	if noteID == 0 {
		t.Fatal("recovery note message not found")
	}
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var resumed bool
	for _, r := range runs {
		if r.Status == "done" {
			if r.TriggerMsgID != noteID {
				t.Fatalf("resumed run triggered by msg %d, want recovery note %d", r.TriggerMsgID, noteID)
			}
			resumed = true
		}
	}
	if !resumed {
		t.Fatal("no completed run after auto-resume")
	}

	// Duplicate scans are no-ops: the thread already left the guard.
	before := runCount(t, st, "th-1")
	sched.ResumeOutcomeUnknownThreads(ctx)
	sched.ResumeOutcomeUnknownThreads(ctx)
	if got := runCount(t, st, "th-1"); got != before {
		t.Fatalf("duplicate resume spawned runs: %d -> %d", before, got)
	}
}

// TestAutoResumeUnknownOutcomeDagCoordinator proves a DAG freeze wakes
// the original dispatcher — not a serial replay — with graph id, task
// states, node hints and workspace clues, and waits for EVERY implicated
// node before unlocking.
func TestAutoResumeUnknownOutcomeDagCoordinator(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")

	// Two interrupted tasks pinned to different workers.
	seedDagGraph(t, st, "th-1", "g-resume", "planner",
		dagTask("ta", "remoter", "remoter", "read", "分析 A"),
		dagTask("tb", "remoter", "remoter", "read", "分析 B"))
	for _, tc := range []struct{ task, node string }{{"ta", "node-a"}, {"tb", "node-b"}} {
		if err := st.MarkDagTaskReady(ctx, "g-resume", tc.task); err != nil {
			t.Fatal(err)
		}
		if err := st.ClaimDagTaskNode(ctx, "g-resume", tc.task, tc.node, "test", "{}"); err != nil {
			t.Fatal(err)
		}
		if err := st.StartDagTask(ctx, "g-resume", tc.task, "run-"+tc.task); err != nil {
			t.Fatal(err)
		}
		if err := st.SetDagTaskNodeOutcome(ctx, "g-resume", tc.task, "outcome_unknown", "node lost"); err != nil {
			t.Fatal(err)
		}
	}
	connA := workerConnID(t, workers[0])
	connB := workerConnID(t, workers[1])
	_ = connB // node-b is implicated via its tasks; the marker names node-a
	// Both workers down: nothing may resume.
	stopDagWorker(t, workers[0])
	stopDagWorker(t, workers[1])
	freezeGraphUnknown(t, st, "th-1", "planner", "TASK-DAG-ORIGIN", "node", "node-a", connA, "g-resume", "run-ta", "run-tb")
	sched.ResumeOutcomeUnknownThreads(ctx)
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("resumed with workers offline: %s", th.Status)
	}

	// Only node-a returns: the freeze implicates node-b too, so the
	// guard must hold — a partial reconnect never unlocks.
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	time.Sleep(300 * time.Millisecond)
	sched.ResumeOutcomeUnknownThreads(ctx)
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("resumed with node-b still offline: %s", th.Status)
	}

	// node-b returns: the coordinator is woken with the recovery brief.
	restartDagWorker(t, ctx, workers[1], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected coordinator turn to finish done, got %s", th.Status)
	}

	// Interrupted tasks are NEVER silently re-run or marked succeeded.
	tasks := graphTasks(t, st, "g-resume")
	for _, id := range []string{"ta", "tb"} {
		if tasks[id].Status != "outcome_unknown" {
			t.Fatalf("task %s auto-advanced to %s", id, tasks[id].Status)
		}
	}

	// The coordinator's turn prompt carries the graph brief.
	_, _, _, turns := localRT.snapshot()
	if len(turns) == 0 {
		t.Fatal("coordinator runtime never ran")
	}
	last := turns[len(turns)-1].prompt
	for _, want := range []string{"g-resume", "outcome_unknown", "`ta`", "`tb`", "禁止"} {
		if !strings.Contains(last, want) {
			t.Fatalf("recovery note missing %q, got:\n%s", want, last)
		}
	}
}

// TestAutoResumeUnknownOutcomeHonorsStopBoundary proves a human !stop
// landing after the freeze vetoes automatic recovery: cancel_seq reaches
// the freeze head and the thread stays guarded for manual handling.
func TestAutoResumeUnknownOutcomeHonorsStopBoundary(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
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
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-STOPPED", "node", "node-a", deadConn, "run", "")

	// Human hits !stop while frozen: the boundary covers the freeze head.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!stop", "dm-stop"); err != nil {
		t.Fatal(err)
	}

	// Node returns — the stop decision must win over auto-recovery.
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	time.Sleep(300 * time.Millisecond)
	sched.ResumeOutcomeUnknownThreads(ctx)

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("auto-resume overrode !stop boundary: %s", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-lost-TASK-STOPPED"); run.Status != "outcome_unknown" {
		t.Fatalf("run mutated despite !stop: %s", run.Status)
	}
}

// TestAutoResumeUnknownOutcomeHumanPriority proves a human instruction
// queued during the freeze is driven first: the resumed chain triggers
// on the human message, not on the system recovery note.
func TestAutoResumeUnknownOutcomeHumanPriority(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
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
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-ORIG", "node", "node-a", deadConn, "run", "")

	// Human talks while the guard is up: recorded, blocked, unconsumed.
	if err := sched.HandleHumanMessage(ctx, "th-1", "HUMAN-WINS", "dm-h"); err != nil {
		t.Fatal(err)
	}
	msgs, err := st.ListMessagesSince(ctx, "th-1", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	var humanID int64
	for _, m := range msgs {
		if m.AuthorType == "human" && m.Content == "HUMAN-WINS" {
			humanID = m.ID
		}
	}
	if humanID == 0 {
		t.Fatal("human message not persisted during guard")
	}

	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	// The post-resume run must be triggered by the human message — the
	// recovery note is context, never the trigger.
	var found bool
	for _, r := range runs {
		if r.Status == "done" && r.TriggerMsgID == humanID {
			found = true
		}
	}
	if !found {
		t.Fatalf("no run triggered by the queued human message; runs=%+v", runs)
	}
}

// TestAutoResumeSkipsOnlineRuntimeError proves the loop guard: a freeze
// NOT caused by a disconnect — an online worker reporting an ambiguous
// turn outcome — never auto-resumes, no matter how often the node
// reports online. Only a real reconnect (newer connection generation)
// can unlock it.
func TestAutoResumeSkipsOnlineRuntimeError(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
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

	// Worker stays ONLINE the whole time; the freeze is unattributed —
	// exactly what an online runtime.ErrOutcomeUnknown produces.
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-ONLINE-ERR", "", "", "", "run", "")

	before := runCount(t, st, "th-1")
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("online runtime error auto-resumed: %s", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-lost-TASK-ONLINE-ERR"); run.Status != "outcome_unknown" {
		t.Fatalf("run mutated without disconnect: %s", run.Status)
	}
	if n := runCount(t, st, "th-1"); n != before {
		t.Fatalf("online error spawned runs: %d -> %d — resume loop", before, n)
	}
}

// TestAutoResumeRequiresNewerConnectionGeneration proves the marker's
// lost_conn actually gates recovery: a freeze attributed to the CURRENT
// live connection (work lost on this very generation) does not resume —
// only a strictly newer conn does.
func TestAutoResumeRequiresNewerConnectionGeneration(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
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

	liveConn := workerConnID(t, workers[0])
	// Freeze claims the work was lost on the LIVE connection — no newer
	// generation exists, so recovery must refuse.
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-SAME-GEN", "node", "node-a", liveConn, "run", "")
	sched.ResumeOutcomeUnknownThreads(ctx)
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("resumed without a newer connection: %s", th.Status)
	}

	// A real reconnect produces conn-N+1: now the same marker qualifies.
	stopDagWorker(t, workers[0])
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected resume after genuine reconnect, got %s", th.Status)
	}
}

// TestAutoResumeSkipsPausedDag proves an explicit !pause outranks
// automatic recovery: the graph stays paused for a human even though
// every implicated node is back online.
func TestAutoResumeSkipsPausedDag(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")
	seedDagGraph(t, st, "th-1", "g-paused", "planner",
		dagTask("ta", "remoter", "remoter", "read", "分析 A"))
	if err := st.MarkDagTaskReady(ctx, "g-paused", "ta"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-paused", "ta", "node-a", "test", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := st.StartDagTask(ctx, "g-paused", "ta", "run-ta"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskNodeOutcome(ctx, "g-paused", "ta", "outcome_unknown", "node lost"); err != nil {
		t.Fatal(err)
	}
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeGraphUnknown(t, st, "th-1", "planner", "TASK-PAUSED", "node", "node-a", deadConn, "g-paused", "run-ta")

	// Human pauses the graph, then the node returns: the pause must win.
	if _, err := sched.PauseTaskGraph(ctx, "th-1", "test pause"); err != nil {
		t.Fatal(err)
	}
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	time.Sleep(300 * time.Millisecond)
	sched.ResumeOutcomeUnknownThreads(ctx)

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("auto-resume overrode explicit pause: %s", th.Status)
	}
}

// TestAutoResumeStaleScanSkipsNewFreeze reproduces the review timing at
// the scheduler layer: a sweep scans disconnect freeze A and its
// resolve commits; the recovery turn then hits an ONLINE anomaly and
// re-freezes the thread — while a SECOND scan snapshot of A is still in
// flight. autoResumeUnknownThread must hand the stale identity to the
// transaction, which refuses it: freeze B keeps its outcome_unknown
// protection and no wake is written for it.
func TestAutoResumeStaleScanSkipsNewFreeze(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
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

	// Freeze A: disconnect-attributed, wildcard lost conn — the node
	// stays online throughout, so any live connection proves the
	// reconnect and no online callback fires a sweep on its own; every
	// resume below is driven explicitly.
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-A", "node", "node-a", "", "run", "")

	// Snapshot freeze A exactly as a sweep's ListOutcomeUnknownThreads
	// hands it to autoResumeUnknownThread.
	frozen, err := st.ListOutcomeUnknownThreads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ftA store.FrozenOutcomeThread
	for _, ft := range frozen {
		if ft.ID == "th-1" {
			ftA = ft
		}
	}
	if ftA.ID == "" {
		t.Fatal("freeze A not listed")
	}

	// The first sweep commits A legitimately.
	autoResumeStore(t, st, "th-1", "note-A", "remoter", "notice-A")

	// Before a second stale scan commits, the woken turn hit an online
	// anomaly: freeze B is unattributed and covers a different run.
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-ONLINE-B", "", "", "", "run", "")

	// The stale snapshot reaches the resolve path with every readiness
	// check passing — only the in-transaction identity re-verify can
	// stop it from lifting freeze B.
	sched.autoResumeUnknownThread(ctx, ftA)

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("stale scan lifted freeze B: status=%s", th.Status)
	}
	if r, _ := st.GetRun(ctx, "run-lost-TASK-ONLINE-B"); r.Status != "outcome_unknown" {
		t.Fatalf("online anomaly run = %s, want outcome_unknown", r.Status)
	}
	// Freeze B's marker reset the wake bookkeeping; the refused stale
	// commit must not resurrect it.
	if w, _ := st.GetOutcomeWake(ctx, "th-1"); w.WakePending {
		t.Fatal("stale scan wrote a wake for freeze B")
	}

	// A fresh sweep sees only freeze B — unattributed, so it stays on
	// the manual path rather than auto-resuming.
	sched.ResumeOutcomeUnknownThreads(ctx)
	th, _ = st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("fresh sweep auto-resumed unattributed freeze: %s", th.Status)
	}
}

// TestDagOutcomeUnknownFinalizeClearsRacingOfflineStamp reproduces the
// finalize/offline-callback race end to end: the worker's ONLINE
// outcome_unknown response has been received (the handler is running)
// but the turn's terminal row has not committed when the node-offline
// callback's store effect lands — MarkDagRunOutcomeUnknown sees the
// run still 'running' and stamps 'node' disconnect proof on it. The
// finalize that follows carries the anomaly's 'online' verdict
// explicitly, so the stale stamp must be overwritten: the run keeps
// ONLY the online-anomaly proof, the thread stays protected, and no
// wake arms.
func TestDagOutcomeUnknownFinalizeClearsRacingOfflineStamp(t *testing.T) {
	ctx := context.Background()
	var st *store.Store
	rt := newRecRuntime(func(ctx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		// The response is already decided — this is the ONLINE anomaly
		// verdict. Before returning it, land the offline callback's
		// exact store effect on the still-'running' run: flip to
		// outcome_unknown and stamp 'node' disconnect proof, exactly
		// what handleNodeOffline does for a task caught mid-flight.
		if meta := runtime.TurnMetaFromContext(ctx); meta.RunID != "" && st != nil {
			_ = st.MarkDagRunOutcomeUnknown(ctx, meta.RunID, "execution node node-a disconnected while running",
				"node", "node-a", "conn-race")
		}
		return "", runtime.ErrOutcomeUnknown
	})
	st, sched, _ := setupContextLayerTest(t, rt)

	seedDagGraph(t, st, "th-1", "g-race", "planner",
		dagTask("ta", "planner", "规划者", "read", "任务A"))
	sched.launchTaskGraph(ctx, "th-1", "g-race")
	g := waitDagTerminal(t, st, "g-race")
	if g.Status != "cancelled" {
		t.Fatalf("graph = %q, want cancelled", g.Status)
	}
	waitIdle(t, sched, "th-1")

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}

	// The run's persisted attribution is the finalize's verdict — the
	// trusted 'online' anomaly — NOT the 'node' stamp the racing
	// callback wrote first: the local runtime's own ErrOutcomeUnknown
	// is adopted into the durable online verdict and overwrites it.
	task, err := st.GetDagTask(ctx, "g-race", "ta")
	if err != nil {
		t.Fatal(err)
	}
	if task.RunID == "" {
		t.Fatal("task has no run_id")
	}
	run, err := st.GetRun(ctx, task.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "outcome_unknown" {
		t.Fatalf("run = %s, want outcome_unknown", run.Status)
	}
	cause, nodeID, lostConn, aerr := st.RunOutcomeAttribution(ctx, task.RunID)
	if aerr != nil {
		t.Fatal(aerr)
	}
	if cause != store.OutcomeCauseOnline || nodeID != "" || lostConn != "" {
		t.Fatalf("run attribution = (%q,%q,%q), want (%q,\"\",\"\") — the anomaly must not inherit the racing 'node' stamp", cause, nodeID, lostConn, store.OutcomeCauseOnline)
	}

	// The freeze stays protected: even a perfectly scanned identity is
	// refused — the marker is unattributed AND the run carries no
	// disconnect proof.
	idn, err := st.FreezeIdentity(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-1", idn, "note", "planner", "notice", false); !errors.Is(err, store.ErrNoUnknownOutcome) {
		t.Fatalf("auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-1"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}
	th, _ = st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread lifted: %s", th.Status)
	}
}

// TestOutcomeWakeHonorsPostResolveStop proves the unlock→wake gap is
// closed: a !stop landing after AutoResumeUnknownOutcome committed but
// before the wake fired vetoes the wake — the thread stays stopped and
// no recovery turn ever runs.
func TestOutcomeWakeHonorsPostResolveStop(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	st, sched, _, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})

	// Freeze then resolve directly at the store layer — simulating the
	// exact committed state a crash between resolve and wake leaves.
	freezeSerialUnknown(t, st, "th-1", "executor", "TASK-RESOLVED", "startup", "", "", "run", "")
	res := autoResumeStore(t, st, "th-1",
		"（系统提示）恢复简报", "executor", "🔁 已自动解除保护")
	if res.NoteMsgID <= 0 {
		t.Fatal("resolve did not persist note")
	}
	w, _ := st.GetOutcomeWake(ctx, "th-1")
	if !w.WakePending {
		t.Fatal("wake not pending after resolve")
	}

	// Human stops in the gap: pending wake counts as stoppable work, so
	// the boundary and 'stopped' status both land.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!stop", "dm-x"); err != nil {
		t.Fatal(err)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "stopped" {
		t.Fatalf("expected stopped after !stop, got %s", th.Status)
	}

	// The sweep must clear the stale wake without firing a turn (the
	// frozen run row itself already exists — compare counts).
	before := runCount(t, st, "th-1")
	sched.ResumeOutcomeUnknownThreads(ctx)
	w, _ = st.GetOutcomeWake(ctx, "th-1")
	if w.WakePending {
		t.Fatal("wake still pending after !stop veto")
	}
	if n := runCount(t, st, "th-1"); n != before {
		t.Fatalf("stale wake spawned runs: %d -> %d", before, n)
	}
}

// TestOutcomeFreezeCauseAttribution proves only an in-flight disconnect
// attributes a freeze to a node: the hub-side wrapper chain
// (ErrTurnOutcomeUnknown over InFlightDisconnectError) yields the cause
// node and the dead connection generation carried by the error itself —
// correct even when the freeze lands before the offline callback — while
// a bare ErrTurnOutcomeUnknown (a worker-side ambiguous outcome on a
// live connection) stays unattributed.
func TestOutcomeFreezeCauseAttribution(t *testing.T) {
	localRT := newRecRuntime(reportHandler)
	_, sched, _, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})

	discErr := fmt.Errorf("%w: %w", node.ErrTurnOutcomeUnknown,
		&node.InFlightDisconnectError{NodeID: "node-a", Method: "runtime.run_turn", Cause: node.ErrNodeOffline, ConnID: "conn-7"})
	cn, lc := sched.outcomeFreezeCause(discErr, "")
	if cn != "node-a" || lc != "conn-7" {
		t.Fatalf("in-flight disconnect attribution = (%q,%q), want (node-a,conn-7)", cn, lc)
	}
	// The dead generation comes from the error, not scheduler state — a
	// repeat classification sees the same conn (no consume semantics).
	cn, lc = sched.outcomeFreezeCause(discErr, "")
	if cn != "node-a" || lc != "conn-7" {
		t.Fatalf("repeat attribution = (%q,%q), want (node-a,conn-7)", cn, lc)
	}
	// An in-flight error without a recorded conn degrades to the
	// wildcard: any live connection then proves the reconnect.
	cn, lc = sched.outcomeFreezeCause(fmt.Errorf("%w: %w", node.ErrTurnOutcomeUnknown,
		&node.InFlightDisconnectError{NodeID: "node-a", Method: "runtime.run_turn", Cause: node.ErrNodeOffline}), "")
	if cn != "node-a" || lc != "" {
		t.Fatalf("conn-less attribution = (%q,%q), want (node-a,\"\")", cn, lc)
	}

	// Worker-side ambiguity on a live connection: no InFlightDisconnectError.
	cn, lc = sched.outcomeFreezeCause(node.ErrTurnOutcomeUnknown, "node-a")
	if cn != "" || lc != "" {
		t.Fatalf("online ambiguity attributed = (%q,%q), want (\"\",\"\")", cn, lc)
	}
	cn, lc = sched.outcomeFreezeCause(runtime.ErrOutcomeUnknown, "node-a")
	if cn != "" || lc != "" {
		t.Fatalf("local ambiguity attributed = (%q,%q), want (\"\",\"\")", cn, lc)
	}
}

// TestAutoResumeRealInFlightDisconnect exercises the FULL live path —
// no pre-seeded freeze: a real turn runs on a remote worker, the worker
// is killed mid-flight, the hub's InFlightDisconnectError freezes the
// thread with precise attribution, and the reconnect wakes the agent.
func TestAutoResumeRealInFlightDisconnect(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	unblock := make(chan struct{})
	var once sync.Once
	// The handler ignores ctx.Done on purpose: a graceful worker shutdown
	// would flush a "context canceled" error response before the socket
	// dies, which the hub rightly treats as a definitive failure. Blocking
	// past cancellation models the real crash — the conn drops with the
	// request genuinely in flight, so the hub must see
	// InFlightDisconnectError and freeze outcome_unknown.
	remoteRT := newRecRuntime(func(ctx context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		once.Do(func() { close(started) })
		<-unblock
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	localRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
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

	if err := sched.HandleHumanMessage(ctx, "th-1", "@remoter 执行 TASK-REAL-DROP", "m-real-1"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("remote turn never started")
	}

	// Kill the worker mid-turn: the pending run_turn dies in flight.
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])

	// The freeze lands asynchronously via handleTurnError.
	deadline := time.Now().Add(5 * time.Second)
	for {
		th, _ := st.GetThread(ctx, "th-1")
		if th.Status == "outcome_unknown" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("thread never froze, status=%s", th.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The marker must carry the REAL attribution: dead conn generation,
	// 'node' cause, and the exact run that was lost.
	frozen, err := st.ListOutcomeUnknownThreads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ft *store.FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-1" {
			ft = &frozen[i]
		}
	}
	if ft == nil {
		t.Fatal("th-1 missing from frozen list")
	}
	if ft.Cause != "node" || ft.CauseNode != "node-a" || ft.LostConn != deadConn {
		t.Fatalf("marker attribution = cause=%q node=%q conn=%q, want node/node-a/%s",
			ft.Cause, ft.CauseNode, ft.LostConn, deadConn)
	}
	if ft.CauseKind != "run" || ft.CauseRef == "" {
		t.Fatalf("marker work ref = kind=%q ref=%q, want run/<run-id>", ft.CauseKind, ft.CauseRef)
	}

	// Reconnect on a NEWER generation: auto-resume must fire by itself.
	close(unblock)
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected auto-resumed turn done, got %s", th.Status)
	}
	// The lost run is system-attributed; the resumed turn is a second
	// remote call triggered by the recovery note.
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var autoResumed, doneRun bool
	for _, r := range runs {
		if r.Status == "auto_resumed" {
			autoResumed = true
		}
		if r.Status == "done" {
			doneRun = true
		}
	}
	if !autoResumed || !doneRun {
		t.Fatalf("expected auto_resumed + done runs, got %+v", runs)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 2 {
		t.Fatalf("remote turns = %d, want 2 (lost + resumed)", len(turns))
	}
}

// TestAutoResumeSerialIgnoresStaleDagTasks proves precise attribution:
// an OLD graph's lingering outcome_unknown task must not turn a NEW
// serial freeze into a DAG wake — the serial agent is woken with the
// serial brief, never the graph's coordinator.
func TestAutoResumeSerialIgnoresStaleDagTasks(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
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

	// A stale graph whose task froze earlier and was never resolved —
	// inside any plausible time window, exactly the reviewer's scenario.
	seedDagGraph(t, st, "th-1", "g-stale", "planner",
		dagTask("t-stale", "remoter", "remoter", "read", "旧图任务"))
	if err := st.MarkDagTaskReady(ctx, "g-stale", "t-stale"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-stale", "t-stale", "node-a", "test", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := st.StartDagTask(ctx, "g-stale", "t-stale", "run-stale"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskNodeOutcome(ctx, "g-stale", "t-stale", "outcome_unknown", "old freeze"); err != nil {
		t.Fatal(err)
	}

	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	// The NEW freeze is a serial turn — kind='run' pins it precisely.
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-NEW-SERIAL", "node", "node-a", deadConn, "run", "")
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected serial auto-resume done, got %s", th.Status)
	}
	// The woken turn is the REMOTE agent with the SERIAL brief — the
	// stale graph's coordinator (local planner) must never run, and the
	// prompt must not carry the DAG recovery brief.
	_, _, _, remoteTurns := remoteRT.snapshot()
	if len(remoteTurns) == 0 {
		t.Fatal("remote agent never ran the resumed turn")
	}
	last := remoteTurns[len(remoteTurns)-1].prompt
	if !strings.Contains(last, "执行结果未知") || strings.Contains(last, "g-stale") {
		t.Fatalf("resumed turn prompt wrong:\n%s", last)
	}
	_, _, _, localTurns := localRT.snapshot()
	for _, tn := range localTurns {
		if strings.Contains(tn.prompt, "g-stale") {
			t.Fatalf("stale DAG coordinator was woken:\n%s", tn.prompt)
		}
	}
}

// TestOutcomeWakeDefersRegistrationDuringStop pins the stop/wake
// serialization: while StopThread holds stopInProgress, a wake trigger
// must not register a chain — the record stays pending and the post-stop
// rescan resolves it against the fresh boundary.
func TestOutcomeWakeDefersRegistrationDuringStop(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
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

	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-DEFER", "node", "node-a", deadConn, "run", "")
	autoResumeStore(t, st, "th-1", "note", "remoter", "notice")
	if w, _ := st.GetOutcomeWake(ctx, "th-1"); !w.WakePending {
		t.Fatal("wake not pending after resolve")
	}

	// Simulate a stop mid-evaluation: the gate must refuse registration.
	sched.mu.Lock()
	tc := sched.getOrCreateThreadLocked("th-1")
	tc.stopInProgress = true
	sched.mu.Unlock()
	sched.triggerOutcomeWake("th-1", "remoter", 0)
	sched.mu.Lock()
	registered := tc.running
	sched.mu.Unlock()
	if registered {
		t.Fatal("wake registered a chain while stop in progress")
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-1"); !w.WakePending {
		t.Fatal("deferred wake must stay pending")
	}

	// Once the stop clears and the node is back, the same wake fires.
	sched.mu.Lock()
	tc.stopInProgress = false
	sched.mu.Unlock()
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("deferred wake never fired, status=%s", th.Status)
	}
}

// TestOutcomeWakeRearmsOnPreDispatchDisconnect reproduces the second
// review timing: the wake is claimed, then the node dies in the tiny
// claim→dispatch gap before the request reaches the wire. Nothing
// executed, so the wake must be re-armed — the next reconnect resumes
// the recovery instead of losing it with the consumed record.
func TestOutcomeWakeRearmsOnPreDispatchDisconnect(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)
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

	// Freeze against the live conn-1, drop it, reconnect on conn-2 so
	// auto-resume resolves and queues the wake.
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-REARM", "node", "node-a", deadConn, "run", "")

	// Kill the worker at the exact moment the turn is about to dispatch:
	// claim already consumed the wake, but RunTurn sees a closed node
	// and returns ErrNodeOffline — definite non-execution.
	var hooked atomic.Bool
	sched.preRunTurnHook = func() {
		if hooked.CompareAndSwap(false, true) {
			stopDagWorker(t, workers[0])
		}
	}
	// conn-2 registers whenever it diales — the armed hook can kill it
	// within milliseconds, so don't wait for an online observation.
	w2, err := node.NewWorker(node.WorkerConfig{
		HubURL:          "ws" + strings.TrimPrefix(workers[0].server.URL, "http"),
		Token:           "tok",
		NodeID:          workers[0].id,
		WorkspaceRoot:   filepath.Join(t.TempDir(), "ws-"+workers[0].id+"-re2"),
		Runtimes:        map[string]runtime.Runtime{"remote-mock": remoteRT},
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		t.Fatalf("worker %s restart: %v", workers[0].id, err)
	}
	wctx, wcancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w2.Run(wctx) }()
	workers[0].cancel, workers[0].done, workers[0].worker = wcancel, done, w2

	// Wait for the resolve to reopen the thread, then for the wake turn
	// to reach dispatch: the run row is created immediately before the
	// hook fires, so its appearance proves the claim was consumed.
	runsBefore := runCount(t, st, "th-1")
	deadline := time.Now().Add(5 * time.Second)
	for {
		th, _ := st.GetThread(ctx, "th-1")
		if th.Status == "open" && runCount(t, st, "th-1") > runsBefore {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("wake turn never reached dispatch, status=%s", th.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// rn.closed is set before the hub drops the node from its map, so by
	// the time the hook's stopDagWorker returns the call deterministically
	// sees ErrNodeOffline — the wake must be re-armed, not lost.
	deadline = time.Now().Add(5 * time.Second)
	for {
		w, _ := st.GetOutcomeWake(ctx, "th-1")
		if w.WakePending {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wake was consumed by a turn that never executed — recovery lost")
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")

	// The killed attempt never reached the wire, so it must NOT have
	// announced a recovery — the "已唤醒" notice is reserved for the
	// attempt that actually takes over.
	if n := fm.countSystem("已自动解除"); n != 0 {
		t.Fatalf("pre-wire disconnect emitted %d recovery notices, want 0", n)
	}

	// The re-armed wake fires on the next reconnect and the turn
	// actually executes once — with exactly one recovery notice.
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("re-armed wake never completed, status=%s", th.Status)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1 (only the re-armed dispatch)", len(turns))
	}
	deadline = time.Now().Add(3 * time.Second)
	for fm.countSystem("已自动解除") != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("recovery notices = %d, want exactly 1", fm.countSystem("已自动解除"))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestOutcomeWakeDuplicateFireRunsOnce proves concurrent reconnect
// sweeps can never double-fire a wake: chain registration is serialized
// and the claim is atomic, so exactly one recovery turn runs.
func TestOutcomeWakeDuplicateFireRunsOnce(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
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

	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-ONCE", "node", "node-a", deadConn, "run", "")
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})

	// Hammer the sweep from several goroutines the moment the node is
	// back — resolve + fire + claim must still produce one turn.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sched.ResumeOutcomeUnknownThreads(ctx)
		}()
	}
	wg.Wait()
	// And again once the first chain may already be running.
	sched.ResumeOutcomeUnknownThreads(ctx)
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected done, got %s", th.Status)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1", len(turns))
	}
}

// gateRuntime parks EnsureSession until released or the call context is
// cancelled — it holds a wake chain in the prep window between chain
// registration and the claim/dispatch point so tests can land a !stop
// (or a stop-in-progress flag) in that gap deterministically.
type gateRuntime struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	turns   atomic.Int32
}

func newGateRuntime() *gateRuntime {
	return &gateRuntime{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *gateRuntime) EnsureSession(ctx context.Context, _ store.Agent, _ store.Thread, _ string) (string, error) {
	g.once.Do(func() { close(g.entered) })
	select {
	case <-g.release:
		return "sess-gate", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (g *gateRuntime) RunTurn(_ context.Context, _, _ string, _ func(runtime.Event)) (string, error) {
	g.turns.Add(1)
	return "ok", nil
}

func (g *gateRuntime) Cancel(string) error { return nil }

// failEnsureRuntime always fails session preparation — a persistent
// runtime-side problem (e.g. expired auth) on an otherwise healthy,
// online node. ensures counts the bounded attempts; turns proves the
// wake never reaches dispatch.
type failEnsureRuntime struct {
	ensures atomic.Int32
	turns   atomic.Int32
}

func (f *failEnsureRuntime) EnsureSession(context.Context, store.Agent, store.Thread, string) (string, error) {
	f.ensures.Add(1)
	return "", runtime.ErrAuthRequired
}

func (f *failEnsureRuntime) RunTurn(context.Context, string, string, func(runtime.Event)) (string, error) {
	f.turns.Add(1)
	return "ok", nil
}

func (f *failEnsureRuntime) Cancel(string) error { return nil }

// outcomeWakeTestRig boots the standard remote-node fixture and freezes
// th-1 against node-a's live connection, returning everything the wake
// tests need. The caller stops/restarts the worker to drive reconnects.
func outcomeWakeTestRig(t *testing.T, workerRT runtime.Runtime) (*store.Store, *Scheduler, *dagNodeWorker, string) {
	t.Helper()
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": workerRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "accept-edits")
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-WAKE", "node", "node-a", deadConn, "run", "")
	return st, sched, workers[0], deadConn
}

// TestOutcomeWakeClaimDefersDuringStop reproduces the review timing: a
// wake chain is REGISTERED and parked in session prep while a !stop
// evaluation is in flight. When prep completes, the claim point must
// see stopInProgress and defer — the turn must not dispatch to the
// worker as an ordinary run. A subsequent real !stop then retires the
// still-pending wake against its boundary.
func TestOutcomeWakeClaimDefersDuringStop(t *testing.T) {
	ctx := context.Background()
	gate := newGateRuntime()
	st, sched, w, _ := outcomeWakeTestRig(t, gate)

	// The reconnect drives resolve + wake fire by itself; the chain
	// parks inside worker-side session ensure.
	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": gate})
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("wake chain never reached session ensure")
	}
	runsBefore := runCount(t, st, "th-1")

	// Simulate the stop mid-evaluation, then let prep complete: the
	// claim point must defer instead of dispatching as a plain turn.
	sched.mu.Lock()
	tc := sched.getOrCreateThreadLocked("th-1")
	tc.stopInProgress = true
	sched.mu.Unlock()
	close(gate.release)

	deadline := time.Now().Add(5 * time.Second)
	for {
		sched.mu.Lock()
		running := tc.running
		sched.mu.Unlock()
		if !running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wake chain did not end after deferred claim")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := runCount(t, st, "th-1"); n != runsBefore {
		t.Fatalf("deferred wake created run rows: %d -> %d", runsBefore, n)
	}
	if gate.turns.Load() != 0 {
		t.Fatal("wake turn dispatched to worker despite in-progress stop")
	}
	if wk, _ := st.GetOutcomeWake(ctx, "th-1"); !wk.WakePending {
		t.Fatal("deferred wake must stay pending")
	}

	// The real !stop lands next: pending wake counts as stoppable work,
	// the boundary lands, and the exit rescan retires the wake.
	sched.mu.Lock()
	tc.stopInProgress = false
	sched.mu.Unlock()
	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("!stop found nothing to stop — pending wake not counted")
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "stopped" {
		t.Fatalf("expected stopped, got %s", th.Status)
	}
	if wk, _ := st.GetOutcomeWake(ctx, "th-1"); wk.WakePending {
		t.Fatal("wake survived !stop — recovery would resurrect the thread")
	}
	if gate.turns.Load() != 0 {
		t.Fatal("worker executed despite !stop")
	}
}

// TestOutcomeWakeRealStopThreadPreDispatch covers the same gap through
// the REAL StopThread entry point: the wake chain is registered and
// parked in worker-side session ensure when !stop arrives. The cancel
// must propagate through the in-flight RPC so the chain ends before
// dispatch — the worker sees zero turns and the wake is retired by the
// stop boundary.
func TestOutcomeWakeRealStopThreadPreDispatch(t *testing.T) {
	ctx := context.Background()
	gate := newGateRuntime()
	st, sched, w, _ := outcomeWakeTestRig(t, gate)

	// The reconnect drives resolve + wake fire by itself; the chain
	// parks inside worker-side session ensure.
	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": gate})
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("wake chain never reached session ensure")
	}
	runsBefore := runCount(t, st, "th-1")

	// The gate is never released: only the stop's context cancellation
	// can unwind the parked ensure.
	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("!stop returned false with a registered wake turn")
	}
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "stopped" {
		t.Fatalf("expected stopped, got %s", th.Status)
	}
	if gate.turns.Load() != 0 {
		t.Fatal("worker executed the wake turn despite !stop")
	}
	if n := runCount(t, st, "th-1"); n != runsBefore {
		t.Fatalf("stopped wake created run rows: %d -> %d", runsBefore, n)
	}
	if wk, _ := st.GetOutcomeWake(ctx, "th-1"); wk.WakePending {
		t.Fatal("wake survived !stop — recovery would resurrect the thread")
	}
}

// TestOutcomeWakePersistentPrepFailureStopsRetrying reproduces the
// third review timing: the node stays ONLINE but session preparation
// fails persistently (expired auth). Without a bound, every chain-end
// sweep would refire the wake forever; instead the wake is dropped
// after a fixed number of pre-dispatch failures with explicit human
// guidance, and the worker never sees a turn.
func TestOutcomeWakePersistentPrepFailureStopsRetrying(t *testing.T) {
	ctx := context.Background()
	failRT := &failEnsureRuntime{}
	st, sched, w, _ := outcomeWakeTestRig(t, failRT)

	// The reconnect resolves the freeze and fires the wake; every
	// attempt then dies inside worker-side session ensure.
	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": failRT})

	// Each failed chain re-arms the sweep, which refires the wake —
	// poll until the bounded retries exhaust and the wake is dropped.
	// The node-online callback fires asynchronously and a claimed wake
	// reads !pending mid-cycle, so terminal means the full attempt
	// budget was spent.
	deadline := time.Now().Add(15 * time.Second)
	for {
		wk, _ := st.GetOutcomeWake(ctx, "th-1")
		if !wk.WakePending && failRT.ensures.Load() >= outcomeWakeMaxPreClaimAborts {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wake never exhausted — persistent prep failure loops forever")
		}
		time.Sleep(25 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")

	if failRT.turns.Load() != 0 {
		t.Fatal("worker executed turns despite session prep never succeeding")
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "open" {
		t.Fatalf("expected thread to stay open for human handling, got %s", th.Status)
	}

	// The exhaustion path must leave concrete guidance, not silence.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range msgs {
		if strings.Contains(m.Content, "已停止自动重试") {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no human guidance note after wake exhaustion")
	}
}

// TestOutcomeWakeStopAtDispatchGate reproduces the claim→dispatch stop
// race end to end: the wake chain has already committed its claim (run
// row 'running', wake consumed, dispatch unmarked) and is parked inside
// preRunTurnHook when a REAL StopThread lands. Releasing the hook must
// veto RunTurn — the worker sees zero turns, no recovery-success notice
// is sent, the run is finalized honestly, and later sweeps cannot
// resurrect the stopped thread.
func TestOutcomeWakeStopAtDispatchGate(t *testing.T) {
	ctx := context.Background()
	remoteRT := newRecRuntime(reportHandler)
	st, sched, w, _ := outcomeWakeTestRig(t, remoteRT)
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)

	hookEntered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	sched.preRunTurnHook = func() {
		once.Do(func() { close(hookEntered) })
		<-release
	}

	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": remoteRT})
	select {
	case <-hookEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("wake chain never reached the dispatch gate")
	}

	// The claim committed before the hook: the wake is consumed with a
	// bound run id and no dispatch mark yet.
	wk, err := st.GetOutcomeWake(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending || wk.WakeClaimRunID == "" || wk.WakeDispatchAt != 0 {
		t.Fatalf("pre-gate wake state = %+v, want consumed+undispatched claim", wk)
	}
	runsBefore := runCount(t, st, "th-1")

	// Real !stop while parked at the gate, then release.
	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("!stop found nothing to stop — claimed wake turn not counted")
	}
	close(release)
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "stopped" {
		t.Fatalf("expected stopped, got %s", th.Status)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 0 {
		t.Fatalf("worker executed %d turns despite !stop at the dispatch gate", len(turns))
	}
	if fm.hasSystem("已自动解除") {
		t.Fatal("recovery-success notice sent for a vetoed wake dispatch")
	}

	// The claimed run was finalized — nothing may stay 'running'.
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var cancelled bool
	for _, r := range runs {
		if r.Status == "running" {
			t.Fatalf("vetoed run %s left running", r.ID)
		}
		if r.Status == "cancelled" && r.ID == wk.WakeClaimRunID {
			cancelled = true
		}
	}
	if !cancelled {
		t.Fatalf("claimed run %s not finalized as cancelled; runs=%+v", wk.WakeClaimRunID, runs)
	}
	if n := runCount(t, st, "th-1"); n != runsBefore {
		t.Fatalf("vetoed dispatch created extra run rows: %d -> %d", runsBefore, n)
	}

	// Later scans must not resurrect the stopped thread.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
	}
	time.Sleep(200 * time.Millisecond)
	waitIdle(t, sched, "th-1")
	th, _ = st.GetThread(ctx, "th-1")
	if th.Status != "stopped" {
		t.Fatalf("sweep resurrected stopped thread: %s", th.Status)
	}
	if wk, _ := st.GetOutcomeWake(ctx, "th-1"); wk.WakePending {
		t.Fatal("wake re-armed after !stop — recovery would resurrect the thread")
	}
	_, _, _, turns = remoteRT.snapshot()
	if len(turns) != 0 {
		t.Fatalf("worker executed %d turns after post-stop sweeps", len(turns))
	}
}

// TestOutcomeWakeRunInsertFailureBounded injects a persistent run INSERT
// failure: every claim transaction rolls back, so each wake attempt
// ends before dispatch and must accumulate against the SAME wake
// identity. After the bounded cap the wake is dropped with status-
// appropriate guidance (the thread is 'open' — !confirm would be
// invalid), no run rows leak, and the thread stays recoverable for a
// later human instruction once the fault clears.
func TestOutcomeWakeRunInsertFailureBounded(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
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
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-INSERT-FAIL", "node", "node-a", deadConn, "run", "")
	runsBefore := runCount(t, st, "th-1")

	// A second connection installs a trigger that aborts every runs
	// INSERT — the claim transaction's insertRun fails deterministically
	// while its wake UPDATE would otherwise succeed.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if _, err := rawDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`CREATE TRIGGER test_fail_runs_insert
		BEFORE INSERT ON runs BEGIN SELECT RAISE(ABORT, 'injected run insert failure'); END`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = rawDB.Exec(`DROP TRIGGER IF EXISTS test_fail_runs_insert`) }()

	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})

	// Each failed claim rolls back, leaving the wake pending for the
	// next sweep — poll until the bounded retries exhaust it. The
	// node-online callback fires asynchronously, so the wake may not be
	// armed on the first read; and a claimed wake reads !pending
	// mid-cycle, so terminal means the full attempt budget was spent.
	deadline := time.Now().Add(15 * time.Second)
	for {
		wk, _ := st.GetOutcomeWake(ctx, "th-1")
		ensured, _, _, _ := remoteRT.snapshot()
		if !wk.WakePending && ensured >= outcomeWakeMaxPreClaimAborts {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wake never exhausted — persistent insert failure loops forever")
		}
		time.Sleep(25 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")

	ensured, _, _, turns := remoteRT.snapshot()
	if ensured != outcomeWakeMaxPreClaimAborts {
		t.Fatalf("session ensures = %d, want exactly %d bounded attempts", ensured, outcomeWakeMaxPreClaimAborts)
	}
	if len(turns) != 0 {
		t.Fatalf("worker executed %d turns despite every claim insert failing", len(turns))
	}
	if n := runCount(t, st, "th-1"); n != runsBefore {
		t.Fatalf("rolled-back claims leaked run rows: %d -> %d", runsBefore, n)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "open" {
		t.Fatalf("expected thread to stay open for human handling, got %s", th.Status)
	}

	// Extra sweeps must not restart the dropped wake.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
	}
	time.Sleep(200 * time.Millisecond)
	ensured2, _, _, _ := remoteRT.snapshot()
	if ensured2 != ensured {
		t.Fatalf("post-exhaustion sweeps spawned more attempts: %d -> %d", ensured, ensured2)
	}

	// Guidance must fit the real status: 'open' has no outcome_unknown
	// guard, so !confirm would be invalid — and the recoverable clues
	// (recovery note + guidance) stay in thread history.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	foundGuidance, foundNote := false, false
	for _, m := range msgs {
		if strings.Contains(m.Content, "已停止自动重试") {
			foundGuidance = true
			if strings.Contains(m.Content, "!confirm") {
				t.Fatalf("open-status guidance recommends invalid !confirm: %s", m.Content)
			}
		}
		if m.AuthorType == "system" && strings.Contains(m.Content, "执行结果未知") {
			foundNote = true
		}
	}
	if !foundGuidance {
		t.Fatal("no human guidance note after wake exhaustion")
	}
	if !foundNote {
		t.Fatal("recovery note missing — recoverable clue lost")
	}

	// Fault cleared: the system still accepts and runs human work.
	if _, err := rawDB.Exec(`DROP TRIGGER test_fail_runs_insert`); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@remoter 继续", "dm-recover"); err != nil {
		t.Fatal(err)
	}
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")
	_, _, _, turns = remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1 (post-recovery human turn)", len(turns))
	}
}

// TestOutcomeWakeDispatchMarkFailureBounded injects a persistent failure
// on the wake_dispatch_at write itself: every claim commits (run row +
// consumed wake) but the point-of-no-return mark aborts, so each attempt
// vetoes before RunTurn and re-arms. Without a bound this is an infinite
// claim→fail→re-arm→refire loop; the wake must instead exhaust the same
// per-wake budget as pre-claim failures — dropped with status-appropriate
// guidance, zero worker turns, and the recovery note preserved.
func TestOutcomeWakeDispatchMarkFailureBounded(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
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
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-MARK-FAIL", "node", "node-a", deadConn, "run", "")
	runsBefore := runCount(t, st, "th-1")

	// Fail ONLY the dispatch-mark transition: claim and re-arm writes
	// keep wake_dispatch_at at 0 (no change → WHEN clause false), while
	// MarkOutcomeWakeDispatching's 0→now update aborts deterministically.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if _, err := rawDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`CREATE TRIGGER test_fail_wake_dispatch_mark
		BEFORE UPDATE ON thread_outcomes
		WHEN NEW.wake_dispatch_at > OLD.wake_dispatch_at
		BEGIN SELECT RAISE(ABORT, 'injected dispatch mark failure'); END`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = rawDB.Exec(`DROP TRIGGER IF EXISTS test_fail_wake_dispatch_mark`) }()

	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})

	// Each attempt commits claim+run then vetoes at the mark — poll
	// until the bounded retries exhaust the wake. Same async-arm /
	// mid-cycle !pending caveat as the insert-failure test: terminal
	// means the full attempt budget was spent.
	deadline := time.Now().Add(15 * time.Second)
	for {
		w, _ := st.GetOutcomeWake(ctx, "th-1")
		ensured, _, _, _ := remoteRT.snapshot()
		if !w.WakePending && ensured >= outcomeWakeMaxPreClaimAborts {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wake never exhausted — persistent dispatch-mark failure loops forever")
		}
		time.Sleep(25 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")

	ensured, _, _, turns := remoteRT.snapshot()
	if ensured != outcomeWakeMaxPreClaimAborts {
		t.Fatalf("session ensures = %d, want exactly %d bounded attempts", ensured, outcomeWakeMaxPreClaimAborts)
	}
	if len(turns) != 0 {
		t.Fatalf("worker executed %d turns despite every dispatch mark failing", len(turns))
	}
	// Every attempt committed its claim transaction, so exactly cap run
	// rows exist — all finalized cancelled, none leaked as running.
	if n := runCount(t, st, "th-1"); n != runsBefore+outcomeWakeMaxPreClaimAborts {
		t.Fatalf("run rows = %d, want %d (one committed claim per bounded attempt)",
			n, runsBefore+outcomeWakeMaxPreClaimAborts)
	}
	runs, err := st.ListRuns(ctx, "th-1", 20)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.Status == "running" {
			t.Fatalf("vetoed run %s left running", r.ID)
		}
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "open" {
		t.Fatalf("expected thread to stay open for human handling, got %s", th.Status)
	}

	// Extra sweeps must not restart the dropped wake.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
	}
	time.Sleep(200 * time.Millisecond)
	ensured2, _, _, _ := remoteRT.snapshot()
	if ensured2 != ensured {
		t.Fatalf("post-exhaustion sweeps spawned more attempts: %d -> %d", ensured, ensured2)
	}

	// Guidance names the real failure domain and keeps the recovery
	// note as the pick-up clue.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	foundGuidance, foundNote := false, false
	for _, m := range msgs {
		if strings.Contains(m.Content, "已停止自动重试") {
			foundGuidance = true
			if !strings.Contains(m.Content, "派发状态写入失败") {
				t.Fatalf("guidance does not name the dispatch-mark failure: %s", m.Content)
			}
		}
		if m.AuthorType == "system" && strings.Contains(m.Content, "执行结果未知") {
			foundNote = true
		}
	}
	if !foundGuidance {
		t.Fatal("no human guidance note after wake exhaustion")
	}
	if !foundNote {
		t.Fatal("recovery note missing — recoverable clue lost")
	}

	// Fault cleared: the system still accepts and runs human work.
	if _, err := rawDB.Exec(`DROP TRIGGER test_fail_wake_dispatch_mark`); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@remoter 继续", "dm-recover-mark"); err != nil {
		t.Fatal(err)
	}
	waitThreadDone(t, st, "th-1")
	waitIdle(t, sched, "th-1")
	_, _, _, turns = remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1 (post-recovery human turn)", len(turns))
	}
}

// TestOutcomeWakeCommittedUndispatchedRestart covers the crash window
// the dispatch mark exists for: the wake claim AND its run row commit,
// then the daemon dies before RunTurn — no graceful re-arm possible.
// Startup recovery must re-arm the ORIGINAL wake verbatim and the
// resumed scheduler must take it over exactly once.
func TestOutcomeWakeCommittedUndispatchedRestart(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	mgr, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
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
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-CRASH-CLAIM", "node", "node-a", deadConn, "run", "")

	// preRunTurnHook runs after the claim commit and before RunTurn:
	// closing the store here simulates the daemon dying in the gap —
	// the dispatch mark fails, no re-arm can run, nothing reaches the
	// worker.
	hookEntered := make(chan struct{})
	var once sync.Once
	sched.preRunTurnHook = func() {
		once.Do(func() {
			_ = st.CheckpointAndClose()
			close(hookEntered)
		})
	}
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	select {
	case <-hookEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("wake chain never reached the dispatch gate")
	}
	waitIdle(t, sched, "th-1")
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 0 {
		t.Fatalf("worker executed %d turns before the simulated crash", len(turns))
	}

	// Reopen and run startup recovery on a fresh scheduler sharing the
	// same live worker connection.
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	res, err := st2.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.RearmedOutcomeWakes != 1 {
		t.Fatalf("RearmedOutcomeWakes = %d, want exactly 1", res.RearmedOutcomeWakes)
	}
	if res.FrozenWakeRuns != 0 {
		t.Fatalf("FrozenWakeRuns = %d, want 0 (claim provably undispatched)", res.FrozenWakeRuns)
	}

	fm2 := &fakeMessenger{}
	coord2 := approval.NewCoordinator(st2, nil)
	sched2 := New(st2, map[string]runtime.Runtime{"mock": localRT}, coord2, fm2, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched2.Shutdown(c)
	})
	sched2.SetWorkspaceManager(wsMgr)
	sched2.SetNodeManager(mgr)

	sched2.ResumeOutcomeUnknownThreads(ctx)
	waitThreadDone(t, st2, "th-1")
	waitIdle(t, sched2, "th-1")

	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "done" {
		t.Fatalf("expected exactly-once takeover to finish done, got %s", th2.Status)
	}
	_, _, _, turns = remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1 (single post-restart takeover)", len(turns))
	}

	// Repeat sweeps and a second resume scan must not double-fire.
	sched2.ResumeOutcomeUnknownThreads(ctx)
	sched2.ResumeOutcomeUnknownThreads(ctx)
	time.Sleep(300 * time.Millisecond)
	waitIdle(t, sched2, "th-1")
	_, _, _, turns = remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("duplicate sweeps spawned extra turns: %d", len(turns))
	}
}

// startFreshHubWorker boots a BRAND-NEW node Manager + WS endpoint + one
// worker — the hub a restarted daemon would actually run, with a reset
// connection generation — and points sched at it BEFORE the worker
// dials, so the node-online callback itself drives recovery exactly
// like production.
func startFreshHubWorker(t *testing.T, sched *Scheduler, localRT, workerRT runtime.Runtime, nodeID string) {
	t.Helper()
	local := node.NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{"mock": localRT})
	mgr := node.NewManager(local, nil, "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	sched.SetNodeManager(mgr)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	w, err := node.NewWorker(node.WorkerConfig{
		HubURL:          wsURL,
		Token:           "tok",
		NodeID:          nodeID,
		WorkspaceRoot:   filepath.Join(t.TempDir(), "ws-"+nodeID+"-fresh"),
		Runtimes:        map[string]runtime.Runtime{"remote-mock": workerRT},
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		t.Fatalf("fresh worker %s: %v", nodeID, err)
	}
	wctx, wcancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(wctx) }()
	t.Cleanup(func() {
		wcancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
		w.Shutdown()
		srv.Close()
		mgr.Shutdown()
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := mgr.Get(nodeID); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("fresh worker %s did not register", nodeID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestOutcomeWakeUndispatchedRestartFreshHub is the full hub-restart
// takeover check for a PROVABLY undispatched claim: the wake claim and
// its run row committed, then the whole daemon died before the dispatch
// mark — no graceful re-arm possible. After RecoverOnStartup re-arms
// the original wake, a scheduler attached to a BRAND-NEW hub (new node
// manager, new WS endpoint, new worker connection generation) must take
// it over exactly once.
func TestOutcomeWakeUndispatchedRestartFreshHub(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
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
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-FRESH-HUB", "node", "node-a", deadConn, "run", "")

	// Claim commits, then the store dies inside preRunTurnHook — before
	// the dispatch mark, so nothing can have reached the executor.
	hookEntered := make(chan struct{})
	var once sync.Once
	sched.preRunTurnHook = func() {
		once.Do(func() {
			_ = st.CheckpointAndClose()
			close(hookEntered)
		})
	}
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	select {
	case <-hookEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("wake chain never reached the dispatch gate")
	}
	waitIdle(t, sched, "th-1")
	if _, _, _, turns := remoteRT.snapshot(); len(turns) != 0 {
		t.Fatalf("worker executed %d turns before the simulated crash", len(turns))
	}
	// The old hub dies with the daemon: worker conn-2 and its endpoint.
	stopDagWorker(t, workers[0])
	workers[0].server.Close()

	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	res, err := st2.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.RearmedOutcomeWakes != 1 {
		t.Fatalf("RearmedOutcomeWakes = %d, want exactly 1", res.RearmedOutcomeWakes)
	}
	if res.FrozenWakeRuns != 0 {
		t.Fatalf("FrozenWakeRuns = %d, want 0 (claim provably undispatched)", res.FrozenWakeRuns)
	}

	// Fresh scheduler on the reopened store, attached to a NEW hub whose
	// worker dials only after SetNodeManager — the online callback must
	// drive the takeover by itself.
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

	sched2.ResumeOutcomeUnknownThreads(ctx)
	waitThreadDone(t, st2, "th-1")
	waitIdle(t, sched2, "th-1")

	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "done" {
		t.Fatalf("expected exactly-once takeover on the fresh hub to finish done, got %s", th2.Status)
	}
	_, _, _, turns2 := remoteRT2.snapshot()
	if len(turns2) != 1 {
		t.Fatalf("fresh-hub remote turns = %d, want exactly 1", len(turns2))
	}
	if _, _, _, turns1 := remoteRT.snapshot(); len(turns1) != 0 {
		t.Fatalf("pre-crash connection executed %d turns — undispatched claim was replayed", len(turns1))
	}
}

// TestOutcomeWakeDispatchedRestartFreshHub covers the other crash
// window: the dispatch mark committed and the request reached the
// worker, but the daemon died before the response — the turn MAY have
// executed, so startup recovery must freeze it as outcome_unknown and
// NEVER replay the claimed wake. The subsequent auto-resume is a NEW,
// guarded recovery turn on the fresh hub — exactly once.
func TestOutcomeWakeDispatchedRestartFreshHub(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	// The worker-side turn blocks after being received: the request
	// provably reached the executor (dispatch committed) but no
	// response returns before the simulated crash.
	blockEntered := make(chan struct{})
	releaseTurn := make(chan struct{})
	var blockOnce, releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(releaseTurn) }) })
	blockHandler := func(ctx context.Context, a store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		blockOnce.Do(func() { close(blockEntered) })
		select {
		case <-releaseTurn:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return reportHandler(ctx, a, th, init, prompt, onEvent)
	}
	remoteRT1 := newRecRuntime(blockHandler)

	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT1}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "accept-edits")
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-FRESH-DISPATCH", "node", "node-a", deadConn, "run", "")

	// Reconnect so the wake fires: claim → dispatch mark → RunTurn →
	// the worker receives the request and blocks inside the handler.
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT1})
	select {
	case <-blockEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("wake turn never reached the worker")
	}
	// The dispatch mark must already be persisted — it commits before
	// RunTurn writes the request.
	var claimRunID string
	deadline := time.Now().Add(5 * time.Second)
	for {
		wk, _ := st.GetOutcomeWake(ctx, "th-1")
		if wk.WakeDispatchAt > 0 && wk.WakeClaimRunID != "" {
			claimRunID = wk.WakeClaimRunID
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("dispatch mark missing after the request reached the worker")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Simulate the crash: the store closes while the turn is in flight
	// and the whole hub dies with it.
	_ = st.CheckpointAndClose()
	stopDagWorker(t, workers[0])
	workers[0].server.Close()
	waitIdle(t, sched, "th-1")

	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	res, err := st2.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.FrozenWakeRuns != 1 {
		t.Fatalf("FrozenWakeRuns = %d, want exactly 1 (dispatched claim may have executed)", res.FrozenWakeRuns)
	}
	if res.RearmedOutcomeWakes != 0 {
		t.Fatalf("RearmedOutcomeWakes = %d, want 0 — replaying a dispatched claim is forbidden", res.RearmedOutcomeWakes)
	}

	// The thread re-froze as outcome_unknown and the claiming run is
	// honestly unknown — never silently replayed.
	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "outcome_unknown" {
		t.Fatalf("dispatched-claim thread status = %s, want outcome_unknown", th2.Status)
	}
	if run, _ := st2.GetRun(ctx, claimRunID); run.Status != "outcome_unknown" {
		t.Fatalf("dispatched claim run status = %s, want outcome_unknown", run.Status)
	}

	// Fresh hub + worker: auto-resume resolves the freeze and runs ONE
	// new guarded recovery turn — the possibly-executed claim is not
	// re-dispatched.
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

	sched2.ResumeOutcomeUnknownThreads(ctx)
	waitThreadDone(t, st2, "th-1")
	waitIdle(t, sched2, "th-1")

	th2, _ = st2.GetThread(ctx, "th-1")
	if th2.Status != "done" {
		t.Fatalf("post-restart auto-resume did not finish, status=%s", th2.Status)
	}
	_, _, _, turns1 := remoteRT1.snapshot()
	if len(turns1) != 1 {
		t.Fatalf("dispatched claim executed %d times on the dead hub's worker, want exactly 1 (no replay)", len(turns1))
	}
	_, _, _, turns2 := remoteRT2.snapshot()
	if len(turns2) != 1 {
		t.Fatalf("fresh-hub remote turns = %d, want exactly 1 (single guarded recovery turn)", len(turns2))
	}
	// The frozen claim run resolves through the normal path — it is
	// never re-run; only the new wake turn completes.
	if run, _ := st2.GetRun(ctx, claimRunID); run.Status == "done" {
		t.Fatal("frozen claim run marked done — it was replayed instead of resolved")
	}
}

// TestOutcomeWakeErrorResponseStillNotifies proves a genuine worker
// RESPONSE counts as delivery evidence even with zero runtime events
// and an error outcome: the response-receipt hook fires the recovery
// notice exactly once, while the determinate failure consumes the wake
// without re-arming — replaying it would re-execute remote side
// effects the worker already ran.
func TestOutcomeWakeErrorResponseStillNotifies(t *testing.T) {
	ctx := context.Background()
	// The handler emits NO events and returns a plain error: the worker
	// still answers run_turn with a real response frame — the only
	// delivery proof this turn will ever produce.
	errHandler := func(context.Context, store.Agent, store.Thread, string, string, func(runtime.Event)) (string, error) {
		return "", errors.New("executor exploded before emitting events")
	}
	remoteRT := newRecRuntime(errHandler)
	st, sched, w, _ := outcomeWakeTestRig(t, remoteRT)
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)

	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitIdle(t, sched, "th-1")

	// The turn reached the executor and got a real (error) reply: the
	// recovery notice fired exactly once.
	deadline := time.Now().Add(3 * time.Second)
	for fm.countSystem("已自动解除") != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("recovery notices = %d, want exactly 1 (a real error response must count as delivery)", fm.countSystem("已自动解除"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)
	if got := fm.countSystem("已自动解除"); got != 1 {
		t.Fatalf("recovery notices = %d, want exactly 1", got)
	}

	// The turn ran and reported a determinate failure: run 'failed',
	// thread stays open, wake consumed — never re-armed for replay.
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) == 0 {
		t.Fatalf("list runs: %v", err)
	}
	if runs[0].Status != "failed" {
		t.Fatalf("wake turn run status = %s, want failed", runs[0].Status)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "open" {
		t.Fatalf("thread status = %s, want open (determinate failure does not freeze)", th.Status)
	}
	wk, err := st.GetOutcomeWake(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending {
		t.Fatal("wake re-armed after a determinate error response — would replay executed side effects")
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1", len(turns))
	}
}

// TestOutcomeWakeNoAgentStandaloneHint proves the no-schedulable-agent
// drop tells the REAL reason as a standalone system message — never
// concatenated onto the "已唤醒" notice that would falsely claim a
// recovery — and fires exactly once however often sweeps repeat.
func TestOutcomeWakeNoAgentStandaloneHint(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)
	// node-a advertises ONLY remote-mock and NO agent uses that runtime:
	// the frozen run's agent cannot be dispatched there.
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-NO-AGENT", "node", "node-a", deadConn, "run", "")

	// Reconnect: resolve commits the wake, fireOutcomeWake finds no
	// dispatchable agent on node-a and must drop it with the real reason.
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})

	deadline := time.Now().Add(5 * time.Second)
	for fm.countSystem("没有可调度的 Agent") != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("no-agent hint count = %d, want exactly 1", fm.countSystem("没有可调度的 Agent"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The hint is standalone: it must NOT carry the recovery wording —
	// no wake ever happened.
	if n := fm.countSystem("已自动解除"); n != 0 {
		t.Fatalf("no-agent drop emitted %d recovery notices, want 0", n)
	}
	if n := fm.countSystem("核对进度继续"); n != 0 {
		t.Fatalf("no-agent drop emitted %d wake claims, want 0", n)
	}
	wk, err := st.GetOutcomeWake(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending {
		t.Fatal("undeliverable wake stayed pending — would refire forever")
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "open" {
		t.Fatalf("thread status = %s, want open", th.Status)
	}
	// Repeated sweeps must not re-notify: the wake is gone for good.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
	}
	time.Sleep(200 * time.Millisecond)
	if got := fm.countSystem("没有可调度的 Agent"); got != 1 {
		t.Fatalf("no-agent hint count after repeat sweeps = %d, want exactly 1", got)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 0 {
		t.Fatalf("worker executed %d turns with no schedulable agent", len(turns))
	}
}

// TestOutcomeWakeInvalidRecordStandaloneHint proves a wake whose
// persisted recovery record is incomplete (no recovery note message)
// is dropped with a standalone explanation of the REAL defect — never
// the "已唤醒" notice — exactly once across repeated sweeps.
func TestOutcomeWakeInvalidRecordStandaloneHint(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)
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

	// A startup-attributed freeze on an ONLINE node resolves without
	// any reconnect: commit the wake directly, then corrupt the record
	// by dropping its recovery-note reference — the state a torn write
	// would leave behind.
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-BAD-WAKE", "startup", "", "", "run", "")
	autoResumeStore(t, st, "th-1", "note", "remoter", "🔁 notice")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if _, err := rawDB.ExecContext(ctx,
		`UPDATE thread_outcomes SET wake_note_msg_id = 0 WHERE thread_id = 'th-1'`); err != nil {
		t.Fatal(err)
	}

	sched.ResumeOutcomeUnknownThreads(ctx)

	deadline := time.Now().Add(3 * time.Second)
	for fm.countSystem("恢复记录不完整") != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("invalid-record hint count = %d, want exactly 1", fm.countSystem("恢复记录不完整"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := fm.countSystem("已自动解除"); n != 0 {
		t.Fatalf("invalid-record drop emitted %d recovery notices, want 0", n)
	}
	wk, err := st.GetOutcomeWake(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending {
		t.Fatal("invalid wake stayed pending — would refire forever")
	}
	// Repeat sweeps stay silent.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
	}
	time.Sleep(200 * time.Millisecond)
	if got := fm.countSystem("恢复记录不完整"); got != 1 {
		t.Fatalf("invalid-record hint count after repeat sweeps = %d, want exactly 1", got)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 0 {
		t.Fatalf("worker executed %d turns from an invalid wake record", len(turns))
	}
}

// outcomeWakeTestRigDB is outcomeWakeTestRig plus the node manager,
// workspace manager and store db path, for tests that reopen the
// database to simulate a hub restart.
func outcomeWakeTestRigDB(t *testing.T, workerRT runtime.Runtime) (*store.Store, *Scheduler, *dagNodeWorker, *node.Manager, *workspace.Manager, string) {
	t.Helper()
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	mgr, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": workerRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "accept-edits")
	if err := st.UpdateThreadNodeID(ctx, "th-1", "node-a"); err != nil {
		t.Fatal(err)
	}
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-WAKE", "node", "node-a", deadConn, "run", "")
	return st, sched, workers[0], mgr, wsMgr, dbPath
}

// runDispatchPhase reads the structured dispatch proof persisted on a
// run row — the field startup recovery classifies by, never error text.
func runDispatchPhase(t *testing.T, dbPath, runID string) string {
	t.Helper()
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	var phase string
	if err := rawDB.QueryRow(`SELECT dispatch_phase FROM runs WHERE id = ?`, runID).Scan(&phase); err != nil {
		t.Fatalf("read dispatch_phase for %s: %v", runID, err)
	}
	return phase
}

// TestOutcomeWakeBusinessFailureOfflineTextNoReplay proves a worker
// business failure whose error TEXT is identical to the node-offline
// message is still a determinate 'failed' outcome: recovery classifies
// the run from persisted structure (status + dispatch_phase), never from
// spoofable error text, so a hub restart must not replay the consumed
// wake.
func TestOutcomeWakeBusinessFailureOfflineTextNoReplay(t *testing.T) {
	ctx := context.Background()
	// The worker returns an ordinary business error carrying the exact
	// text of node.ErrNodeOffline — over the wire it is a plain error
	// reply, not a typed non-delivery.
	offlineText := node.ErrNodeOffline.Error()
	errHandler := func(context.Context, store.Agent, store.Thread, string, string, func(runtime.Event)) (string, error) {
		return "", errors.New(offlineText)
	}
	remoteRT := newRecRuntime(errHandler)
	st, sched, w, mgr, wsMgr, dbPath := outcomeWakeTestRigDB(t, remoteRT)
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)

	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": remoteRT})
	waitIdle(t, sched, "th-1")

	// The turn genuinely reached the executor and got a real (error)
	// reply: the notice fired once, the run is 'failed', the wake is
	// consumed — and the persisted dispatch proof is 'sent', not
	// 'pre_wire', despite the offline-looking error text.
	deadline := time.Now().Add(3 * time.Second)
	for fm.countSystem("已自动解除") != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("recovery notices = %d, want exactly 1", fm.countSystem("已自动解除"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The notice fires on response receipt, before the run row is
	// finalized — wait for the chain to fully unwind first.
	waitIdle(t, sched, "th-1")
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) == 0 {
		t.Fatalf("list runs: %v", err)
	}
	claimRun := runs[0]
	if claimRun.Status != "failed" {
		t.Fatalf("wake turn run status = %s, want failed", claimRun.Status)
	}
	if !strings.Contains(claimRun.ErrorMsg, offlineText) {
		t.Fatalf("run error should carry the worker's business error, got %q", claimRun.ErrorMsg)
	}
	if phase := runDispatchPhase(t, dbPath, claimRun.ID); phase != store.RunDispatchSent {
		t.Fatalf("dispatch_phase = %q, want %q — offline-looking text must not prove non-delivery",
			phase, store.RunDispatchSent)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "open" {
		t.Fatalf("thread status = %s, want open (determinate failure does not freeze)", th.Status)
	}
	wk, err := st.GetOutcomeWake(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending {
		t.Fatal("wake re-armed after a determinate error response")
	}

	// Hub restart: startup recovery must leave the consumed wake alone
	// — a 'failed' run with 'sent' proof is a known outcome whose wake
	// was legitimately consumed.
	_ = st.CheckpointAndClose()
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	res, err := st2.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.RearmedOutcomeWakes != 0 {
		t.Fatalf("RearmedOutcomeWakes = %d, want 0 — offline-looking error text must not replay the wake", res.RearmedOutcomeWakes)
	}
	if res.FrozenWakeRuns != 0 {
		t.Fatalf("FrozenWakeRuns = %d, want 0 — determinate failure is not outcome-unknown", res.FrozenWakeRuns)
	}

	// A resumed scheduler on the reopened store finds no pending wake
	// and no frozen thread: the worker sees no second turn.
	fm2 := &fakeMessenger{}
	coord2 := approval.NewCoordinator(st2, nil)
	sched2 := New(st2, map[string]runtime.Runtime{"mock": newRecRuntime(reportHandler)}, coord2, fm2, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched2.Shutdown(c)
	})
	sched2.SetWorkspaceManager(wsMgr)
	sched2.SetNodeManager(mgr)
	sched2.ResumeOutcomeUnknownThreads(ctx)
	time.Sleep(300 * time.Millisecond)
	waitIdle(t, sched2, "th-1")

	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "open" {
		t.Fatalf("post-restart thread status = %s, want open", th2.Status)
	}
	if wk2, _ := st2.GetOutcomeWake(ctx, "th-1"); wk2.WakePending {
		t.Fatal("wake resurrected after restart — determinate failure was replayed")
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1 (no replay after restart)", len(turns))
	}
}

// TestOutcomeWakeOnlineUnknownManualConfirmAfterRestart proves an
// ONLINE outcome_unknown — a worker reporting ambiguous results on a
// live connection — is attributed 'online' by the verdict hook and
// stays manual-confirm-only through a hub restart and node reconnect:
// automatic recovery must never unlock it, and only the manual
// !confirm path resolves the guard.
func TestOutcomeWakeOnlineUnknownManualConfirmAfterRestart(t *testing.T) {
	ctx := context.Background()
	// The worker answers run_turn with the outcome_unknown error code
	// while the connection stays perfectly healthy — an online runtime
	// anomaly, not a disconnect.
	errHandler := func(context.Context, store.Agent, store.Thread, string, string, func(runtime.Event)) (string, error) {
		return "", fmt.Errorf("%w: executor lost track of the turn", runtime.ErrOutcomeUnknown)
	}
	remoteRT := newRecRuntime(errHandler)
	st, sched, w, mgr, wsMgr, dbPath := outcomeWakeTestRigDB(t, remoteRT)
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)

	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": remoteRT})

	// The wake turn reaches the executor, gets a genuine outcome_unknown
	// reply, and the thread freezes — attributed 'online' by the verdict
	// hook: no in-flight disconnect exists to blame, but the worker
	// attested the anomaly on a live connection.
	deadline := time.Now().Add(5 * time.Second)
	for {
		th, _ := st.GetThread(ctx, "th-1")
		if th.Status == "outcome_unknown" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("thread never froze, status=%s", th.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")
	frozen, err := st.ListOutcomeUnknownThreads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ft *store.FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-1" {
			ft = &frozen[i]
		}
	}
	if ft == nil {
		t.Fatal("th-1 missing from frozen list")
	}
	if ft.Cause != store.OutcomeCauseOnline {
		t.Fatalf("online anomaly freeze cause = %q, want %q", ft.Cause, store.OutcomeCauseOnline)
	}
	// The consumed wake's bookkeeping was reset by the freeze — nothing
	// may resurrect it.
	if wk, _ := st.GetOutcomeWake(ctx, "th-1"); wk.WakePending {
		t.Fatal("wake still pending after outcome freeze")
	}

	// Hub restart + worker reconnect on a NEW connection generation:
	// neither may unlock the 'online' freeze.
	_ = st.CheckpointAndClose()
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	res, err := st2.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.RearmedOutcomeWakes != 0 || res.FrozenWakeRuns != 0 {
		t.Fatalf("startup audit touched the already-frozen thread: rearmed=%d frozen=%d",
			res.RearmedOutcomeWakes, res.FrozenWakeRuns)
	}

	fm2 := &fakeMessenger{}
	coord2 := approval.NewCoordinator(st2, nil)
	sched2 := New(st2, map[string]runtime.Runtime{"mock": newRecRuntime(reportHandler)}, coord2, fm2, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched2.Shutdown(c)
	})
	sched2.SetWorkspaceManager(wsMgr)
	sched2.SetNodeManager(mgr)

	// Retire the still-connected pre-restart worker generation before
	// dialing the new one: restartDagWorker only swaps the handle, it
	// does not stop the previous worker, whose reconnect loop would
	// otherwise leak past the test.
	stopDagWorker(t, w)
	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": remoteRT})
	sched2.ResumeOutcomeUnknownThreads(ctx)
	time.Sleep(400 * time.Millisecond)

	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "outcome_unknown" {
		t.Fatalf("online anomaly auto-resumed after restart+reconnect: %s", th2.Status)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1 (no replay of the unknown turn)", len(turns))
	}

	// Only the manual path resolves it.
	if err := sched2.ResolveUnknownThread(ctx, "th-1"); err != nil {
		t.Fatalf("manual confirm failed: %v", err)
	}
	th2, _ = st2.GetThread(ctx, "th-1")
	if th2.Status != "open" {
		t.Fatalf("post-confirm status = %s, want open", th2.Status)
	}
}

// TestOutcomeWakeCancelLateReplyNoNotice proves a REAL !stop landing
// while the wake turn is in flight suppresses the recovery notice
// completely: the cancelled call drops its receipt hook, the worker's
// late success reply finds nothing registered, and even a stray event
// could not emit — the turn context is already done.
func TestOutcomeWakeCancelLateReplyNoNotice(t *testing.T) {
	ctx := context.Background()
	// The worker-side turn blocks past cancellation and then reports
	// SUCCESS — modelling remote work that finishes after the hub gave
	// up on it. Its late reply must never count as a recovery notice.
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	blockHandler := func(ctx context.Context, a store.Agent, th store.Thread, init, prompt string, onEvent func(runtime.Event)) (string, error) {
		enteredOnce.Do(func() { close(entered) })
		<-release
		return reportHandler(ctx, a, th, init, prompt, onEvent)
	}
	remoteRT := newRecRuntime(blockHandler)
	st, sched, w, _ := outcomeWakeTestRig(t, remoteRT)
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)

	restartDagWorker(t, ctx, w, map[string]runtime.Runtime{"remote-mock": remoteRT})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("wake turn never reached the worker")
	}

	// Real !stop while the request is genuinely in flight.
	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("!stop found nothing to stop — in-flight wake turn not counted")
	}
	waitIdle(t, sched, "th-1")

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "stopped" {
		t.Fatalf("thread status = %s, want stopped", th.Status)
	}
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) == 0 {
		t.Fatalf("list runs: %v", err)
	}
	if runs[0].Status != "cancelled" {
		t.Fatalf("in-flight wake run status = %s, want cancelled", runs[0].Status)
	}
	if wk, _ := st.GetOutcomeWake(ctx, "th-1"); wk.WakePending {
		t.Fatal("wake re-armed after !stop — recovery would resurrect the thread")
	}

	// Only NOW does the worker's late success reply go out — the hub
	// already dropped the pending entry and receipt hook, so nothing
	// can fire the notice.
	releaseOnce.Do(func() { close(release) })
	time.Sleep(400 * time.Millisecond)
	if got := fm.countSystem("已自动解除"); got != 0 {
		t.Fatalf("recovery notices = %d after cancel + late reply, want 0", got)
	}
	if got := fm.countSystem("核对进度继续"); got != 0 {
		t.Fatalf("wake-claim notices = %d after cancel + late reply, want 0", got)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1", len(turns))
	}
}

// TestOutcomeWakeFinalizeFallbackKeepsAuditableState injects a failure
// on the paired wake re-arm write itself: the atomic completion rolls
// back, the fallback must still persist the run's terminal status and
// 'pre_wire' proof atomically, leave a guidance note, and — crucially —
// NOT blindly re-arm the wake. Startup recovery then re-drives the
// consumed wake from the persisted proof exactly once.
func TestOutcomeWakeFinalizeFallbackKeepsAuditableState(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)
	mgr, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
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
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-FALLBACK", "node", "node-a", deadConn, "run", "")

	// Fail ONLY the wake re-arm transition: it is the single write that
	// resets wake_dispatch_at from >0 back to 0 — claim and mark never
	// produce that transition in this window.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if _, err := rawDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`CREATE TRIGGER test_fail_wake_rearm
		BEFORE UPDATE ON thread_outcomes
		WHEN OLD.wake_dispatch_at > 0 AND NEW.wake_dispatch_at = 0
		BEGIN SELECT RAISE(ABORT, 'injected wake rearm failure'); END`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = rawDB.Exec(`DROP TRIGGER IF EXISTS test_fail_wake_rearm`) }()

	// Kill the worker inside preRunTurnHook so RunTurn returns a bare
	// ErrNodeOffline — provable non-delivery that takes the re-arm path.
	var hooked atomic.Bool
	sched.preRunTurnHook = func() {
		if hooked.CompareAndSwap(false, true) {
			stopDagWorker(t, workers[0])
		}
	}
	// conn-2 registers whenever it dials — the armed hook can kill it
	// within milliseconds, so don't wait for an online observation.
	w2, err := node.NewWorker(node.WorkerConfig{
		HubURL:          "ws" + strings.TrimPrefix(workers[0].server.URL, "http"),
		Token:           "tok",
		NodeID:          workers[0].id,
		WorkspaceRoot:   filepath.Join(t.TempDir(), "ws-"+workers[0].id+"-re"),
		Runtimes:        map[string]runtime.Runtime{"remote-mock": remoteRT},
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		t.Fatalf("worker %s restart: %v", workers[0].id, err)
	}
	wctx, wcancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w2.Run(wctx) }()
	workers[0].cancel, workers[0].done, workers[0].worker = wcancel, done, w2

	// Wait for the wake turn to reach dispatch: the run row is created
	// immediately before the hook fires, so its appearance proves the
	// claim was consumed.
	runsBefore := runCount(t, st, "th-1")
	deadline := time.Now().Add(5 * time.Second)
	for {
		if runCount(t, st, "th-1") > runsBefore {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wake turn never reached dispatch")
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")

	// The paired write failed, but the run still finalized with its
	// terminal status AND the 'pre_wire' proof — auditable state, not a
	// stranded 'running' row.
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) == 0 {
		t.Fatalf("list runs: %v", err)
	}
	claimRun := runs[0]
	if claimRun.Status != "failed" {
		t.Fatalf("fallback run status = %s, want failed", claimRun.Status)
	}
	if phase := runDispatchPhase(t, dbPath, claimRun.ID); phase != store.RunDispatchPreWire {
		t.Fatalf("dispatch_phase = %q, want %q — non-delivery proof must survive the paired-write failure",
			phase, store.RunDispatchPreWire)
	}
	// The wake was NOT blindly re-armed: it stays consumed with its
	// claim audit intact, waiting for startup recovery.
	wk, err := st.GetOutcomeWake(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending {
		t.Fatal("wake re-armed despite the paired-write failure — blind replay")
	}
	if wk.WakeClaimRunID != claimRun.ID || wk.WakeDispatchAt <= 0 {
		t.Fatalf("claim audit lost: %+v", wk)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "open" {
		t.Fatalf("thread status = %s, want open", th.Status)
	}
	// Guidance: without a restart nothing refires the wake, so the human
	// gets a concrete way forward.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	foundGuidance := false
	for _, m := range msgs {
		if strings.Contains(m.Content, "Hub 重启后将自动继续") {
			foundGuidance = true
			break
		}
	}
	if !foundGuidance {
		t.Fatal("no guidance note after paired-write failure")
	}
	// No notice: the request never reached the executor.
	if got := fm.countSystem("已自动解除"); got != 0 {
		t.Fatalf("recovery notices = %d for a non-delivered turn, want 0", got)
	}

	// Drop the fault and simulate the hub restart: startup recovery
	// re-arms the consumed wake from the persisted 'pre_wire' proof —
	// exactly once — and the resumed scheduler takes it over.
	if _, err := rawDB.Exec(`DROP TRIGGER test_fail_wake_rearm`); err != nil {
		t.Fatal(err)
	}
	_ = st.CheckpointAndClose()
	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	res, err := st2.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.RearmedOutcomeWakes != 1 {
		t.Fatalf("RearmedOutcomeWakes = %d, want exactly 1 (pre_wire claim re-arms from persisted proof)", res.RearmedOutcomeWakes)
	}
	if res.FrozenWakeRuns != 0 {
		t.Fatalf("FrozenWakeRuns = %d, want 0 — provable non-delivery must not freeze", res.FrozenWakeRuns)
	}

	fm2 := &fakeMessenger{}
	coord2 := approval.NewCoordinator(st2, nil)
	sched2 := New(st2, map[string]runtime.Runtime{"mock": localRT}, coord2, fm2, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched2.Shutdown(c)
	})
	sched2.SetWorkspaceManager(wsMgr)
	sched2.SetNodeManager(mgr)

	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	sched2.ResumeOutcomeUnknownThreads(ctx)
	waitThreadDone(t, st2, "th-1")
	waitIdle(t, sched2, "th-1")

	th2, err := st2.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th2.Status != "done" {
		t.Fatalf("post-restart takeover did not finish, status=%s", th2.Status)
	}
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 1 {
		t.Fatalf("remote turns = %d, want exactly 1 (single post-restart dispatch)", len(turns))
	}
	deadline = time.Now().Add(3 * time.Second)
	for fm2.countSystem("已自动解除") != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("post-restart recovery notices = %d, want exactly 1", fm2.countSystem("已自动解除"))
		}
		time.Sleep(20 * time.Millisecond)
	}
}
