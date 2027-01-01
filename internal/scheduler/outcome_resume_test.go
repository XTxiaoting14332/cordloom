package scheduler

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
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

// freezeSerialUnknown puts a thread into the exact state a remote
// disconnect leaves behind: a persisted human trigger, an outcome_unknown
// run and a freeze marker — via the same store call the live freeze
// paths use.
func freezeSerialUnknown(t *testing.T, st *store.Store, threadID, agentID, content string) store.Message {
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
	if err := st.MarkThreadOutcomeUnknown(ctx, threadID); err != nil {
		t.Fatal(err)
	}
	return msg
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
	// real crash produces.
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-REMOTE-LOST")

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
	freezeSerialUnknown(t, st, "th-1", "planner", "TASK-DAG-ORIGIN")

	// Both workers down: nothing may resume.
	stopDagWorker(t, workers[0])
	stopDagWorker(t, workers[1])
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
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-STOPPED")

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
	stopDagWorker(t, workers[0])
	freezeSerialUnknown(t, st, "th-1", "remoter", "TASK-ORIG")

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
