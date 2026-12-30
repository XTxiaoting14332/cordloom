package scheduler

import (
	"context"
	"testing"
	"time"

	"cordloom/internal/store"
)

// Offline claim-guard regressions: handleNodeOffline scans claimed tasks
// and then writes per task — a re-claim, finish, or status advance landing
// between the scan and the update must never freeze, migrate, or notify
// for the NEW claim. applyNodeOfflineScan replays exactly that stale
// snapshot against mutated rows, deterministically.

// claimTaskForOfflineScan drives id to 'running' on node-a under the
// conn-1 snapshot generation and returns the row a scan would observe.
func claimTaskForOfflineScan(t *testing.T, st *store.Store, graphID, taskID, runID string) store.DagTask {
	t.Helper()
	ctx := context.Background()
	if err := st.MarkDagTaskReady(ctx, graphID, taskID); err != nil {
		t.Fatalf("ready %s: %v", taskID, err)
	}
	snap := `{"id":"node-a","conn_id":"conn-1"}`
	if err := st.ClaimDagTaskNode(ctx, graphID, taskID, "node-a", "test", snap); err != nil {
		t.Fatalf("claim %s: %v", taskID, err)
	}
	if err := st.StartDagTask(ctx, graphID, taskID, runID); err != nil {
		t.Fatalf("start %s: %v", taskID, err)
	}
	tasks, err := st.ListDagTasksForNode(ctx, "node-a")
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	for _, task := range tasks {
		if task.ID == taskID {
			return task
		}
	}
	t.Fatalf("task %s missing from node scan", taskID)
	return store.DagTask{}
}

func offlineScanOf(t *testing.T, st *store.Store, ids ...string) []store.DagTask {
	t.Helper()
	tasks, err := st.ListDagTasksForNode(context.Background(), "node-a")
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	want := make(map[string]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	var out []store.DagTask
	for _, task := range tasks {
		if want[task.ID] {
			out = append(out, task)
		}
	}
	return out
}

// A task re-claimed on the node's NEW connection between the scan and
// the update keeps its new claim: the stale snapshot's requeue, park,
// and freeze writes all miss — task, run, and thread stay untouched and
// no false notice is sent.
func TestNodeOfflineScanSkipsTaskReclaimedOnNewConn(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))
	fm, _ := sched.getMessenger().(*fakeMessenger)

	seedDagGraph(t, st, "th-1", "g-reclaim", "planner",
		dagTask("t1", "planner", "规划者", "read", "x"),
		dagTask("t2", "planner", "规划者", "write", "x"),
	)
	// t1 scanned while 'assigned' on conn-1; t2 scanned while 'running'.
	for _, id := range []string{"t1", "t2"} {
		if err := st.MarkDagTaskReady(ctx, "g-reclaim", id); err != nil {
			t.Fatal(err)
		}
		if err := st.ClaimDagTaskNode(ctx, "g-reclaim", id, "node-a", "test", `{"id":"node-a","conn_id":"conn-1"}`); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.StartDagTask(ctx, "g-reclaim", "t2", "run-t2-old"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{ID: "run-t2-old", ThreadID: "th-1", AgentID: "planner", Status: "running"}); err != nil {
		t.Fatal(err)
	}
	scanned := offlineScanOf(t, st, "t1", "t2")
	if len(scanned) != 2 {
		t.Fatalf("scan returned %d tasks, want 2", len(scanned))
	}

	// Between scan and update: t1 is requeued and re-claimed on conn-2
	// (still 'assigned', never started); t2's claim is recycled through
	// pending and re-claimed on conn-2, then started with a NEW run.
	if err := st.RequeueDagTaskNode(ctx, "g-reclaim", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-reclaim", "t1"); err != nil {
		t.Fatal(err)
	}
	snap2 := `{"id":"node-a","conn_id":"conn-2"}`
	if err := st.ClaimDagTaskNode(ctx, "g-reclaim", "t1", "node-a", "test", snap2); err != nil {
		t.Fatal(err)
	}
	if err := st.PauseDagTaskCheckpoint(ctx, "g-reclaim", "t2", []string{"running"}, `{"phase":"running"}`, "", "", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-reclaim", "t2"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-reclaim", "t2", "node-a", "test", snap2); err != nil {
		t.Fatal(err)
	}
	if err := st.StartDagTask(ctx, "g-reclaim", "t2", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{ID: "run-t2-new", ThreadID: "th-1", AgentID: "planner", Status: "running"}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-reclaim", "t2", "run-t2-new"); err != nil {
		t.Fatal(err)
	}

	sched.applyNodeOfflineScan(ctx, "node-a", "conn-1", scanned)

	tasks := graphTasks(t, st, "g-reclaim")
	// t1: still 'assigned' under the conn-2 claim — not requeued again,
	// not parked for a human.
	if tasks["t1"].Status != "assigned" || tasks["t1"].NodeSnapshot != snap2 || tasks["t1"].MigrateTries != 1 {
		t.Fatalf("re-claimed t1 disturbed: %+v", tasks["t1"])
	}
	// t2: running under the conn-2 claim with its new run — not frozen.
	if tasks["t2"].Status != "running" || tasks["t2"].NodeSnapshot != snap2 || tasks["t2"].RunID != "run-t2-new" {
		t.Fatalf("re-claimed t2 disturbed: %+v", tasks["t2"])
	}
	for _, runID := range []string{"run-t2-old", "run-t2-new"} {
		r, err := st.GetRun(ctx, runID)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status == "outcome_unknown" {
			t.Fatalf("run %s wrongly frozen: %+v", runID, r)
		}
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("thread frozen by stale scan: %s", th.Status)
	}
	if fm != nil && fm.hasSystem("断开连接") {
		t.Fatal("stale scan sent a false disconnect notice")
	}
}

// A task that reached a terminal status between the scan and the update
// is left alone on every path — freeze, park, and requeue all miss.
func TestNodeOfflineScanSkipsCompletedTask(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))
	fm, _ := sched.getMessenger().(*fakeMessenger)

	seedDagGraph(t, st, "th-1", "g-done", "planner",
		dagTask("t-run", "planner", "规划者", "read", "x"),
		dagTask("t-asg", "planner", "规划者", "write", "x"),
	)
	scannedRun := claimTaskForOfflineScan(t, st, "g-done", "t-run", "run-t-run")
	if err := st.CreateRun(ctx, store.Run{ID: "run-t-run", ThreadID: "th-1", AgentID: "planner", Status: "running"}); err != nil {
		t.Fatal(err)
	}
	// t-asg scanned as 'assigned' (write → awaiting_human path).
	if err := st.MarkDagTaskReady(ctx, "g-done", "t-asg"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-done", "t-asg", "node-a", "test", `{"id":"node-a","conn_id":"conn-1"}`); err != nil {
		t.Fatal(err)
	}
	scannedAsg := offlineScanOf(t, st, "t-asg")
	scanned := append([]store.DagTask{scannedRun}, scannedAsg...)

	// Both tasks finish before the stale updates land.
	if err := st.FinishDagTask(ctx, "g-done", "t-run", "succeeded", "ok", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.FinishDagTask(ctx, "g-done", "t-asg", "succeeded", "ok", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateRunStatus(ctx, "run-t-run", "done", 0); err != nil {
		t.Fatal(err)
	}

	sched.applyNodeOfflineScan(ctx, "node-a", "conn-1", scanned)

	tasks := graphTasks(t, st, "g-done")
	if tasks["t-run"].Status != "succeeded" || tasks["t-asg"].Status != "succeeded" {
		t.Fatalf("completed tasks disturbed: %+v / %+v", tasks["t-run"], tasks["t-asg"])
	}
	if r, _ := st.GetRun(ctx, "run-t-run"); r.Status != "done" {
		t.Fatalf("finished run disturbed: %+v", r)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("thread frozen by stale scan: %s", th.Status)
	}
	if fm != nil && fm.hasSystem("断开连接") {
		t.Fatal("stale scan sent a false disconnect notice")
	}
}

// A scanned-'assigned' task that already started on the SAME claim
// (assigned -> running, same node + snapshot) is not parked as
// awaiting_human — it is in-flight on the dead node, so the freeze path
// takes it: outcome_unknown task + frozen run + frozen thread.
func TestNodeOfflineScanFreezesTaskAdvancedToRunning(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))
	fm, _ := sched.getMessenger().(*fakeMessenger)

	// Write task: scanned as 'assigned' → awaiting_human candidate.
	seedDagGraph(t, st, "th-1", "g-drift", "planner",
		dagTask("t1", "planner", "规划者", "write", "x"),
	)
	if err := st.MarkDagTaskReady(ctx, "g-drift", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-drift", "t1", "node-a", "test", `{"id":"node-a","conn_id":"conn-1"}`); err != nil {
		t.Fatal(err)
	}
	scanned := offlineScanOf(t, st, "t1")

	// The lease holder starts the turn before the offline update lands.
	if err := st.StartDagTask(ctx, "g-drift", "t1", "run-t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{ID: "run-t1", ThreadID: "th-1", AgentID: "planner", Status: "running"}); err != nil {
		t.Fatal(err)
	}

	sched.applyNodeOfflineScan(ctx, "node-a", "conn-1", scanned)

	got := graphTasks(t, st, "g-drift")["t1"]
	if got.Status != "outcome_unknown" {
		t.Fatalf("drifted task = %s err=%s, want outcome_unknown (not awaiting_human)", got.Status, got.Error)
	}
	if r, _ := st.GetRun(ctx, "run-t1"); r.Status != "outcome_unknown" {
		t.Fatalf("in-flight run = %s, want outcome_unknown", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	if fm == nil || !fm.hasSystem("断开连接") {
		t.Fatal("expected the disconnect freeze notice")
	}
}

// The happy paths still work through the claim guard: an assigned read
// task migrates to pending, an assigned write task parks for a human,
// and an in_review task freezes with its run.
func TestNodeOfflineScanClaimGuardedHappyPaths(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))

	seedDagGraph(t, st, "th-1", "g-happy", "planner",
		dagTask("rd", "planner", "规划者", "read", "x"),
		dagTask("wr", "planner", "规划者", "write", "x"),
		dagTask("rev", "planner", "规划者", "write", "x"),
	)
	snap := `{"id":"node-a","conn_id":"conn-1"}`
	for _, id := range []string{"rd", "wr", "rev"} {
		if err := st.MarkDagTaskReady(ctx, "g-happy", id); err != nil {
			t.Fatal(err)
		}
		if err := st.ClaimDagTaskNode(ctx, "g-happy", id, "node-a", "test", snap); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.StartDagTask(ctx, "g-happy", "rev", "run-rev"); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkDagTaskInReview(ctx, "g-happy", "rev"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{ID: "run-rev", ThreadID: "th-1", AgentID: "planner", Status: "running"}); err != nil {
		t.Fatal(err)
	}
	scanned := offlineScanOf(t, st, "rd", "wr", "rev")
	if len(scanned) != 3 {
		t.Fatalf("scan returned %d tasks, want 3", len(scanned))
	}

	sched.applyNodeOfflineScan(ctx, "node-a", "conn-1", scanned)

	tasks := graphTasks(t, st, "g-happy")
	if tasks["rd"].Status != "pending" || tasks["rd"].MigrateTries != 1 {
		t.Fatalf("assigned read = %+v, want pending/migrate=1", tasks["rd"])
	}
	if tasks["wr"].Status != "awaiting_human" {
		t.Fatalf("assigned write = %s, want awaiting_human", tasks["wr"].Status)
	}
	if tasks["rev"].Status != "outcome_unknown" {
		t.Fatalf("in_review = %s, want outcome_unknown", tasks["rev"].Status)
	}
	if r, _ := st.GetRun(ctx, "run-rev"); r.Status != "outcome_unknown" {
		t.Fatalf("in_review run = %s, want outcome_unknown", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
}

// A scanned-'assigned' task requeued to pending before the update lands
// is skipped entirely — the migration must not double-count and the row
// must not be parked.
func TestNodeOfflineScanSkipsRequeuedTask(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))

	seedDagGraph(t, st, "th-1", "g-requeue", "planner",
		dagTask("t1", "planner", "规划者", "read", "x"),
	)
	if err := st.MarkDagTaskReady(ctx, "g-requeue", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-requeue", "t1", "node-a", "test", `{"id":"node-a","conn_id":"conn-1"}`); err != nil {
		t.Fatal(err)
	}
	scanned := offlineScanOf(t, st, "t1")

	// Another path already returned the claim to pending.
	if err := st.RequeueDagTaskNode(ctx, "g-requeue", "t1"); err != nil {
		t.Fatal(err)
	}

	sched.applyNodeOfflineScan(ctx, "node-a", "conn-1", scanned)

	got := graphTasks(t, st, "g-requeue")["t1"]
	if got.Status != "pending" || got.MigrateTries != 1 {
		t.Fatalf("requeued task disturbed: %+v (migrate must stay 1, not double-count)", got)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("thread disturbed: %s", th.Status)
	}
}

// Real disconnect end-to-end: an actual worker drop fires the offline
// callback, which freezes the in-flight task, its run, and the thread —
// with the human-visible notice.
func TestHandleNodeOfflineRealDisconnectFreezesClaim(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	rw := f.spawn("w1", "1.0.0", nil)
	exec, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connID := exec.Info().ConnID
	if connID == "" {
		t.Fatal("worker conn id missing")
	}

	seedDagGraph(t, f.st, "th-1", "g-real", "planner",
		dagTask("t1", "planner", "规划者", "read", "真实断线"),
	)
	if err := f.st.MarkDagTaskReady(ctx, "g-real", "t1"); err != nil {
		t.Fatal(err)
	}
	snap := `{"id":"w1","conn_id":"` + connID + `"}`
	if err := f.st.ClaimDagTaskNode(ctx, "g-real", "t1", "w1", "explicit:w1", snap); err != nil {
		t.Fatal(err)
	}
	if err := f.st.StartDagTask(ctx, "g-real", "t1", "run-real"); err != nil {
		t.Fatal(err)
	}
	if err := f.st.CreateRun(ctx, store.Run{ID: "run-real", ThreadID: "th-1", AgentID: "planner", Status: "running"}); err != nil {
		t.Fatal(err)
	}

	f.stop(rw)

	deadline := time.Now().Add(10 * time.Second)
	for {
		got, _ := f.st.GetDagTask(ctx, "g-real", "t1")
		if got.Status == "outcome_unknown" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("task never froze after real disconnect: status=%s", got.Status)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if r, _ := f.st.GetRun(ctx, "run-real"); r.Status != "outcome_unknown" {
		t.Fatalf("run = %s, want outcome_unknown", r.Status)
	}
	if th, _ := f.st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	if !fm.hasSystem("断开连接") {
		t.Fatal("expected the disconnect freeze notice")
	}
}
