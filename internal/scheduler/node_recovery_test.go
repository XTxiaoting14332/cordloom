package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// waitNodeOffline polls until the hub reports nodeID unreachable — the
// worker's disconnect teardown is asynchronous.
func waitNodeOffline(t *testing.T, f *rollFixture, nodeID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := f.mgr.Get(nodeID); err != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %s still online after stop", nodeID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitReasonFor returns the thread's current scheduler waitReason.
func waitReasonFor(t *testing.T, sched *Scheduler, threadID string) string {
	t.Helper()
	sched.mu.Lock()
	defer sched.mu.Unlock()
	if tc := sched.threads[threadID]; tc != nil {
		return tc.waitReason
	}
	return ""
}

// A known-but-offline node defers DAG assignment like a paused node —
// the claim returns to 'pending' and retries — while never-seen nodes
// and offline nodes that cannot serve the task keep failing fast.
func TestAssignDagTaskNodeDefersWhileNodeOffline(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	rw := f.spawn("w1", "1.0.0", nil)

	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	agent, err := f.st.GetAgent(ctx, "planner")
	if err != nil {
		t.Fatal(err)
	}

	// Online baseline: explicit pin assigns normally.
	a, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t0", Access: "read", NodeHint: "w1"}, agent, false)
	if err != nil || a.nodeID != "w1" {
		t.Fatalf("online pin = %+v err=%v", a, err)
	}

	f.stop(rw)
	waitNodeOffline(t, f, "w1")

	// Explicit pin to the known-offline node defers, never fails.
	if _, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t1", Access: "read", NodeHint: "w1"}, agent, false); !errors.Is(err, errNodeOffline) {
		t.Fatalf("offline pin err = %v, want errNodeOffline", err)
	}

	// Thread-bound assignment (hint="") defers the same way.
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t2", Access: "read"}, agent, false); !errors.Is(err, errNodeOffline) {
		t.Fatalf("offline bound err = %v, want errNodeOffline", err)
	}

	// A never-seen node still fails fast — the defer is only for nodes
	// the hub knows and could plausibly see again.
	if _, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t3", Access: "read", NodeHint: "ghost"}, agent, false); err == nil ||
		!strings.Contains(err.Error(), "not online") {
		t.Fatalf("unknown node err = %v, want not-online failure", err)
	}

	// An offline node whose last-known runtimes cannot serve the task
	// fails with the capability reason — deferring could never help.
	seedRemoteAgent(t, f.st, "remoter", "remote-mock", "plan")
	ragent, err := f.st.GetAgent(ctx, "remoter")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t4", Access: "read", NodeHint: "w1"}, ragent, false); err == nil ||
		errors.Is(err, errNodeOffline) || !strings.Contains(err.Error(), "cannot run task") {
		t.Fatalf("incapable offline err = %v, want capability failure", err)
	}

	// Reconnect: assignment succeeds again on the fresh connection.
	rw2 := f.spawn("w1", "1.0.0", nil)
	defer f.stop(rw2)
	a, err = f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t5", Access: "read", NodeHint: "w1"}, agent, false)
	if err != nil || a.nodeID != "w1" {
		t.Fatalf("post-reconnect assign = %+v err=%v", a, err)
	}
}

// A serial turn bound to an offline node parks in acquireSlot instead of
// failing: nothing was delivered, so waiting is side-effect free, and the
// parked chain resumes by itself when the worker reconnects.
func TestSerialTurnWaitsForOfflineNodeAndResumes(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)
	rw := f.spawn("w1", "1.0.0", nil)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	f.stop(rw)
	waitNodeOffline(t, f, "w1")

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "节点离线期间的任务", "m-off-1"); err != nil {
		t.Fatal(err)
	}

	// The chain must park BEFORE any run row exists — the turn was never
	// delivered, so there is nothing whose outcome could be unknown.
	deadline := time.Now().Add(3 * time.Second)
	for {
		runs, _ := f.st.ListRuns(ctx, "th-1", 10)
		if len(runs) > 0 {
			t.Fatalf("run created while node offline: %+v", runs[0])
		}
		if reason := waitReasonFor(t, f.sched, "th-1"); strings.Contains(reason, "离线") {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("turn never entered offline wait, waitReason=%q", reason)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The one-time offline notice reached the messenger.
	notifyDeadline := time.Now().Add(3 * time.Second)
	for !fm.hasSystem("离线") {
		if time.Now().After(notifyDeadline) {
			t.Fatal("no offline wait notice posted")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Reconnect: the parked chain proceeds and the turn completes.
	rw2 := f.spawn("w1", "1.0.0", nil)
	defer f.stop(rw2)
	waitIdle(t, f.sched, "th-1")
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) == 0 {
		t.Fatalf("no run after reconnect: %v", err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("run status after reconnect = %s, want done", runs[0].Status)
	}
}

// A DAG task whose required node is offline defers through the engine's
// claim cycle — it must never be failed for a transient disconnect — and
// completes once the worker is back.
func TestDagEngineDefersTaskWhileNodeOffline(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	rw := f.spawn("w1", "1.0.0", nil)
	task := dagTask("t1", "planner", "规划者", "read", "离线期间等待重连")
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-off", "planner", task)

	f.stop(rw)
	waitNodeOffline(t, f, "w1")

	f.sched.launchTaskGraph(ctx, "th-1", "g-off")

	// While the node is down the task cycles through defer — it must
	// never reach a terminal state.
	time.Sleep(400 * time.Millisecond)
	// The one-time offline notice must arrive exactly once no matter how
	// many defer cycles elapse.
	noticeDeadline := time.Now().Add(3 * time.Second)
	for fm.countSystem("等待执行节点恢复") == 0 {
		if time.Now().After(noticeDeadline) {
			t.Fatal("no offline defer notice posted")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := fm.countSystem("等待执行节点恢复"); n != 1 {
		t.Fatalf("offline defer notices = %d, want exactly 1 across retry cycles", n)
	}
	got := graphTasks(t, f.st, "g-off")["t1"]
	switch got.Status {
	case "failed", "outcome_unknown", "awaiting_human", "succeeded", "cancelled":
		t.Fatalf("task reached terminal state %q while node offline (err=%s)", got.Status, got.Error)
	}
	g, err := f.st.GetTaskGraph(ctx, "g-off")
	if err != nil || g.Status != "active" {
		t.Fatalf("graph = %+v err=%v, want active", g, err)
	}

	// Reconnect: the deferred claim proceeds to success on w1.
	rw2 := f.spawn("w1", "1.0.0", nil)
	defer f.stop(rw2)
	waitDagTerminal(t, f.st, "g-off")
	got = graphTasks(t, f.st, "g-off")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task after reconnect = %s err=%s", got.Status, got.Error)
	}
	if got.AssignedNode != "w1" {
		t.Fatalf("assigned_node = %q, want w1", got.AssignedNode)
	}
}

// activeSlotCount reports the hub-side slot count held on nodeID.
func activeSlotCount(sched *Scheduler, nodeID string) int {
	sched.semMu.Lock()
	defer sched.semMu.Unlock()
	return sched.activeSlotsByNode[node.NormalizeNodeID(nodeID)]
}

// waitSlotCount polls until nodeID holds want execution slots.
func waitSlotCount(t *testing.T, sched *Scheduler, nodeID string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for activeSlotCount(sched, nodeID) != want {
		if time.Now().After(deadline) {
			t.Fatalf("slots on %s = %d, want %d", nodeID, activeSlotCount(sched, nodeID), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A waiter parked while its node is offline must honour the worker's
// advertised max_concurrent once it reconnects: the cap only exists in
// the hello, so acquireSlot has to re-read it after the wait instead of
// relying on the value seen at entry (0 while offline).
func TestAcquireSlotHonoursNodeCapAfterReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newRollFixture(t)
	if err := f.st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}
	rw := f.spawnCapped("w1", "1.0.0", 1)

	f.sched.mu.Lock()
	holder := f.sched.getOrCreateThreadLocked("th-cap-1")
	waiter := f.sched.getOrCreateThreadLocked("th-cap-2")
	f.sched.mu.Unlock()

	// The holder occupies the node's single advertised slot.
	holderDone := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, holder, "th-cap-1", "ag-1", "w1", true)
		holderDone <- err
	}()
	waitSlotCount(t, f.sched, "w1", 1)

	// Kill the worker, then park a second waiter on the offline node.
	f.stop(rw)
	waitNodeOffline(t, f, "w1")
	waiterDone := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, waiter, "th-cap-2", "ag-1", "w1", true)
		waiterDone <- err
	}()
	time.Sleep(200 * time.Millisecond)
	if activeSlotCount(f.sched, "w1") != 1 {
		t.Fatalf("waiter took a slot while node offline: %d", activeSlotCount(f.sched, "w1"))
	}

	// Reconnect with the same cap=1 advertisement while the hub allows 2.
	rw2 := f.spawnCapped("w1", "1.0.0", 1)
	defer f.stop(rw2)

	// The woken waiter must NOT acquire: the node cap (1) still binds
	// below the hub setting (2) and the holder keeps its slot.
	select {
	case err := <-waiterDone:
		t.Fatalf("waiter acquired slot despite node cap=1: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	if n := activeSlotCount(f.sched, "w1"); n != 1 {
		t.Fatalf("slots on w1 = %d, want 1 (holder only)", n)
	}

	// Freeing the holder's slot lets the waiter proceed — proving it
	// was parked on the cap, not stuck on a stale offline flag.
	f.sched.releaseSlot("w1")
	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("waiter acquire after release: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("waiter did not acquire after holder released")
	}
	waitSlotCount(t, f.sched, "w1", 1)
	f.sched.releaseSlot("w1")
	select {
	case <-holderDone:
	case <-time.After(3 * time.Second):
		t.Fatal("holder acquire never returned")
	}
}

// A serial turn parked on an offline node must re-validate its
// thread/agent snapshots after the wait: state that changed meanwhile
// (here the agent is disabled) must stop the turn instead of executing
// on stale data — and the slot must be handed back.
func TestSerialTurnRevalidatesSnapshotsAfterOfflineWait(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)
	rw := f.spawn("w1", "1.0.0", nil)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	f.stop(rw)
	waitNodeOffline(t, f, "w1")

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "离线期间禁用 agent", "m-reval-1"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for !strings.Contains(waitReasonFor(t, f.sched, "th-1"), "离线") {
		if time.Now().After(deadline) {
			t.Fatalf("turn never entered offline wait, waitReason=%q", waitReasonFor(t, f.sched, "th-1"))
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Disable every enabled agent while the turn is parked.
	agents, err := f.st.ListAgents(ctx, true)
	if err != nil || len(agents) == 0 {
		t.Fatalf("list agents: %v", err)
	}
	for _, a := range agents {
		a.Enabled = false
		if err := f.st.UpdateAgent(ctx, a); err != nil {
			t.Fatal(err)
		}
	}

	rw2 := f.spawn("w1", "1.0.0", nil)
	defer f.stop(rw2)

	// The woken turn must refuse to run on the disabled agent.
	notifyDeadline := time.Now().Add(5 * time.Second)
	for !fm.hasSystem("不可用") {
		if time.Now().After(notifyDeadline) {
			t.Fatal("no agent-unavailable notice after reconnect")
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitIdle(t, f.sched, "th-1")
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("turn executed on disabled agent: %+v", runs[0])
	}
	// The execution slot was handed back.
	waitSlotCount(t, f.sched, "w1", 0)
}

// A thread rebound to a different node while its turn waits offline must
// not leak the slot taken on the old worker: once w1 is reachable again
// the chain hands that slot back and re-acquires on w2 with fresh
// snapshots instead of executing against stale node accounting.
func TestSerialTurnRebindsNodeDuringOfflineWait(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	rw1 := f.spawn("w1", "1.0.0", nil)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	f.stop(rw1)
	waitNodeOffline(t, f, "w1")

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "离线期间改绑节点", "m-rebind-1"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for !strings.Contains(waitReasonFor(t, f.sched, "th-1"), "离线") {
		if time.Now().After(deadline) {
			t.Fatalf("turn never entered offline wait, waitReason=%q", waitReasonFor(t, f.sched, "th-1"))
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Rebind the thread to w2 while the turn is parked on w1. w2 is
	// already online, but the parked waiter keeps watching w1 — the
	// chain only notices the rebind once w1 itself is reachable again.
	rw2 := f.spawn("w2", "1.0.0", nil)
	defer f.stop(rw2)
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w2"); err != nil {
		t.Fatal(err)
	}

	// Bring w1 back: the woken waiter must release its w1 slot and move
	// the turn to w2 rather than deliver it on the stale binding.
	rw1b := f.spawn("w1", "1.0.0", nil)
	defer f.stop(rw1b)

	waitIdle(t, f.sched, "th-1")
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) == 0 {
		t.Fatalf("no run after rebind+reconnect: %v", err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("run status = %s, want done", runs[0].Status)
	}
	// Neither node keeps a leaked slot: w1's was handed back on the
	// rebound path and w2's after the turn completed.
	waitSlotCount(t, f.sched, "w1", 0)
	waitSlotCount(t, f.sched, "w2", 0)
}

// When a node reconnects, threads still frozen in outcome_unknown because
// of its disconnect get a reminder — the original freeze notice was posted
// while nobody was watching.
func TestNodeReconnectRemindsOutcomeUnknownThreads(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)
	rw := f.spawn("w1", "1.0.0", nil)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	if err := f.st.UpdateThreadStatus(ctx, "th-1", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}
	// A second frozen thread bound to a different node must not be
	// reminded by w1's reconnect.
	if err := f.st.CreateThread(ctx, store.Thread{
		ID: "th-2", ChannelID: "ch-1", DiscordThreadID: "dth-2",
		Title: "th-2", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		NodeID: "node-y", Status: "outcome_unknown", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	f.stop(rw)
	rw2 := f.spawn("w1", "1.0.0", nil)
	defer f.stop(rw2)

	deadline := time.Now().Add(5 * time.Second)
	for !fm.hasSystem("`w1` 已恢复连接") {
		if time.Now().After(deadline) {
			t.Fatal("no reconnect reminder posted for th-1")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if fm.hasSystem("node-y") {
		t.Fatal("reconnect reminder leaked to a thread bound to another node")
	}
}

// semNotifyChan returns the scheduler's current slot-broadcast channel.
func semNotifyChan(sched *Scheduler) chan struct{} {
	sched.semMu.Lock()
	defer sched.semMu.Unlock()
	return sched.semNotify
}

// A reconnect landing between acquireSlot's hold checks and its
// semNotify grab must not be missed: the broadcast already rotated the
// channel, so sleeping on the fresh one would park until an unrelated
// event. The eval hook lands the reconnect inside that exact window —
// without the post-grab hold re-check the waiter would never wake.
func TestAcquireSlotRechecksHoldWhenReconnectLandsInWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newRollFixture(t)
	rw := f.spawn("w1", "1.0.0", nil)
	f.stop(rw)
	waitNodeOffline(t, f, "w1")
	// Let the offline callbacks finish broadcasting so the hook's
	// rotation wait cannot confuse their notifySlots with the
	// reconnect's.
	time.Sleep(200 * time.Millisecond)

	f.sched.mu.Lock()
	tc := f.sched.getOrCreateThreadLocked("th-reconnect-window")
	f.sched.mu.Unlock()

	var once sync.Once
	var rw2 *rollWorker
	acquireSlotEvalHook = func() {
		once.Do(func() {
			acquireSlotEvalHook = nil
			before := semNotifyChan(f.sched)
			rw2 = f.spawn("w1", "1.0.0", nil)
			// Wait until the reconnect's notifySlots broadcast rotated
			// semNotify: only then does the waiter grab the
			// POST-broadcast channel, reproducing the missed wakeup.
			deadline := time.Now().Add(5 * time.Second)
			for semNotifyChan(f.sched) == before {
				if time.Now().After(deadline) {
					t.Errorf("reconnect broadcast never rotated semNotify")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
	defer func() { acquireSlotEvalHook = nil }()

	done := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, tc, "th-reconnect-window", "ag-1", "w1", true)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("acquireSlot: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("acquireSlot stayed parked after the reconnect broadcast")
	}
	if rw2 != nil {
		defer f.stop(rw2)
	}
	waitSlotCount(t, f.sched, "w1", 1)
	f.sched.releaseSlot("w1")
}

// A node that drops AFTER acquireSlot's online check but BEFORE the
// slot grant must not receive a delivered turn: the grant lands on a
// dead worker, so the post-acquire revalidation hands the slot back and
// the chain re-parks in the offline wait until the worker returns.
func TestSerialTurnWaitsWhenNodeDiesBeforeSlotGrant(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)
	rw := f.spawn("w1", "1.0.0", nil)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	acquireSlotEvalHook = func() {
		once.Do(func() {
			acquireSlotEvalHook = nil
			f.stop(rw)
			// Wait for the manager to drop the dead connection: the
			// slot grant below still lands because the hold checks
			// already ran on the pre-disconnect snapshot.
			deadline := time.Now().Add(5 * time.Second)
			for {
				if _, err := f.mgr.Get("w1"); err != nil {
					return
				}
				if time.Now().After(deadline) {
					t.Errorf("worker w1 still online after stop")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
	defer func() { acquireSlotEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "节点在取槽瞬间掉线", "m-drop-1"); err != nil {
		t.Fatal(err)
	}

	// The turn must park in the offline wait — no run row may exist
	// while the node is down.
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(waitReasonFor(t, f.sched, "th-1"), "离线") {
		if time.Now().After(deadline) {
			t.Fatalf("turn never entered offline wait, waitReason=%q", waitReasonFor(t, f.sched, "th-1"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("turn executed on a dead node: %+v", runs[0])
	}

	// Reconnect: the parked chain resumes and completes.
	rw2 := f.spawn("w1", "1.0.0", nil)
	defer f.stop(rw2)
	waitIdle(t, f.sched, "th-1")
	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) == 0 {
		t.Fatalf("no run after reconnect: %v", err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("run status after reconnect = %s, want done", runs[0].Status)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// 'auto' DAG assignment must defer — not fail — when the only capable
// node is offline, and pick it again after reconnect. The candidate and
// offline-capability views share one node snapshot, so a worker
// reconnecting mid-evaluation cannot fall between them.
func TestAssignDagTaskNodeAutoDefersWhileOnlyNodeOffline(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	// The worker advertises a runtime the local node lacks, so 'auto'
	// can only ever pick w1 — while it is down the task must defer.
	remoteRuntimes := func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"remote-mock": runtime.NewMockRuntime(nil)}
	}
	rw := f.spawnConfig("w1", "1.0.0", remoteRuntimes)

	seedRemoteAgent(t, f.st, "remoter", "remote-mock", "plan")
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	ragent, err := f.st.GetAgent(ctx, "remoter")
	if err != nil {
		t.Fatal(err)
	}
	task := store.DagTask{ID: "t-auto", Access: "read", NodeHint: "auto"}

	// Online baseline: auto picks the bound w1.
	a, err := f.sched.assignDagTaskNode(ctx, th, task, ragent, false)
	if err != nil || a.nodeID != "w1" {
		t.Fatalf("online auto assign = %+v err=%v", a, err)
	}

	f.stop(rw)
	waitNodeOffline(t, f, "w1")

	if _, err := f.sched.assignDagTaskNode(ctx, th, task, ragent, false); !errors.Is(err, errNodeOffline) {
		t.Fatalf("offline auto assign err = %v, want errNodeOffline", err)
	}

	rw2 := f.spawnConfig("w1", "1.0.0", remoteRuntimes)
	defer f.stop(rw2)
	a, err = f.sched.assignDagTaskNode(ctx, th, task, ragent, false)
	if err != nil || a.nodeID != "w1" {
		t.Fatalf("post-reconnect auto assign = %+v err=%v", a, err)
	}
}

// reportMockHandler counts RunTurn invocations and replies with the
// standard mock report action so the turn completes cleanly.
func reportMockHandler(calls *int32) runtime.MockHandler {
	return func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		atomic.AddInt32(calls, 1)
		return fmt.Sprintf("[%s] 已收到任务，Mock 回复完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"Mock 完成\"}\n```", agent.Name), nil
	}
}

// A worker reconnect landing between the slot grant and the delivery
// entry must not move the turn onto the replacement connection under the
// old connection's slot accounting: the entry check proves the ConnID
// changed, hands the slot back and loops, so the turn is re-acquired and
// delivered exactly once on the NEW connection — never on the dead one.
func TestSerialTurnConnReplacedBeforeDeliveryRunsOnceOnNewConn(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	var oldCalls, newCalls int32
	rtOld := runtime.NewMockRuntime(reportMockHandler(&oldCalls))
	rw1 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	var rw2 *rollWorker
	acquireSlotEvalHook = func() {
		once.Do(func() {
			acquireSlotEvalHook = nil
			// Swap the connection generation AFTER this pass already
			// read conn-A's cap but BEFORE the slot grant returns: the
			// grant still binds conn-A, the entry check must reject it.
			f.stop(rw1)
			rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
			rw2 = f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
				c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
			})
		})
	}
	defer func() { acquireSlotEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "连接在投递前被替换", "m-connswap-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, f.sched, "th-1")
	if rw2 != nil {
		defer f.stop(rw2)
	}

	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs = %+v err=%v, want exactly 1", runs, err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("run status = %s, want done", runs[0].Status)
	}
	if got := atomic.LoadInt32(&newCalls); got != 1 {
		t.Fatalf("new connection RunTurn calls = %d, want exactly 1", got)
	}
	if got := atomic.LoadInt32(&oldCalls); got != 0 {
		t.Fatalf("dead connection RunTurn calls = %d, want 0 (nothing delivered pre-disconnect)", got)
	}
	if fm.hasSystem("执行回合失败") || fm.hasSystem("无法执行本回合") {
		t.Fatal("pre-delivery conn swap must recover silently, not fail the turn")
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A node that drops AFTER the slot grant and snapshot revalidation but
// BEFORE the execution entry is resolved must hand the slot back and
// re-park in the offline wait — the turn was never delivered, so waiting
// is side-effect free and the chain resumes on reconnect.
func TestSerialTurnWaitsWhenEntryConfirmsOfflineAfterGrant(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)
	rw := f.spawn("w1", "1.0.0", nil)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	turnEntryEvalHook = func() {
		once.Do(func() {
			turnEntryEvalHook = nil
			f.stop(rw)
			// Wait for the manager to drop the dead connection so the
			// entry resolution below observes a definitive offline.
			deadline := time.Now().Add(5 * time.Second)
			for {
				if _, err := f.mgr.Get("w1"); err != nil {
					return
				}
				if time.Now().After(deadline) {
					t.Errorf("worker w1 still online after stop")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
	defer func() { turnEntryEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "入口确认离线时投递前断线", "m-entryoff-1"); err != nil {
		t.Fatal(err)
	}

	// The chain must re-park in the offline wait — no run row may exist
	// while the node is down, and the turn must not be failed.
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(waitReasonFor(t, f.sched, "th-1"), "离线") {
		if time.Now().After(deadline) {
			t.Fatalf("turn never re-parked in offline wait, waitReason=%q", waitReasonFor(t, f.sched, "th-1"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("turn executed while entry confirmed offline: %+v", runs[0])
	}
	if fm.hasSystem("无法执行本回合") {
		t.Fatal("pre-delivery offline entry must re-park, not fail the turn")
	}

	// Reconnect: the parked chain resumes and completes exactly once.
	rw2 := f.spawn("w1", "1.0.0", nil)
	defer f.stop(rw2)
	waitIdle(t, f.sched, "th-1")
	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs after reconnect = %+v err=%v, want exactly 1", runs, err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("run status after reconnect = %s, want done", runs[0].Status)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A disconnect while the turn request is genuinely in flight is the
// possibly-delivered case: the outcome stays frozen as outcome_unknown,
// the reconnect does NOT auto-replay the turn, and only the human
// !retry/!confirm path can resume it.
func TestSerialTurnInFlightDisconnectStaysOutcomeUnknown(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	started := make(chan struct{})
	var once sync.Once
	blocking := func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		once.Do(func() { close(started) })
		select {
		case <-ctx.Done():
			// The worker shutdown cancels the in-flight turn before its
			// result is observed — report outcome_unknown (like a real
			// runtime missing its result record) so the verdict does not
			// depend on whether this reply beats the socket close. If the
			// reply is lost, the Hub-side in-flight disconnect yields the
			// same outcome_unknown either way.
			return "", fmt.Errorf("%w: %v", runtime.ErrOutcomeUnknown, ctx.Err())
		case <-time.After(30 * time.Second):
			return "", errors.New("test turn never cancelled")
		}
	}
	rtOld := runtime.NewMockRuntime(blocking)
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "投递后断线结果未知", "m-inflight-1"); err != nil {
		t.Fatal(err)
	}
	// Wait until the remote turn is actually executing — proof the
	// run_turn request was delivered before the disconnect.
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("remote turn never started")
	}

	f.stop(rw)
	waitIdle(t, f.sched, "th-1")

	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread status = %s, want outcome_unknown", th.Status)
	}
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs = %+v err=%v, want exactly 1", runs, err)
	}
	if runs[0].Status != "outcome_unknown" {
		t.Fatalf("run status = %s, want outcome_unknown", runs[0].Status)
	}

	// Reconnect: the frozen thread must NOT auto-replay — no new run, no
	// new remote turn — only the reconnect reminder is posted.
	var newCalls int32
	rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
	rw2 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	defer f.stop(rw2)
	deadline := time.Now().Add(5 * time.Second)
	for !fm.hasSystem("已恢复连接") {
		if time.Now().After(deadline) {
			t.Fatal("no reconnect reminder for outcome_unknown thread")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread auto-resumed after reconnect: status=%s", th.Status)
	}
	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("auto-replay created runs = %+v err=%v, want still 1", runs, err)
	}
	if got := atomic.LoadInt32(&newCalls); got != 0 {
		t.Fatalf("new connection RunTurn calls = %d, want 0 (no auto-replay)", got)
	}

	// The human path still works: !retry re-drives the turn once.
	if err := f.sched.RetryUnknownThread(ctx, "th-1"); err != nil {
		t.Fatalf("!retry: %v", err)
	}
	waitIdle(t, f.sched, "th-1")
	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 2 {
		t.Fatalf("runs after !retry = %+v err=%v, want 2", runs, err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("retried run status = %s, want done", runs[0].Status)
	}
	if got := atomic.LoadInt32(&newCalls); got != 1 {
		t.Fatalf("RunTurn calls after !retry = %d, want exactly 1", got)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// stopWorkerAndWaitOffline kills the worker and waits until the hub
// manager fully drops its connection — the deterministic precondition
// for "the next RPC provably never reaches the wire".
func stopWorkerAndWaitOffline(t *testing.T, f *rollFixture, rw *rollWorker, nodeID string) {
	t.Helper()
	f.stop(rw)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := f.mgr.Get(nodeID); err != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker %s still online after stop", nodeID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitOfflineReason polls until the thread's chain reports the offline
// slot wait — the observable proof a requeued turn re-parked instead of
// failing or freezing.
func waitOfflineReason(t *testing.T, f *rollFixture, threadID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(waitReasonFor(t, f.sched, threadID), "离线") {
		if time.Now().After(deadline) {
			t.Fatalf("turn never re-parked in offline wait, waitReason=%q", waitReasonFor(t, f.sched, threadID))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitOfflineWait additionally asserts no run row exists — used where
// the requeued turn never reached run dispatch at all.
func waitOfflineWait(t *testing.T, f *rollFixture, threadID string) {
	t.Helper()
	waitOfflineReason(t, f, threadID)
	runs, err := f.st.ListRuns(context.Background(), threadID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("turn executed while node offline: %+v", runs[0])
	}
}

// A disconnect during session preparation — after the slot was bound to
// the connection generation but before the main RunTurn was dispatched —
// provably delivers nothing: the chain must requeue (release the slot,
// re-read state and the live cap), park in the offline wait, and resume
// exactly once on the reconnected worker.
func TestSerialTurnRequeuesWhenSessionEnsureDisconnects(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	var oldCalls, newCalls int32
	rtOld := runtime.NewMockRuntime(reportMockHandler(&oldCalls))
	rw1 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	sessionPrepareEvalHook = func() {
		once.Do(func() {
			sessionPrepareEvalHook = nil
			stopWorkerAndWaitOffline(t, f, rw1, "w1")
		})
	}
	defer func() { sessionPrepareEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "会话准备期间断线", "m-ensure-off-1"); err != nil {
		t.Fatal(err)
	}

	// The turn was never delivered: it must re-park in the offline wait
	// with no run row, not fail.
	waitOfflineWait(t, f, "th-1")
	if fm.hasSystem("执行回合失败") || fm.hasSystem("无法执行本回合") {
		t.Fatal("pre-delivery session disconnect must requeue, not fail the turn")
	}

	// Reconnect: the requeued chain resumes and completes exactly once.
	rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
	rw2 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	defer f.stop(rw2)
	waitIdle(t, f.sched, "th-1")
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs after reconnect = %+v err=%v, want exactly 1", runs, err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("run status after reconnect = %s, want done", runs[0].Status)
	}
	if got := atomic.LoadInt32(&newCalls); got != 1 {
		t.Fatalf("new connection RunTurn calls = %d, want exactly 1", got)
	}
	if got := atomic.LoadInt32(&oldCalls); got != 0 {
		t.Fatalf("dead connection RunTurn calls = %d, want 0 (turn never sent)", got)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A persisted session whose ResumeSession dies with the connection falls
// through to a rebuild, where EnsureSession hits the same dead worker —
// the whole session-preparation phase is pre-delivery, so the turn still
// requeues and resumes once on the new connection.
func TestSerialTurnRequeuesWhenSessionResumeDisconnects(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	var oldCalls, newCalls int32
	rtOld := runtime.NewMockRuntime(reportMockHandler(&oldCalls))
	rw1 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	// Turn 1 completes on conn-A and persists a resumable session.
	if err := f.sched.HandleHumanMessage(ctx, "th-1", "建立会话", "m-resume-setup-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, f.sched, "th-1")
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 || runs[0].Status != "done" {
		t.Fatalf("setup turn = %+v err=%v, want 1 done run", runs, err)
	}

	// Turn 2 resumes that session; the hook kills conn-A inside
	// ResumeSession — the rebuild's EnsureSession then hits the same
	// dead worker, so the whole preparation phase proves pre-delivery.
	var once sync.Once
	sessionPrepareEvalHook = func() {
		once.Do(func() {
			sessionPrepareEvalHook = nil
			stopWorkerAndWaitOffline(t, f, rw1, "w1")
		})
	}
	defer func() { sessionPrepareEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "恢复会话期间断线", "m-resume-off-1"); err != nil {
		t.Fatal(err)
	}
	// Only the setup run may exist — the disconnected resume attempt
	// must not have dispatched a second run.
	waitOfflineReason(t, f, "th-1")
	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs while parked = %+v err=%v, want only the setup run", runs, err)
	}
	if fm.hasSystem("执行回合失败") {
		t.Fatal("pre-delivery resume disconnect must requeue, not fail the turn")
	}

	rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
	rw2 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	defer f.stop(rw2)
	waitIdle(t, f.sched, "th-1")
	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 2 {
		t.Fatalf("runs after reconnect = %+v err=%v, want 2 (setup + retried)", runs, err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("retried run status = %s, want done", runs[0].Status)
	}
	// conn-A served the setup turn once; the disconnected resume attempt
	// never reached RunTurn, and conn-B delivered the retry exactly once.
	if got := atomic.LoadInt32(&oldCalls); got != 1 {
		t.Fatalf("old connection RunTurn calls = %d, want 1 (setup only)", got)
	}
	if got := atomic.LoadInt32(&newCalls); got != 1 {
		t.Fatalf("new connection RunTurn calls = %d, want exactly 1", got)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The connection closing after session preparation but before the
// run_turn write produces node.ErrTurnNotSent — provably undelivered —
// so the chain requeues: the abandoned attempt leaves a failed (never
// running) run row, the slot is released, and the turn is delivered
// exactly once after reconnect.
func TestSerialTurnRequeuesWhenRunTurnNotSent(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	var oldCalls, newCalls int32
	rtOld := runtime.NewMockRuntime(reportMockHandler(&oldCalls))
	rw1 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	preRunTurnEvalHook = func() {
		once.Do(func() {
			preRunTurnEvalHook = nil
			stopWorkerAndWaitOffline(t, f, rw1, "w1")
		})
	}
	defer func() { preRunTurnEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "真正发送前关闭连接", "m-notsent-1"); err != nil {
		t.Fatal(err)
	}
	// The unsent attempt leaves exactly one failed run row — never a
	// running or done one — while the chain parks for reconnect.
	waitOfflineReason(t, f, "th-1")
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs while parked = %+v err=%v, want only the unsent attempt", runs, err)
	}
	if runs[0].Status != "failed" {
		t.Fatalf("unsent attempt run status = %s, want failed", runs[0].Status)
	}
	if fm.hasSystem("执行回合失败") || fm.hasSystem("执行结果未知") {
		t.Fatal("provably-unsent turn must requeue, not fail or freeze")
	}

	rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
	rw2 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	defer f.stop(rw2)
	waitIdle(t, f.sched, "th-1")

	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 2 {
		t.Fatalf("runs = %+v err=%v, want 2 (unsent attempt + delivered retry)", runs, err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("retried run status = %s, want done", runs[0].Status)
	}
	if runs[1].Status != "failed" {
		t.Fatalf("unsent attempt run status = %s, want failed (never running)", runs[1].Status)
	}
	if got := atomic.LoadInt32(&newCalls); got != 1 {
		t.Fatalf("new connection RunTurn calls = %d, want exactly 1", got)
	}
	if got := atomic.LoadInt32(&oldCalls); got != 0 {
		t.Fatalf("dead connection RunTurn calls = %d, want 0 (request never written)", got)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A conn-caused ErrTurnNotSent verdict must survive the turn-timeout flag:
// when the worker dies AND the deadline fires before the run_turn write,
// the request provably never reached the wire, so the chain requeues and
// delivers exactly once after reconnect — it must not be flattened into a
// plain "turn timeout" failure.
func TestSerialTurnConnCausedNotSentSurvivesTurnTimeout(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	f.sched.turnTimeout = 400 * time.Millisecond
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	var oldCalls, newCalls int32
	rtOld := runtime.NewMockRuntime(reportMockHandler(&oldCalls))
	rw1 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	preRunTurnEvalHook = func() {
		once.Do(func() {
			preRunTurnEvalHook = nil
			// Kill the connection, then keep the turn parked past the
			// deadline: timedOut is already set when RunTurn reports the
			// connection-closed unsent verdict.
			stopWorkerAndWaitOffline(t, f, rw1, "w1")
			time.Sleep(700 * time.Millisecond)
		})
	}
	defer func() { preRunTurnEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "超时与断线同时落在发送前", "m-notsent-timeout-1"); err != nil {
		t.Fatal(err)
	}
	waitOfflineReason(t, f, "th-1")
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs while parked = %+v err=%v, want only the unsent attempt", runs, err)
	}
	if runs[0].Status != "failed" {
		t.Fatalf("unsent attempt run status = %s, want failed", runs[0].Status)
	}
	if fm.hasSystem("执行回合失败") {
		t.Fatal("conn-caused unsent turn must requeue, not fail as timeout")
	}

	rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
	rw2 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	defer f.stop(rw2)
	waitIdle(t, f.sched, "th-1")

	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 2 {
		t.Fatalf("runs = %+v err=%v, want 2 (unsent attempt + delivered retry)", runs, err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("retried run status = %s, want done", runs[0].Status)
	}
	if got := atomic.LoadInt32(&newCalls); got != 1 {
		t.Fatalf("new connection RunTurn calls = %d, want exactly 1", got)
	}
	if got := atomic.LoadInt32(&oldCalls); got != 0 {
		t.Fatalf("dead connection RunTurn calls = %d, want 0 (request never written)", got)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The mirror image: a live connection whose run_turn write is killed by
// the turn's own deadline reports ErrTurnNotSent wrapping the context
// verdict — provably nothing was delivered, but the failure is the turn's
// own timeout and must fail, never requeue into an infinite
// claim→timeout→requeue loop.
func TestSerialTurnDeadlineKilledNotSentFailsNotRequeues(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	f.sched.turnTimeout = 400 * time.Millisecond
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	var calls int32
	rt := runtime.NewMockRuntime(reportMockHandler(&calls))
	rw1 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw1)
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	preRunTurnEvalHook = func() {
		once.Do(func() {
			preRunTurnEvalHook = nil
			// Park inside runRuntimeWithProgress past the deadline while
			// the connection stays alive: the ticker cancels turnCtx, so
			// the pre-send write aborts on the context verdict.
			time.Sleep(700 * time.Millisecond)
		})
	}
	defer func() { preRunTurnEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "仅自身超时杀死发送", "m-notsent-deadline-1"); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		runs, err := f.st.ListRuns(ctx, "th-1", 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) == 1 && runs[0].Status == "failed" {
			if runs[0].ErrorMsg != "turn timeout" {
				t.Fatalf("run error = %q, want turn timeout", runs[0].ErrorMsg)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("turn never failed as timeout: %+v", runs)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// A requeue would dispatch another run on the still-live worker and
	// time out again — the run count must stay at exactly one.
	time.Sleep(1500 * time.Millisecond)
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 {
		t.Fatalf("runs = %+v, want exactly 1 (deadline-killed send must not requeue)", runs)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("worker RunTurn calls = %d, want 0 (request never written)", got)
	}
}

// A context-limit retry whose session rebuild dies before delivery must
// not spend the retry mark: the requeued pass has to observe the same
// pending context_retry state, so the eventual rebuild still carries the
// context-limit note and the retry is not granted a second time.
func TestSerialTurnRequeuePreservesContextRetry(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	var oldCalls, newCalls int32
	// conn-A's turn is delivered and rejected for context size — the
	// safe auto-retry path — after which the worker dies.
	rtOld := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		atomic.AddInt32(&oldCalls, 1)
		return "", errors.New("request context length exceeded")
	})
	rw1 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	// conn-B captures the delivered prompt to prove the rebuild reason.
	var newPrompt atomic.Value
	rtNew := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		atomic.AddInt32(&newCalls, 1)
		newPrompt.Store(prompt)
		return fmt.Sprintf("[%s] 已收到任务，Mock 回复完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"Mock 完成\"}\n```", agent.Name), nil
	})

	// EnsureSession call #1 is the initial turn's session setup; call #2
	// is the context-retry rebuild — kill conn-A inside it so the retry
	// pass requeues with its mark intact.
	var ensureCalls int32
	var once sync.Once
	sessionPrepareEvalHook = func() {
		if atomic.AddInt32(&ensureCalls, 1) != 2 {
			return
		}
		once.Do(func() {
			sessionPrepareEvalHook = nil
			stopWorkerAndWaitOffline(t, f, rw1, "w1")
		})
	}
	defer func() { sessionPrepareEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "上下文超限重试后断线", "m-ctxretry-1"); err != nil {
		t.Fatal(err)
	}

	// The rejected turn's run row exists, but the requeued retry must
	// park in the offline wait without dispatching another run.
	waitOfflineReason(t, f, "th-1")
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs while parked = %+v err=%v, want only the rejected attempt", runs, err)
	}

	rw2 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	defer f.stop(rw2)
	waitIdle(t, f.sched, "th-1")

	prompt, _ := newPrompt.Load().(string)
	if !strings.Contains(prompt, "上下文超限") {
		t.Fatalf("retried turn lost the context-limit rebuild note; prompt:\n%s", prompt)
	}
	// conn-A delivered exactly the rejected turn; the unsent retry
	// attempt never reached RunTurn, and conn-B delivered the rebuild
	// exactly once.
	if got := atomic.LoadInt32(&oldCalls); got != 1 {
		t.Fatalf("old connection RunTurn calls = %d, want 1 (context-limit rejection only)", got)
	}
	if got := atomic.LoadInt32(&newCalls); got != 1 {
		t.Fatalf("new connection RunTurn calls = %d, want exactly 1", got)
	}
	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 2 {
		t.Fatalf("runs = %+v err=%v, want 2 (rejected + retried)", runs, err)
	}
	if runs[0].Status != "done" {
		t.Fatalf("retried run status = %s, want done", runs[0].Status)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A main turn that succeeded must never be replayed because the
// format-repair turn hit a provably-unsent disconnect: the repair
// failure is absorbed by the existing repair_failed path, the chain
// ends, and reconnecting delivers nothing extra.
func TestSerialTurnRepairTurnNotSentDoesNotReplayMain(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	fm := &fakeMessenger{}
	f.sched.SetMessenger(fm)

	var oldCalls int32
	// Main turn replies without an action block (triggers the repair
	// turn); the repair turn is killed before it can be sent.
	rtOld := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		atomic.AddInt32(&oldCalls, 1)
		return fmt.Sprintf("[%s] 收到任务，但没有给出动作块。", agent.Name), nil
	})
	rw1 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}

	// preRunTurnEvalHook fires for the main turn (call 1, no-op) and the
	// repair turn (call 2 — kill conn-A inside it).
	var turnCalls int32
	var once sync.Once
	preRunTurnEvalHook = func() {
		if atomic.AddInt32(&turnCalls, 1) != 2 {
			return
		}
		once.Do(func() {
			preRunTurnEvalHook = nil
			stopWorkerAndWaitOffline(t, f, rw1, "w1")
		})
	}
	defer func() { preRunTurnEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-1", "主回合成功修复回合断线", "m-repair-notsent-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, f.sched, "th-1")

	// conn-A ran the main turn exactly once; the repair request was
	// never written, so its RunTurn count stays at 1.
	if got := atomic.LoadInt32(&oldCalls); got != 1 {
		t.Fatalf("old connection RunTurn calls = %d, want 1 (main only, repair unsent)", got)
	}
	runs, err := f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 2 {
		t.Fatalf("runs = %+v err=%v, want 2 (main + repair attempt)", runs, err)
	}
	if runs[0].Status != "failed" || runs[1].Status != "done" {
		t.Fatalf("run statuses = %s/%s, want failed repair + done main", runs[0].Status, runs[1].Status)
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("unsent repair turn must not freeze the thread")
	}

	// Reconnect: nothing may replay — the chain already ended on the
	// repair_failed path and no turn is pending.
	var newCalls int32
	rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
	rw2 := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	defer f.stop(rw2)
	time.Sleep(400 * time.Millisecond)
	if got := atomic.LoadInt32(&newCalls); got != 0 {
		t.Fatalf("new connection RunTurn calls = %d, want 0 (main turn must not replay)", got)
	}
	runs, err = f.st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) != 2 {
		t.Fatalf("runs after reconnect = %+v err=%v, want still 2", runs, err)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
