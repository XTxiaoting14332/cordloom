package scheduler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// dagNodeWorker bundles a real node.Worker connected to a test Hub
// manager, with controllable advertised runtimes and concurrency cap.
type dagNodeWorker struct {
	id      string
	wsRoot  string
	cancel  context.CancelFunc
	done    chan error
	manager *node.Manager
	server  *httptest.Server
	worker  *node.Worker
}

// startDagNodeWorkers builds a Hub node manager (local node wrapping the
// scheduler's workspace manager + "mock" runtime) plus one real Worker
// per spec, all registered before returning.
func startDagNodeWorkers(t *testing.T, sched *Scheduler, wsMgr *workspace.Manager, localRT runtime.Runtime, specs ...struct {
	id       string
	runtimes map[string]runtime.Runtime
	maxConc  int
}) (*node.Manager, []*dagNodeWorker) {
	t.Helper()
	ctx := context.Background()
	local := node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"mock": localRT})
	mgr := node.NewManager(local, nil, "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	workers := make([]*dagNodeWorker, 0, len(specs))
	for _, spec := range specs {
		wsRoot := filepath.Join(t.TempDir(), "ws-"+spec.id)
		w, err := node.NewWorker(node.WorkerConfig{
			HubURL:          wsURL,
			Token:           "tok",
			NodeID:          spec.id,
			WorkspaceRoot:   wsRoot,
			Runtimes:        spec.runtimes,
			MaxConcurrent:   spec.maxConc,
			ApprovalTimeout: time.Minute,
		})
		if err != nil {
			t.Fatalf("worker %s: %v", spec.id, err)
		}
		wctx, wcancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- w.Run(wctx) }()
		workers = append(workers, &dagNodeWorker{id: spec.id, wsRoot: wsRoot, cancel: wcancel, done: done, manager: mgr, server: srv, worker: w})
	}
	for _, w := range workers {
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, err := mgr.Get(w.id); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("worker %s did not register", w.id)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	sched.SetNodeManager(mgr)
	t.Cleanup(func() {
		for _, w := range workers {
			w.cancel()
			select {
			case <-w.done:
			case <-time.After(3 * time.Second):
			}
			w.worker.Shutdown()
		}
		srv.Close()
		mgr.Shutdown()
	})
	return mgr, workers
}

func seedRemoteAgent(t *testing.T, st *store.Store, id, runtimeID, mode string) {
	t.Helper()
	if err := st.CreateAgent(context.Background(), store.Agent{
		ID: id, Name: id, Runtime: runtimeID, Mode: mode, Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAssignDagTaskNodeThreadBoundDefault(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	agent, err := st.GetAgent(ctx, "planner")
	if err != nil {
		t.Fatal(err)
	}
	task := store.DagTask{ID: "t1", Access: "read"}

	// No node manager: only the synthesized local candidate exists.
	a, err := sched.assignDagTaskNode(ctx, th, task, agent, false)
	if err != nil {
		t.Fatalf("assign: %v", err)
	}
	if a.nodeID != node.LocalNodeID || !strings.HasPrefix(a.reason, "thread_bound:") {
		t.Fatalf("expected thread-bound local assignment, got %+v", a)
	}
	if !strings.Contains(a.snapshot, `"id":"local"`) {
		t.Fatalf("expected capability snapshot, got %q", a.snapshot)
	}
}

func TestAssignDagTaskNodeAutoLeastLoaded(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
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

	th, _ := st.GetThread(ctx, "th-1")
	agent, _ := st.GetAgent(ctx, "remoter")
	task := store.DagTask{ID: "t1", Access: "read", NodeHint: "auto"}

	// Local node lacks remote-mock → auto must pick a worker. Equal load
	// → deterministic lowest node id wins.
	a, err := sched.assignDagTaskNode(ctx, th, task, agent, false)
	if err != nil {
		t.Fatalf("assign: %v", err)
	}
	if a.nodeID != "node-a" {
		t.Fatalf("expected node-a on tie, got %s (%s)", a.nodeID, a.reason)
	}

	// Give node-a an in-flight DAG task → node-b becomes least loaded.
	seedDagGraph(t, st, "th-1", "g-load", "planner",
		dagTask("busy", "remoter", "remoter", "read", "占位"))
	if err := st.MarkDagTaskReady(ctx, "g-load", "busy"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-load", "busy", "node-a", "test", "{}"); err != nil {
		t.Fatal(err)
	}
	a2, err := sched.assignDagTaskNode(ctx, th, task, agent, false)
	if err != nil {
		t.Fatalf("assign2: %v", err)
	}
	if a2.nodeID != "node-b" {
		t.Fatalf("expected load-balanced node-b, got %s (%s)", a2.nodeID, a2.reason)
	}
}

func TestAssignDagTaskNodeExplicitPinAndCapabilityReject(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")

	th, _ := st.GetThread(ctx, "th-1")
	agent, _ := st.GetAgent(ctx, "remoter")

	// Explicit pin to an online capable node.
	a, err := sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t1", Access: "read", NodeHint: "node-b"}, agent, false)
	if err != nil || a.nodeID != "node-b" || !strings.HasPrefix(a.reason, "explicit:") {
		t.Fatalf("explicit pin: %+v err=%v", a, err)
	}

	// Explicit pin to an offline node fails — never silently rerouted.
	if _, err := sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t2", Access: "read", NodeHint: "ghost"}, agent, false); err == nil ||
		!strings.Contains(err.Error(), "not online") {
		t.Fatalf("expected offline rejection, got %v", err)
	}

	// Runtime not advertised on the pinned node → clear capability error.
	planner, _ := st.GetAgent(ctx, "planner")
	if _, err := sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t3", Access: "read", NodeHint: "node-b"}, planner, false); err == nil ||
		!strings.Contains(err.Error(), "cannot run task") {
		t.Fatalf("expected capability rejection, got %v", err)
	}

	// Old-protocol worker (no capability handshake) is excluded: unit
	// level check mirrors what the allocator sees in NodeInfo.
	old := node.NodeInfo{ID: "old", Runtimes: []string{"remote-mock"}, IsLocal: false, ProtocolVersion: 0}
	if err := checkDagNodeCapability(old, store.DagTask{ID: "t4", Access: "read"}, agent, "local"); err == nil ||
		!strings.Contains(err.Error(), "workspace task RPC") {
		t.Fatalf("expected old-worker rejection, got %v", err)
	}

	// Write tasks are pinned to the workspace node even under 'auto'.
	if _, err := sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t5", Access: "write", NodeHint: "node-b"}, agent, false); err == nil ||
		!strings.Contains(err.Error(), "workspace node") {
		t.Fatalf("expected write pin rejection, got %v", err)
	}
}

func TestClaimDagTaskNodeAtomic(t *testing.T) {
	ctx := context.Background()
	st, _, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))
	seedDagGraph(t, st, "th-1", "g-claim", "planner",
		dagTask("t1", "planner", "规划者", "read", "x"))

	if err := st.MarkDagTaskReady(ctx, "g-claim", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-claim", "t1", "node-a", "explicit", `{"id":"node-a"}`); err != nil {
		t.Fatalf("first claim: %v", err)
	}
	// Second claim loses — the guarded UPDATE is the single-claim guarantee.
	if err := st.ClaimDagTaskNode(ctx, "g-claim", "t1", "node-b", "explicit", "{}"); err == nil {
		t.Fatal("second claim should conflict")
	}
	// ready -> running is still allowed from 'assigned' (lease holder starts).
	if err := st.StartDagTask(ctx, "g-claim", "t1", "run-1"); err != nil {
		t.Fatalf("start from assigned: %v", err)
	}
	if err := st.StartDagTask(ctx, "g-claim", "t1", "run-2"); err == nil {
		t.Fatal("double start should conflict")
	}
	// Node outcome only applies to assigned/running — a finished task is untouchable.
	if err := st.FinishDagTask(ctx, "g-claim", "t1", "succeeded", "ok", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskNodeOutcome(ctx, "g-claim", "t1", "outcome_unknown", "late"); err == nil {
		t.Fatal("terminal task must not be resurrected")
	}
	tasks := graphTasks(t, st, "g-claim")
	if tasks["t1"].Status != "succeeded" || tasks["t1"].AssignedNode != "node-a" ||
		tasks["t1"].AssignReason != "explicit" || tasks["t1"].LeaseOwner != "" {
		t.Fatalf("unexpected task row: %+v", tasks["t1"])
	}
}

func TestHandleNodeOfflineOutcomes(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))

	mk := func(id, access string) store.DagTask {
		return dagTask(id, "planner", "规划者", access, "x")
	}
	seedDagGraph(t, st, "th-1", "g-loss", "planner",
		mk("run", "read"), mk("as-read", "read"), mk("as-write", "write"), mk("cap", "read"))
	for _, id := range []string{"run", "as-read", "as-write", "cap"} {
		if err := st.MarkDagTaskReady(ctx, "g-loss", id); err != nil {
			t.Fatal(err)
		}
		if err := st.ClaimDagTaskNode(ctx, "g-loss", id, "node-a", "test", "{}"); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.StartDagTask(ctx, "g-loss", "run", "run-1"); err != nil {
		t.Fatal(err)
	}
	// Push 'cap' to the migration cap: 3 requeue cycles.
	for i := 0; i < 3; i++ {
		if err := st.RequeueDagTaskNode(ctx, "g-loss", "cap"); err != nil {
			t.Fatalf("requeue %d: %v", i, err)
		}
		if err := st.MarkDagTaskReady(ctx, "g-loss", "cap"); err != nil {
			t.Fatal(err)
		}
		if err := st.ClaimDagTaskNode(ctx, "g-loss", "cap", "node-a", "test", "{}"); err != nil {
			t.Fatal(err)
		}
	}

	sched.handleNodeOffline("node-a", "conn-x")

	tasks := graphTasks(t, st, "g-loss")
	if tasks["run"].Status != "outcome_unknown" {
		t.Fatalf("running task = %s, want outcome_unknown", tasks["run"].Status)
	}
	if tasks["as-read"].Status != "pending" || tasks["as-read"].MigrateTries != 1 {
		t.Fatalf("assigned read = %+v, want pending/migrate=1", tasks["as-read"])
	}
	if tasks["as-write"].Status != "awaiting_human" {
		t.Fatalf("assigned write = %s, want awaiting_human", tasks["as-write"].Status)
	}
	if tasks["cap"].Status != "awaiting_human" {
		t.Fatalf("over-cap read = %s, want awaiting_human", tasks["cap"].Status)
	}
}

func TestDagEngineCrossNodeReadTask(t *testing.T) {
	ctx := context.Background()
	turnSeen := make(chan string, 4)
	localRT := newRecRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		return "local-" + agent.Name, nil
	})
	remoteRT := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		turnSeen <- agent.Name
		return "remote-" + agent.Name, nil
	})
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")

	task := dagTask("t1", "remoter", "remoter", "read", "远端分析")
	task.NodeHint = "auto"
	seedDagGraph(t, st, "th-1", "g-xnode", "planner", task)
	sched.launchTaskGraph(ctx, "th-1", "g-xnode")
	waitDagTerminal(t, st, "g-xnode")

	got := graphTasks(t, st, "g-xnode")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s", got.Status, got.Error)
	}
	if got.AssignedNode != "node-b" {
		t.Fatalf("assigned_node = %q, want node-b", got.AssignedNode)
	}
	if !strings.HasPrefix(got.AssignReason, "auto:") || got.NodeSnapshot == "" {
		t.Fatalf("missing assignment audit: reason=%q snap=%q", got.AssignReason, got.NodeSnapshot)
	}
	select {
	case name := <-turnSeen:
		if name != "remoter" {
			t.Fatalf("remote turn agent = %q", name)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("remote worker never saw the turn")
	}
	// The remote turn's reply must be recorded as the task result.
	if !strings.Contains(got.Result, "remote-remoter") {
		t.Fatalf("result = %q, want remote reply", got.Result)
	}
}

func TestDagEngineWriteTaskRejectsForeignNode(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter-w", "remote-mock", "auto")

	// Write task explicitly pinned to a foreign node: branches could
	// never integrate on the workspace node, so assignment must fail
	// loudly instead of executing somewhere wrong.
	task := dagTask("t1", "remoter-w", "remoter-w", "write", "远端写")
	task.NodeHint = "node-b"
	seedDagGraph(t, st, "th-1", "g-wpin", "planner", task)
	sched.launchTaskGraph(ctx, "th-1", "g-wpin")
	waitDagTerminal(t, st, "g-wpin")

	got := graphTasks(t, st, "g-wpin")["t1"]
	if got.Status != "failed" || !strings.Contains(got.Error, "workspace node") {
		t.Fatalf("write pin: status=%s err=%s", got.Status, got.Error)
	}
}

func TestDagEngineNodeDisconnectFreezesRunningTask(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	gate := make(chan struct{})
	var once sync.Once
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(func(tctx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		once.Do(func() { close(started) })
		// Same determinism as the retry test: never respond, so the
		// disconnect is unambiguously outcome_unknown.
		<-gate
		return "done", nil
	})
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter-d", "remote-mock", "plan")

	task := dagTask("t1", "remoter-d", "remoter-d", "read", "断线测试")
	task.NodeHint = "node-b"
	seedDagGraph(t, st, "th-1", "g-disc", "planner", task)
	sched.launchTaskGraph(ctx, "th-1", "g-disc")

	// Wait until the remote turn is actually in flight, then kill the
	// worker — the hub must freeze the task as outcome_unknown.
	<-started
	time.Sleep(100 * time.Millisecond)
	workers[0].cancel()
	select {
	case <-workers[0].done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		g, _ := st.GetTaskGraph(ctx, "g-disc")
		if g.Status != "active" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("graph still active after worker disconnect")
		}
		time.Sleep(50 * time.Millisecond)
	}
	tasks := graphTasks(t, st, "g-disc")
	got := tasks["t1"]
	if got.Status != "outcome_unknown" {
		t.Fatalf("disconnected task = %s err=%s, want outcome_unknown", got.Status, got.Error)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread status = %s, want outcome_unknown", th.Status)
	}
}

// TestDagNodeLoadBalancingParallelism is the serial-vs-distributed
// comparison: with max_concurrent_runs=1 a single node serializes two
// read tasks, while 'auto' spreads them across two workers and they
// overlap in flight.
func TestDagNodeLoadBalancingParallelism(t *testing.T) {
	ctx := context.Background()

	peakTracker := func() (*atomic.Int32, *atomic.Int32, runtime.MockHandler) {
		var inFlight, maxSeen atomic.Int32
		return &inFlight, &maxSeen, func(tctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			n := inFlight.Add(1)
			for {
				o := maxSeen.Load()
				if n <= o || maxSeen.CompareAndSwap(o, n) {
					break
				}
			}
			defer inFlight.Add(-1)
			time.Sleep(80 * time.Millisecond)
			return "ok-" + agent.Name, nil
		}
	}

	// --- Serial baseline: both tasks on the local node, cap = 1. ---
	sInFlight, sMax, serialHandler := peakTracker()
	_ = sInFlight
	localRT := newRecRuntime(serialHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	if err := st.SetSetting(ctx, "max_concurrent_runs", "1"); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-serial", "planner",
		dagTask("s1", "planner", "规划者", "read", "串行A"),
		dagTask("s2", "reviewer", "审查者", "read", "串行B"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-serial")
	waitDagTerminal(t, st, "g-serial")
	if got := sMax.Load(); got != 1 {
		t.Fatalf("serial baseline peak concurrency = %d, want 1", got)
	}

	// --- Distributed: same shape spread over two workers via 'auto'. ---
	_, pMax, parHandler := peakTracker()
	remoteRT := runtime.NewMockRuntime(parHandler)
	startDagNodeWorkers(t, sched, wsMgr, localRT,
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
	seedRemoteAgent(t, st, "remoter-p", "remote-mock", "plan")

	t1 := dagTask("p1", "remoter-p", "remoter-p", "read", "并行A")
	t1.NodeHint = "auto"
	t2 := dagTask("p2", "remoter-p", "remoter-p", "read", "并行B")
	t2.NodeHint = "auto"
	seedDagGraph(t, st, "th-1", "g-par", "planner", t1, t2)
	sched.launchTaskGraph(ctx, "th-1", "g-par")
	waitDagTerminal(t, st, "g-par")

	tasks := graphTasks(t, st, "g-par")
	na, nb := tasks["p1"].AssignedNode, tasks["p2"].AssignedNode
	if na == "" || na == nb {
		t.Fatalf("expected distinct worker assignment, got %q and %q", na, nb)
	}
	if tasks["p1"].Status != "succeeded" || tasks["p2"].Status != "succeeded" {
		t.Fatalf("parallel tasks: %+v / %+v", tasks["p1"], tasks["p2"])
	}
	// Peak concurrency across both workers must reach 2 — proof the
	// two-node spread actually parallelized what one node serialized.
	if got := pMax.Load(); got != 2 {
		t.Fatalf("distributed peak concurrency = %d, want 2", got)
	}
}

// TestHandleNodeOfflineConnectionGeneration proves the connID check: a
// late offline callback for a DEAD connection must not freeze tasks
// claimed on the node's NEW connection, while tasks provably belonging
// to the dead connection (or with unprovable snapshots) still freeze.
func TestHandleNodeOfflineConnectionGeneration(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))

	seedDagGraph(t, st, "th-1", "g-gen", "planner",
		dagTask("old-conn", "planner", "规划者", "read", "x"),
		dagTask("new-conn", "planner", "规划者", "read", "x"),
		dagTask("no-snap", "planner", "规划者", "read", "x"),
	)
	for _, c := range []struct{ id, snap string }{
		{"old-conn", `{"id":"node-a","conn_id":"conn-1"}`},
		{"new-conn", `{"id":"node-a","conn_id":"conn-2"}`},
		{"no-snap", `{}`},
	} {
		if err := st.MarkDagTaskReady(ctx, "g-gen", c.id); err != nil {
			t.Fatal(err)
		}
		if err := st.ClaimDagTaskNode(ctx, "g-gen", c.id, "node-a", "test", c.snap); err != nil {
			t.Fatal(err)
		}
		if err := st.StartDagTask(ctx, "g-gen", c.id, "run-"+c.id); err != nil {
			t.Fatal(err)
		}
	}

	// The conn-1 teardown callback fires LATE — after conn-2 already
	// claimed new work. Only the conn-1 task (and the unprovable one)
	// may freeze; the conn-2 task belongs to a live connection.
	sched.handleNodeOffline("node-a", "conn-1")

	tasks := graphTasks(t, st, "g-gen")
	if tasks["old-conn"].Status != "outcome_unknown" {
		t.Fatalf("conn-1 task = %s, want outcome_unknown", tasks["old-conn"].Status)
	}
	if tasks["new-conn"].Status != "running" {
		t.Fatalf("conn-2 task = %s, want untouched running", tasks["new-conn"].Status)
	}
	if tasks["no-snap"].Status != "outcome_unknown" {
		t.Fatalf("unprovable-snapshot task = %s, want conservative outcome_unknown", tasks["no-snap"].Status)
	}

	// A matching conn-2 teardown DOES freeze the conn-2 task.
	sched.handleNodeOffline("node-a", "conn-2")
	tasks = graphTasks(t, st, "g-gen")
	if tasks["new-conn"].Status != "outcome_unknown" {
		t.Fatalf("conn-2 task after conn-2 teardown = %s, want outcome_unknown", tasks["new-conn"].Status)
	}
}

// TestAssignDagTaskNodeWriteDepsConfineToWorkspace covers the routing
// rule at allocator level: a task whose dependency closure contains a
// write task can never prove a foreign node holds the same result SHAs,
// so 'auto' collapses to the workspace node and an explicit foreign pin
// is rejected outright.
func TestAssignDagTaskNodeWriteDepsConfineToWorkspace(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")

	th, _ := st.GetThread(ctx, "th-1")
	localAgent, _ := st.GetAgent(ctx, "planner")  // runtime mock: local only
	remoteAgent, _ := st.GetAgent(ctx, "remoter") // runtime remote-mock: node-b only

	// hasWriteDeps + auto + local-capable agent → workspace node wins
	// even though a foreign node is online and idle.
	task := store.DagTask{ID: "t1", Access: "read", NodeHint: "auto"}
	a, err := sched.assignDagTaskNode(ctx, th, task, localAgent, true)
	if err != nil {
		t.Fatalf("assign: %v", err)
	}
	if a.nodeID != node.LocalNodeID || !strings.Contains(a.reason, "write_deps") {
		t.Fatalf("write-dep auto = %+v, want workspace node", a)
	}

	// Same task without write deps → 'auto' may pick the foreign node
	// (least-loaded among capable nodes; local lacks remote-mock so the
	// remote agent can only run on node-b).
	a2, err := sched.assignDagTaskNode(ctx, th, task, remoteAgent, false)
	if err != nil {
		t.Fatalf("assign2: %v", err)
	}
	if a2.nodeID != "node-b" {
		t.Fatalf("plain auto = %s, want node-b", a2.nodeID)
	}

	// Explicit foreign pin + write deps → hard reject, even though the
	// node is online and capable for the agent's runtime.
	task.NodeHint = "node-b"
	if _, err := sched.assignDagTaskNode(ctx, th, task, remoteAgent, true); err == nil ||
		!strings.Contains(err.Error(), "write tasks") {
		t.Fatalf("expected write-dep pin rejection, got %v", err)
	}
}

// TestDagEngineWriteDepReadStaysOnWorkspaceNode is the engine-level
// routing proof: among 'auto' tasks, only the one whose dependency
// closure contains a write task is confined to the workspace node — its
// sibling with read-only deps still spreads to a worker.
func TestDagEngineWriteDepReadStaysOnWorkspaceNode(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")

	w := dagTask("w", "executor", "执行者", "write", "产出代码")
	// planner reads w's artifacts → transitive write dep → must stay local.
	r := dagTask("r", "planner", "规划者", "read", "审查产出", "w")
	r.NodeHint = "auto"
	// Independent read with no write deps → free to go remote.
	s := dagTask("s", "remoter", "remoter", "read", "独立分析")
	s.NodeHint = "auto"
	seedDagGraph(t, st, "th-1", "g-wdep", "planner", w, r, s)
	sched.launchTaskGraph(ctx, "th-1", "g-wdep")
	waitDagTerminal(t, st, "g-wdep")

	tasks := graphTasks(t, st, "g-wdep")
	for _, id := range []string{"w", "r", "s"} {
		if tasks[id].Status != "succeeded" {
			t.Fatalf("task %s = %s err=%s", id, tasks[id].Status, tasks[id].Error)
		}
	}
	if tasks["w"].AssignedNode != node.LocalNodeID {
		t.Fatalf("write task node = %q, want local", tasks["w"].AssignedNode)
	}
	if tasks["r"].AssignedNode != node.LocalNodeID {
		t.Fatalf("write-dep read node = %q, want local (reason %q)", tasks["r"].AssignedNode, tasks["r"].AssignReason)
	}
	if tasks["s"].AssignedNode != "node-b" {
		t.Fatalf("independent read node = %q, want node-b", tasks["s"].AssignedNode)
	}
}

// TestNodeReconnectNewConnectionGeneration proves a worker restart gets
// a NEW connID and that claims made on it snapshot the new generation —
// the prerequisite for late-callback safety in handleNodeOffline.
func TestNodeReconnectNewConnectionGeneration(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	mgr, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter", "remote-mock", "plan")

	connIDOf := func() string {
		for _, info := range mgr.ListNodes() {
			if info.ID == "node-b" && info.Online {
				return info.ConnID
			}
		}
		return ""
	}
	first := connIDOf()
	if first == "" {
		t.Fatal("node-b has no conn_id while online")
	}

	// Restart the worker: the hub assigns a fresh connection generation.
	workers[0].cancel()
	select {
	case <-workers[0].done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}
	workers[0].worker.Shutdown()

	wsURL := "ws" + strings.TrimPrefix(workers[0].server.URL, "http")
	w2, err := node.NewWorker(node.WorkerConfig{
		HubURL:          wsURL,
		Token:           "tok",
		NodeID:          "node-b",
		WorkspaceRoot:   filepath.Join(t.TempDir(), "ws-node-b-2"),
		Runtimes:        map[string]runtime.Runtime{"remote-mock": remoteRT},
		MaxConcurrent:   0,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	wctx, wcancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w2.Run(wctx) }()
	defer func() {
		wcancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
		w2.Shutdown()
	}()

	deadline := time.Now().Add(5 * time.Second)
	var second string
	for {
		second = connIDOf()
		if second != "" && second != first {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node-b did not reconnect with a new conn_id (first=%q second=%q)", first, second)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// A claim made now must snapshot the NEW generation.
	th, _ := st.GetThread(ctx, "th-1")
	agent, _ := st.GetAgent(ctx, "remoter")
	task := store.DagTask{ID: "t1", Access: "read", NodeHint: "auto"}
	a, err := sched.assignDagTaskNode(ctx, th, task, agent, false)
	if err != nil {
		t.Fatalf("assign after reconnect: %v", err)
	}
	if a.nodeID != "node-b" {
		t.Fatalf("expected node-b after reconnect, got %s", a.nodeID)
	}
	if !strings.Contains(a.snapshot, `"conn_id":"`+second+`"`) {
		t.Fatalf("snapshot missing new conn generation %q: %s", second, a.snapshot)
	}
}

// TestDagEngineCrossNodeDegradeUsesNodeLocalPath proves the non-git
// cross-node degrade carries the WORKER-LOCAL workspace path: the remote
// runtime must see <worker-root>/th-1, never the hub-local th.WorkspacePath
// (a meaningless path on a foreign node).
func TestDagEngineCrossNodeDegradeUsesNodeLocalPath(t *testing.T) {
	ctx := context.Background()
	pathSeen := make(chan string, 2)
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		pathSeen <- th.WorkspacePath
		return "remote-ok\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter-path", "remote-mock", "plan")

	th, _ := st.GetThread(ctx, "th-1")
	hubWS := th.WorkspacePath

	// th-1's workspace is a plain non-git tempdir → the remote
	// PrepareTaskWorktree reports unsupported and the task degrades to
	// the node-local shared workspace.
	task := dagTask("t1", "remoter-path", "remoter-path", "read", "非git跨节点")
	task.NodeHint = "node-b"
	seedDagGraph(t, st, "th-1", "g-ngpath", "planner", task)
	sched.launchTaskGraph(ctx, "th-1", "g-ngpath")
	waitDagTerminal(t, st, "g-ngpath")

	got := graphTasks(t, st, "g-ngpath")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s", got.Status, got.Error)
	}
	var seen string
	select {
	case seen = <-pathSeen:
	case <-time.After(3 * time.Second):
		t.Fatal("remote worker never saw the turn")
	}
	want := filepath.Join(workers[0].wsRoot, "th-1")
	if seen != want {
		t.Fatalf("remote turn workspace = %q, want node-local %q (hub path was %q)", seen, want, hubWS)
	}
	if seen == hubWS {
		t.Fatal("remote turn received the hub-local workspace path")
	}
}

// TestDagEngineCrossNodeProbeFailureRefusesDegrade covers the inconclusive
// base-SHA probe: when the workspace-node probe cannot reach a verdict
// (workspace path unreachable), a cross-node task must fail explicitly —
// degrading could silently run against a tree that is not confirmed
// non-git.
func TestDagEngineCrossNodeProbeFailureRefusesDegrade(t *testing.T) {
	ctx := context.Background()
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter-pf", "remote-mock", "plan")

	// A thread whose workspace path does not exist: `git rev-parse HEAD`
	// cannot even start on the workspace node → probe is inconclusive.
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-bad", ChannelID: "ch-1", Title: "bad",
		WorkspacePath: missing, WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	task := dagTask("t1", "remoter-pf", "remoter-pf", "read", "探测失败")
	task.NodeHint = "node-b"
	seedDagGraph(t, st, "th-bad", "g-probe", "planner", task)
	sched.launchTaskGraph(ctx, "th-bad", "g-probe")
	waitDagTerminal(t, st, "g-probe")

	got := graphTasks(t, st, "g-probe")["t1"]
	if got.Status != "failed" || !strings.Contains(got.Error, "probe inconclusive") {
		t.Fatalf("probe-failure task = %s err=%s, want explicit failure", got.Status, got.Error)
	}
}

// TestDagUnknownRetryRefusedAndConfirmRecovers is the command-level
// regression for DAG-sourced outcome_unknown: the remote agent exists
// only on the (now dead) worker node, so !retry must refuse to replay
// the task as a serial turn on the parent node — no silent fallback to
// the channel default agent. !confirm lifts the guard and a fresh
// dispatch recovers.
func TestDagUnknownRetryRefusedAndConfirmRecovers(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	var once sync.Once
	gate := make(chan struct{})
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(func(tctx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		once.Do(func() { close(started) })
		// Block WITHOUT honoring ctx: the only possible outcome is the
		// connection dropping mid-turn — a ctx-aware return could race
		// the socket close and deliver a normal error response, which
		// the hub would (correctly) record as 'failed' instead of
		// outcome_unknown, making the freeze assertions flaky.
		<-gate
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	fm, _ := sched.getMessenger().(*fakeMessenger)
	if fm == nil {
		t.Fatal("expected fakeMessenger")
	}
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	seedRemoteAgent(t, st, "remoter-unk", "remote-mock", "plan")

	task := dagTask("t1", "remoter-unk", "remoter-unk", "read", "断线未知")
	task.NodeHint = "node-b"
	seedDagGraph(t, st, "th-1", "g-unk", "planner", task)
	sched.launchTaskGraph(ctx, "th-1", "g-unk")

	<-started
	time.Sleep(100 * time.Millisecond)
	workers[0].cancel()
	select {
	case <-workers[0].done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		th, _ := st.GetThread(ctx, "th-1")
		if th.Status == "outcome_unknown" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("thread never froze, status=%s", th.Status)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// !retry must refuse: the run belongs to graph work whose agent,
	// goal and workspace cannot be reconstructed as a serial turn.
	err := sched.RetryUnknownThread(ctx, "th-1")
	if !errors.Is(err, errDagRetryUnsupported) {
		t.Fatalf("retry = %v, want errDagRetryUnsupported", err)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("refused retry unlocked thread: %s", th.Status)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "!retry", ""); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("任务图子任务") {
		t.Fatal("expected !retry refusal explaining the DAG origin")
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("command retry unlocked thread: %s", th.Status)
	}
	// No auto-replay: the frozen task and run stay untouched.
	unk := graphTasks(t, st, "g-unk")["t1"]
	if unk.Status != "outcome_unknown" {
		t.Fatalf("frozen task moved to %s", unk.Status)
	}
	runs, _ := st.ListRuns(ctx, "th-1", 10)
	for _, r := range runs {
		if r.Status != "outcome_unknown" {
			t.Fatalf("unknown run auto-resolved to %s", r.Status)
		}
	}

	// !confirm marks the unknown run handled and lifts the guard.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!confirm", ""); err != nil {
		t.Fatal(err)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("expected open after !confirm, got %s", th.Status)
	}
	for _, r := range runs {
		rr, _ := st.GetRun(ctx, r.ID)
		if rr.Status != "confirmed_done" {
			t.Fatalf("run %s = %s after confirm", r.ID, rr.Status)
		}
	}
	// The frozen graph task is NOT resurrected — recovery means a fresh
	// dispatch, not replaying the uncertain task.
	if got := graphTasks(t, st, "g-unk")["t1"]; got.Status != "outcome_unknown" {
		t.Fatalf("confirm resurrected frozen task to %s", got.Status)
	}

	// Reconnect a worker under the same node id and re-dispatch: the
	// remote-only agent runs again on its own node.
	localRT2 := newRecRuntime(reportHandler)
	remoteRT2 := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "recovered\n```action\n{\"action\":\"report\"}\n```", nil
	})
	startDagNodeWorkers(t, sched, wsMgr, localRT2,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT2}},
	)
	task2 := dagTask("t2", "remoter-unk", "remoter-unk", "read", "恢复后重派")
	task2.NodeHint = "auto"
	seedDagGraph(t, st, "th-1", "g-unk2", "planner", task2)
	sched.launchTaskGraph(ctx, "th-1", "g-unk2")
	g2 := waitDagTerminal(t, st, "g-unk2")
	if g2.Status != "done" {
		tasks := graphTasks(t, st, "g-unk2")
		t.Fatalf("redispatch graph = %q t2=%s(%s)", g2.Status, tasks["t2"].Status, tasks["t2"].Error)
	}
	if got := graphTasks(t, st, "g-unk2")["t2"]; got.AssignedNode != "node-b" || got.Status != "succeeded" {
		t.Fatalf("redispatched task = %+v", got)
	}
}

// TestDagUnknownRetryRefusedWithoutRunRow covers node loss that froze a
// DAG task BEFORE its run row existed: the thread is guarded with no
// outcome_unknown run to peek, so !retry must still recognize the DAG
// origin and refuse, while !confirm remains the recovery path.
func TestDagUnknownRetryRefusedWithoutRunRow(t *testing.T) {
	ctx := context.Background()
	handler := func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return okActionReply, nil
	}
	st, sched, fm, _, _ := setupHardeningTest(t, handler)

	// Simulate the post-loss state: task claimed by a vanished node,
	// frozen outcome_unknown before executeTask could CreateRun.
	seedDagGraph(t, st, "th-1", "g-norun", "planner",
		dagTask("t1", "planner", "规划者", "read", "未建run即失联"),
	)
	if err := st.MarkDagTaskReady(ctx, "g-norun", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-norun", "t1", "node-b", "explicit:node-b", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskNodeOutcome(ctx, "g-norun", "t1", "outcome_unknown", "node lost"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateThreadStatus(ctx, "th-1", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}

	// No unknown run exists — the old code returned ErrNoUnknownOutcome
	// and the command claimed "无需重试", which is wrong guidance for a
	// frozen DAG task.
	err := sched.RetryUnknownThread(ctx, "th-1")
	if !errors.Is(err, errDagRetryUnsupported) {
		t.Fatalf("retry = %v, want errDagRetryUnsupported", err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "!retry", ""); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("任务图子任务") {
		t.Fatal("expected !retry refusal for run-less DAG freeze")
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("thread unlocked by refused retry: %s", th.Status)
	}
	if got := runCount(t, st, "th-1"); got != 0 {
		t.Fatalf("retry created %d runs for a run-less DAG freeze", got)
	}

	// !confirm still resolves the guard (no run rows to flip).
	if err := sched.HandleHumanMessage(ctx, "th-1", "!confirm", ""); err != nil {
		t.Fatal(err)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("expected open after !confirm, got %s", th.Status)
	}
	if got := graphTasks(t, st, "g-norun")["t1"]; got.Status != "outcome_unknown" {
		t.Fatalf("confirm changed frozen task to %s", got.Status)
	}
}

// TestDagEngineCrossNodeProbeFailRemoteGitZeroCalls is the regression for
// the pre-call base gate: the parent workspace's git probe is
// inconclusive (path unreachable) while the REMOTE node would happily
// prepare a real git worktree from the channel repo — without the gate,
// PrepareTaskWorktree would resolve an empty BaseSHA to the remote
// HEAD and run the wrong version. The task must fail before any remote
// side effect: zero runtime calls, no remote workspace created.
func TestDagEngineCrossNodeProbeFailRemoteGitZeroCalls(t *testing.T) {
	ctx := context.Background()
	repo, _ := gitRepoForDagTest(t)
	var remoteCalls atomic.Int32
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		remoteCalls.Add(1)
		return "remote-ok\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	// Channel carries a real git repo so the remote workspace WOULD be
	// a valid git worktree — the exact trap the gate must prevent.
	if err := st.CreateChannel(ctx, store.Channel{
		ID: "ch-git", DiscordChannelID: "dc-git", Name: "git",
		RepoPath: repo, DefaultAgentID: "planner", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-gx", ChannelID: "ch-git", Title: "gx",
		WorkspacePath: missing, WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	seedRemoteAgent(t, st, "remoter-gx", "remote-mock", "plan")

	task := dagTask("t1", "remoter-gx", "remoter-gx", "read", "远端git父探测失败")
	task.NodeHint = "node-b"
	seedDagGraph(t, st, "th-gx", "g-gx", "planner", task)
	sched.launchTaskGraph(ctx, "th-gx", "g-gx")
	waitDagTerminal(t, st, "g-gx")

	got := graphTasks(t, st, "g-gx")["t1"]
	if got.Status != "failed" || !strings.Contains(got.Error, "probe inconclusive") {
		t.Fatalf("task = %s err=%s, want explicit probe-inconclusive failure", got.Status, got.Error)
	}
	if n := remoteCalls.Load(); n != 0 {
		t.Fatalf("remote runtime called %d times — wrong-version worktree may have run", n)
	}
	// No remote workspace side effects either: nodeWorkspace runs after
	// the gate, so the worker's PrepareWorkspace was never invoked.
	if _, err := os.Stat(filepath.Join(workers[0].wsRoot, "th-gx")); !os.IsNotExist(err) {
		t.Fatalf("remote workspace was prepared despite probe failure: %v", err)
	}
}

// TestDagEngineCrossNodeGitBaseConsistency proves the happy path of the
// same gate: a real git repo on both sides yields a confirmed base SHA,
// the remote task worktree is created AT that commit (not remote HEAD),
// and a second graph for the same thread reuses the prepared node
// workspace idempotently.
func TestDagEngineCrossNodeGitBaseConsistency(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")
	pathSeen := make(chan string, 4)
	localRT := newRecRuntime(reportHandler)
	remoteRT := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		pathSeen <- th.WorkspacePath
		return "remote-ok\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": localRT})
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-b", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)
	if err := st.CreateChannel(ctx, store.Channel{
		ID: "ch-git2", DiscordChannelID: "dc-git2", Name: "git2",
		RepoPath: repo, DefaultAgentID: "planner", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-gy", ChannelID: "ch-git2", Title: "gy",
		WorkspacePath: repo, WorkspaceType: "dir", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	seedRemoteAgent(t, st, "remoter-gy", "remote-mock", "plan")

	// Two tasks in one graph: the second exercises repeated node
	// workspace preparation (nodeWS cache + Manager.Prepare reuse).
	t1 := dagTask("t1", "remoter-gy", "remoter-gy", "read", "基准一致A")
	t1.NodeHint = "node-b"
	t2 := dagTask("t2", "remoter-gy", "remoter-gy", "read", "基准一致B")
	t2.NodeHint = "node-b"
	seedDagGraph(t, st, "th-gy", "g-gy", "planner", t1, t2)
	sched.launchTaskGraph(ctx, "th-gy", "g-gy")
	waitDagTerminal(t, st, "g-gy")

	tasks := graphTasks(t, st, "g-gy")
	for _, id := range []string{"t1", "t2"} {
		task := tasks[id]
		if task.Status != "succeeded" {
			t.Fatalf("task %s = %s err=%s", id, task.Status, task.Error)
		}
		if task.BaseSHA != baseSHA {
			t.Fatalf("task %s base_sha = %q, want pinned %q — remote HEAD must not be used", id, task.BaseSHA, baseSHA)
		}
		if !strings.HasPrefix(task.WorkspacePath, workers[0].wsRoot) {
			t.Fatalf("task %s workspace %q not under worker root %q", id, task.WorkspacePath, workers[0].wsRoot)
		}
	}
	// Every remote turn ran inside a node-local task worktree.
	for i := 0; i < 2; i++ {
		select {
		case seen := <-pathSeen:
			if !strings.HasPrefix(seen, workers[0].wsRoot) || seen == repo {
				t.Fatalf("remote turn workspace = %q, want node-local task worktree", seen)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("remote worker missing a turn")
		}
	}

	// A second graph for the same thread must reuse the prepared node
	// workspace (Manager.Prepare idempotent reuse) and still pin base.
	t3 := dagTask("t3", "remoter-gy", "remoter-gy", "read", "二次图复用")
	t3.NodeHint = "node-b"
	seedDagGraph(t, st, "th-gy", "g-gy2", "planner", t3)
	sched.launchTaskGraph(ctx, "th-gy", "g-gy2")
	waitDagTerminal(t, st, "g-gy2")
	if got := graphTasks(t, st, "g-gy2")["t3"]; got.Status != "succeeded" || got.BaseSHA != baseSHA {
		t.Fatalf("second graph task = %+v", got)
	}
}
