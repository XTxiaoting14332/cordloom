package scheduler

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// wedgedEnsureRuntime simulates a remote worker that accepted
// runtime.ensure_session but never replies: EnsureSession blocks until the
// caller's context ends. This is the hang that pinned DAG engines forever —
// the engine could not drain, so the thread stayed "dag_active" and every
// pause/resume/stop/dispatch attempt timed out ("退不出来").
type wedgedEnsureRuntime struct {
	runtime.Runtime
	hang         atomic.Bool
	ensureCalls  atomic.Int32
	ensureCalled chan struct{}
}

func newWedgedEnsureRuntime(inner runtime.Runtime) *wedgedEnsureRuntime {
	return &wedgedEnsureRuntime{Runtime: inner, ensureCalled: make(chan struct{}, 8)}
}

func (r *wedgedEnsureRuntime) EnsureSession(ctx context.Context, a store.Agent, th store.Thread, init string) (string, error) {
	r.ensureCalls.Add(1)
	select {
	case r.ensureCalled <- struct{}{}:
	default:
	}
	if r.hang.Load() {
		<-ctx.Done()
		return "", ctx.Err()
	}
	return r.Runtime.EnsureSession(ctx, a, th, init)
}

func (r *wedgedEnsureRuntime) waitEnsure(t *testing.T) {
	t.Helper()
	select {
	case <-r.ensureCalled:
	case <-time.After(5 * time.Second):
		t.Fatal("EnsureSession was never invoked")
	}
}

func waitEngineGone(t *testing.T, sched *Scheduler, threadID string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for sched.dagEngineFor(threadID) != nil {
		if time.Now().After(deadline) {
			t.Fatalf("dag engine for %s still registered after 10s", threadID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A task stuck inside EnsureSession must not prevent hard pause from
// draining the engine: the ensure call is aborted, the task checkpoints,
// the engine unregisters, and !resume can later finish the graph.
func TestDagPauseDrainsEngineStuckInSessionEnsure(t *testing.T) {
	ctx := context.Background()
	rt := newWedgedEnsureRuntime(newRecRuntime(nil))
	rt.hang.Store(true)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		AutoReport: true,
		Tasks:      []BoardTaskInput{{ID: "a", Agent: "executor", Goal: "wedged-ensure"}},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}
	rt.waitEnsure(t)

	pauseStart := time.Now()
	if _, err := sched.PauseTaskGraph(ctx, "th-1", "drain test"); err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}
	if elapsed := time.Since(pauseStart); elapsed > dagEngineDrainTimeout {
		t.Fatalf("pause drain took %v, engine did not exit promptly", elapsed)
	}
	waitEngineGone(t, sched, "th-1")

	g, err := st.GetTaskGraph(ctx, res.GraphID)
	if err != nil || g.Status != "paused" {
		t.Fatalf("graph = %+v err=%v, want paused", g, err)
	}
	tasks := graphTasks(t, st, res.GraphID)
	if tasks["a"].Status != "pending" {
		t.Fatalf("task a = %q, want pending checkpoint after pause", tasks["a"].Status)
	}

	// Resume with a healthy runtime: the graph must converge to done.
	rt.hang.Store(false)
	if _, err := sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagSettled(t, sched, st, "th-1", res.GraphID)
	if finalG.Status != "done" {
		t.Fatalf("final graph = %+v, want done", finalG)
	}
}

// !stop must also drain an engine whose task is wedged in EnsureSession:
// the graph is cancelled and the engine unregisters instead of leaking
// the "dag_active" protection forever.
func TestDagStopDrainsEngineStuckInSessionEnsure(t *testing.T) {
	ctx := context.Background()
	rt := newWedgedEnsureRuntime(newRecRuntime(nil))
	rt.hang.Store(true)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		Tasks: []BoardTaskInput{{ID: "a", Agent: "executor", Goal: "wedged-ensure-stop"}},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}
	rt.waitEnsure(t)

	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("StopThread reported nothing to stop")
	}
	waitEngineGone(t, sched, "th-1")

	deadline := time.Now().Add(10 * time.Second)
	for {
		g, err := st.GetTaskGraph(ctx, res.GraphID)
		if err == nil && g.Status == "cancelled" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("graph = %+v err=%v, want cancelled", g, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	tasks := graphTasks(t, st, res.GraphID)
	if tasks["a"].Status == "running" || tasks["a"].Status == "assigned" || tasks["a"].Status == "ready" {
		t.Fatalf("task a still live after stop: %q", tasks["a"].Status)
	}
}

// During normal running (no pause/stop) a wedged EnsureSession is bounded
// by the per-turn timeout budget, so the task fails and the graph
// converges instead of occupying the thread indefinitely.
func TestDagSessionEnsureHonorsTurnTimeout(t *testing.T) {
	ctx := context.Background()
	rt := newWedgedEnsureRuntime(newRecRuntime(nil))
	rt.hang.Store(true)
	st, sched, _ := setupContextLayerTest(t, rt)
	sched.turnTimeout = 80 * time.Millisecond

	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		Tasks: []BoardTaskInput{{ID: "a", Agent: "executor", Goal: "wedged-ensure-timeout"}},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}
	rt.waitEnsure(t)

	// Let the 80ms ensure timeout fire, then heal the runtime so any
	// follow-up serial turn (aggregate/chain) is not wedged too.
	time.Sleep(300 * time.Millisecond)
	rt.hang.Store(false)

	finalG := waitDagSettled(t, sched, st, "th-1", res.GraphID)
	if finalG.Status != "failed" {
		t.Fatalf("final graph = %+v, want failed", finalG)
	}
	tasks := graphTasks(t, st, res.GraphID)
	if tasks["a"].Status != "failed" {
		t.Fatalf("task a = %q, want failed", tasks["a"].Status)
	}
	if !strings.Contains(tasks["a"].Error, "ensure session") {
		t.Fatalf("task error = %q, want ensure session failure", tasks["a"].Error)
	}
	waitEngineGone(t, sched, "th-1")
}
