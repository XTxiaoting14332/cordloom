package scheduler

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// A worker that replaces its connection under the SAME node id with a
// LOWER advertised max_concurrent must have the new ceiling honoured by
// the slot grant already in flight: acquireSlot reads the cap once per
// pass, so the pass that read conn-A's cap=2 still grants a second slot
// after the swap — accounted against the dead conn id — and only the
// pre-delivery entry check (turnEntryForSlot) keeps it from executing
// under accounting that belongs to the old ceiling. The swap is landed
// deterministically inside acquireSlotEvalHook, after the stale cap read
// but before the slot check, with one slot already occupied so the stale
// snapshot (cap=2 next to the occupier) would have granted.
func TestSerialTurnHonoursNodeCapAfterConnectionSwap(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	if err := f.st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	// Old connection: advertises cap=2. With the Hub limit also at 2 a
	// stale read still sees one free slot next to the occupier — exactly
	// the grant the regression must keep from executing after the cap
	// drops to 1.
	var oldCalls int32
	rtOld := runtime.NewMockRuntime(reportMockHandler(&oldCalls))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connA := execA.Info().ConnID
	if connA == "" {
		t.Fatal("old connection has no conn id")
	}

	// First serial consumer: holds one execution slot until the test
	// releases it, mirroring a turn still in flight on the node.
	f.sched.mu.Lock()
	holder := f.sched.getOrCreateThreadLocked("th-cap-holder")
	f.sched.mu.Unlock()
	holderDone := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, holder, "th-cap-holder", "ag-1", "w1", true)
		holderDone <- err
	}()
	waitSlotCount(t, f.sched, "w1", 1)
	select {
	case err := <-holderDone:
		if err != nil {
			t.Fatalf("holder acquireSlot: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("holder acquireSlot did not return after slot grant")
	}

	if err := f.st.CreateThread(ctx, store.Thread{
		ID: "th-2", ChannelID: "ch-1", DiscordThreadID: "dth-2",
		Title: "cap swap", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		NodeID: "w1", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	// The hook fires inside the turn's FIRST acquireSlot pass — after
	// conn-A's cap=2 was read into maxConc but before the slot check —
	// so the swap lands while the stale snapshot can still grant the
	// second slot next to the occupier.
	var rwB *rollWorker
	var hookErr error
	var newConnID string
	var newCap int
	var newCalls int32
	hookDone := make(chan struct{})
	var once sync.Once
	acquireSlotEvalHook = func() {
		once.Do(func() {
			acquireSlotEvalHook = nil
			defer close(hookDone)
			// Stop the old worker BEFORE the replacement registers: it
			// auto-reconnects with backoff and would otherwise evict the
			// new connection and restore the old cap.
			f.stop(rwA)
			deadline := time.Now().Add(5 * time.Second)
			for {
				if _, err := f.mgr.Get("w1"); err != nil {
					break
				}
				if time.Now().After(deadline) {
					hookErr = errors.New("w1 still registered after old worker stop")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
			rwB = f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
				c.MaxConcurrent = 1
				c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
			})
			deadline = time.Now().Add(5 * time.Second)
			for {
				exec, err := f.mgr.Get("w1")
				if err == nil {
					if info := exec.Info(); info.ConnID != "" && info.ConnID != connA {
						newConnID = info.ConnID
						newCap = info.Capabilities.MaxConcurrent
						return
					}
				}
				if time.Now().After(deadline) {
					hookErr = errors.New("connection was not replaced under a new conn id")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
	defer func() { acquireSlotEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-2", "节点换连接降上限", "m-cap-swap-1"); err != nil {
		t.Fatal(err)
	}

	select {
	case <-hookDone:
	case <-time.After(10 * time.Second):
		t.Fatal("acquireSlotEvalHook never fired for the turn")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	if newConnID == "" || newConnID == connA {
		t.Fatalf("conn id did not change: %q -> %q", connA, newConnID)
	}
	if newCap != 1 {
		t.Fatalf("replacement advertised max_concurrent=%d, want 1", newCap)
	}
	defer func() {
		if rwB != nil {
			f.stop(rwB)
		}
	}()

	// The stale grant bound conn-A, so the pre-delivery entry check hands
	// the slot back and the chain loops: the next pass must read the NEW
	// cap (1) and keep the turn queued — the occupier still holds the
	// only slot.
	deadline := time.Now().Add(5 * time.Second)
	for {
		reason := waitReasonFor(t, f.sched, "th-2")
		runs, _ := f.st.ListRuns(ctx, "th-2", 10)
		if len(runs) > 0 {
			t.Fatalf("second turn executed while occupier still held the slot: %+v", runs[0])
		}
		if strings.Contains(reason, "正在等待同一节点") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("turn never parked on the node cap, waitReason=%q", reason)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Bounded negative window: with the replacement advertising cap=1
	// and the occupier still holding, the new connection must not run
	// the second turn.
	time.Sleep(300 * time.Millisecond)
	runs, err := f.st.ListRuns(ctx, "th-2", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("second turn executed before occupier released: %+v", runs[0])
	}
	if got := atomic.LoadInt32(&newCalls); got != 0 {
		t.Fatalf("new connection RunTurn calls = %d before release, want 0", got)
	}
	if n := activeSlotCount(f.sched, "w1"); n != 1 {
		t.Fatalf("slots on w1 = %d, want 1 (occupier only)", n)
	}

	// Freeing the occupier's slot lets the queued turn run exactly once
	// on the new connection, then hands the slot back.
	f.sched.releaseSlot("w1")
	waitIdle(t, f.sched, "th-2")
	runs, err = f.st.ListRuns(ctx, "th-2", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs after release = %d err=%v, want exactly 1", len(runs), err)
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
	waitSlotCount(t, f.sched, "w1", 0)
}
