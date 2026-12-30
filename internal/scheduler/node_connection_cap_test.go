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

// A worker reconnect that RAISES its advertised max_concurrent while a
// waiter is parked on the old cap's "full" verdict must not lose the
// reconnect broadcast: acquireSlotBound samples node state outside
// semMu, so the broadcast can rotate semNotify between that read and
// the waiter's channel grab — sleeping on the post-broadcast channel
// would park forever even though a slot just freed up under the new
// cap. The hook lands the whole swap (old conn cap=1 dropped, new conn
// cap=2 registered, its online broadcast delivered) inside that exact
// window. With the holder still occupying one slot the stale read sees
// "full" (1 >= 1); only re-validating the notify generation inside the
// lock lets the waiter re-read cap=2 and take the second slot at once —
// no extra slot release or broadcast follows the swap.
func TestAcquireSlotConnSwapRaisingCapGrantsWithoutExtraWakeup(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	if err := f.st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	var oldCalls int32
	rtOld := runtime.NewMockRuntime(reportMockHandler(&oldCalls))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 1
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connA := execA.Info().ConnID
	if connA == "" {
		t.Fatal("old connection has no conn id")
	}

	// First consumer holds the node's single advertised slot.
	f.sched.mu.Lock()
	holder := f.sched.getOrCreateThreadLocked("th-cap-holder-raise")
	f.sched.mu.Unlock()
	holderDone := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, holder, "th-cap-holder-raise", "ag-1", "w1", true)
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
		Title: "cap raise", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		NodeID: "w1", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	// The hook fires inside the turn's FIRST acquireSlotBound pass —
	// after conn-A's cap=1 was read into maxConc but before the slot
	// check — so the whole reconnect lands while the stale snapshot can
	// still see "full". It returns only once BOTH broadcasts (offline
	// drop + online registration) have rotated semNotify, guaranteeing
	// the waiter grabs the post-broadcast channel.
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
			preSwap := semNotifyChan(f.sched)
			f.stop(rwA)
			waitNodeOffline(t, f, "w1")
			// Wait for the disconnect's own broadcast: it is the next
			// rotation after preSwap, and nothing else broadcasts while
			// the node is down.
			deadlock := time.Now().Add(5 * time.Second)
			for semNotifyChan(f.sched) == preSwap {
				if time.Now().After(deadlock) {
					hookErr = errors.New("offline broadcast never rotated semNotify")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			// Capture the marker BEFORE the replacement registers: the
			// online broadcast is the only rotation that can still come,
			// so observing it afterwards is unambiguous.
			preOnline := semNotifyChan(f.sched)
			rtNew := runtime.NewMockRuntime(reportMockHandler(&newCalls))
			rwB = f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
				c.MaxConcurrent = 2
				c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
			})
			// Wait until the replacement is registered AND its online
			// broadcast has rotated semNotify past preOnline — only then
			// is every wakeup the stale read needed already consumed.
			deadline := time.Now().Add(5 * time.Second)
			for {
				exec, gerr := f.mgr.Get("w1")
				registered := gerr == nil && exec.Info().ConnID != "" && exec.Info().ConnID != connA
				if registered && semNotifyChan(f.sched) != preOnline {
					newConnID = exec.Info().ConnID
					newCap = exec.Info().Capabilities.MaxConcurrent
					return
				}
				if time.Now().After(deadline) {
					hookErr = errors.New("reconnect broadcast never rotated semNotify")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
	defer func() { acquireSlotEvalHook = nil }()

	if err := f.sched.HandleHumanMessage(ctx, "th-2", "节点重连提高并发上限", "m-cap-raise-1"); err != nil {
		t.Fatal(err)
	}

	select {
	case <-hookDone:
	case <-time.After(15 * time.Second):
		t.Fatal("acquireSlotEvalHook never fired for the turn")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	if newConnID == "" || newConnID == connA {
		t.Fatalf("conn id did not change: %q -> %q", connA, newConnID)
	}
	if newCap != 2 {
		t.Fatalf("replacement advertised max_concurrent=%d, want 2", newCap)
	}
	defer func() {
		if rwB != nil {
			f.stop(rwB)
		}
	}()

	// No releaseSlot and no further broadcast happen after the hook:
	// the waiter must notice the generation change inside the lock,
	// re-read cap=2 and take the second slot on the NEW connection.
	waitIdle(t, f.sched, "th-2")
	runs, err := f.st.ListRuns(ctx, "th-2", 10)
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

	// Freeing the holder's slot returns the node to zero outstanding
	// slots — the turn already handed its own back on completion.
	f.sched.releaseSlot("w1")
	waitSlotCount(t, f.sched, "w1", 0)
}

// A waiter parked in the full-slot branch must still honour context
// cancellation: the notify-generation re-check loops back into the
// same select, so a cancelled ctx returns promptly instead of being
// swallowed by the re-evaluation.
func TestAcquireSlotCancelWhileNodeSlotFull(t *testing.T) {
	ctx := context.Background()
	_, sched, _ := setupContextLayerTest(t, runtime.NewMockRuntime(nil))
	if err := sched.store.SetSetting(ctx, "max_concurrent_runs", "1"); err != nil {
		t.Fatal(err)
	}

	// No node manager in this fixture: w1 counts as online and the
	// hub-wide limit of 1 makes the second acquire park in the
	// full-slot wait.
	sched.mu.Lock()
	holder := sched.getOrCreateThreadLocked("th-full-holder")
	waiter := sched.getOrCreateThreadLocked("th-full-waiter")
	sched.mu.Unlock()

	if _, err := sched.acquireSlot(ctx, holder, "th-full-holder", "ag-1", "w1", true); err != nil {
		t.Fatalf("holder acquireSlot: %v", err)
	}
	waiterCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := sched.acquireSlot(waiterCtx, waiter, "th-full-waiter", "ag-1", "w1", true)
		done <- err
	}()

	// Parked on the full slot: prove it is waiting, then cancel.
	deadline := time.Now().Add(3 * time.Second)
	for waitReasonFor(t, sched, "th-full-waiter") == "" {
		if time.Now().After(deadline) {
			t.Fatal("waiter never entered the full-slot wait")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("acquireSlot after cancel = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("acquireSlot did not return after context cancel")
	}
	sched.releaseSlot("w1")
}
