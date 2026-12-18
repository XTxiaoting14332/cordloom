package update

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/activity"
	"cordloom/internal/store"
)

// newIdleTestManager builds a manager with an injected pending payload, a
// controllable clock and a caller-supplied activity probe. The activity
// clock shares the same fake time so Touch() calls from store writes stay
// deterministic; a baseline Touch anchors the idle window at test start.
func newIdleTestManager(t *testing.T, probe ProbeFunc, hooks *SwitchHooks) (*Manager, *time.Time) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	now := time.Now()
	restore := activity.SetNowFuncForTest(func() time.Time { return now })
	t.Cleanup(restore)
	activity.ResetForTest()
	activity.Touch()
	m, err := NewManager(Options{
		Store:          st,
		Dir:            t.TempDir(),
		DefaultEnabled: true,
		Now:            func() time.Time { return now },
		ActivityProbe:  probe,
		Switch:         hooks,
		IdleWindow:     60 * time.Second,
		IdlePoll:       time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.state.Pending = &PendingInfo{Version: "v9.9.9", Path: filepath.Join(t.TempDir(), "bin"), Size: 1}
	m.mu.Unlock()
	return m, &now
}

func eventKinds(t *testing.T, m *Manager) []string {
	t.Helper()
	st := m.Status()
	out := make([]string, 0, len(st.Events))
	for _, e := range st.Events {
		out = append(out, e.Kind)
	}
	return out
}

func countKind(kinds []string, kind string) int {
	n := 0
	for _, k := range kinds {
		if k == kind {
			n++
		}
	}
	return n
}

func TestIdleWindowAccumulatesAndReportsReadyOnce(t *testing.T) {
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, nil)

	m.idleTick(context.Background())
	if got := m.Status().IdleForSec; got != 0 {
		t.Fatalf("idleFor=%d want 0 on first tick", got)
	}
	*now = now.Add(30 * time.Second)
	m.idleTick(context.Background())
	if got := m.Status().IdleForSec; got != 30 {
		t.Fatalf("idleFor=%d want 30", got)
	}
	*now = now.Add(31 * time.Second)
	m.idleTick(context.Background())
	st := m.Status()
	if !st.ReadyToSwitch {
		t.Fatal("ready_to_switch not reported after idle window")
	}
	if countKind(eventKinds(t, m), "ready") != 1 {
		t.Fatalf("ready events=%v want exactly 1", eventKinds(t, m))
	}
	// Further ticks must not re-report readiness for the same payload.
	*now = now.Add(time.Hour)
	m.idleTick(context.Background())
	if countKind(eventKinds(t, m), "ready") != 1 {
		t.Fatal("ready reported more than once for the same pending payload")
	}
}

func TestIdleBusyProbeResetsWindow(t *testing.T) {
	var busy atomic.Bool
	busy.Store(true)
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		if busy.Load() {
			return map[string]int{"running_turns": 2}, nil
		}
		return map[string]int{}, nil
	}, nil)

	m.idleTick(context.Background())
	*now = now.Add(50 * time.Second)
	m.idleTick(context.Background())
	if got := m.Status().IdleForSec; got != 0 {
		t.Fatalf("busy probe must not accumulate idle, got %d", got)
	}
	if st := m.Status(); st.Activity["running_turns"] != 2 {
		t.Fatalf("activity snapshot missing busy counts: %+v", st.Activity)
	}

	busy.Store(false)
	// The finished work's end boundary Touch()es the activity clock —
	// the window restarts from here even though no probe ever saw it.
	activity.Touch()
	m.idleTick(context.Background())
	*now = now.Add(59 * time.Second)
	m.idleTick(context.Background())
	if st := m.Status(); st.ReadyToSwitch {
		t.Fatal("ready reported before full window after busy period")
	}
	*now = now.Add(2 * time.Second)
	m.idleTick(context.Background())
	if !m.Status().ReadyToSwitch {
		t.Fatal("ready not reported after fresh full window")
	}
}

func TestIdleProbeErrorAndNilProbeFailClosed(t *testing.T) {
	// Probe error: treated as busy, never accumulates.
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return nil, errors.New("probe exploded")
	}, nil)
	for i := 0; i < 3; i++ {
		*now = now.Add(time.Hour)
		m.idleTick(context.Background())
	}
	if got := m.Status().IdleForSec; got != 0 {
		t.Fatalf("probe error must fail closed, idleFor=%d", got)
	}
	if m.Status().ReadyToSwitch {
		t.Fatal("ready reported despite probe errors")
	}

	// Nil probe: same fail-closed behavior.
	m2, now2 := newIdleTestManager(t, nil, nil)
	for i := 0; i < 3; i++ {
		*now2 = now2.Add(time.Hour)
		m2.idleTick(context.Background())
	}
	if m2.Status().ReadyToSwitch || m2.Status().IdleForSec != 0 {
		t.Fatal("nil probe must fail closed")
	}
}

func TestIdleDisabledOrNoPendingNeverAccumulates(t *testing.T) {
	// Disabled via DB setting overrides the config default.
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, nil)
	ctx := context.Background()
	if err := m.opts.Store.SetSetting(ctx, settingEnabled, "0"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		*now = now.Add(time.Hour)
		m.idleTick(ctx)
	}
	if m.Status().ReadyToSwitch {
		t.Fatal("ready reported while auto-update disabled")
	}

	// No pending payload: nothing to switch, no accumulation.
	m.mu.Lock()
	m.state.Pending = nil
	m.mu.Unlock()
	if err := m.opts.Store.SetSetting(ctx, settingEnabled, "1"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		*now = now.Add(time.Hour)
		m.idleTick(ctx)
	}
	if m.Status().IdleForSec != 0 {
		t.Fatal("idle accumulated without a pending payload")
	}
}

type drainRecorder struct {
	began atomic.Int32
	ended atomic.Int32
}

func TestAttemptSwitchAbortsWhenBusyAfterDrain(t *testing.T) {
	// Probe is idle until entry protection engages, then reports busy — the
	// switch must abort and release the drain.
	var drained atomic.Bool
	dr := &drainRecorder{}
	switched := atomic.Bool{}
	hooks := &SwitchHooks{
		BeginDrain: func(context.Context) error {
			dr.began.Add(1)
			drained.Store(true)
			return nil
		},
		EndDrain: func() { dr.ended.Add(1) },
		Switch: func(context.Context, PendingInfo) error {
			switched.Store(true)
			return nil
		},
	}
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		if drained.Load() {
			return map[string]int{"unconsumed_threads": 1}, nil
		}
		return map[string]int{}, nil
	}, hooks)

	// First tick starts the window; jump past it and tick again.
	m.idleTick(context.Background())
	*now = now.Add(61 * time.Second)
	m.idleTick(context.Background())

	if switched.Load() {
		t.Fatal("switch invoked despite post-drain busy probe")
	}
	if dr.began.Load() != 1 || dr.ended.Load() != 1 {
		t.Fatalf("drain begin/end = %d/%d want 1/1", dr.began.Load(), dr.ended.Load())
	}
	kinds := eventKinds(t, m)
	if countKind(kinds, "deferred") != 1 {
		t.Fatalf("expected one deferred event, got %v", kinds)
	}
	if m.Status().Pending == nil {
		t.Fatal("pending cleared on aborted switch")
	}
	// The aborted attempt resets the window: the next tick restarts idle.
	if got := m.Status().IdleForSec; got != 0 {
		t.Fatalf("idleFor=%d want 0 after abort", got)
	}
}

func TestAttemptSwitchAbortsWhenDisabledDuringDrain(t *testing.T) {
	dr := &drainRecorder{}
	hooks := &SwitchHooks{
		EndDrain: func() { dr.ended.Add(1) },
		Switch: func(context.Context, PendingInfo) error {
			t.Error("switch invoked after disable during drain")
			return nil
		},
	}
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, hooks)
	// Simulate the user disabling auto-update inside the drain window: the
	// post-drain re-check must catch it.
	hooks.BeginDrain = func(ctx context.Context) error {
		dr.began.Add(1)
		return m.opts.Store.SetSetting(ctx, settingEnabled, "0")
	}

	m.idleTick(context.Background())
	*now = now.Add(61 * time.Second)
	m.idleTick(context.Background())

	if dr.began.Load() != 1 || dr.ended.Load() != 1 {
		t.Fatalf("drain begin/end = %d/%d want 1/1", dr.began.Load(), dr.ended.Load())
	}
	if countKind(eventKinds(t, m), "deferred") != 1 {
		t.Fatalf("expected deferred event, got %v", eventKinds(t, m))
	}
	if m.Status().Pending == nil {
		t.Fatal("pending cleared on aborted switch")
	}
}

func TestAttemptSwitchPendingChangedDuringDrain(t *testing.T) {
	dr := &drainRecorder{}
	hooks := &SwitchHooks{
		EndDrain: func() { dr.ended.Add(1) },
		Switch: func(context.Context, PendingInfo) error {
			t.Error("switch invoked after pending changed during drain")
			return nil
		},
	}
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, hooks)
	hooks.BeginDrain = func(context.Context) error {
		dr.began.Add(1)
		m.mu.Lock()
		m.state.Pending = &PendingInfo{Version: "v10.0.0", Path: "/other", Size: 1}
		m.mu.Unlock()
		return nil
	}

	m.idleTick(context.Background())
	*now = now.Add(61 * time.Second)
	m.idleTick(context.Background())

	if dr.began.Load() != 1 || dr.ended.Load() != 1 {
		t.Fatalf("drain begin/end = %d/%d want 1/1", dr.began.Load(), dr.ended.Load())
	}
	if countKind(eventKinds(t, m), "deferred") != 1 {
		t.Fatalf("expected deferred event, got %v", eventKinds(t, m))
	}
	if m.Status().Pending == nil || m.Status().Pending.Version != "v10.0.0" {
		t.Fatal("pending payload was not preserved")
	}
}

func TestAttemptSwitchSuccessInvokesSwitchAndClearsPending(t *testing.T) {
	dr := &drainRecorder{}
	var got PendingInfo
	switched := make(chan struct{}, 1)
	hooks := &SwitchHooks{
		BeginDrain: func(context.Context) error { dr.began.Add(1); return nil },
		EndDrain:   func() { dr.ended.Add(1) },
		Switch: func(_ context.Context, p PendingInfo) error {
			got = p
			switched <- struct{}{}
			return nil
		},
	}
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, hooks)

	m.idleTick(context.Background())
	*now = now.Add(61 * time.Second)
	m.idleTick(context.Background())

	select {
	case <-switched:
	case <-time.After(2 * time.Second):
		t.Fatal("switch hook not invoked")
	}
	if got.Version != "v9.9.9" {
		t.Fatalf("switch received version %q want v9.9.9", got.Version)
	}
	if m.Status().Pending != nil {
		t.Fatal("pending not cleared after successful switch")
	}
	if countKind(eventKinds(t, m), "switched") != 1 {
		t.Fatalf("expected switched event, got %v", eventKinds(t, m))
	}
	// Drain protection is released even on success so a surviving process
	// does not stay frozen.
	if dr.began.Load() != 1 || dr.ended.Load() != 1 {
		t.Fatalf("drain begin/end = %d/%d want 1/1", dr.began.Load(), dr.ended.Load())
	}
}

func TestAttemptSwitchFailureKeepsPendingAndRecordsError(t *testing.T) {
	dr := &drainRecorder{}
	hooks := &SwitchHooks{
		BeginDrain: func(context.Context) error { dr.began.Add(1); return nil },
		EndDrain:   func() { dr.ended.Add(1) },
		Switch: func(context.Context, PendingInfo) error {
			return errors.New("installer exploded")
		},
	}
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, hooks)

	m.idleTick(context.Background())
	*now = now.Add(61 * time.Second)
	m.idleTick(context.Background())

	st := m.Status()
	if st.Pending == nil {
		t.Fatal("pending cleared on failed switch")
	}
	if st.LastResult != "switch_failed" {
		t.Fatalf("LastResult=%q want switch_failed", st.LastResult)
	}
	if countKind(eventKinds(t, m), "failed") != 1 {
		t.Fatalf("expected failed event, got %v", eventKinds(t, m))
	}
	if dr.ended.Load() != 1 {
		t.Fatal("drain not released after failed switch")
	}
}

func TestAttemptSwitchBeginDrainErrorAborts(t *testing.T) {
	hooks := &SwitchHooks{
		BeginDrain: func(context.Context) error { return errors.New("cannot drain") },
		Switch: func(context.Context, PendingInfo) error {
			t.Error("switch invoked after begin-drain failure")
			return nil
		},
	}
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, hooks)

	m.idleTick(context.Background())
	*now = now.Add(61 * time.Second)
	m.idleTick(context.Background())

	if countKind(eventKinds(t, m), "deferred") != 1 {
		t.Fatalf("expected deferred event, got %v", eventKinds(t, m))
	}
}

// A task that starts and finishes entirely between probe samples must
// still reset the continuous idle window: the activity clock — touched at
// every business boundary — is authoritative, probes only confirm the
// present moment is quiet.
func TestIdleActivityTouchResetsWindowBetweenSamples(t *testing.T) {
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, nil)

	m.idleTick(context.Background())
	*now = now.Add(30 * time.Second)
	m.idleTick(context.Background())
	if got := m.Status().IdleForSec; got != 30 {
		t.Fatalf("idleFor=%d want 30", got)
	}

	// Short task completes between samples: probes stay zero the whole
	// time, but the activity clock saw the work.
	activity.Touch()
	*now = now.Add(30 * time.Second)
	m.idleTick(context.Background())
	if got := m.Status().IdleForSec; got != 30 {
		t.Fatalf("activity touch must restart the window, idleFor=%d want 30", got)
	}
	if m.Status().ReadyToSwitch {
		t.Fatal("ready reported while activity is inside the window")
	}

	*now = now.Add(31 * time.Second)
	m.idleTick(context.Background())
	if !m.Status().ReadyToSwitch {
		t.Fatal("ready not reported after full post-activity window")
	}
}

func TestCombineProbesMergesAndFailsClosed(t *testing.T) {
	combined := CombineProbes(
		func(context.Context) (map[string]int, error) {
			return map[string]int{"a": 1, "b": 0}, nil
		},
		nil,
		func(context.Context) (map[string]int, error) {
			return map[string]int{"a": 2, "c": 3}, nil
		},
	)
	counts, err := combined(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if counts["a"] != 3 || counts["c"] != 3 {
		t.Fatalf("merged counts wrong: %+v", counts)
	}
	if activityBusy(counts) != true {
		t.Fatal("merged counts should be busy")
	}

	bad := CombineProbes(
		func(context.Context) (map[string]int, error) { return map[string]int{"x": 1}, nil },
		func(context.Context) (map[string]int, error) { return nil, errors.New("down") },
	)
	if _, err := bad(context.Background()); err == nil {
		t.Fatal("probe error must propagate")
	}
}

// With no recorded activity at all, the window must still accumulate:
// the first-observation anchor is taken once, not re-anchored every tick.
func TestIdleWindowAccumulatesWithoutAnyActivity(t *testing.T) {
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		return map[string]int{}, nil
	}, nil)
	activity.ResetForTest()

	m.idleTick(context.Background())
	*now = now.Add(30 * time.Second)
	m.idleTick(context.Background())
	if got := m.Status().IdleForSec; got != 30 {
		t.Fatalf("idleFor=%d want 30 (window must accumulate from first observation)", got)
	}
	*now = now.Add(31 * time.Second)
	m.idleTick(context.Background())
	if !m.Status().ReadyToSwitch {
		t.Fatal("ready not reported after full window with zero recorded activity")
	}
}

// After probe errors the daemon cannot confirm idle; recovery must
// re-confirm a FULL continuous window rather than inheriting idle time
// accumulated before the gap.
func TestIdleProbeErrorRecoveryRequiresFullWindow(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	m, now := newIdleTestManager(t, func(context.Context) (map[string]int, error) {
		if fail.Load() {
			return nil, errors.New("probe down")
		}
		return map[string]int{}, nil
	}, nil)

	m.idleTick(context.Background())
	*now = now.Add(30 * time.Second)
	m.idleTick(context.Background())
	if m.Status().ReadyToSwitch {
		t.Fatal("ready reported while probe was failing")
	}

	fail.Store(false)
	*now = now.Add(30 * time.Second)
	m.idleTick(context.Background())
	if m.Status().ReadyToSwitch {
		t.Fatal("ready reported immediately after probe recovery — full window required")
	}
	if got := m.Status().IdleForSec; got != 0 {
		t.Fatalf("idleFor=%d want 0 right after probe recovery", got)
	}
	*now = now.Add(61 * time.Second)
	m.idleTick(context.Background())
	if !m.Status().ReadyToSwitch {
		t.Fatal("ready not reported after full post-recovery window")
	}
}
