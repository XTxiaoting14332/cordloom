package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/update"
	"cordloom/internal/webui"
	"cordloom/internal/workspace"
)

type catchUpStubUpdater struct {
	mu      sync.Mutex
	status  node.NodeUpdateInfo
	onCheck func(coord node.UpdateCoordPayload, report func(string, string))
	checks  atomic.Int32
}

func (s *catchUpStubUpdater) Status() node.NodeUpdateInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

func (s *catchUpStubUpdater) OnCoord(ctx context.Context, coord node.UpdateCoordPayload, report func(string, string)) {
	if coord.Action == node.UpdateCoordCheck {
		s.checks.Add(1)
	}
	s.mu.Lock()
	fn := s.onCheck
	s.mu.Unlock()
	if fn != nil {
		fn(coord, report)
		return
	}
	report(node.UpdatePhaseReady, "staged")
}

type catchUpFixture struct {
	st     *store.Store
	sched  *scheduler.Scheduler
	nm     *node.Manager
	updMgr *update.Manager
	wsURL  string
	ctx    context.Context
	cancel context.CancelFunc
	t      *testing.T
}

func newCatchUpFixture(t *testing.T, defaultEnabled bool) *catchUpFixture {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	wsMgr := workspace.NewManager(filepath.Join(dir, "ws"))
	rts := map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)}
	sched := scheduler.New(st, rts, nil, nil, filepath.Join(dir, "logs"))
	sched.SetWorkspaceManager(wsMgr)
	local := node.NewLocalNode(wsMgr, rts)
	nm := node.NewManager(local, nil, "tok", nil)
	sched.SetNodeManager(nm)
	srv := httptest.NewServer(http.HandlerFunc(nm.HandleWorkerWS))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	updMgr, err := update.NewManager(update.Options{
		Store:              st,
		Dir:                filepath.Join(dir, "updates"),
		Client:             &update.ReleaseClient{BaseURL: "http://127.0.0.1:1", Repo: "o/r"},
		DefaultEnabled:     defaultEnabled,
		DefaultIntervalMin: 30,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		srv.Close()
		nm.Shutdown()
	})
	return &catchUpFixture{
		st:     st,
		sched:  sched,
		nm:     nm,
		updMgr: updMgr,
		wsURL:  wsURL,
		ctx:    ctx,
		cancel: cancel,
		t:      t,
	}
}

func (f *catchUpFixture) spawn(id, ver string, upd node.WorkerUpdater) func() {
	f.t.Helper()
	w, err := node.NewWorker(node.WorkerConfig{
		HubURL:          f.wsURL,
		Token:           "tok",
		NodeID:          id,
		WorkspaceRoot:   filepath.Join(f.t.TempDir(), "ws-"+id),
		Runtimes:        map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)},
		Version:         ver,
		Updater:         upd,
		ApprovalTimeout: time.Minute,
	})
	if err != nil {
		f.t.Fatalf("new worker %s: %v", id, err)
	}
	wctx, wcancel := context.WithCancel(f.ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(wctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := f.nm.Get(id); err == nil {
			break
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("worker %s did not register", id)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return func() {
		wcancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
		w.Shutdown()
	}
}

func TestNodeCatchUpTriggerManualAndCancel(t *testing.T) {
	f := newCatchUpFixture(t, true)
	c := newNodeCatchUpCoordinator(f.sched, f.updMgr, f.st, nil)
	c.rollOpts = scheduler.NodeUpgradeOptions{
		IdleTimeout:    2 * time.Second,
		UpgradeTimeout: 5 * time.Second,
		PollInterval:   20 * time.Millisecond,
	}
	c.targetVersion = func() string { return "v2.0.0" }

	// Dev build rejected.
	c.isDev = func() bool { return true }
	if _, _, err := c.TriggerManual(f.ctx); err == nil {
		t.Fatal("expected error for dev build")
	}

	c.isDev = func() bool { return false }

	// Hub has pending update → rejected.
	pendingPath := filepath.Join(t.TempDir(), "v2.1.0", "cordloom")
	f.updMgr.SetPendingForTest(update.PendingInfo{Version: "v2.1.0", Path: pendingPath})
	if _, _, err := c.TriggerManual(f.ctx); err == nil {
		t.Fatal("expected error when Hub has pending update")
	}
	f.updMgr.CancelPending()

	// No lagging nodes → started=false, no error.
	if n, started, err := c.TriggerManual(f.ctx); err != nil || started || n != 0 {
		t.Fatalf("no lagging nodes: got (%d, %v, %v), want (0, false, nil)", n, started, err)
	}

	// Lagging worker holds inside OnCoord until cancelled.
	entered := make(chan struct{})
	var once sync.Once
	up := &catchUpStubUpdater{
		status: node.NodeUpdateInfo{Enabled: true},
		onCheck: func(coord node.UpdateCoordPayload, report func(string, string)) {
			once.Do(func() { close(entered) })
			report(node.UpdatePhaseReady, "staged")
		},
	}
	stopW := f.spawn("w1", "1.0.0", up)
	defer stopW()

	n, started, err := c.TriggerManual(f.ctx)
	if err != nil || !started || n != 1 {
		t.Fatalf("TriggerManual: got (%d, %v, %v), want (1, true, nil)", n, started, err)
	}

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("catch-up roll never sent check to w1")
	}

	// Second concurrent trigger → ErrNodeRollInProgress.
	if _, _, err := c.TriggerManual(f.ctx); !errors.Is(err, webui.ErrNodeRollInProgress) {
		t.Fatalf("concurrent trigger: got %v, want ErrNodeRollInProgress", err)
	}

	// CancelAndWait aborts the active pass cleanly.
	cancelCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c.CancelAndWait(cancelCtx)

	c.mu.Lock()
	stillRunning := c.running
	c.mu.Unlock()
	if stillRunning {
		t.Fatal("catch-up coordinator still marked running after CancelAndWait")
	}
}

func TestNodeCatchUpRunLoopGates(t *testing.T) {
	// 1. Disabled auto-update → RunLoop skips lagging worker.
	f1 := newCatchUpFixture(t, false)
	up1 := &catchUpStubUpdater{
		status: node.NodeUpdateInfo{Enabled: true},
		onCheck: func(coord node.UpdateCoordPayload, report func(string, string)) {
			report(node.UpdatePhaseDeferred, "drill")
		},
	}
	stop1 := f1.spawn("w1", "1.0.0", up1)
	defer stop1()

	c1 := newNodeCatchUpCoordinator(f1.sched, f1.updMgr, f1.st, nil)
	c1.isDev = func() bool { return false }
	c1.targetVersion = func() string { return "v2.0.0" }
	c1.initialDelay = 15 * time.Millisecond
	c1.baseInterval = 30 * time.Millisecond
	c1.maxBackoff = 120 * time.Millisecond
	c1.rollOpts = scheduler.NodeUpgradeOptions{
		IdleTimeout:    time.Second,
		UpgradeTimeout: time.Second,
		PollInterval:   20 * time.Millisecond,
	}

	ctx1, cancel1 := context.WithCancel(f1.ctx)
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		c1.RunLoop(ctx1)
	}()
	time.Sleep(100 * time.Millisecond)
	cancel1()
	<-done1
	if up1.checks.Load() != 0 {
		t.Fatalf("disabled auto-update must not trigger catch-up, got %d checks", up1.checks.Load())
	}

	// 2. Pending Hub update → RunLoop skips lagging worker.
	f2 := newCatchUpFixture(t, true)
	f2.updMgr.SetPendingForTest(update.PendingInfo{Version: "v2.1.0", Path: filepath.Join(t.TempDir(), "v2.1.0", "cordloom")})
	up2 := &catchUpStubUpdater{
		status: node.NodeUpdateInfo{Enabled: true},
		onCheck: func(coord node.UpdateCoordPayload, report func(string, string)) {
			report(node.UpdatePhaseDeferred, "drill")
		},
	}
	stop2 := f2.spawn("w2", "1.0.0", up2)
	defer stop2()

	c2 := newNodeCatchUpCoordinator(f2.sched, f2.updMgr, f2.st, nil)
	c2.isDev = func() bool { return false }
	c2.targetVersion = func() string { return "v2.0.0" }
	c2.initialDelay = 15 * time.Millisecond
	c2.baseInterval = 30 * time.Millisecond
	c2.maxBackoff = 120 * time.Millisecond
	c2.rollOpts = scheduler.NodeUpgradeOptions{
		IdleTimeout:    time.Second,
		UpgradeTimeout: time.Second,
		PollInterval:   20 * time.Millisecond,
	}

	ctx2, cancel2 := context.WithCancel(f2.ctx)
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		c2.RunLoop(ctx2)
	}()
	time.Sleep(100 * time.Millisecond)
	cancel2()
	<-done2
	if up2.checks.Load() != 0 {
		t.Fatalf("pending hub update must skip catch-up, got %d checks", up2.checks.Load())
	}

	// 3. Enabled + no pending + lagging worker → RunLoop triggers check.
	f3 := newCatchUpFixture(t, true)
	checked := make(chan struct{})
	var once sync.Once
	up3 := &catchUpStubUpdater{
		status: node.NodeUpdateInfo{Enabled: true},
		onCheck: func(coord node.UpdateCoordPayload, report func(string, string)) {
			once.Do(func() { close(checked) })
			report(node.UpdatePhaseDeferred, "drill")
		},
	}
	stop3 := f3.spawn("w3", "1.0.0", up3)
	defer stop3()

	c3 := newNodeCatchUpCoordinator(f3.sched, f3.updMgr, f3.st, nil)
	c3.isDev = func() bool { return false }
	c3.targetVersion = func() string { return "v2.0.0" }
	c3.initialDelay = 15 * time.Millisecond
	c3.baseInterval = 200 * time.Millisecond
	c3.maxBackoff = 500 * time.Millisecond
	c3.rollOpts = scheduler.NodeUpgradeOptions{
		IdleTimeout:    2 * time.Second,
		UpgradeTimeout: 2 * time.Second,
		PollInterval:   20 * time.Millisecond,
	}

	ctx3, cancel3 := context.WithCancel(f3.ctx)
	done3 := make(chan struct{})
	go func() {
		defer close(done3)
		c3.RunLoop(ctx3)
	}()
	select {
	case <-checked:
	case <-time.After(5 * time.Second):
		t.Fatal("RunLoop did not trigger catch-up roll for lagging worker")
	}
	cancel3()
	<-done3
}
