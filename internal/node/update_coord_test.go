package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// stubUpdater is a test WorkerUpdater: it reports a fixed status and
// records coordination frames, optionally emitting canned events.
type stubUpdater struct {
	mu      sync.Mutex
	status  NodeUpdateInfo
	coords  []UpdateCoordPayload
	onCoord func(ctx context.Context, coord UpdateCoordPayload, report func(phase, detail string))
}

func (s *stubUpdater) Status() NodeUpdateInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

func (s *stubUpdater) setStatus(st NodeUpdateInfo) {
	s.mu.Lock()
	s.status = st
	s.mu.Unlock()
}

func (s *stubUpdater) OnCoord(ctx context.Context, coord UpdateCoordPayload, report func(phase, detail string)) {
	s.mu.Lock()
	s.coords = append(s.coords, coord)
	onCoord := s.onCoord
	s.mu.Unlock()
	if onCoord != nil {
		onCoord(ctx, coord, report)
	}
}

func (s *stubUpdater) coordCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.coords)
}

func (s *stubUpdater) lastCoord() UpdateCoordPayload {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.coords) == 0 {
		return UpdateCoordPayload{}
	}
	return s.coords[len(s.coords)-1]
}

// updateCoordFixture is a real Hub WS + Worker pair for update tests.
type updateCoordFixture struct {
	mgr  *Manager
	w    *Worker
	upd  *stubUpdater
	ctx  context.Context
	stop context.CancelFunc
}

func newUpdateCoordFixture(t *testing.T, version string, upd WorkerUpdater) *updateCoordFixture {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())

	st, err := store.Open(filepath.Join(t.TempDir(), "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.CheckpointAndClose() })

	local := NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{
		"mock": runtime.NewMockRuntime(nil),
	})
	mgr := NewManager(local, approval.NewCoordinator(st, nil), "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	f := &updateCoordFixture{mgr: mgr, ctx: ctx, stop: cancel}
	f.upd, _ = upd.(*stubUpdater)
	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok",
		NodeID:        "w1",
		WorkspaceRoot: t.TempDir(),
		Version:       version,
		Updater:       upd,
		Runtimes:      map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.w = w

	t.Cleanup(func() {
		cancel()
		w.Shutdown()
		mgr.Shutdown()
		srv.Close()
	})
	go func() { _ = w.Run(ctx) }()
	return f
}

func (f *updateCoordFixture) waitOnline(t *testing.T) NodeInfo {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, info := range f.mgr.ListNodes() {
			if info.ID == "w1" && info.Online {
				return info
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("worker w1 never came online")
	return NodeInfo{}
}

func (f *updateCoordFixture) remoteNode(t *testing.T) *RemoteNode {
	t.Helper()
	exec, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatalf("get worker: %v", err)
	}
	rn, ok := exec.(*RemoteNode)
	if !ok {
		t.Fatalf("executor is %T, want *RemoteNode", exec)
	}
	return rn
}

func TestWorkerHelloReportsVersionAndUpdateStatus(t *testing.T) {
	upd := &stubUpdater{status: NodeUpdateInfo{Enabled: true}}
	f := newUpdateCoordFixture(t, "1.2.3", upd)

	info := f.waitOnline(t)
	if info.Version != "1.2.3" {
		t.Fatalf("hello version = %q, want 1.2.3", info.Version)
	}
	if !info.Update.Capable || !info.Update.Enabled {
		t.Fatalf("hello update = %+v, want capable+enabled", info.Update)
	}
}

func TestUpdateCoordHoldReleaseAndCheck(t *testing.T) {
	upd := &stubUpdater{
		status: NodeUpdateInfo{Enabled: true},
		onCoord: func(ctx context.Context, coord UpdateCoordPayload, report func(string, string)) {
			report(UpdatePhaseReady, "staged")
		},
	}
	f := newUpdateCoordFixture(t, "1.2.3", upd)
	f.waitOnline(t)
	rn := f.remoteNode(t)

	// Baseline: a normal RPC works.
	var resp any
	if err := rn.call(f.ctx, methodWorkspaceInspect, inspectReq{RepoPath: t.TempDir()}, &resp); err != nil {
		t.Fatalf("pre-hold inspect failed: %v", err)
	}

	// Hold: new work is rejected, but idle_status still answers.
	if err := f.mgr.SendUpdateCoord("w1", UpdateCoordPayload{
		AttemptID: "a1", Action: UpdateCoordHold, Version: "2.0.0",
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		err := rn.call(f.ctx, methodWorkspaceInspect, inspectReq{RepoPath: t.TempDir()}, &resp)
		if err != nil && strings.Contains(err.Error(), "held for a coordinated upgrade") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("held connection still serves work, last err=%v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	st, ok := f.mgr.NodeIdleStatus(f.ctx, "w1")
	if !ok {
		t.Fatal("idle_status unanswered while held")
	}
	if !st.Held {
		t.Fatal("idle_status.Held = false while conn held")
	}

	// Release restores service.
	if err := f.mgr.SendUpdateCoord("w1", UpdateCoordPayload{
		AttemptID: "a1", Action: UpdateCoordRelease,
	}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for {
		if err := rn.call(f.ctx, methodWorkspaceInspect, inspectReq{RepoPath: t.TempDir()}, &resp); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("release did not restore service")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Check delegates to the host updater and events land in NodeInfo.
	if err := f.mgr.SendUpdateCoord("w1", UpdateCoordPayload{
		AttemptID: "a2", Action: UpdateCoordCheck, Version: "2.0.0",
	}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for upd.coordCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if upd.coordCount() != 1 || upd.lastCoord().Action != UpdateCoordCheck || upd.lastCoord().Version != "2.0.0" {
		t.Fatalf("updater coords = %+v, want one check for 2.0.0", upd.coords)
	}
	deadline = time.Now().Add(3 * time.Second)
	for {
		info := rn.Info()
		if info.Update.State == UpdatePhaseReady {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("update_event not reflected, state=%q", info.Update.State)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestWorkerSharedBusyCountsAllConnections(t *testing.T) {
	shared := NewWorkerSharedState()
	w1 := &Worker{cfg: WorkerConfig{Shared: shared}, conns: map[*workerConn]struct{}{}}
	w2 := &Worker{cfg: WorkerConfig{Shared: shared}, conns: map[*workerConn]struct{}{}}
	shared.add(w1)
	shared.add(w2)

	mkConn := func(w *Worker, turns int) *workerConn {
		wc := &workerConn{
			w:        w,
			turns:    map[string]*workerTurn{},
			active:   map[*workerTurn]struct{}{},
			sessTurn: map[string]map[*workerTurn]struct{}{},
			execs:    map[string]context.CancelFunc{},
			execDead: map[string]struct{}{},
			appWait:  map[string]chan approvalRespPayload{},
		}
		for i := 0; i < turns; i++ {
			st := &workerTurn{runID: string(rune('a' + i)), cancel: func() {}, done: make(chan struct{})}
			wc.turns[st.runID] = st
			wc.active[st] = struct{}{}
		}
		wc.execs["e1"] = func() {}
		wc.appWait["ap1"] = make(chan approvalRespPayload, 1)
		return wc
	}
	w1.registerConn(mkConn(w1, 1))
	w2.registerConn(mkConn(w2, 2))

	turns, execs, approvals, _ := shared.Busy()
	if turns != 3 || execs != 2 || approvals != 2 {
		t.Fatalf("shared busy = (%d,%d,%d), want (3,2,2)", turns, execs, approvals)
	}
	if n := w1.InFlightWork(); n != 3 {
		t.Fatalf("w1 InFlightWork = %d, want 3", n)
	}
	if n := w2.InFlightWork(); n != 4 {
		t.Fatalf("w2 InFlightWork = %d, want 4", n)
	}
}

// The process-wide shared hold rejects new work on EVERY connection —
// including ones registered after the gate engaged — which is what lets
// a worker drain all of its hubs before a coordinated install.
func TestSharedHoldRejectsNewWork(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(filepath.Join(t.TempDir(), "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.CheckpointAndClose() })
	local := NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{
		"mock": runtime.NewMockRuntime(nil),
	})
	mgr := NewManager(local, approval.NewCoordinator(st, nil), "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	defer mgr.Shutdown()

	shared := NewWorkerSharedState()
	w, err := NewWorker(WorkerConfig{
		HubURL: wsURL, Token: "tok", NodeID: "w1",
		WorkspaceRoot: t.TempDir(),
		Runtimes:      map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)},
		Version:       "1.0.0",
		Shared:        shared,
		Updater:       &stubUpdater{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Shutdown()
	go func() { _ = w.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := mgr.Get("w1"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker did not register")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Engage the process hold BEFORE any coord frame: every connection
	// must reject new work, and idle_status must report it.
	shared.SetHold(true)
	defer shared.SetHold(false)

	exec, err := mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	rn := exec.(*RemoteNode)
	st2, ok := mgr.NodeIdleStatus(ctx, "w1")
	if !ok {
		t.Fatal("idle_status unanswered")
	}
	if !st2.UpdateHold {
		t.Fatal("idle_status did not report the shared process hold")
	}

	// A work request must be rejected while the shared hold is engaged.
	var resp any
	deadline = time.Now().Add(3 * time.Second)
	for {
		err := rn.call(ctx, methodWorkspaceInspect, inspectReq{RepoPath: t.TempDir()}, &resp)
		if err != nil && strings.Contains(err.Error(), "held for a coordinated upgrade") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("work admitted under shared hold, last err=%v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Lifting the shared hold restores service without any coord frame.
	shared.SetHold(false)
	deadline = time.Now().Add(3 * time.Second)
	for {
		if err := rn.call(ctx, methodWorkspaceInspect, inspectReq{RepoPath: t.TempDir()}, &resp); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("shared hold release did not restore service")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
