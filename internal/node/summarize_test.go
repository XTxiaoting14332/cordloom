package node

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

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// fakeSummaryRuntime is a runtime.Runtime that also satisfies the private
// summarizer interfaces (Summarize + SummarizeInputBudget +
// SummaryAvailable). summarizeFn, when set, fully controls behavior.
type fakeSummaryRuntime struct {
	fakeWorkerRuntime
	budget      int
	available   bool
	summarizeFn func(ctx context.Context, model, input string, maxRunes int) (string, error)
	calls       atomic.Int64
}

func (f *fakeSummaryRuntime) Summarize(ctx context.Context, model, input string, maxRunes int) (string, error) {
	f.calls.Add(1)
	if f.summarizeFn != nil {
		return f.summarizeFn(ctx, model, input, maxRunes)
	}
	return "summary:" + input, nil
}

func (f *fakeSummaryRuntime) SummarizeInputBudget() int { return f.budget }

func (f *fakeSummaryRuntime) SummaryAvailable() bool { return f.available }

// installFakeCLI puts an executable stub named bin on PATH so the
// installed-CLI check in summaryRuntimeCapable passes for tests.
func installFakeCLI(t *testing.T, bin string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, bin)
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func waitForRemoteExecutor(t *testing.T, mgr *Manager, nodeID string) Executor {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		exec, err := mgr.Get(nodeID)
		if err == nil {
			return exec
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("worker %s failed to register", nodeID)
	return nil
}

// startSummaryWorker spins up a hub + worker pair whose worker serves the
// given runtimes, returning the manager, the remote executor and a cancel
// func for the worker.
func startSummaryWorker(t *testing.T, runtimes map[string]runtime.Runtime) (*Manager, Executor, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())

	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.CheckpointAndClose() })

	coord := approval.NewCoordinator(st, nil)
	local := NewLocalNode(workspace.NewManager(filepath.Join(dir, "hub-ws")), map[string]runtime.Runtime{
		"mock": runtime.NewMockRuntime(nil),
	})
	mgr := NewManager(local, coord, "secret-worker-token", nil)
	t.Cleanup(mgr.Shutdown)

	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	t.Cleanup(srv.Close)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "secret-worker-token",
		NodeID:        "sum-node",
		NodeName:      "Sum Node",
		WorkspaceRoot: filepath.Join(dir, "worker-ws"),
	})
	if err != nil {
		t.Fatal(err)
	}
	w.runtimes = runtimes

	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
		}
	})

	return mgr, waitForRemoteExecutor(t, mgr, "sum-node"), cancel
}

func TestSummaryRuntimeDetection(t *testing.T) {
	installFakeCLI(t, "claude")
	installFakeCLI(t, "codex")

	runtimes := map[string]runtime.Runtime{
		"claude": &fakeSummaryRuntime{budget: 5000, available: true},
		"codex":  &fakeSummaryRuntime{budget: 9000, available: false}, // isolation unconfirmed
		"mock":   &fakeSummaryRuntime{budget: 5000, available: true},  // not a CLI id
		"api":    &fakeSummaryRuntime{budget: 5000, available: true},  // not a CLI id
		// claude-id runtime lacking the capability entirely.
		"acp": runtime.NewMockRuntime(nil),
	}
	// "acp" maps to binary "agy" which is not installed; install it too so
	// only the missing capability excludes it.
	installFakeCLI(t, "agy")

	got := detectSummaryRuntimes(runtimes)
	if len(got) != 1 || got["claude"] != 5000 {
		t.Fatalf("unexpected summary runtimes: %+v", got)
	}

	// LocalNode advertises the same map through NodeInfo.
	local := NewLocalNode(workspace.NewManager(t.TempDir()), runtimes)
	info := local.Info()
	if info.SummaryRuntimes["claude"] != 5000 || len(info.SummaryRuntimes) != 1 {
		t.Fatalf("unexpected local SummaryRuntimes: %+v", info.SummaryRuntimes)
	}
}

func TestLocalNodeSummarize(t *testing.T) {
	installFakeCLI(t, "claude")
	rt := &fakeSummaryRuntime{budget: 1000, available: true}
	local := NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{
		"claude": rt,
		"mock":   runtime.NewMockRuntime(nil),
	})

	// mock is not an eligible summarizer runtime.
	if _, err := local.Summarize(context.Background(), "mock", "m", "input", 100); !errors.Is(err, ErrSummaryUnsupported) {
		t.Fatalf("expected ErrSummaryUnsupported for mock, got %v", err)
	}
	// Oversized input rejected against the advertised budget.
	if _, err := local.Summarize(context.Background(), "claude", "m", strings.Repeat("x", 1001), 100); err == nil {
		t.Fatal("expected budget error for oversized input")
	}

	out, err := local.Summarize(context.Background(), "claude", "m", "history", 50)
	if err != nil || out != "summary:history" {
		t.Fatalf("unexpected summarize result: %q err=%v", out, err)
	}
	if rt.calls.Load() != 1 {
		t.Fatalf("expected 1 summarize call, got %d", rt.calls.Load())
	}
}

func TestLocalNodeSummarizeBusyAndCancel(t *testing.T) {
	installFakeCLI(t, "claude")
	release := make(chan struct{})
	rt := &fakeSummaryRuntime{
		budget:    1000,
		available: true,
		summarizeFn: func(ctx context.Context, model, input string, maxRunes int) (string, error) {
			select {
			case <-release:
				return "done", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		},
	}
	local := NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{"claude": rt})

	done := make(chan error, 1)
	go func() {
		_, err := local.Summarize(context.Background(), "claude", "m", "input", 100)
		done <- err
	}()
	// Wait until the task actually occupies the slot.
	deadline := time.Now().Add(2 * time.Second)
	for !local.summaryBusy.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := local.Summarize(context.Background(), "claude", "m", "input2", 100); !errors.Is(err, ErrSummaryBusy) {
		t.Fatalf("expected ErrSummaryBusy, got %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("summarize failed: %v", err)
	}
}

func TestRemoteNodeSummarizeEndToEnd(t *testing.T) {
	installFakeCLI(t, "claude")
	rt := &fakeSummaryRuntime{budget: 5000, available: true}
	mgr, exec, _ := startSummaryWorker(t, map[string]runtime.Runtime{
		"claude": rt,
		"mock":   runtime.NewMockRuntime(nil),
	})

	// The worker advertised the capability in hello.
	var info NodeInfo
	for _, n := range mgr.ListNodes() {
		if n.ID == "sum-node" {
			info = n
		}
	}
	if info.SummaryRuntimes["claude"] != 5000 {
		t.Fatalf("worker did not advertise SummaryRuntimes: %+v", info.SummaryRuntimes)
	}

	se, ok := exec.(SummaryExecutor)
	if !ok {
		t.Fatal("remote executor does not implement SummaryExecutor")
	}
	ctx := context.Background()
	out, err := se.Summarize(ctx, "claude", "haiku", "远程历史", 200)
	if err != nil || out != "summary:远程历史" {
		t.Fatalf("unexpected remote summarize: %q err=%v", out, err)
	}

	// Unsupported runtime on an eligible node.
	if _, err := se.Summarize(ctx, "mock", "m", "input", 100); !errors.Is(err, ErrSummaryUnsupported) {
		t.Fatalf("expected ErrSummaryUnsupported for mock, got %v", err)
	}
	// Oversized input rejected hub-side before hitting the wire.
	if _, err := se.Summarize(ctx, "claude", "m", strings.Repeat("x", 5001), 100); err == nil {
		t.Fatal("expected budget error for oversized remote input")
	}
	if rt.calls.Load() != 1 {
		t.Fatalf("expected exactly 1 remote summarize call, got %d", rt.calls.Load())
	}
}

func TestRemoteNodeSummarizeCancel(t *testing.T) {
	installFakeCLI(t, "claude")
	started := make(chan struct{})
	ctxDone := make(chan struct{})
	var once sync.Once
	rt := &fakeSummaryRuntime{
		budget:    5000,
		available: true,
		summarizeFn: func(ctx context.Context, model, input string, maxRunes int) (string, error) {
			once.Do(func() { close(started) })
			<-ctx.Done()
			close(ctxDone)
			return "", ctx.Err()
		},
	}
	_, exec, _ := startSummaryWorker(t, map[string]runtime.Runtime{"claude": rt})
	se := exec.(SummaryExecutor)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := se.Summarize(ctx, "claude", "m", "input", 100)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("remote summarize did not start")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected canceled summarize to return error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("remote summarize did not return after cancel")
	}
	// The cancel must have reached the worker-side task context, not just
	// the hub-side waiter.
	select {
	case <-ctxDone:
	case <-time.After(5 * time.Second):
		t.Fatal("worker-side summarize task was not canceled")
	}
}

func TestRemoteNodeSummarizeBusy(t *testing.T) {
	installFakeCLI(t, "claude")
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	rt := &fakeSummaryRuntime{
		budget:    5000,
		available: true,
		summarizeFn: func(ctx context.Context, model, input string, maxRunes int) (string, error) {
			startOnce.Do(func() { close(started) })
			select {
			case <-release:
				return "done", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		},
	}
	_, exec, _ := startSummaryWorker(t, map[string]runtime.Runtime{"claude": rt})
	se := exec.(SummaryExecutor)

	first := make(chan error, 1)
	go func() {
		_, err := se.Summarize(context.Background(), "claude", "m", "one", 100)
		first <- err
	}()
	// Once the worker-side task is inside Summarize the single slot is
	// definitely held, so a second call must fail fast with ErrSummaryBusy
	// rather than queue or borrow an agent slot.
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first summarize did not start")
	}
	if _, err := se.Summarize(context.Background(), "claude", "m", "two", 100); !errors.Is(err, ErrSummaryBusy) {
		t.Fatalf("expected ErrSummaryBusy while first summarize in flight, got %v", err)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatalf("first summarize failed: %v", err)
	}
	// After the slot frees, summarize works again.
	if _, err := se.Summarize(context.Background(), "claude", "m", "three", 100); err != nil {
		t.Fatalf("summarize after busy did not recover: %v", err)
	}
}

func TestRemoteNodeSummarizeDisconnectKillsTask(t *testing.T) {
	installFakeCLI(t, "claude")
	started := make(chan struct{})
	ctxDone := make(chan struct{})
	var once sync.Once
	rt := &fakeSummaryRuntime{
		budget:    5000,
		available: true,
		summarizeFn: func(ctx context.Context, model, input string, maxRunes int) (string, error) {
			once.Do(func() { close(started) })
			<-ctx.Done()
			close(ctxDone)
			return "", ctx.Err()
		},
	}
	_, exec, workerCancel := startSummaryWorker(t, map[string]runtime.Runtime{"claude": rt})
	se := exec.(SummaryExecutor)

	done := make(chan error, 1)
	go func() {
		_, err := se.Summarize(context.Background(), "claude", "m", "input", 100)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("remote summarize did not start")
	}
	// Dropping the worker connection must terminate the actual task: the
	// worker derives the summarize context from the connection context.
	workerCancel()
	select {
	case <-ctxDone:
	case <-time.After(5 * time.Second):
		t.Fatal("worker-side summarize task survived disconnect")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("hub-side summarize did not return after disconnect")
	}
}

func TestRemoteNodeSummarizeOldWorkerUnsupported(t *testing.T) {
	// A worker whose runtimes qualify for nothing advertises no
	// SummaryRuntimes — exactly what an old worker's hello looks like.
	_, exec, _ := startSummaryWorker(t, map[string]runtime.Runtime{
		"mock": runtime.NewMockRuntime(nil),
	})
	se, ok := exec.(SummaryExecutor)
	if !ok {
		t.Fatal("remote executor does not implement SummaryExecutor")
	}
	if _, err := se.Summarize(context.Background(), "mock", "m", "input", 100); !errors.Is(err, ErrSummaryUnsupported) {
		t.Fatalf("expected ErrSummaryUnsupported on old-style worker, got %v", err)
	}
}
