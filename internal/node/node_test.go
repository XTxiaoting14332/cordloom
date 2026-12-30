package node

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	osexec "os/exec"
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

type fakeWorkerRuntime struct {
	coord *approval.Coordinator
}

func (f *fakeWorkerRuntime) EnsureSession(_ context.Context, agent store.Agent, thread store.Thread, _ string) (string, error) {
	return "sess-" + agent.ID + "-" + thread.ID, nil
}

func (f *fakeWorkerRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(runtime.Event)) (string, error) {
	if onEvent != nil {
		onEvent(runtime.Event{Kind: "tool", Text: "Read file: README.md"})
	}
	if strings.Contains(prompt, "need-approval") && f.coord != nil {
		meta := runtime.TurnMetaFromContext(ctx)
		// Mirror real runtimes: prefer the explicit parent thread from
		// TurnMeta, fall back to the session's thread identity.
		threadID := meta.ThreadID
		if threadID == "" {
			threadID = "th-remote"
		}
		ok, status, err := f.coord.Request(ctx, meta.RunID, threadID, "rm -rf tmp", 5*time.Second)
		if err != nil {
			return "", err
		}
		if !ok {
			return "denied:" + status, nil
		}
	}
	if strings.Contains(prompt, "need-unknown-outcome") {
		return "", fmt.Errorf("%w: fake worker proc died mid-turn", runtime.ErrOutcomeUnknown)
	}
	return "remote-reply:" + sessionID + ":" + prompt, nil
}

func (f *fakeWorkerRuntime) Cancel(_ string) error { return nil }

func TestHubWorkerEndToEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.CheckpointAndClose()

	coord := approval.NewCoordinator(st, nil)
	local := NewLocalNode(workspace.NewManager(filepath.Join(dir, "hub-ws")), map[string]runtime.Runtime{
		"mock": runtime.NewMockRuntime(nil),
	})
	mgr := NewManager(local, coord, "secret-worker-token", nil)
	defer mgr.Shutdown()

	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	// 1. Unauthorized worker should be rejected.
	badResp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for missing token, got %d", badResp.StatusCode)
	}

	// 2. Start valid worker.
	workerWSRoot := filepath.Join(dir, "worker-ws")
	repoDir := filepath.Join(dir, "worker-repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}

	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "secret-worker-token",
		NodeID:        "mac-mini",
		NodeName:      "Mac Mini",
		WorkspaceRoot: workerWSRoot,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Inject fake runtime using the worker's remote coordinator.
	w.runtimes = map[string]runtime.Runtime{
		"mock": &fakeWorkerRuntime{coord: w.coord},
	}

	workerCtx, workerCancel := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- w.Run(workerCtx)
	}()

	// Wait for worker registration.
	deadline := time.Now().Add(5 * time.Second)
	var exec Executor
	for time.Now().Before(deadline) {
		exec, err = mgr.Get("mac-mini")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("worker failed to register: %v", err)
	}

	nodes := mgr.ListNodes()
	if len(nodes) != 2 || nodes[0].ID != LocalNodeID || nodes[1].ID != "mac-mini" || !nodes[1].Online {
		t.Fatalf("unexpected ListNodes: %+v", nodes)
	}

	// 3. Remote workspace inspect + prepare + inbox file.
	insp, err := exec.InspectLocalPath(ctx, repoDir)
	if err != nil || !insp.Exists || insp.Mode != "dir" {
		t.Fatalf("unexpected remote inspect: %+v err=%v", insp, err)
	}
	prep, err := exec.PrepareWorkspace(ctx, "th-remote", store.Channel{ID: "ch-r", RepoPath: repoDir})
	if err != nil || prep.WorkspacePath != repoDir {
		t.Fatalf("unexpected remote prepare: %+v err=%v", prep, err)
	}
	rel, err := exec.WriteInboxFile(ctx, repoDir, "m-1", "note.txt", []byte("hello-inbox"))
	if err != nil || !strings.Contains(rel, "note.txt") {
		t.Fatalf("unexpected remote write inbox: rel=%s err=%v", rel, err)
	}

	// 3b. Remote CollectDiffSummary honors summary_only; full CollectDiff unchanged.
	gitRun := func(args ...string) {
		t.Helper()
		cmd := osexec.Command("git", args...)
		cmd.Dir = repoDir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v %s", args, err, out)
		}
	}
	gitRun("init", "-b", "main")
	gitRun("config", "user.email", "test@example.com")
	gitRun("config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(repoDir, "a.txt"), []byte("one\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitRun("add", ".")
	gitRun("commit", "-m", "init")
	if err := os.WriteFile(filepath.Join(repoDir, "untracked.txt"), []byte("new file\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	summary, err := exec.CollectDiffSummary(ctx, repoDir, "main")
	if err != nil {
		t.Fatalf("remote CollectDiffSummary failed: %v", err)
	}
	if summary.Patch != "" || summary.LineCount != 0 {
		t.Fatalf("expected patch-free summary, got %+v", summary)
	}
	if !summary.Dirty || !strings.Contains(summary.DirtyStatus, "untracked.txt") {
		t.Fatalf("expected dirty status covering untracked file, got %+v", summary)
	}
	full, err := exec.CollectDiff(ctx, repoDir, "main", 64*1024)
	if err != nil {
		t.Fatalf("remote CollectDiff failed: %v", err)
	}
	if !strings.Contains(full.Patch, "+new file") {
		t.Fatalf("expected full diff patch, got:\n%s", full.Patch)
	}
	if summary.Stat != full.Stat {
		t.Fatalf("summary stat mismatch:\nsummary=%q\nfull=%q", summary.Stat, full.Stat)
	}

	// 3c. Remote WorkspaceVersion + RunCommand (workflow verification path).
	v1, err := exec.WorkspaceVersion(ctx, repoDir)
	if err != nil || !strings.HasPrefix(v1, "tree:") {
		t.Fatalf("unexpected remote version: %q err=%v", v1, err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "b.txt"), []byte("two\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	v2, err := exec.WorkspaceVersion(ctx, repoDir)
	if err != nil || v2 == v1 {
		t.Fatalf("expected version change after workspace edit, got %q -> %q err=%v", v1, v2, err)
	}
	cmdRes, err := exec.RunCommand(ctx, repoDir, "echo hello-verify && exit 3", 30)
	if err != nil {
		t.Fatalf("remote RunCommand failed: %v", err)
	}
	if cmdRes.ExitCode != 3 || !strings.Contains(cmdRes.OutputTail, "hello-verify") {
		t.Fatalf("unexpected command result: %+v", cmdRes)
	}
	toRes, err := exec.RunCommand(ctx, repoDir, "sleep 5", 1)
	if err != nil {
		t.Fatalf("remote RunCommand timeout failed: %v", err)
	}
	if !toRes.TimedOut {
		t.Fatalf("expected timeout result, got %+v", toRes)
	}

	// 3d. Hub-side cancel must propagate: the worker kills the remote process
	// group, so a cancelled command never reaches its post-gate marker.
	// The command announces its start, then blocks on a release gate file
	// before touching the marker — a surviving process proceeds as soon as
	// the gate opens, so the marker's absence proves the kill landed.
	started := filepath.Join(repoDir, "exec-started.txt")
	release := filepath.Join(repoDir, "exec-release.txt")
	marker := filepath.Join(repoDir, "exec-marker.txt")
	for _, f := range []string{started, release, marker} {
		_ = os.Remove(f)
	}
	cancelCtx, cancelFn := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := exec.RunCommand(cancelCtx, repoDir,
			"touch exec-started.txt && while [ ! -f exec-release.txt ]; do sleep 0.05; done && touch exec-marker.txt", 60)
		done <- err
	}()
	// Wait until the remote command has actually started — deterministic,
	// no fixed sleep guessing at registration timing.
	waitForFile(t, started, 5*time.Second)
	cancelFn()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunCommand did not return after cancel")
	}
	// Open the gate: a process that survived the cancel observes it within
	// ~100ms and creates the marker.
	if err := os.WriteFile(release, []byte("go"), 0o644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("remote command survived hub-side cancel (marker file created)")
	}

	// A context cancelled before the call must not dispatch the command at
	// all — no exec envelope, no remote side effects.
	preCancelled, preCancel := context.WithCancel(ctx)
	preCancel()
	neverRan := filepath.Join(repoDir, "pre-cancelled-marker.txt")
	_ = os.Remove(neverRan)
	if _, err := exec.RunCommand(preCancelled, repoDir, "touch pre-cancelled-marker.txt", 30); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for pre-cancelled RunCommand, got %v", err)
	}
	if _, err := os.Stat(neverRan); err == nil {
		t.Fatal("pre-cancelled RunCommand still executed remotely")
	}

	// 4. Remote runtime session + turn with streamed events + bidirectional approval!
	rt, ok := exec.Runtime("mock")
	if !ok {
		t.Fatalf("expected mock runtime on worker")
	}
	sid, err := rt.EnsureSession(ctx, store.Agent{ID: "exec"}, store.Thread{ID: "th-remote"}, "sys")
	if err != nil || sid != "sess-exec-th-remote" {
		t.Fatalf("unexpected session: %s err=%v", sid, err)
	}

	var mu sync.Mutex
	var events []runtime.Event
	var waited []bool

	turnCtx := runtime.WithTurnMeta(ctx, runtime.TurnMeta{
		RunID:    "run-r1",
		ThreadID: "th-real-parent",
		OnApprovalWait: func(waiting bool) {
			mu.Lock()
			waited = append(waited, waiting)
			mu.Unlock()
		},
	})

	// Approve pending request asynchronously on Hub; the approval must be
	// filed against the REAL parent thread carried in TurnMeta — not the
	// scope-derived session identity ("th-remote") a DAG task would use.
	var approvedThreadID string
	go func() {
		for i := 0; i < 100; i++ {
			apps, _ := st.ListApprovals(ctx, "pending", 10)
			if len(apps) > 0 {
				mu.Lock()
				approvedThreadID = apps[0].ThreadID
				mu.Unlock()
				_, _ = coord.Decide(ctx, apps[0].ID, "approved")
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	reply, err := rt.RunTurn(turnCtx, sid, "please need-approval", func(ev runtime.Event) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("remote RunTurn failed: %v", err)
	}
	if !strings.Contains(reply, "remote-reply:sess-exec-th-remote:please need-approval") {
		t.Fatalf("unexpected reply: %s", reply)
	}
	mu.Lock()
	evCount := len(events)
	waitSeq := append([]bool(nil), waited...)
	mu.Unlock()
	if evCount != 1 || len(waitSeq) != 2 || !waitSeq[0] || waitSeq[1] {
		t.Fatalf("expected 1 event and [true,false] approval wait hooks, got events=%d waited=%v", evCount, waitSeq)
	}
	mu.Lock()
	gotThreadID := approvedThreadID
	mu.Unlock()
	if gotThreadID != "th-real-parent" {
		t.Fatalf("approval thread_id = %q, want real parent th-real-parent", gotThreadID)
	}

	// A worker-side outcome-unknown error must round-trip through the
	// outcome_unknown error code and surface as ErrTurnOutcomeUnknown so
	// the scheduler applies the same manual-confirmation flow as a
	// mid-turn disconnect.
	if _, err := rt.RunTurn(ctx, sid, "need-unknown-outcome", nil); !errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("expected ErrTurnOutcomeUnknown, got %v", err)
	}

	// 5. Disconnect worker and verify node goes offline.
	workerCancel()
	<-workerDone
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		_, err = mgr.Get("mac-mini")
		if errors.Is(err, ErrNodeOffline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !errors.Is(err, ErrNodeOffline) {
		t.Fatalf("expected ErrNodeOffline after worker disconnect, got %v", err)
	}
}

// bypassProbeRuntime samples TurnMeta.IsBypass twice per turn — once at
// start, once after the test releases the turn — so tests can prove that
// hub-side bypass changes reach the worker's live permission state
// mid-turn instead of staying frozen at the run_turn snapshot.
type bypassProbeRuntime struct {
	mu      sync.Mutex
	samples []bool
	started chan int
	gate    chan struct{}
}

func (b *bypassProbeRuntime) EnsureSession(_ context.Context, agent store.Agent, thread store.Thread, _ string) (string, error) {
	return "sess-" + agent.ID + "-" + thread.ID, nil
}

func (b *bypassProbeRuntime) sample(ctx context.Context) {
	meta := runtime.TurnMetaFromContext(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.samples = append(b.samples, meta.IsBypass != nil && meta.IsBypass())
}

func (b *bypassProbeRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(runtime.Event)) (string, error) {
	b.sample(ctx)
	b.mu.Lock()
	started, gate := b.started, b.gate
	b.mu.Unlock()
	if started != nil {
		select {
		case started <- 1:
		default:
		}
	}
	select {
	case <-gate:
	case <-ctx.Done():
		// The turn verifiably exited on its own cancelled context — a
		// real stop, so it carries the explicit cancellation proof.
		return "", runtime.ErrTurnStoppedByCancel
	}
	b.sample(ctx)
	return "probe-reply:" + sessionID, nil
}

func (b *bypassProbeRuntime) Cancel(_ string) error { return nil }

// arm prepares the channels the next RunTurn will signal on and returns
// the started signal plus a release func for that turn.
func (b *bypassProbeRuntime) arm() (<-chan int, func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.started = make(chan int, 1)
	b.gate = make(chan struct{})
	started, gate := b.started, b.gate
	return started, func() { close(gate) }
}

func (b *bypassProbeRuntime) got() []bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]bool(nil), b.samples...)
}

// bypassFixture wires a hub Manager to a real worker WebSocket connection
// backed by bypassProbeRuntime, so tests can drive run_turn snapshots and
// bypass_sync frames over the wire and observe the worker's live
// TurnMeta.IsBypass samples.
type bypassFixture struct {
	mgr     *Manager
	exec    Executor
	rt      runtime.Runtime
	probe   *bypassProbeRuntime
	ctx     context.Context
	repoDir string
}

func newBypassFixture(t *testing.T) *bypassFixture {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	dir := t.TempDir()
	repoDir := filepath.Join(dir, "worker-repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	coord := approval.NewCoordinator(st, nil)
	local := NewLocalNode(workspace.NewManager(filepath.Join(dir, "hub-ws")), map[string]runtime.Runtime{
		"mock": runtime.NewMockRuntime(nil),
	})
	mgr := NewManager(local, coord, "secret-worker-token", nil)
	t.Cleanup(mgr.Shutdown)

	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	t.Cleanup(srv.Close)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	probe := &bypassProbeRuntime{}
	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "secret-worker-token",
		NodeID:        "mac-mini",
		NodeName:      "Mac Mini",
		WorkspaceRoot: filepath.Join(dir, "worker-ws"),
		Runtimes:      map[string]runtime.Runtime{"probe": probe},
	})
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, workerCancel := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(workerCtx) }()
	t.Cleanup(func() {
		workerCancel()
		select {
		case <-workerDone:
		case <-time.After(3 * time.Second):
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	var exec Executor
	for time.Now().Before(deadline) {
		exec, err = mgr.Get("mac-mini")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("worker failed to register: %v", err)
	}

	rt, ok := exec.Runtime("probe")
	if !ok {
		t.Fatal("probe runtime not advertised on worker")
	}
	_, err = rt.EnsureSession(ctx, store.Agent{ID: "a1"}, store.Thread{ID: "th-bp"}, "")
	if err != nil {
		t.Fatal(err)
	}
	return &bypassFixture{mgr: mgr, exec: exec, rt: rt, probe: probe, ctx: ctx, repoDir: repoDir}
}

// flush forces the worker's read loop past any queued bypass_sync frame:
// the synchronous RPC response can only arrive after earlier envelopes
// were processed in order.
func (f *bypassFixture) flush(t *testing.T) {
	t.Helper()
	if _, err := f.exec.InspectLocalPath(f.ctx, f.repoDir); err != nil {
		t.Fatalf("flush round trip failed: %v", err)
	}
}

func TestHubWorkerBypassSyncMidTurn(t *testing.T) {
	f := newBypassFixture(t)
	ctx := f.ctx

	// Each turn carries an explicit (bypass, seq) snapshot pair — exactly
	// what scheduler's TurnMeta.BypassState produces when remoteRuntime
	// samples it at RunTurn start. seq mirrors threadCtrl.bypassSeq: every
	// logical !bypass toggle bumps it.
	newTurnCtx := func(runID string, bypass bool, seq uint64) context.Context {
		return runtime.WithTurnMeta(ctx, runtime.TurnMeta{
			RunID:       runID,
			ThreadID:    "th-bp",
			IsBypass:    func() bool { return bypass },
			BypassState: func() (bool, uint64) { return bypass, seq },
		})
	}
	type turnHandle struct {
		done    <-chan error
		release func()
	}
	startTurn := func(runID string, bypass bool, seq uint64) turnHandle {
		started, release := f.probe.arm()
		done := make(chan error, 1)
		go func() {
			_, err := f.rt.RunTurn(newTurnCtx(runID, bypass, seq), "sess-a1-th-bp", "go", nil)
			done <- err
		}()
		<-started
		return turnHandle{done: done, release: release}
	}
	finish := func(h turnHandle) {
		t.Helper()
		h.release()
		if err := <-h.done; err != nil {
			t.Fatalf("RunTurn failed: %v", err)
		}
	}

	// Turn 1: snapshot bypass=false; a bypass_sync for ANOTHER thread must
	// not leak into this thread's permission state.
	t1 := startTurn("run-bp-1", false, 0)
	f.mgr.SyncThreadBypass("th-other", true, 1)
	f.flush(t)
	finish(t1)
	if got := f.probe.got(); len(got) != 2 || got[0] || got[1] {
		t.Fatalf("expected [false,false] with foreign-thread bypass sync, got %v", got)
	}

	// Turn 2: !bypass on mid-turn (seq 1) — the sync frame flips the live
	// lookup even though the run_turn snapshot said false (the screenshot
	// bug). samples[2] is the turn-start snapshot (false), samples[3] the
	// live value after bypass_sync (true).
	t2 := startTurn("run-bp-2", false, 0)
	f.mgr.SyncThreadBypass("th-bp", true, 1)
	f.flush(t)
	finish(t2)
	if got := f.probe.got(); len(got) != 4 || got[2] || !got[3] {
		t.Fatalf("expected [false,true] for mid-turn bypass sync, got %v", got)
	}

	// Turn 3: bypass on at turn start seeds (true, seq1) via run_turn;
	// !bypass off mid-turn (seq 2) must restore approvals on subsequent
	// permission checks.
	t3 := startTurn("run-bp-3", true, 1)
	f.mgr.SyncThreadBypass("th-bp", false, 2)
	f.flush(t)
	finish(t3)
	if got := f.probe.got(); len(got) != 6 || !got[4] || got[5] {
		t.Fatalf("expected [true,false] for mid-turn bypass off, got %v", got)
	}

	// Turn 4: a bypass_sync delivered BEFORE the run_turn must not be
	// rolled back by the turn's older snapshot. The hub samples
	// BypassState before the frame is written, so a toggle can overtake
	// the request on the wire — the (false, seq2) snapshot loses to the
	// already-applied (true, seq3) sync, and the later (false, seq4)
	// toggle still wins.
	f.mgr.SyncThreadBypass("th-bp", true, 3)
	f.flush(t)
	t4 := startTurn("run-bp-4", false, 2) // stale pair sampled at seq 2
	f.mgr.SyncThreadBypass("th-bp", false, 4)
	f.flush(t)
	finish(t4)
	if got := f.probe.got(); len(got) != 8 || !got[6] || got[7] {
		t.Fatalf("expected sync-before-run_turn to win over stale snapshot [true,false], got %v", got)
	}

	// Turn 5: concurrent !bypass toggles can broadcast out of order —
	// here seq6(false) lands before the older seq5(true). The worker must
	// reject the stale frame and keep seq6's value; a matching-seq
	// run_turn then confirms it, and a newer seq7 sync still applies.
	f.mgr.SyncThreadBypass("th-bp", false, 6)
	f.mgr.SyncThreadBypass("th-bp", true, 5) // overtaken older toggle
	f.flush(t)
	t5 := startTurn("run-bp-5", false, 6)
	f.mgr.SyncThreadBypass("th-bp", true, 7)
	f.flush(t)
	finish(t5)
	if got := f.probe.got(); len(got) != 10 || got[8] || !got[9] {
		t.Fatalf("expected out-of-order sync rejection then newest win [false,true], got %v", got)
	}
}

// TestHubWorkerBypassSnapshotCompatOldHub covers hubs that predate
// bypass_sync (v0.2.0): they send thread_id but never a seq, so every
// run_turn snapshot carries seq 0 and must overwrite the stored state —
// restoring exact per-turn snapshot semantics on the same connection.
func TestHubWorkerBypassSnapshotCompatOldHub(t *testing.T) {
	f := newBypassFixture(t)
	ctx := f.ctx

	// v0.2.0 remoteRuntime only sets IsBypass — no BypassState — so the
	// hub samples a bare bool and the worker sees bypass_seq absent (0).
	var hubBypass int32
	newTurnCtx := func(runID string) context.Context {
		return runtime.WithTurnMeta(ctx, runtime.TurnMeta{
			RunID:    runID,
			ThreadID: "th-bp",
			IsBypass: func() bool { return atomic.LoadInt32(&hubBypass) != 0 },
		})
	}
	type turnHandle struct {
		done    <-chan error
		release func()
	}
	startTurn := func(runID string) turnHandle {
		started, release := f.probe.arm()
		done := make(chan error, 1)
		go func() {
			_, err := f.rt.RunTurn(newTurnCtx(runID), "sess-a1-th-bp", "go", nil)
			done <- err
		}()
		<-started
		return turnHandle{done: done, release: release}
	}
	finish := func(h turnHandle) {
		t.Helper()
		h.release()
		if err := <-h.done; err != nil {
			t.Fatalf("RunTurn failed: %v", err)
		}
	}

	// Turn A: snapshot bypass=true on the same connection + thread.
	atomic.StoreInt32(&hubBypass, 1)
	tA := startTurn("run-old-1")
	finish(tA)
	if got := f.probe.got(); len(got) != 2 || !got[0] || !got[1] {
		t.Fatalf("expected [true,true] for old-hub snapshot turn, got %v", got)
	}

	// Turn B: the next turn's fresher snapshot (bypass=false, still seq 0)
	// must overwrite — old hubs have no sync frames to correct a stale
	// first-seen value, so per-turn snapshots stay authoritative.
	atomic.StoreInt32(&hubBypass, 0)
	tB := startTurn("run-old-2")
	finish(tB)
	if got := f.probe.got(); len(got) != 4 || got[2] || got[3] {
		t.Fatalf("expected [false,false] per-turn snapshot on old hub, got %v", got)
	}
}

func TestResolveMaxWarmProcs(t *testing.T) {
	zero, two, neg := 0, 2, -3
	cases := []struct {
		name string
		in   *int
		want int
	}{
		{"unset defaults to 1", nil, 1},
		{"explicit 0 disables", &zero, 0},
		{"explicit value passes through", &two, 2},
		{"negative clamps to 0", &neg, 0},
	}
	for _, tc := range cases {
		if got := resolveMaxWarmProcs(tc.in); got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}
}

func waitForFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}

func TestWorkerExecCancelTombstone(t *testing.T) {
	wc := &workerConn{
		execs:    make(map[string]context.CancelFunc),
		execDead: make(map[string]struct{}),
	}

	// Cancel arriving before the exec registers is tombstoned; the later
	// registration reports the pending cancel so the exec dies at once.
	wc.cancelExec("exec-early")
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	if !wc.registerExec("exec-early", cancel1) {
		t.Fatal("expected tombstoned cancel to be reported on registration")
	}
	if _, ok := wc.execDead["exec-early"]; ok {
		t.Fatal("tombstone was not consumed by registration")
	}
	cancel1() // what the exec handler does when registerExec reports dead
	if ctx1.Err() == nil {
		t.Fatal("exec ctx not cancelled after tombstoned cancel")
	}

	// Cancel after registration cancels the live exec directly.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	if wc.registerExec("exec-live", cancel2) {
		t.Fatal("unexpected tombstone report for clean registration")
	}
	wc.cancelExec("exec-live")
	if ctx2.Err() == nil {
		t.Fatal("registered exec was not cancelled")
	}

	// Stray cancels for never-registered execs tombstone, but the map is
	// capped so finished execs cannot accumulate entries forever.
	wc.cancelExec("exec-stray")
	if _, ok := wc.execDead["exec-stray"]; !ok {
		t.Fatal("expected tombstone for unregistered exec")
	}
	for i := 0; i < 1024; i++ {
		wc.execDead[fmt.Sprintf("fill-%d", i)] = struct{}{}
	}
	wc.cancelExec("exec-overflow")
	if _, ok := wc.execDead["exec-overflow"]; ok {
		t.Fatal("tombstone map grew past its cap")
	}
}

// TestManagerInFlightWork verifies the update idle-probe signal: pending
// RPC envelopes and active remote turns count as in-flight work; an idle
// manager reports zero.
func TestManagerInFlightWork(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "inflight.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.CheckpointAndClose()
	coord := approval.NewCoordinator(st, nil)
	local := NewLocalNode(workspace.NewManager(t.TempDir()), nil)
	mgr := NewManager(local, coord, "tok", nil)
	// rn has no real websocket; detach it before Shutdown so close() does
	// not dereference the nil conn.
	defer func() {
		mgr.mu.Lock()
		delete(mgr.remote, "w1")
		mgr.mu.Unlock()
		mgr.Shutdown()
	}()

	if n := mgr.InFlightWork(); n != 0 {
		t.Fatalf("empty manager InFlightWork=%d want 0", n)
	}

	rn := newRemoteNode(mgr, nil, "conn-1", NodeInfo{ID: "w1", Name: "worker"})
	mgr.mu.Lock()
	mgr.remote["w1"] = rn
	mgr.mu.Unlock()

	rn.mu.Lock()
	rn.pending["req-1"] = make(chan Envelope)
	rn.turns["turn-1"] = &activeRemoteTurn{}
	rn.mu.Unlock()

	if n := mgr.InFlightWork(); n != 2 {
		t.Fatalf("InFlightWork=%d want 2 (1 pending + 1 turn)", n)
	}

	rn.mu.Lock()
	delete(rn.pending, "req-1")
	delete(rn.turns, "turn-1")
	rn.mu.Unlock()
	if n := mgr.InFlightWork(); n != 0 {
		t.Fatalf("InFlightWork=%d want 0 after drain", n)
	}
}

func TestFindNodesWithRuntimeSorted(t *testing.T) {
	mgr := NewManager(NewLocalNode(nil, nil), nil, "", nil)
	defer func() {
		mgr.mu.Lock()
		mgr.remote = make(map[string]*RemoteNode)
		mgr.mu.Unlock()
		mgr.Shutdown()
	}()

	addRemote := func(id string, runtimes ...string) {
		mgr.mu.Lock()
		mgr.remote[id] = &RemoteNode{info: NodeInfo{ID: id, Runtimes: runtimes}}
		mgr.mu.Unlock()
	}
	addRemote("worker-b", "acp")
	addRemote("worker-a", "mock", "acp")
	addRemote("worker-c", "mock")

	nodes := mgr.FindNodesWithRuntime("acp")
	if len(nodes) != 2 {
		t.Fatalf("FindNodesWithRuntime returned %d nodes, want 2", len(nodes))
	}
	if got := nodes[0].Info().ID; got != "worker-a" {
		t.Fatalf("first runtime node = %q, want worker-a", got)
	}
	if got := nodes[1].Info().ID; got != "worker-b" {
		t.Fatalf("second runtime node = %q, want worker-b", got)
	}

	execNode, nodeID := mgr.FindNodeWithRuntime("acp")
	if execNode == nil || nodeID != "worker-a" {
		t.Fatalf("FindNodeWithRuntime = (%v, %q), want worker-a", execNode, nodeID)
	}
	if nodes := mgr.FindNodesWithRuntime(""); nodes != nil {
		t.Fatalf("FindNodesWithRuntime(\"\") = %v, want nil", nodes)
	}
}
