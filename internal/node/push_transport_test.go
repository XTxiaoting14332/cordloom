package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func runGitTestCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s failed: %v (%s)", strings.Join(args, " "), err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestRemotePushTransportEndToEndAndCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Isolate worker/test git invocations from any ambient core.hooksPath.
	emptyHooks := filepath.Join(t.TempDir(), "empty-hooks")
	if err := os.MkdirAll(emptyHooks, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
	t.Setenv("GIT_CONFIG_VALUE_0", emptyHooks)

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
	mgr := NewManager(local, coord, "tok-push", nil)
	defer mgr.Shutdown()

	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok-push",
		NodeID:        "worker-push",
		NodeName:      "Push Worker",
		WorkspaceRoot: filepath.Join(dir, "worker-ws"),
	})
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	go func() { _ = w.Run(wCtx) }()

	var execNode Executor
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		execNode, err = mgr.Get("worker-push")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("worker failed to register: %v", err)
	}
	if !execNode.Info().Capabilities.PushTransport {
		t.Fatalf("expected worker to advertise PushTransport, got %+v", execNode.Info().Capabilities)
	}

	// Prepare bare remote + seed repo + worker worktree.
	bareDir := filepath.Join(dir, "bare.git")
	seedDir := filepath.Join(dir, "seed")
	runGitTestCmd(t, "", "init", "--bare", bareDir)
	runGitTestCmd(t, "", "init", seedDir)
	runGitTestCmd(t, seedDir, "config", "user.name", "Test")
	runGitTestCmd(t, seedDir, "config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(seedDir, "a.txt"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTestCmd(t, seedDir, "add", "a.txt")
	runGitTestCmd(t, seedDir, "commit", "-m", "init")
	runGitTestCmd(t, seedDir, "remote", "add", "origin", bareDir)
	runGitTestCmd(t, seedDir, "push", "-u", "origin", "HEAD:refs/heads/main")

	prep, err := execNode.PrepareWorkspace(ctx, "th-remote-push", store.Channel{
		ID:       "ch-rp",
		RepoPath: seedDir,
	})
	if err != nil {
		t.Fatalf("PrepareWorkspace: %v", err)
	}

	if err := os.WriteFile(filepath.Join(prep.WorkspacePath, "b.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTestCmd(t, prep.WorkspacePath, "add", "b.txt")
	runGitTestCmd(t, prep.WorkspacePath, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "v1")
	sha1 := runGitTestCmd(t, prep.WorkspacePath, "rev-parse", "HEAD")

	// Absent before push.
	ref, err := execNode.QueryRemoteBranch(ctx, workspace.RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil || ref.Exists {
		t.Fatalf("expected absent remote branch, got %+v err=%v", ref, err)
	}

	// Wrong expectedSHA rejected across RPC with sentinel error preserved.
	if _, err := execNode.PushBranchChecked(ctx, workspace.PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
		ExpectedSHA:   strings.Repeat("a", 40),
	}); !errors.Is(err, workspace.ErrPushCommitMismatch) {
		t.Fatalf("expected ErrPushCommitMismatch over RPC, got %v", err)
	}

	// Matching expectedSHA succeeds and sets tracking.
	pushRes, err := execNode.PushBranchChecked(ctx, workspace.PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
		ExpectedSHA:   sha1,
	})
	if err != nil {
		t.Fatalf("PushBranchChecked over RPC: %v", err)
	}
	if pushRes.PushedSHA != sha1 || !pushRes.TrackingConfigured {
		t.Fatalf("unexpected pushRes: %+v", pushRes)
	}
	if got := runGitTestCmd(t, prep.WorkspacePath, "rev-parse", "--verify", "@{u}"); got != sha1 {
		t.Fatalf("expected @{u}=%s, got %s", sha1, got)
	}

	// Match after push.
	ref, err = execNode.QueryRemoteBranch(ctx, workspace.RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil || !ref.Exists || ref.SHA != sha1 {
		t.Fatalf("expected remote ref %s, got %+v err=%v", sha1, ref, err)
	}

	// Delete remote ref directly; stale local cache MUST NOT hide deletion.
	runGitTestCmd(t, bareDir, "update-ref", "-d", "refs/heads/"+prep.BranchName)
	ref, err = execNode.QueryRemoteBranch(ctx, workspace.RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil || ref.Exists {
		t.Fatalf("expected absent remote ref after remote delete, got %+v err=%v", ref, err)
	}

	// Managed local snapshot rejected across RPC with ErrLocalSnapshotPushDisabled.
	plainSrc := filepath.Join(dir, "plain-src")
	if err := os.MkdirAll(plainSrc, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(plainSrc, "f.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	snapPrep, err := execNode.PrepareWorkspace(ctx, "th-remote-snap", store.Channel{
		ID:                   "ch-rsnap",
		RepoPath:             plainSrc,
		LocalWorktreeEnabled: true,
	})
	if err != nil {
		t.Fatalf("PrepareWorkspace snapshot: %v", err)
	}
	if _, err := execNode.PushBranchChecked(ctx, workspace.PushBranchRequest{
		WorkspacePath: snapPrep.WorkspacePath,
		BranchName:    snapPrep.BranchName,
		ExpectedSHA:   sha1,
	}); !errors.Is(err, workspace.ErrLocalSnapshotPushDisabled) {
		t.Fatalf("expected ErrLocalSnapshotPushDisabled over RPC, got %v", err)
	}

	// Broken remote pushurl returns ErrRemoteQueryFailed across RPC.
	brokenDir := filepath.Join(dir, "missing.git")
	runGitTestCmd(t, prep.WorkspacePath, "remote", "set-url", "--push", "origin", brokenDir)
	if _, err := execNode.QueryRemoteBranch(ctx, workspace.RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	}); !errors.Is(err, workspace.ErrRemoteQueryFailed) {
		t.Fatalf("expected ErrRemoteQueryFailed over RPC, got %v", err)
	}
	runGitTestCmd(t, prep.WorkspacePath, "remote", "set-url", "--push", "origin", bareDir)

	// Remote cancel propagation kills hanging git push process group on worker.
	if goruntime.GOOS != "windows" {
		hooksDir := filepath.Join(dir, "test-hooks")
		if err := os.MkdirAll(hooksDir, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("GIT_CONFIG_COUNT", "1")
		t.Setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
		t.Setenv("GIT_CONFIG_VALUE_0", hooksDir)
		marker := filepath.Join(dir, "hook-started")
		pidFile := filepath.Join(dir, "hook-child.pid")
		countFile := filepath.Join(dir, "hook-count")
		hook := fmt.Sprintf("#!/bin/sh\necho x >> %q\nsleep 60 &\nc=$!\necho \"$c\" > %q\necho ready > %q\nwait \"$c\"\n", countFile, pidFile, marker)
		if err := os.WriteFile(filepath.Join(hooksDir, "pre-push"), []byte(hook), 0o755); err != nil {
			t.Fatal(err)
		}

		pCtx, pCancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			_, err := execNode.PushBranchChecked(pCtx, workspace.PushBranchRequest{
				WorkspacePath: prep.WorkspacePath,
				BranchName:    prep.BranchName,
				ExpectedSHA:   sha1,
				TimeoutSec:    60,
			})
			done <- err
		}()
		waitForFile(t, marker, 5*time.Second)
		pidBytes, err := os.ReadFile(pidFile)
		if err != nil {
			t.Fatal(err)
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		pCancel()
		err = <-done
		if time.Since(start) > 3*time.Second {
			t.Fatalf("remote push cancel took too long: %s", time.Since(start))
		}
		if !errors.Is(err, workspace.ErrPushOutcomeUnknown) || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected ErrPushOutcomeUnknown + context.Canceled, got %v", err)
		}
		// Ensure worker killed the background child process.
		killDeadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(killDeadline) {
			if syscall.Kill(pid, 0) != nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if syscall.Kill(pid, 0) == nil {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Fatalf("remote hook child pid %d still alive after cancel", pid)
		}
		if cb, err := os.ReadFile(countFile); err != nil || strings.Count(string(cb), "x") != 1 {
			t.Fatalf("expected exactly 1 remote push invocation (no retry), got %q err=%v", string(cb), err)
		}
	}
}

func TestWorkerPushCancelTombstoneAndFIFO(t *testing.T) {
	wc := &workerConn{
		pushes:   make(map[string]context.CancelFunc),
		pushDead: make(map[string]struct{}),
	}

	// Cancel arriving before registration is tombstoned and reported on register.
	wc.cancelPush("op-early")
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	if !wc.registerPush("op-early", cancel1) {
		t.Fatal("expected tombstoned cancel to be reported")
	}
	if len(wc.pushDead) != 0 || len(wc.pushDeadOrder) != 0 {
		t.Fatalf("expected empty tombstone state after consume, got dead=%d order=%d", len(wc.pushDead), len(wc.pushDeadOrder))
	}
	cancel1()
	if ctx1.Err() == nil {
		t.Fatal("expected ctx1 cancelled")
	}
	wc.unregisterPush("op-early")

	// Cancel after registration cancels active op.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	if wc.registerPush("op-live", cancel2) {
		t.Fatal("unexpected tombstone for op-live")
	}
	wc.cancelPush("op-live")
	if ctx2.Err() == nil {
		t.Fatal("expected op-live cancelled")
	}
	wc.unregisterPush("op-live")
	if len(wc.pushes) != 0 {
		t.Fatalf("expected pushes map cleaned up, got %d", len(wc.pushes))
	}

	// FIFO eviction: filling past maxPushCancelTombstones evicts oldest, NOT newest.
	for i := 0; i < maxPushCancelTombstones+10; i++ {
		wc.cancelPush(fmt.Sprintf("stray-%d", i))
	}
	if len(wc.pushDead) != maxPushCancelTombstones {
		t.Fatalf("expected pushDead capped at %d, got %d", maxPushCancelTombstones, len(wc.pushDead))
	}
	if _, ok := wc.pushDead["stray-0"]; ok {
		t.Fatal("expected oldest tombstone stray-0 to be evicted")
	}
	newest := fmt.Sprintf("stray-%d", maxPushCancelTombstones+9)
	if _, ok := wc.pushDead[newest]; !ok {
		t.Fatalf("expected newest tombstone %s to be retained", newest)
	}
}

func TestLegacyWorkerPushTransportRejectionAndDisconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.CheckpointAndClose()

	coord := approval.NewCoordinator(st, nil)
	local := NewLocalNode(workspace.NewManager(filepath.Join(dir, "hub-ws")), nil)
	mgr := NewManager(local, coord, "tok-leg", nil)
	defer mgr.Shutdown()

	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	dialFake := func(nodeID string, caps NodeCapabilities) (*websocket.Conn, string, Executor) {
		headers := http.Header{"Authorization": []string{"Bearer tok-leg"}}
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, headers)
		if err != nil {
			t.Fatal(err)
		}
		info := NodeInfo{ID: nodeID, Name: nodeID, Capabilities: caps}
		payload, _ := json.Marshal(info)
		if err := conn.WriteJSON(Envelope{Type: msgTypeHello, Payload: payload}); err != nil {
			t.Fatal(err)
		}
		var ack Envelope
		if err := conn.ReadJSON(&ack); err != nil || ack.Type != msgTypeHelloAck {
			t.Fatalf("expected hello_ack, got %+v err=%v", ack, err)
		}
		var ex Executor
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			ex, err = mgr.Get(nodeID)
			if err == nil {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if err != nil {
			t.Fatalf("node %s failed to register: %v", nodeID, err)
		}
		return conn, ack.ConnID, ex
	}

	// 1. Legacy worker without PushTransport capability — zero RPCs leaked.
	oldConn, _, oldExec := dialFake("worker-old-push", NodeCapabilities{})
	defer oldConn.Close()
	leaked := make(chan string, 4)
	go func() {
		for {
			var env Envelope
			if err := oldConn.ReadJSON(&env); err != nil {
				return
			}
			if env.Type == msgTypeReq {
				leaked <- env.Method
			}
		}
	}()
	if _, err := oldExec.QueryRemoteBranch(ctx, workspace.RemoteBranchRequest{
		WorkspacePath: "/tmp/x",
		BranchName:    "agent-thread-demo",
	}); !errors.Is(err, ErrPushTransportUnsupported) {
		t.Fatalf("expected ErrPushTransportUnsupported for legacy QueryRemoteBranch, got %v", err)
	}
	if _, err := oldExec.PushBranchChecked(ctx, workspace.PushBranchRequest{
		WorkspacePath: "/tmp/x",
		BranchName:    "agent-thread-demo",
		ExpectedSHA:   strings.Repeat("1", 40),
	}); !errors.Is(err, ErrPushTransportUnsupported) {
		t.Fatalf("expected ErrPushTransportUnsupported for legacy PushBranchChecked, got %v", err)
	}
	select {
	case m := <-leaked:
		t.Fatalf("legacy worker received unexpected RPC %q", m)
	default:
	}

	// 2. Worker advertising PushTransport but replying "unknown method" — still fails safely without falling back to workspace.push.
	unkConn, unkConnID, unkExec := dialFake("worker-unk-push", NodeCapabilities{PushTransport: true})
	defer unkConn.Close()
	unkMethods := make(chan string, 4)
	go func() {
		for {
			var env Envelope
			if err := unkConn.ReadJSON(&env); err != nil {
				return
			}
			if env.Type == msgTypeReq {
				unkMethods <- env.Method
				_ = unkConn.WriteJSON(Envelope{
					Type:   msgTypeResp,
					ConnID: unkConnID,
					ID:     env.ID,
					Error:  `unknown method "` + env.Method + `"`,
				})
			}
		}
	}()
	if _, err := unkExec.PushBranchChecked(ctx, workspace.PushBranchRequest{
		WorkspacePath: "/tmp/x",
		BranchName:    "agent-thread-demo",
		ExpectedSHA:   strings.Repeat("1", 40),
	}); !errors.Is(err, ErrPushTransportUnsupported) {
		t.Fatalf("expected ErrPushTransportUnsupported on unknown method, got %v", err)
	}
	if m := <-unkMethods; m != methodWorkspacePushChecked {
		t.Fatalf("expected %s, got %s", methodWorkspacePushChecked, m)
	}
	select {
	case m := <-unkMethods:
		t.Fatalf("must not fall back to second RPC %q", m)
	default:
	}

	// 3. Disconnect mid-flight during workspace.push_checked -> ErrPushOutcomeUnknown + ErrNodeOffline + *InFlightDisconnectError.
	dropConn, _, dropExec := dialFake("worker-drop-push", NodeCapabilities{PushTransport: true})
	go func() {
		for {
			var env Envelope
			if err := dropConn.ReadJSON(&env); err != nil {
				return
			}
			if env.Type == msgTypeReq && env.Method == methodWorkspacePushChecked {
				_ = dropConn.Close()
				return
			}
		}
	}()
	_, err = dropExec.PushBranchChecked(ctx, workspace.PushBranchRequest{
		WorkspacePath: "/tmp/x",
		BranchName:    "agent-thread-demo",
		ExpectedSHA:   strings.Repeat("1", 40),
	})
	var inFlight *InFlightDisconnectError
	if !errors.Is(err, workspace.ErrPushOutcomeUnknown) || !errors.Is(err, ErrNodeOffline) || !errors.As(err, &inFlight) {
		t.Fatalf("expected ErrPushOutcomeUnknown + ErrNodeOffline + InFlightDisconnectError, got %v", err)
	}
}

func TestUpdateCoordAllowsPushCancelWhileHeld(t *testing.T) {
	if !updateCoordAllowedMethod(methodWorkspacePushCancel) {
		t.Fatalf("expected %s to be allowed while worker is held", methodWorkspacePushCancel)
	}
}
