package node

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func TestRemoteLocalWorktreePreviewAndApplyRPC(t *testing.T) {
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
	mgr := NewManager(local, coord, "tok-localwt", nil)
	defer mgr.Shutdown()

	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	srcDir := filepath.Join(dir, "worker-plain-src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "hello.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok-localwt",
		NodeID:        "worker-lwt",
		NodeName:      "Worker LocalWT",
		WorkspaceRoot: filepath.Join(dir, "worker-ws"),
	})
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	go func() { _ = w.Run(wCtx) }()

	var exec Executor
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		exec, err = mgr.Get("worker-lwt")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("worker failed to register: %v", err)
	}

	// InspectWithOptions over RPC.
	infoOff, err := exec.InspectLocalPathWithOptions(ctx, srcDir, false)
	if err != nil || infoOff.Mode != "dir" || !infoOff.CanLocalWorktree {
		t.Fatalf("unexpected inspect off: %+v err=%v", infoOff, err)
	}
	infoOn, err := exec.InspectLocalPathWithOptions(ctx, srcDir, true)
	if err != nil || infoOn.Mode != "worktree" || !infoOn.LocalWorktreeEnabled {
		t.Fatalf("unexpected inspect on: %+v err=%v", infoOn, err)
	}

	// Prepare snapshot worktree on remote worker.
	prep, err := exec.PrepareWorkspace(ctx, "th-rpc-lwt", store.Channel{
		ID:                   "ch-lwt",
		RepoPath:             srcDir,
		LocalWorktreeEnabled: true,
	})
	if err != nil || !prep.LocalSnapshot || prep.WorkspaceType != "worktree" {
		t.Fatalf("unexpected remote prepare: %+v err=%v", prep, err)
	}

	// Commit change in remote worktree.
	if err := os.WriteFile(filepath.Join(prep.WorkspacePath, "hello.txt"), []byte("v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "hello.txt"},
		{"-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "update"},
	} {
		cmd := osexec.CommandContext(ctx, "git", args...)
		cmd.Dir = prep.WorkspacePath
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, out)
		}
	}

	// Push guard over RPC.
	if err := exec.PushBranch(ctx, prep.WorkspacePath, prep.BranchName); err == nil {
		t.Fatalf("expected push refusal on managed local snapshot")
	}

	// Apply without confirm preserves sentinel error across RPC.
	if _, err := exec.ApplyLocalChanges(ctx, workspace.ApplyLocalChangesRequest{
		WorkspacePath: prep.WorkspacePath,
		BaseRef:       prep.BaseRef,
		Confirm:       false,
	}); !errors.Is(err, workspace.ErrApplyConfirmRequired) {
		t.Fatalf("expected ErrApplyConfirmRequired over RPC, got %v", err)
	}

	// Preview + confirm apply over RPC.
	prev, err := exec.PreviewApplyLocalChanges(ctx, workspace.ApplyLocalChangesRequest{
		WorkspacePath: prep.WorkspacePath,
		BaseRef:       prep.BaseRef,
	})
	if err != nil || prev.Status != "preview" || prev.PlanID == "" {
		t.Fatalf("unexpected remote preview: %+v err=%v", prev, err)
	}
	applied, err := exec.ApplyLocalChanges(ctx, workspace.ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev.PlanID,
	})
	if err != nil || applied.Status != "applied" || applied.AppliedCount != 1 {
		t.Fatalf("unexpected remote apply: %+v err=%v", applied, err)
	}
	if b, err := os.ReadFile(filepath.Join(srcDir, "hello.txt")); err != nil || string(b) != "v2\n" {
		t.Fatalf("expected source updated via RPC, got %q err=%v", b, err)
	}

	// Non-snapshot workspace returns ErrNotLocalSnapshotWorkspace over RPC.
	nonSnap := filepath.Join(dir, "plain-not-snap")
	_ = os.MkdirAll(nonSnap, 0o755)
	if _, err := exec.PreviewApplyLocalChanges(ctx, workspace.ApplyLocalChangesRequest{WorkspacePath: nonSnap}); !errors.Is(err, workspace.ErrNotLocalSnapshotWorkspace) {
		t.Fatalf("expected ErrNotLocalSnapshotWorkspace over RPC, got %v", err)
	}
}
