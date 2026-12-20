package node

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func TestRemoteStorageRPCAndLegacyWorkerRejection(t *testing.T) {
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
	mgr := NewManager(local, coord, "tok-cap", nil)
	defer mgr.Shutdown()

	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	// 1. Connect a current worker and verify capabilities + storage RPCs.
	workerWSRoot := filepath.Join(dir, "worker-ws")
	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok-cap",
		NodeID:        "worker-new",
		NodeName:      "New Worker",
		WorkspaceRoot: workerWSRoot,
	})
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	go func() { _ = w.Run(wCtx) }()

	var newExec Executor
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		newExec, err = mgr.Get("worker-new")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("new worker failed to register: %v", err)
	}
	caps := newExec.Info().Capabilities
	if !caps.LocalWorktree || !caps.StorageRPC {
		t.Fatalf("expected new worker to advertise LocalWorktree and StorageRPC, got %+v", caps)
	}

	// Prepare a managed local snapshot with an ignored node_modules directory.
	srcDir := filepath.Join(dir, "plain-src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "package.json"), []byte(`{"name":"demo"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, ".gitignore"), []byte("node_modules/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	prep, err := newExec.PrepareWorkspace(ctx, "th-stor-rpc", store.Channel{
		ID:                   "ch-stor",
		RepoPath:             srcDir,
		LocalWorktreeEnabled: true,
	})
	if err != nil {
		t.Fatalf("PrepareWorkspace: %v", err)
	}
	depDir := filepath.Join(prep.WorkspacePath, "node_modules", "pkg")
	if err := os.MkdirAll(depDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(depDir, "index.js"), make([]byte, 8192), 0o644); err != nil {
		t.Fatal(err)
	}

	report, err := newExec.InspectStorage(ctx, workspace.StorageStatsRequest{IncludeCandidates: true})
	if err != nil {
		t.Fatalf("InspectStorage over RPC: %v", err)
	}
	var foundSnap bool
	for _, ws := range report.Workspaces {
		if ws.RelPath == "th-stor-rpc" && ws.IsLocalSnapshot {
			foundSnap = true
		}
	}
	if !foundSnap {
		t.Fatalf("expected InspectStorage to detect managed local snapshot metadata, got %+v", report.Workspaces)
	}
	if report.Categories[workspace.StorageCategoryGitObjects].LogicalBytes <= 0 {
		t.Fatalf("expected _local_repos counted under git_objects, got %+v", report.Categories)
	}

	prev, err := newExec.PreviewDepCleanup(ctx, workspace.DepCleanupPreviewRequest{Workspaces: []string{"th-stor-rpc"}})
	if err != nil {
		t.Fatalf("PreviewDepCleanup over RPC: %v", err)
	}
	if prev.EligibleCount != 1 {
		t.Fatalf("expected 1 eligible dep candidate, got %+v", prev)
	}
	c := prev.Candidates[0]
	cleanRes, err := newExec.CleanDeps(ctx, workspace.DepCleanupRequest{
		Targets: []workspace.DepCleanupTarget{{
			WorkspaceRelPath:    c.WorkspaceRelPath,
			DepRelPath:          c.DepRelPath,
			ExpectedFingerprint: c.Fingerprint,
		}},
		RequireFingerprint: true,
	})
	if err != nil {
		t.Fatalf("CleanDeps over RPC: %v", err)
	}
	if cleanRes.RemovedCount != 1 || cleanRes.RemovedLogicalBytes <= 0 {
		t.Fatalf("unexpected CleanDeps result: %+v", cleanRes)
	}

	// 2. Connect a simulated legacy worker (no LocalWorktree / StorageRPC capabilities).
	dialer := websocket.Dialer{}
	conn, _, err := dialer.Dial(wsURL, http.Header{"Authorization": []string{"Bearer tok-cap"}})
	if err != nil {
		t.Fatalf("legacy worker dial: %v", err)
	}
	defer conn.Close()

	helloPayload, _ := json.Marshal(NodeInfo{
		ID:       "worker-old",
		Name:     "Old Worker",
		Runtimes: []string{"mock"},
		// ProtocolVersion 0, empty Capabilities
	})
	if err := conn.WriteJSON(Envelope{Type: msgTypeHello, Payload: helloPayload}); err != nil {
		t.Fatal(err)
	}
	var ack Envelope
	if err := conn.ReadJSON(&ack); err != nil || ack.Type != msgTypeHelloAck {
		t.Fatalf("expected hello_ack, got %+v err=%v", ack, err)
	}

	// Answer any unexpected request with "unknown method" like an old worker.
	legacyReqSeen := make(chan string, 4)
	go func() {
		for {
			var env Envelope
			if err := conn.ReadJSON(&env); err != nil {
				return
			}
			if env.Type == msgTypeReq {
				legacyReqSeen <- env.Method
				_ = conn.WriteJSON(Envelope{
					Type:  msgTypeResp,
					ID:    env.ID,
					Error: `unknown method "` + env.Method + `"`,
				})
			}
		}
	}()

	var oldExec Executor
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		oldExec, err = mgr.Get("worker-old")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("old worker failed to register: %v", err)
	}

	// Managed local worktree prepare MUST be refused without contacting legacy worker.
	if _, err := oldExec.PrepareWorkspace(ctx, "th-old-lwt", store.Channel{
		ID:                   "ch-old",
		RepoPath:             srcDir,
		LocalWorktreeEnabled: true,
	}); !errors.Is(err, ErrLocalWorktreeUnsupported) {
		t.Fatalf("expected ErrLocalWorktreeUnsupported for legacy worker PrepareWorkspace, got %v", err)
	}

	// Inspect with local_worktree_enabled=true MUST return unsupported mode & error.
	info, err := oldExec.InspectLocalPathWithOptions(ctx, srcDir, true)
	if !errors.Is(err, ErrLocalWorktreeUnsupported) || info.Mode != "unsupported" {
		t.Fatalf("expected unsupported inspect result, got %+v err=%v", info, err)
	}

	// Syncback & storage RPCs MUST be rejected cleanly.
	if _, err := oldExec.PreviewApplyLocalChanges(ctx, workspace.ApplyLocalChangesRequest{WorkspacePath: "/tmp/x"}); !errors.Is(err, ErrLocalWorktreeUnsupported) {
		t.Fatalf("expected ErrLocalWorktreeUnsupported for preview syncback, got %v", err)
	}
	if _, err := oldExec.ApplyLocalChanges(ctx, workspace.ApplyLocalChangesRequest{WorkspacePath: "/tmp/x", Confirm: true}); !errors.Is(err, ErrLocalWorktreeUnsupported) {
		t.Fatalf("expected ErrLocalWorktreeUnsupported for apply syncback, got %v", err)
	}
	if _, err := oldExec.InspectStorage(ctx, workspace.StorageStatsRequest{}); !errors.Is(err, ErrStorageRPCUnsupported) {
		t.Fatalf("expected ErrStorageRPCUnsupported for InspectStorage, got %v", err)
	}
	if _, err := oldExec.PreviewDepCleanup(ctx, workspace.DepCleanupPreviewRequest{}); !errors.Is(err, ErrStorageRPCUnsupported) {
		t.Fatalf("expected ErrStorageRPCUnsupported for PreviewDepCleanup, got %v", err)
	}
	if _, err := oldExec.CleanDeps(ctx, workspace.DepCleanupRequest{AllEligible: true}); !errors.Is(err, ErrStorageRPCUnsupported) {
		t.Fatalf("expected ErrStorageRPCUnsupported for CleanDeps, got %v", err)
	}

	// Confirm none of the rejected calls were sent to the legacy worker.
	select {
	case m := <-legacyReqSeen:
		t.Fatalf("rejected capability call leaked RPC %q to legacy worker", m)
	default:
	}
}
