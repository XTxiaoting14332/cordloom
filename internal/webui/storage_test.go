package webui

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"cordloom/internal/approval"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func runGitTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func doJSONReq(t *testing.T, handler http.Handler, method, target, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, target, &buf)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestStorageAndSyncbackEndToEnd(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	wsRoot := filepath.Join(tmp, "ws-root")
	srcDir := filepath.Join(tmp, "plain-project")
	directDir := filepath.Join(tmp, "direct-project")
	for _, d := range []string{srcDir, directDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(srcDir, "app.txt"), []byte("line1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "package.json"), []byte(`{"name":"demo"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, ".gitignore"), []byte("node_modules/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directDir, "note.txt"), []byte("keep\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(filepath.Join(tmp, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.CheckpointAndClose()

	if err := st.CreateAgent(ctx, store.Agent{
		ID: "ag-1", Name: "Worker", Runtime: "mock", Mode: "auto", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}

	wsMgr := workspace.NewManager(wsRoot)
	rts := map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)}
	coord := approval.NewCoordinator(st, nil)
	sched := scheduler.New(st, rts, coord, nil, filepath.Join(tmp, "logs"))
	sched.SetWorkspaceManager(wsMgr)
	local := node.NewLocalNode(wsMgr, rts)
	nodeMgr := node.NewManager(local, coord, "worker-tok", nil)
	defer nodeMgr.Shutdown()
	sched.SetNodeManager(nodeMgr)

	const authToken = "secret-webui-token"
	srv := NewServer("127.0.0.1:0", authToken, filepath.Join(tmp, "logs"), st, sched, coord, nil)
	srv.SetWorkspaceManager(wsMgr)
	srv.SetNodeManager(nodeMgr)
	h := srv.Handler()

	// 1. Auth enforcement on all storage & syncback endpoints.
	for _, ep := range []struct{ method, path string }{
		{http.MethodGet, "/api/storage/overview"},
		{http.MethodPost, "/api/storage/scan"},
		{http.MethodPost, "/api/storage/cleanup/preview"},
		{http.MethodPost, "/api/storage/cleanup/execute"},
		{http.MethodPost, "/api/storage/worktrees/th-a/syncback/preview"},
		{http.MethodPost, "/api/storage/worktrees/th-a/syncback/execute"},
	} {
		rec := doJSONReq(t, h, ep.method, ep.path, "", map[string]any{})
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s without token expected 401, got %d", ep.method, ep.path, rec.Code)
		}
	}

	// 2. Path inspection reflects local_worktree_enabled accurately.
	recOff := doJSONReq(t, h, http.MethodGet, "/api/workspace/inspect?path="+srcDir, authToken, nil)
	if recOff.Code != http.StatusOK {
		t.Fatalf("inspect off status=%d body=%s", recOff.Code, recOff.Body.String())
	}
	var inspOff workspace.LocalPathInfo
	_ = json.Unmarshal(recOff.Body.Bytes(), &inspOff)
	if inspOff.Mode != "dir" || !inspOff.CanLocalWorktree || inspOff.LocalWorktreeEnabled {
		t.Fatalf("unexpected inspect off: %+v", inspOff)
	}
	recOn := doJSONReq(t, h, http.MethodGet, "/api/workspace/inspect?path="+srcDir+"&local_worktree_enabled=true", authToken, nil)
	var inspOn workspace.LocalPathInfo
	_ = json.Unmarshal(recOn.Body.Bytes(), &inspOn)
	if inspOn.Mode != "worktree" || !inspOn.CanLocalWorktree || !inspOn.LocalWorktreeEnabled {
		t.Fatalf("unexpected inspect on: %+v", inspOn)
	}

	// 3. Channel persistence for local_worktree_enabled.
	chCreate := doJSONReq(t, h, http.MethodPost, "/api/channels", authToken, map[string]any{
		"id":                     "ch-lwt",
		"discord_channel_id":     "dc-lwt",
		"name":                   "Local Isolated",
		"default_agent_id":       "ag-1",
		"node_id":                "local",
		"repo_path":              srcDir,
		"local_worktree_enabled": true,
		"auto_push_branch":       false,
	})
	if chCreate.Code != http.StatusCreated {
		t.Fatalf("create channel failed: %d %s", chCreate.Code, chCreate.Body.String())
	}
	chList := doJSONReq(t, h, http.MethodGet, "/api/channels", authToken, nil)
	var channels []store.Channel
	if err := json.Unmarshal(chList.Body.Bytes(), &channels); err != nil {
		t.Fatal(err)
	}
	if len(channels) != 1 || !channels[0].LocalWorktreeEnabled {
		t.Fatalf("expected persisted local_worktree_enabled=true, got %+v", channels)
	}
	ch := channels[0]

	// Also test legacy worker rejection via WebUI inspect and channel save.
	wsSrv := httptest.NewServer(http.HandlerFunc(nodeMgr.HandleWorkerWS))
	defer wsSrv.Close()
	wsURL := "ws" + strings.TrimPrefix(wsSrv.URL, "http")
	var dialer websocket.Dialer
	wConn, _, err := dialer.Dial(wsURL, http.Header{"Authorization": []string{"Bearer worker-tok"}})
	if err != nil {
		t.Fatal(err)
	}
	defer wConn.Close()
	hello, _ := json.Marshal(node.NodeInfo{ID: "old-w", Name: "Legacy", Runtimes: []string{"mock"}})
	_ = wConn.WriteJSON(node.Envelope{Type: "hello", Payload: hello})
	var ack node.Envelope
	_ = wConn.ReadJSON(&ack)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := nodeMgr.Get("old-w"); err == nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	oldInsp := doJSONReq(t, h, http.MethodGet, "/api/workspace/inspect?node_id=old-w&path="+srcDir+"&local_worktree_enabled=true", authToken, nil)
	var oldInspRes workspace.LocalPathInfo
	_ = json.Unmarshal(oldInsp.Body.Bytes(), &oldInspRes)
	if oldInspRes.Mode != "unsupported" {
		t.Fatalf("expected unsupported mode for legacy worker inspect, got %+v", oldInspRes)
	}
	oldChSave := doJSONReq(t, h, http.MethodPost, "/api/channels", authToken, map[string]any{
		"id":                     "ch-old",
		"discord_channel_id":     "dc-old",
		"name":                   "Legacy Blocked",
		"default_agent_id":       "ag-1",
		"node_id":                "old-w",
		"repo_path":              srcDir,
		"local_worktree_enabled": true,
	})
	if oldChSave.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 rejecting local_worktree_enabled on legacy worker, got %d %s", oldChSave.Code, oldChSave.Body.String())
	}

	// 4. Prepare two isolated managed local snapshot threads + one direct dir thread.
	prepA, err := wsMgr.Prepare(ctx, "th-a", ch)
	if err != nil {
		t.Fatalf("prepare th-a: %v", err)
	}
	prepB, err := wsMgr.Prepare(ctx, "th-b", ch)
	if err != nil {
		t.Fatalf("prepare th-b: %v", err)
	}
	if !prepA.LocalSnapshot || !prepB.LocalSnapshot {
		t.Fatalf("expected local snapshot mode for both threads")
	}
	// Shared bare object store verification.
	commonA := runGitTest(t, prepA.WorkspacePath, "rev-parse", "--git-common-dir")
	commonB := runGitTest(t, prepB.WorkspacePath, "rev-parse", "--git-common-dir")
	if commonA != commonB || !strings.Contains(commonA, workspace.LocalReposDirName) {
		t.Fatalf("expected shared _local_repos common dir, got A=%s B=%s", commonA, commonB)
	}
	// No push allowed.
	if err := workspace.PushBranch(ctx, prepA.WorkspacePath, prepA.BranchName); err == nil {
		t.Fatalf("expected PushBranch refused on managed local snapshot")
	}

	// Commit conflicting changes in th-a and th-b; original srcDir untouched.
	if err := os.WriteFile(filepath.Join(prepA.WorkspacePath, "app.txt"), []byte("from-thread-a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, prepA.WorkspacePath, "add", "app.txt")
	runGitTest(t, prepA.WorkspacePath, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "edit A")

	if err := os.WriteFile(filepath.Join(prepB.WorkspacePath, "app.txt"), []byte("from-thread-b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, prepB.WorkspacePath, "add", "app.txt")
	runGitTest(t, prepB.WorkspacePath, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "edit B")

	if orig, _ := os.ReadFile(filepath.Join(srcDir, "app.txt")); string(orig) != "line1\n" {
		t.Fatalf("original source directory was mutated during isolated work: %q", orig)
	}

	// Add ignored independent dependency directory to th-a.
	depFile := filepath.Join(prepA.WorkspacePath, "node_modules", "bigpkg", "bundle.js")
	if err := os.MkdirAll(filepath.Dir(depFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(depFile, bytes.Repeat([]byte("x"), 64*1024), 0o644); err != nil {
		t.Fatal(err)
	}

	// Persist threads.
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-a", ChannelID: ch.ID, DiscordThreadID: "d-a", Title: "Thread A",
		WorkspacePath: prepA.WorkspacePath, WorkspaceType: prepA.WorkspaceType,
		BranchName: prepA.BranchName, BaseRef: prepA.BaseRef, NodeID: "local", Status: "open",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-b", ChannelID: ch.ID, DiscordThreadID: "d-b", Title: "Thread B",
		WorkspacePath: prepB.WorkspacePath, WorkspaceType: prepB.WorkspaceType,
		BranchName: prepB.BranchName, BaseRef: prepB.BaseRef, NodeID: "local", Status: "open",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-dir", ChannelID: ch.ID, DiscordThreadID: "d-dir", Title: "Direct Dir",
		WorkspacePath: directDir, WorkspaceType: "dir", NodeID: "local", Status: "open",
	}); err != nil {
		t.Fatal(err)
	}

	// 5. Reject arbitrary file path fields & invalid thread IDs.
	for _, bad := range []map[string]any{
		{"thread_ids": []string{"th-a"}, "path": "/etc/passwd"},
		{"thread_ids": []string{"th-a"}, "targets": []string{"/tmp"}},
		{"thread_ids": []string{"../etc"}},
		{"thread_ids": []string{"th-a"}, "mode": "all"},
	} {
		rec := doJSONReq(t, h, http.MethodPost, "/api/storage/cleanup/preview", authToken, bad)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for bad cleanup preview %v, got %d %s", bad, rec.Code, rec.Body.String())
		}
	}
	if rec := doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-a/syncback/preview", authToken, map[string]any{"source_path": "/tmp"}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for syncback preview with arbitrary path, got %d %s", rec.Code, rec.Body.String())
	}

	// 6. Overview reports managed_local, shared git_objects, reclaimable bytes, and protects direct_dir.
	ovRec := doJSONReq(t, h, http.MethodGet, "/api/storage/overview?node_id=local", authToken, nil)
	if ovRec.Code != http.StatusOK {
		t.Fatalf("overview status=%d body=%s", ovRec.Code, ovRec.Body.String())
	}
	var ovBefore storageOverviewDTO
	if err := json.Unmarshal(ovRec.Body.Bytes(), &ovBefore); err != nil {
		t.Fatal(err)
	}
	var thA, thDir *storageThreadEntryDTO
	for i := range ovBefore.Threads {
		switch ovBefore.Threads[i].ThreadID {
		case "th-a":
			thA = &ovBefore.Threads[i]
		case "th-dir":
			thDir = &ovBefore.Threads[i]
		}
	}
	if thA == nil || thA.WorkspaceType != "managed_local" || !thA.SyncbackAvail || !thA.CanCleanDeps || thA.ReclaimableBytes <= 0 {
		t.Fatalf("unexpected th-a overview entry: %+v", thA)
	}
	if thDir == nil || !thDir.Protected || thDir.ProtectedCode != "direct_dir" || thDir.CanCleanDeps {
		t.Fatalf("expected direct dir protected, got %+v", thDir)
	}
	var hasGitObj bool
	for _, cat := range ovBefore.Categories {
		if cat.Key == "git_objects" && cat.Bytes > 0 {
			hasGitObj = true
		}
	}
	if !hasGitObj {
		t.Fatalf("expected git_objects category for _local_repos, got %+v", ovBefore.Categories)
	}

	// 7. Cleanup protection: active DAG & running/dirty race protection.
	if err := st.CreateTaskGraph(ctx, store.TaskGraph{
		ID: "g-1", ThreadID: "th-a", CoordinatorAgentID: "ag-1", Status: "active",
	}, nil); err != nil {
		t.Fatal(err)
	}
	dagPrev := doJSONReq(t, h, http.MethodPost, "/api/storage/cleanup/preview", authToken, map[string]any{
		"thread_ids": []string{"th-a"},
	})
	var dagPrevResp storageCleanupPreviewRespDTO
	_ = json.Unmarshal(dagPrev.Body.Bytes(), &dagPrevResp)
	if dagPrevResp.CleanableCount != 0 || dagPrevResp.SkippedCount != 1 {
		t.Fatalf("expected active DAG thread skipped in preview, got %+v", dagPrevResp)
	}
	if err := st.SetTaskGraphStatus(ctx, "g-1", []string{"active"}, "done", "ok"); err != nil {
		t.Fatal(err)
	}

	// Preview while clean & idle, then dirty workspace before execute -> MUST skip/refuse!
	racePrevRec := doJSONReq(t, h, http.MethodPost, "/api/storage/cleanup/preview", authToken, map[string]any{
		"thread_ids": []string{"th-a"},
	})
	var racePrev storageCleanupPreviewRespDTO
	_ = json.Unmarshal(racePrevRec.Body.Bytes(), &racePrev)
	if racePrev.CleanableCount != 1 || racePrev.PreviewID == "" {
		t.Fatalf("expected cleanable preview, got %+v", racePrev)
	}
	untracked := filepath.Join(prepA.WorkspacePath, "dirty.txt")
	if err := os.WriteFile(untracked, []byte("unsaved\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Missing confirm must be 400.
	if rec := doJSONReq(t, h, http.MethodPost, "/api/storage/cleanup/execute", authToken, map[string]any{
		"preview_id": racePrev.PreviewID, "thread_ids": []string{"th-a"}, "confirm": false,
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 without confirm, got %d", rec.Code)
	}
	raceExecRec := doJSONReq(t, h, http.MethodPost, "/api/storage/cleanup/execute", authToken, map[string]any{
		"preview_id": racePrev.PreviewID, "thread_ids": []string{"th-a"}, "confirm": true,
	})
	var raceExec storageCleanupExecuteRespDTO
	_ = json.Unmarshal(raceExecRec.Body.Bytes(), &raceExec)
	if raceExec.SucceededCount != 0 || raceExec.SkippedCount != 1 {
		t.Fatalf("expected dirty race execute skipped, got %+v", raceExec)
	}
	if _, err := os.Stat(depFile); err != nil {
		t.Fatalf("dep file must survive dirty race protection: %v", err)
	}
	_ = os.Remove(untracked)

	// Re-preview & execute when clean and idle -> frees space & removes node_modules.
	cleanPrevRec := doJSONReq(t, h, http.MethodPost, "/api/storage/cleanup/preview", authToken, map[string]any{
		"thread_ids": []string{"th-a"},
	})
	var cleanPrev storageCleanupPreviewRespDTO
	_ = json.Unmarshal(cleanPrevRec.Body.Bytes(), &cleanPrev)
	if cleanPrev.CleanableCount != 1 {
		t.Fatalf("expected clean preview after removing dirty file, got %+v", cleanPrev)
	}
	cleanExecRec := doJSONReq(t, h, http.MethodPost, "/api/storage/cleanup/execute", authToken, map[string]any{
		"preview_id": cleanPrev.PreviewID, "thread_ids": []string{"th-a"}, "confirm": true,
	})
	if cleanExecRec.Code != http.StatusOK {
		t.Fatalf("cleanup execute status=%d body=%s", cleanExecRec.Code, cleanExecRec.Body.String())
	}
	var cleanExec storageCleanupExecuteRespDTO
	_ = json.Unmarshal(cleanExecRec.Body.Bytes(), &cleanExec)
	if cleanExec.SucceededCount != 1 || cleanExec.FreedBytes <= 0 {
		t.Fatalf("expected cleanup success with freed bytes, got %+v", cleanExec)
	}
	if _, err := os.Stat(filepath.Join(prepA.WorkspacePath, "node_modules")); !os.IsNotExist(err) {
		t.Fatalf("expected node_modules removed")
	}
	// Replay of one-time preview_id must be rejected.
	if rec := doJSONReq(t, h, http.MethodPost, "/api/storage/cleanup/execute", authToken, map[string]any{
		"preview_id": cleanPrev.PreviewID, "thread_ids": []string{"th-a"}, "confirm": true,
	}); rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on replayed preview_id, got %d", rec.Code)
	}

	// Verify after-cleanup overview bytes dropped.
	ovAfterRec := doJSONReq(t, h, http.MethodGet, "/api/storage/overview?node_id=local", authToken, nil)
	var ovAfter storageOverviewDTO
	_ = json.Unmarshal(ovAfterRec.Body.Bytes(), &ovAfter)
	if ovAfter.TotalWorkspaceBytes >= ovBefore.TotalWorkspaceBytes {
		t.Fatalf("expected workspace bytes to shrink after cleanup: before=%d after=%d",
			ovBefore.TotalWorkspaceBytes, ovAfter.TotalWorkspaceBytes)
	}

	// 8. Syncback preview & execute for th-a, then conflict protection for th-b.
	sbPrevARec := doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-a/syncback/preview", authToken, nil)
	if sbPrevARec.Code != http.StatusOK {
		t.Fatalf("syncback preview A status=%d body=%s", sbPrevARec.Code, sbPrevARec.Body.String())
	}
	var sbPrevA syncbackPreviewRespDTO
	_ = json.Unmarshal(sbPrevARec.Body.Bytes(), &sbPrevA)
	if !sbPrevA.CanApply || sbPrevA.HasConflicts || sbPrevA.ChangedFiles != 1 || sbPrevA.TargetPath == "" || sbPrevA.SourcePath != prepA.WorkspacePath {
		t.Fatalf("unexpected syncback preview A: %+v", sbPrevA)
	}
	// Confirm=false rejected.
	if rec := doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-a/syncback/execute", authToken, map[string]any{
		"preview_id": sbPrevA.PreviewID, "confirm": false,
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for syncback confirm=false, got %d", rec.Code)
	}
	// Wrong thread ID rejected.
	if rec := doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-b/syncback/execute", authToken, map[string]any{
		"preview_id": sbPrevA.PreviewID, "confirm": true,
	}); rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 for mismatched thread preview_id, got %d", rec.Code)
	}

	// Re-preview A, then modify source externally before execute -> MUST return 409 Conflict and preserve external edit.
	sbPrevARec = doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-a/syncback/preview", authToken, nil)
	_ = json.Unmarshal(sbPrevARec.Body.Bytes(), &sbPrevA)
	if !sbPrevA.CanApply || sbPrevA.PreviewID == "" {
		t.Fatalf("expected cleanable syncback preview A, got %+v", sbPrevA)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "app.txt"), []byte("external-user-edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sbRaceRec := doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-a/syncback/execute", authToken, map[string]any{
		"preview_id": sbPrevA.PreviewID, "confirm": true,
	})
	if sbRaceRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on external edit race, got %d %s", sbRaceRec.Code, sbRaceRec.Body.String())
	}
	if b, _ := os.ReadFile(filepath.Join(srcDir, "app.txt")); string(b) != "external-user-edit\n" {
		t.Fatalf("external edit was overwritten: %q", b)
	}
	// Restore original baseline and apply A cleanly.
	if err := os.WriteFile(filepath.Join(srcDir, "app.txt"), []byte("line1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Re-preview A and apply cleanly.
	sbPrevARec = doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-a/syncback/preview", authToken, nil)
	_ = json.Unmarshal(sbPrevARec.Body.Bytes(), &sbPrevA)
	sbExecARec := doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-a/syncback/execute", authToken, map[string]any{
		"preview_id": sbPrevA.PreviewID, "confirm": true,
	})
	if sbExecARec.Code != http.StatusOK {
		t.Fatalf("syncback execute A status=%d body=%s", sbExecARec.Code, sbExecARec.Body.String())
	}
	if b, _ := os.ReadFile(filepath.Join(srcDir, "app.txt")); string(b) != "from-thread-a\n" {
		t.Fatalf("expected source updated by thread A, got %q", b)
	}

	// Thread B now conflicts with source modified by thread A!
	sbPrevBRec := doJSONReq(t, h, http.MethodPost, "/api/storage/worktrees/th-b/syncback/preview", authToken, nil)
	var sbPrevB syncbackPreviewRespDTO
	_ = json.Unmarshal(sbPrevBRec.Body.Bytes(), &sbPrevB)
	if sbPrevB.CanApply || !sbPrevB.HasConflicts || len(sbPrevB.Conflicts) == 0 {
		t.Fatalf("expected conflict on thread B syncback preview, got %+v", sbPrevB)
	}

	// Verify fail-closed when scheduler is nil (cannot verify live state).
	noSchedSrv := NewServer("127.0.0.1:0", authToken, filepath.Join(tmp, "logs"), st, nil, coord, nil)
	noSchedSrv.SetWorkspaceManager(wsMgr)
	noSchedOv := doJSONReq(t, noSchedSrv.Handler(), http.MethodGet, "/api/storage/overview?node_id=local", authToken, nil)
	var noSchedOV storageOverviewDTO
	_ = json.Unmarshal(noSchedOv.Body.Bytes(), &noSchedOV)
	for _, th := range noSchedOV.Threads {
		if !th.Protected || th.CanCleanDeps {
			t.Fatalf("expected all threads protected when scheduler is nil, got %+v", th)
		}
	}
}
