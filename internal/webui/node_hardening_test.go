package webui

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

type nullMessenger struct{}

func (nullMessenger) SendProgress(_ context.Context, _ store.Thread, _ store.Agent, _ string) (string, error) {
	return "", nil
}
func (nullMessenger) EditProgress(_ context.Context, _ store.Thread, _ store.Agent, _, _ string) error {
	return nil
}
func (nullMessenger) DeleteProgress(_ context.Context, _ store.Thread, _ string) error { return nil }
func (nullMessenger) SendAgentSpeech(_ context.Context, _ store.Thread, _ store.Agent, _, _ string) (string, error) {
	return "", nil
}
func (nullMessenger) SendSystemMessage(_ context.Context, _ store.Thread, _ string) error { return nil }

func setupNodeHardeningServer(t *testing.T) (*store.Store, *scheduler.Scheduler, http.Handler, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, TurnBudget: 12},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", Title: "task",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-2", ChannelID: "ch-1", DiscordThreadID: "dth-2", Title: "task2",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	mockRT := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "ok\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	coord := approval.NewCoordinator(st, nil)
	sched := scheduler.New(st, map[string]runtime.Runtime{"mock": mockRT}, coord, nullMessenger{}, dir)

	local := node.NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{"mock": mockRT})
	nm := node.NewManager(local, coord, "tok", nil)
	sched.SetNodeManager(nm)

	srv := NewServer("127.0.0.1:0", "tok", filepath.Join(dir, "logs"), st, sched, coord, nil)
	srv.SetNodeManager(nm)
	srv.SetWorkspaceManager(workspace.NewManager(t.TempDir()))
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
		nm.Shutdown()
	})
	return st, sched, srv.Handler(), dbPath
}

func doReq(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var rdr *bytes.Reader
	if body != "" {
		rdr = bytes.NewReader([]byte(body))
	} else {
		rdr = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rdr)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func setThreadNodeRaw(t *testing.T, dbPath, threadID, nodeID, status string) {
	t.Helper()
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.Exec("UPDATE threads SET node_id = ?, status = ? WHERE id = ?", nodeID, status, threadID); err != nil {
		t.Fatal(err)
	}
}

func TestWebUIThreadNodeBindingAndUnknownEndpoints(t *testing.T) {
	ctx := context.Background()
	st, sched, h, dbPath := setupNodeHardeningServer(t)
	_ = sched

	// 1. Rebinding an already-bound thread is rejected.
	rec := doReq(t, h, http.MethodPut, "/api/threads/th-1/node", `{"node_id":"gpu-1"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 rebinding bound thread, got %d %s", rec.Code, rec.Body.String())
	}

	// 2. Legacy unbound thread can be bound; paused status clears.
	setThreadNodeRaw(t, dbPath, "th-1", "", "paused")
	rec = doReq(t, h, http.MethodPut, "/api/threads/th-1/node", `{"node_id":"gpu-1"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 binding legacy thread, got %d %s", rec.Code, rec.Body.String())
	}
	var bound store.Thread
	if err := json.Unmarshal(rec.Body.Bytes(), &bound); err != nil {
		t.Fatal(err)
	}
	if bound.NodeID != "gpu-1" || bound.Status != "open" {
		t.Fatalf("unexpected bound thread: %+v", bound)
	}

	// 3. Invalid node ids are rejected.
	for _, body := range []string{`{"node_id":""}`, `{"node_id":"a/b"}`, `{"node_id":"a b"}`} {
		rec = doReq(t, h, http.MethodPut, "/api/threads/th-2/node", body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d", body, rec.Code)
		}
	}

	// 4. resolve-unknown lifts the guard; retry-unknown on a healthy thread 409s.
	setThreadNodeRaw(t, dbPath, "th-1", "local", "outcome_unknown")
	if err := st.CreateRun(ctx, store.Run{ID: "run-u1", ThreadID: "th-1", AgentID: "executor", TriggerMsgID: 9, Status: "outcome_unknown"}); err != nil {
		t.Fatal(err)
	}
	rec = doReq(t, h, http.MethodPost, "/api/threads/th-1/resolve-unknown", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 resolve-unknown, got %d %s", rec.Code, rec.Body.String())
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("expected open after resolve, got %s", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-u1"); run.Status != "confirmed_done" {
		t.Fatalf("expected confirmed_done, got %s", run.Status)
	}

	rec = doReq(t, h, http.MethodPost, "/api/threads/th-2/retry-unknown", "")
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 retry-unknown without unknown outcome, got %d", rec.Code)
	}

	// 5. retry-unknown with an offline bound node keeps the guard (409).
	setThreadNodeRaw(t, dbPath, "th-2", "ghost-node", "outcome_unknown")
	if err := st.CreateRun(ctx, store.Run{ID: "run-u2", ThreadID: "th-2", AgentID: "executor", TriggerMsgID: 5, Status: "outcome_unknown"}); err != nil {
		t.Fatal(err)
	}
	rec = doReq(t, h, http.MethodPost, "/api/threads/th-2/retry-unknown", "")
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 retry on offline node, got %d %s", rec.Code, rec.Body.String())
	}
	if th, _ := st.GetThread(ctx, "th-2"); th.Status != "outcome_unknown" {
		t.Fatalf("guard must survive failed retry, got %s", th.Status)
	}

	// 6. Cleanup queue: list, retry on offline node keeps record, delete.
	// (Successful local-node cleanup is covered by the node package flush test;
	// here the server wsMgr root differs from the target so only failure paths
	// and record lifecycle are exercised.)
	if err := st.CreatePendingCleanup(ctx, store.PendingCleanup{
		ID: "cln-1", ThreadID: "th-9", NodeID: "ghost-node",
		WorkspacePath: filepath.Join(t.TempDir(), "ws-deleted"), WorkspaceType: "empty", LastError: "offline",
	}); err != nil {
		t.Fatal(err)
	}
	rec = doReq(t, h, http.MethodGet, "/api/cleanups", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "cln-1") {
		t.Fatalf("expected cleanup listed, got %d %s", rec.Code, rec.Body.String())
	}

	// Retry against an offline node fails and keeps the record.
	rec = doReq(t, h, http.MethodPost, "/api/cleanups/cln-1/retry", `{"node_id":"ghost-node"}`)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 retry on offline node, got %d %s", rec.Code, rec.Body.String())
	}
	if _, err := st.GetPendingCleanup(ctx, "cln-1"); err != nil {
		t.Fatalf("cleanup record should survive failed retry: %v", err)
	}

	rec = doReq(t, h, http.MethodDelete, "/api/cleanups/cln-1", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 delete cleanup, got %d", rec.Code)
	}
	if _, err := st.GetPendingCleanup(ctx, "cln-1"); err == nil {
		t.Fatal("expected cleanup record deleted")
	}
}

func TestWebUIDeleteThreadDefersCleanupWhenNodeOffline(t *testing.T) {
	ctx := context.Background()
	st, _, h, _ := setupNodeHardeningServer(t)

	// Rebind th-2 to a node that is not connected; deleting it must defer the
	// workspace cleanup into pending_cleanups instead of dropping it.
	if err := st.UpdateThreadNodeID(ctx, "th-2", "ghost-node"); err != nil {
		t.Fatal(err)
	}
	rec := doReq(t, h, http.MethodDelete, "/api/threads/th-2", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("delete failed: %d %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		OK              bool `json:"ok"`
		CleanupDeferred bool `json:"cleanup_deferred"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.OK || !resp.CleanupDeferred {
		t.Fatalf("expected cleanup_deferred=true, got %+v", resp)
	}
	items, err := st.ListPendingCleanups(ctx)
	if err != nil || len(items) != 1 || items[0].NodeID != "ghost-node" {
		t.Fatalf("expected one deferred cleanup for ghost-node, got %+v err=%v", items, err)
	}
	if _, err := st.GetThread(ctx, "th-2"); err == nil {
		t.Fatal("thread should be deleted")
	}
}

// While an update drain is engaged, workspace-mutating and thread-
// lifecycle endpoints must refuse new work; read-only queries, message
// posting (persisted for post-restart recovery) and stop stay reachable.
func TestDrainGuardBlocksMutationsKeepsReads(t *testing.T) {
	_, sched, h, _ := setupNodeHardeningServer(t)
	sched.SetUpdateDraining(true)
	defer sched.SetUpdateDraining(false)

	blocked := []struct{ method, path string }{
		{http.MethodPost, "/api/threads/th-1/reset"},
		{http.MethodDelete, "/api/threads/th-1"},
		{http.MethodPut, "/api/threads/th-1/node"},
		{http.MethodPost, "/api/cleanups/cln-1/retry"},
		{http.MethodDelete, "/api/cleanups/cln-1"},
		{http.MethodPut, "/api/channels/ch-1/memory"},
	}
	for _, tc := range blocked {
		rec := doReq(t, h, tc.method, tc.path, `{}`)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s %s during drain: got %d want 409", tc.method, tc.path, rec.Code)
		}
	}

	allowed := []struct {
		method, path, body string
		want               int
	}{
		{http.MethodGet, "/api/threads/th-1/messages", "", http.StatusOK},
		{http.MethodGet, "/api/threads", "", http.StatusOK},
		{http.MethodPost, "/api/threads/th-1/messages", `{"content":"升级期间的消息"}`, http.StatusOK},
		{http.MethodPost, "/api/threads/th-1/stop", "", http.StatusOK},
	}
	for _, tc := range allowed {
		rec := doReq(t, h, tc.method, tc.path, tc.body)
		if rec.Code != tc.want {
			t.Fatalf("%s %s during drain: got %d want %d (body %s)", tc.method, tc.path, rec.Code, tc.want, rec.Body.String())
		}
	}
}
