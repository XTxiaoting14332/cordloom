package webui

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
	"github.com/gorilla/websocket"
)

func TestWebUIAuthMaskDeleteAndLogBoundary(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	logDir := filepath.Join(dir, "logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults: config.Defaults{MaxConcurrentRuns: 1, MaxIdleACPProcs: 1, TurnBudget: 12, TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10},
		SeedChannels: []config.SeedChannel{
			{DiscordChannelID: "dc-1", Name: "dev"},
		},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	_ = st.UpdateChannelWebhook(ctx, "ch-1", "https://discord.com/api/v10/webhooks/111/supersecret")

	coord := approval.NewCoordinator(st, nil)
	srv := NewServer("127.0.0.1:0", "secret-tok", logDir, st, nil, coord, nil)
	h := srv.Handler()

	// 1. Unauthorized request must fail 401
	req := httptest.NewRequest(http.MethodGet, "/api/channels", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// 2. Login cookie must have HttpOnly + SameSite=Strict
	loginReq := httptest.NewRequest(http.MethodPost, "/api/login", bytes.NewBufferString(`{"token":"secret-tok"}`))
	loginRec := httptest.NewRecorder()
	h.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("login failed: %d", loginRec.Code)
	}
	cookies := loginRec.Result().Cookies()
	if len(cookies) == 0 || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteStrictMode {
		t.Fatalf("expected HttpOnly Strict cookie, got %+v", cookies)
	}

	// 3. Channel list masks webhook URL
	chReq := httptest.NewRequest(http.MethodGet, "/api/channels", nil)
	chReq.Header.Set("Authorization", "Bearer secret-tok")
	chRec := httptest.NewRecorder()
	h.ServeHTTP(chRec, chReq)
	if chRec.Code != http.StatusOK || strings.Contains(chRec.Body.String(), "supersecret") || !strings.Contains(chRec.Body.String(), "***") {
		t.Fatalf("expected masked webhook, got %d %s", chRec.Code, chRec.Body.String())
	}

	// 4. Referenced agent delete returns 409 Conflict; ?force=1&reassign_to=... reassigns & deletes
	delReq := httptest.NewRequest(http.MethodDelete, "/api/agents/planner", nil)
	delReq.Header.Set("Authorization", "Bearer secret-tok")
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 for referenced agent, got %d", delRec.Code)
	}

	forceDelReq := httptest.NewRequest(http.MethodDelete, "/api/agents/planner?force=1&reassign_to=executor", nil)
	forceDelReq.Header.Set("Authorization", "Bearer secret-tok")
	forceDelRec := httptest.NewRecorder()
	h.ServeHTTP(forceDelRec, forceDelReq)
	if forceDelRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on force delete with reassign, got %d %s", forceDelRec.Code, forceDelRec.Body.String())
	}
	chAfter, err := st.GetChannel(ctx, "ch-1")
	if err != nil || chAfter.DefaultAgentID != "executor" {
		t.Fatalf("expected ch-1 reassigned to executor, got %+v err=%v", chAfter, err)
	}

	// 5. Log path outside logDir must be rejected 403
	outsideFile := filepath.Join(dir, "secret.txt")
	_ = os.WriteFile(outsideFile, []byte("secret"), 0o644)
	_ = st.CreateRun(ctx, store.Run{ID: "run-evil", ThreadID: "th-1", AgentID: "planner", Status: "done", LogPath: outsideFile})

	logReq := httptest.NewRequest(http.MethodGet, "/api/runs/run-evil/log", nil)
	logReq.Header.Set("Authorization", "Bearer secret-tok")
	logRec := httptest.NewRecorder()
	h.ServeHTTP(logRec, logReq)
	if logRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for outside log_dir, got %d", logRec.Code)
	}

	// 6. Approval decide idempotency (second returns 409)
	_ = st.CreateApproval(ctx, store.Approval{ID: "app-1", RunID: "run-1", ThreadID: "th-1", ActionDesc: "git push", RiskLevel: "high", Status: "pending"})
	appReq := httptest.NewRequest(http.MethodPost, "/api/approvals/app-1/approve", nil)
	appReq.Header.Set("Authorization", "Bearer secret-tok")
	appRec := httptest.NewRecorder()
	h.ServeHTTP(appRec, appReq)
	if appRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on first approve, got %d", appRec.Code)
	}
	appRec2 := httptest.NewRecorder()
	h.ServeHTTP(appRec2, appReq)
	if appRec2.Code != http.StatusConflict {
		t.Fatalf("expected 409 on duplicate decide, got %d", appRec2.Code)
	}

	var _ json.RawMessage
}

func TestWebUIThreadDiffAndChannelMemory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	repo := filepath.Join(dir, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][]string{
		{"git", "init", "-b", "main"},
		{"git", "config", "user.email", "t@example.com"},
		{"git", "config", "user.name", "Test"},
	} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v %s", c, err, out)
		}
	}
	_ = os.WriteFile(filepath.Join(repo, "a.txt"), []byte("v1\n"), 0o644)
	for _, c := range [][]string{{"git", "add", "."}, {"git", "commit", "-m", "init"}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v %s", c, err, out)
		}
	}

	wsMgr := workspace.NewManager(filepath.Join(dir, "ws"))
	_ = st.CreateAgent(ctx, store.Agent{ID: "planner", Name: "规划者", Runtime: "mock", Mode: "plan", Enabled: true})
	_ = st.CreateChannel(ctx, store.Channel{
		ID:               "ch-1",
		DiscordChannelID: "dc-1",
		DefaultAgentID:   "planner",
		RepoURL:          "https://github.com/acme/demo.git",
		RepoPath:         repo,
	})
	prep, err := wsMgr.Prepare(ctx, "th-diff", store.Channel{ID: "ch-1", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(prep.WorkspacePath, "a.txt"), []byte("v2\n"), 0o644)
	for _, c := range [][]string{{"git", "add", "a.txt"}, {"git", "commit", "-m", "v2"}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = prep.WorkspacePath
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v %s", c, err, out)
		}
	}
	_ = st.CreateThread(ctx, store.Thread{
		ID:              "th-diff",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-diff",
		Title:           "diff check",
		WorkspacePath:   prep.WorkspacePath,
		WorkspaceType:   prep.WorkspaceType,
		BranchName:      prep.BranchName,
		BaseRef:         prep.BaseRef,
		Status:          "done",
		TurnBudget:      12,
	})
	_ = st.CreateApproval(ctx, store.Approval{
		ID:         "app-diff",
		RunID:      "run-1",
		ThreadID:   "th-diff",
		ActionDesc: "push branch",
		RiskLevel:  "high",
		Status:     "pending",
	})

	srv := NewServer("127.0.0.1:0", "", dir, st, nil, approval.NewCoordinator(st, nil), nil)
	srv.SetWorkspaceManager(wsMgr)
	h := srv.Handler()

	// 1. Thread diff endpoint
	req := httptest.NewRequest(http.MethodGet, "/api/threads/th-diff/diff", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "+v2") || !strings.Contains(body, "https://github.com/acme/demo/compare/main...") || !strings.Contains(body, "app-diff") {
		t.Fatalf("unexpected diff response: %s", body)
	}

	// 2. Channel memory PUT & GET
	putReq := httptest.NewRequest(http.MethodPut, "/api/channels/ch-1/memory", bytes.NewBufferString(`{"content":"- use race"}`))
	putRec := httptest.NewRecorder()
	h.ServeHTTP(putRec, putReq)
	if putRec.Code != http.StatusOK {
		t.Fatalf("put memory failed: %d %s", putRec.Code, putRec.Body.String())
	}
	getReq := httptest.NewRequest(http.MethodGet, "/api/channels/ch-1/memory", nil)
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK || !strings.Contains(getRec.Body.String(), "- use race") {
		t.Fatalf("get memory failed: %d %s", getRec.Code, getRec.Body.String())
	}

	// 3. Runtimes discovery endpoint returns all 11 runtimes
	rtReq := httptest.NewRequest(http.MethodGet, "/api/runtimes", nil)
	rtRec := httptest.NewRecorder()
	h.ServeHTTP(rtRec, rtReq)
	if rtRec.Code != http.StatusOK {
		t.Fatalf("runtimes endpoint failed: %d %s", rtRec.Code, rtRec.Body.String())
	}
	var rtList []map[string]any
	if err := json.Unmarshal(rtRec.Body.Bytes(), &rtList); err != nil || len(rtList) != 11 {
		t.Fatalf("expected 11 runtimes, got err=%v len=%d body=%s", err, len(rtList), rtRec.Body.String())
	}
	for _, wantID := range []string{"Antigravity CLI", "Codex CLI", "Claude Code", "Devin ACP", "OpenCode ACP", "Kimi Code", "Pi", "OpenAI API", "Anthropic API", "Gemini API", "Mock Runtime"} {
		if !strings.Contains(rtRec.Body.String(), wantID) {
			t.Fatalf("missing runtime %q in %s", wantID, rtRec.Body.String())
		}
	}

	// 3b. Per-agent API credentials masking, preservation & POST /api/runtimes/{id}/models
	apiMock1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models" || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"id": "srv1-model"}}})
	}))
	defer apiMock1.Close()

	apiMock2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models" || r.Header.Get("Authorization") != "Bearer sk-agent2-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"id": "srv2-model"}}})
	}))
	defer apiMock2.Close()

	createAgReq := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/agents", bytes.NewBufferString(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	c1 := createAgReq(`{"id":"ag-oai-1","name":"OAI-1","runtime":"openai","mode":"plan","role_prompt":"p","api_base_url":"` + apiMock1.URL + `","api_key":"sk-agent1-secret","enabled":true}`)
	if c1.Code != http.StatusCreated || strings.Contains(c1.Body.String(), "sk-agent1-secret") || !strings.Contains(c1.Body.String(), `"api_key_set":true`) || !strings.Contains(c1.Body.String(), "sk-***cret") {
		t.Fatalf("create ag-oai-1 response unexpected: %d %s", c1.Code, c1.Body.String())
	}
	c2 := createAgReq(`{"id":"ag-oai-2","name":"OAI-2","runtime":"openai","mode":"plan","role_prompt":"p","api_base_url":"` + apiMock2.URL + `","api_key":"sk-agent2-secret","enabled":true}`)
	if c2.Code != http.StatusCreated || strings.Contains(c2.Body.String(), "sk-agent2-secret") {
		t.Fatalf("create ag-oai-2 response unexpected: %d %s", c2.Code, c2.Body.String())
	}

	// Updating without api_key (or with masked placeholder) preserves existing raw key
	updReq := httptest.NewRequest(http.MethodPut, "/api/agents/ag-oai-1", bytes.NewBufferString(`{"name":"OAI-1","runtime":"openai","mode":"plan","role_prompt":"p2","api_base_url":"`+apiMock1.URL+`","api_key":"sk-***cret","enabled":true}`))
	updRec := httptest.NewRecorder()
	h.ServeHTTP(updRec, updReq)
	if updRec.Code != http.StatusOK || strings.Contains(updRec.Body.String(), "sk-agent1-secret") {
		t.Fatalf("update ag-oai-1 unexpected: %d %s", updRec.Code, updRec.Body.String())
	}
	storedAg1, _ := st.GetAgent(ctx, "ag-oai-1")
	if storedAg1.APIKey != "sk-agent1-secret" {
		t.Fatalf("expected stored key preserved, got %q", storedAg1.APIKey)
	}

	// POST /api/runtimes/openai/models with explicit body credentials
	probe1Req := httptest.NewRequest(http.MethodPost, "/api/runtimes/openai/models", bytes.NewBufferString(`{"api_base_url":"`+apiMock1.URL+`","api_key":"sk-direct"}`))
	probe1Rec := httptest.NewRecorder()
	h.ServeHTTP(probe1Rec, probe1Req)
	if probe1Rec.Code != http.StatusOK || !strings.Contains(probe1Rec.Body.String(), "srv1-model") {
		t.Fatalf("POST models direct failed: %d %s", probe1Rec.Code, probe1Rec.Body.String())
	}

	// POST /api/runtimes/openai/models with agent_id looks up that agent's stored credentials
	probe2Req := httptest.NewRequest(http.MethodPost, "/api/runtimes/openai/models", bytes.NewBufferString(`{"agent_id":"ag-oai-2"}`))
	probe2Rec := httptest.NewRecorder()
	h.ServeHTTP(probe2Rec, probe2Req)
	if probe2Rec.Code != http.StatusOK || !strings.Contains(probe2Rec.Body.String(), "srv2-model") {
		t.Fatalf("POST models by agent_id failed: %d %s", probe2Rec.Code, probe2Rec.Body.String())
	}

	// 4. Runtime models endpoint (mock & unknown)
	mockModelsReq := httptest.NewRequest(http.MethodGet, "/api/runtimes/mock/models", nil)
	mockModelsRec := httptest.NewRecorder()
	h.ServeHTTP(mockModelsRec, mockModelsReq)
	if mockModelsRec.Code != http.StatusOK || !strings.Contains(mockModelsRec.Body.String(), "mock-default") {
		t.Fatalf("mock models endpoint failed: %d %s", mockModelsRec.Code, mockModelsRec.Body.String())
	}

	unkReq := httptest.NewRequest(http.MethodGet, "/api/runtimes/unknown/models", nil)
	unkRec := httptest.NewRecorder()
	h.ServeHTTP(unkRec, unkReq)
	if unkRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown runtime, got %d", unkRec.Code)
	}

	// 5. Injected ModelDiscoverer for acp models + ?refresh=1
	fakeACP := filepath.Join(dir, "fake-acp.py")
	py := `#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    req = json.loads(line.strip())
    if req.get("method") == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":1}}) + "\n")
    elif req.get("method") == "session/new":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"sessionId":"s1","models":{"currentModelId":"gemini-test","availableModels":[{"modelId":"gemini-test","name":"Gemini Test"}]}}}) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(fakeACP, []byte(py), 0o755); err != nil {
		t.Fatal(err)
	}
	srv.SetModelDiscoverer(runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{
		ACPCommand:   fakeACP,
		TTL:          time.Minute,
		ProbeTimeout: 5 * time.Second,
	}))

	acpReq1 := httptest.NewRequest(http.MethodGet, "/api/runtimes/acp/models", nil)
	acpRec1 := httptest.NewRecorder()
	h.ServeHTTP(acpRec1, acpReq1)
	if acpRec1.Code != http.StatusOK || !strings.Contains(acpRec1.Body.String(), "gemini-test") || strings.Contains(acpRec1.Body.String(), `"cached":true`) {
		t.Fatalf("first acp models call unexpected: %d %s", acpRec1.Code, acpRec1.Body.String())
	}

	acpReq2 := httptest.NewRequest(http.MethodGet, "/api/runtimes/acp/models", nil)
	acpRec2 := httptest.NewRecorder()
	h.ServeHTTP(acpRec2, acpReq2)
	if acpRec2.Code != http.StatusOK || !strings.Contains(acpRec2.Body.String(), `"cached":true`) {
		t.Fatalf("second acp models call should be cached: %d %s", acpRec2.Code, acpRec2.Body.String())
	}

	acpReq3 := httptest.NewRequest(http.MethodGet, "/api/runtimes/acp/models?refresh=1", nil)
	acpRec3 := httptest.NewRecorder()
	h.ServeHTTP(acpRec3, acpReq3)
	if acpRec3.Code != http.StatusOK || strings.Contains(acpRec3.Body.String(), `"cached":true`) {
		t.Fatalf("refresh=1 should bypass cache: %d %s", acpRec3.Code, acpRec3.Body.String())
	}
}

func TestWebUIStaticAssets(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	srv := NewServer("127.0.0.1:0", "", dir, st, nil, nil, nil)
	h := srv.Handler()

	idxReq := httptest.NewRequest(http.MethodGet, "/", nil)
	idxRec := httptest.NewRecorder()
	h.ServeHTTP(idxRec, idxReq)
	if idxRec.Code != http.StatusOK || !strings.Contains(idxRec.Body.String(), `<div id="root">`) {
		t.Fatalf("expected root index.html 200, got %d", idxRec.Code)
	}

	assetRe := regexp.MustCompile(`(/assets/[^"']+\.(?:js|css))`)
	matches := assetRe.FindAllStringSubmatch(idxRec.Body.String(), -1)
	if len(matches) < 2 {
		t.Fatalf("expected built js and css assets in index.html, got %q", idxRec.Body.String())
	}
	for _, m := range matches {
		req := httptest.NewRequest(http.MethodGet, m[1], nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
			t.Fatalf("expected 200 non-empty asset for %s, got %d len=%d", m[1], rec.Code, rec.Body.Len())
		}
	}

	favReq := httptest.NewRequest(http.MethodGet, "/favicon.svg", nil)
	favRec := httptest.NewRecorder()
	h.ServeHTTP(favRec, favReq)
	if favRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /favicon.svg, got %d", favRec.Code)
	}

	for _, ep := range []string{"/api/threads", "/api/runs", "/api/approvals", "/api/agents", "/api/channels"} {
		r := httptest.NewRequest(http.MethodGet, ep, nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != "[]" {
			t.Fatalf("expected empty JSON array [] for %s, got %d %q", ep, w.Code, w.Body.String())
		}
	}
}

func TestWebUIPaginationSettingsAndApprovalFilter(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	base := int64(1_700_000_000)
	for i := 0; i < 5; i++ {
		if err := st.CreateThread(ctx, store.Thread{
			ID: fmt.Sprintf("th-%d", i+1), ChannelID: "ch-1", DiscordThreadID: fmt.Sprintf("dth-%d", i+1),
			Title: fmt.Sprintf("t%d", i+1), WorkspacePath: "/tmp/ws", WorkspaceType: "empty",
			Status: "open", TurnBudget: 12, CreatedAt: base, UpdatedAt: base + int64(i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 4; i++ {
		if _, _, err := st.InsertMessage(ctx, store.Message{ThreadID: "th-1", AuthorType: "human", AuthorID: "u", Kind: "speech", Content: fmt.Sprintf("m%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.CreateRun(ctx, store.Run{ID: "run-1", ThreadID: "th-1", AgentID: "planner", Status: "done", StartedAt: base}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if err := st.CreateRun(ctx, store.Run{ID: fmt.Sprintf("run-%d", i+2), ThreadID: "th-1", AgentID: "planner", Status: "done", StartedAt: base + int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.CreateRun(ctx, store.Run{ID: "run-x", ThreadID: "th-2", AgentID: "planner", Status: "done", StartedAt: base + 50}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateApproval(ctx, store.Approval{ID: "app-t1", RunID: "run-1", ThreadID: "th-1", ActionDesc: "push", RiskLevel: "high", Status: "pending", CreatedAt: base + 1}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateApproval(ctx, store.Approval{ID: "app-t2", RunID: "run-1", ThreadID: "th-1", ActionDesc: "pull", RiskLevel: "low", Status: "approved", CreatedAt: base + 2}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateApproval(ctx, store.Approval{ID: "app-x", RunID: "run-1", ThreadID: "th-2", ActionDesc: "other", RiskLevel: "low", Status: "pending", CreatedAt: base + 3}); err != nil {
		t.Fatal(err)
	}

	srv := NewServer("127.0.0.1:0", "", dir, st, nil, approval.NewCoordinator(st, nil), nil)
	h := srv.Handler()
	get := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Threads pagination: array body + X-Has-More/X-Next-Cursor headers.
	r1 := get("/api/threads?limit=2")
	if r1.Code != http.StatusOK {
		t.Fatalf("threads page1: %d %s", r1.Code, r1.Body.String())
	}
	var ths []store.Thread
	if err := json.Unmarshal(r1.Body.Bytes(), &ths); err != nil || len(ths) != 2 {
		t.Fatalf("expected 2 threads, got %v %s", err, r1.Body.String())
	}
	if r1.Header().Get("X-Has-More") != "true" || r1.Header().Get("X-Next-Cursor") == "" {
		t.Fatalf("expected has-more + cursor headers, got %v %v", r1.Header().Get("X-Has-More"), r1.Header().Get("X-Next-Cursor"))
	}
	cursor := r1.Header().Get("X-Next-Cursor")
	r2 := get("/api/threads?limit=2&cursor=" + cursor)
	var ths2 []store.Thread
	_ = json.Unmarshal(r2.Body.Bytes(), &ths2)
	if len(ths2) != 2 || ths2[0].ID == ths[0].ID {
		t.Fatalf("expected disjoint second page, got %+v", ths2)
	}
	if r2.Header().Get("X-Has-More") != "true" {
		t.Fatalf("expected more pages remaining, got %v", r2.Header().Get("X-Has-More"))
	}
	r3 := get("/api/threads?limit=2&cursor=" + r2.Header().Get("X-Next-Cursor"))
	var ths3 []store.Thread
	_ = json.Unmarshal(r3.Body.Bytes(), &ths3)
	if len(ths3) != 1 || r3.Header().Get("X-Has-More") != "false" || r3.Header().Get("X-Next-Cursor") != "" {
		t.Fatalf("expected last page of 1 with has-more=false, got %d %s headers=%v", len(ths3), r3.Body.String(), r3.Header())
	}
	// Empty page still returns [] with headers.
	rEmpty := get("/api/threads?limit=2&cursor=" + encodePageCursor(cursorScopeThreads, nil, 0, "th-0"))
	if rEmpty.Code != http.StatusOK || strings.TrimSpace(rEmpty.Body.String()) != "[]" {
		t.Fatalf("expected empty array page, got %d %s", rEmpty.Code, rEmpty.Body.String())
	}

	// Invalid limit / cursor / cross-scope cursor -> 400.
	for _, bad := range []string{
		"/api/threads?limit=0", "/api/threads?limit=abc", "/api/threads?limit=501",
		"/api/threads?cursor=!!!not-base64!!!",
		"/api/runs?cursor=" + cursor, // threads cursor on runs endpoint
	} {
		if rec := get(bad); rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d %s", bad, rec.Code, rec.Body.String())
		}
	}

	// Messages before_id paging.
	mr := get("/api/threads/th-1/messages?limit=3")
	var msgs []store.Message
	_ = json.Unmarshal(mr.Body.Bytes(), &msgs)
	if len(msgs) != 3 || mr.Header().Get("X-Has-More") != "true" {
		t.Fatalf("messages page1 unexpected: %d %s headers=%v", mr.Code, mr.Body.String(), mr.Header())
	}
	beforeCur := mr.Header().Get("X-Next-Cursor")
	mr2 := get("/api/threads/th-1/messages?limit=3&before_id=" + beforeCur)
	var msgs2 []store.Message
	_ = json.Unmarshal(mr2.Body.Bytes(), &msgs2)
	if len(msgs2) != 1 || msgs2[0].ID >= msgs[0].ID {
		t.Fatalf("messages page2 unexpected: %s", mr2.Body.String())
	}
	if rec := get("/api/threads/th-1/messages?before_id=-5"); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for negative before_id, got %d", rec.Code)
	}
	if rec := get("/api/threads/th-1/messages?before_id=abc"); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-numeric before_id, got %d", rec.Code)
	}

	// Approvals: thread_id + status combined filter, and filter-bound cursors.
	ar := get("/api/approvals?thread_id=th-1&status=pending")
	var apps []store.Approval
	_ = json.Unmarshal(ar.Body.Bytes(), &apps)
	if len(apps) != 1 || apps[0].ID != "app-t1" {
		t.Fatalf("expected only app-t1, got %s", ar.Body.String())
	}
	arAll := get("/api/approvals?status=pending")
	var appsAll []store.Approval
	_ = json.Unmarshal(arAll.Body.Bytes(), &appsAll)
	if len(appsAll) != 2 {
		t.Fatalf("expected 2 pending approvals globally, got %s", arAll.Body.String())
	}
	// A cursor issued under one filter must not replay under another.
	arPage := get("/api/approvals?status=pending&limit=1")
	apCursor := arPage.Header().Get("X-Next-Cursor")
	if apCursor == "" {
		t.Fatalf("expected approvals cursor, headers=%v", arPage.Header())
	}
	if rec := get("/api/approvals?status=approved&cursor=" + apCursor); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 reusing cursor across filters, got %d", rec.Code)
	}
	if rec := get("/api/approvals?status=pending&thread_id=th-9&cursor=" + apCursor); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 reusing cursor across thread filter, got %d", rec.Code)
	}

	// Runs pagination: thread filter + cursor walk across three pages.
	runPage := func(path string) (*httptest.ResponseRecorder, []store.Run) {
		rec := get(path)
		var list []store.Run
		_ = json.Unmarshal(rec.Body.Bytes(), &list)
		return rec, list
	}
	rp1, runs1 := runPage("/api/runs?thread_id=th-1&limit=2")
	if rp1.Code != http.StatusOK || len(runs1) != 2 || runs1[0].ID != "run-5" || runs1[1].ID != "run-4" {
		t.Fatalf("runs page1 unexpected: %d %s", rp1.Code, rp1.Body.String())
	}
	if rp1.Header().Get("X-Has-More") != "true" {
		t.Fatalf("expected runs page1 has-more, headers=%v", rp1.Header())
	}
	rp2, runs2 := runPage("/api/runs?thread_id=th-1&limit=2&cursor=" + rp1.Header().Get("X-Next-Cursor"))
	if len(runs2) != 2 || runs2[0].ID != "run-3" || runs2[1].ID != "run-2" {
		t.Fatalf("runs page2 unexpected: %s", rp2.Body.String())
	}
	rp3, runs3 := runPage("/api/runs?thread_id=th-1&limit=2&cursor=" + rp2.Header().Get("X-Next-Cursor"))
	if len(runs3) != 1 || runs3[0].ID != "run-1" || rp3.Header().Get("X-Has-More") != "false" || rp3.Header().Get("X-Next-Cursor") != "" {
		t.Fatalf("runs page3 unexpected: %s headers=%v", rp3.Body.String(), rp3.Header())
	}
	// A runs cursor is bound to its thread_id filter.
	if rec := get("/api/runs?thread_id=th-2&cursor=" + rp1.Header().Get("X-Next-Cursor")); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 reusing runs cursor across thread filter, got %d", rec.Code)
	}
	if rec := get("/api/runs?cursor=" + rp1.Header().Get("X-Next-Cursor")); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 reusing filtered runs cursor unfiltered, got %d", rec.Code)
	}

	// Settings: valid batch -> 200; unknown key -> 400 and nothing written;
	// invalid int -> 400 and nothing written (validation precedes any write).
	put := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPut, "/api/settings", bytes.NewBufferString(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	if rec := put(`{"turn_budget":"30","max_concurrent_runs":"2"}`); rec.Code != http.StatusOK {
		t.Fatalf("valid settings put failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := put(`{"turn_budget":"30","bogus_key":"1"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown key, got %d", rec.Code)
	}
	got, _ := st.GetAllSettings(ctx)
	if got["bogus_key"] != "" {
		t.Fatal("unknown key must not be written")
	}
	if rec := put(`{"turn_budget":"abc","max_concurrent_runs":"2"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid int, got %d", rec.Code)
	}
	if rec := put(`{"turn_budget":"0"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-positive int, got %d", rec.Code)
	}
	got2, _ := st.GetAllSettings(ctx)
	if got2["turn_budget"] != "30" || got2["max_concurrent_runs"] != "2" {
		t.Fatalf("failed batch must not partially write: %v", got2)
	}
}

// A settings batch that writes successfully but fails the read-back must
// surface as 500 — the write is not rolled back, but the client sees an error.
func TestWebUISettingsReadbackFailure(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	srv := NewServer("127.0.0.1:0", "", dir, st, nil, approval.NewCoordinator(st, nil), nil)
	readErr := errors.New("injected read-back failure")
	srv.getAllSettingsFn = func(context.Context) (map[string]string, error) {
		return nil, readErr
	}
	h := srv.Handler()

	req := httptest.NewRequest(http.MethodPut, "/api/settings", bytes.NewBufferString(`{"turn_budget":"42"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on settings read-back failure, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), readErr.Error()) {
		t.Fatalf("expected read-back error in response, got %s", rec.Body.String())
	}
	// The batch itself committed before the read-back failed.
	if got := st.GetSettingInt(ctx, "turn_budget", 0); got != 42 {
		t.Fatalf("expected turn_budget=42 to be persisted, got %d", got)
	}
}

func TestWebUISettingsGitCoAuthor(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	srv := NewServer("127.0.0.1:0", "", dir, st, nil, approval.NewCoordinator(st, nil), nil)
	h := srv.Handler()

	getSettings := func() map[string]string {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/settings", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/settings failed: %d %s", rec.Code, rec.Body.String())
		}
		var out map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode GET /api/settings: %v", err)
		}
		return out
	}
	putSettings := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPut, "/api/settings", bytes.NewBufferString(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	decodeMap := func(rec *httptest.ResponseRecorder) map[string]string {
		t.Helper()
		var out map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode response: %v (body=%s)", err, rec.Body.String())
		}
		return out
	}

	// Missing key stays absent for legacy deployments (treated as disabled).
	initial := getSettings()
	if _, ok := initial["git_co_author_enabled"]; ok {
		t.Fatalf("expected missing git_co_author_enabled on fresh store, got %q", initial["git_co_author_enabled"])
	}

	// Seed unrelated settings to verify isolation.
	if rec := putSettings(`{"turn_budget":"30","max_concurrent_runs":"2"}`); rec.Code != http.StatusOK {
		t.Fatalf("seed settings failed: %d %s", rec.Code, rec.Body.String())
	}

	// Truthy values normalize to "1" and persist.
	for _, raw := range []string{"1", "true", " TRUE ", "on", "yes"} {
		rec := putSettings(`{"git_co_author_enabled":` + `"` + raw + `"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("PUT truthy %q failed: %d %s", raw, rec.Code, rec.Body.String())
		}
		resp := decodeMap(rec)
		if resp["git_co_author_enabled"] != "1" {
			t.Fatalf("PUT truthy %q: got response %q, want 1", raw, resp["git_co_author_enabled"])
		}
		if resp["turn_budget"] != "30" || resp["max_concurrent_runs"] != "2" {
			t.Fatalf("PUT truthy %q altered other settings: %v", raw, resp)
		}
		got := getSettings()
		if got["git_co_author_enabled"] != "1" {
			t.Fatalf("GET after truthy %q: got %q, want 1", raw, got["git_co_author_enabled"])
		}
		if dbVal, ok := st.GetSetting(ctx, "git_co_author_enabled"); !ok || dbVal != "1" {
			t.Fatalf("store after truthy %q: ok=%v val=%q, want 1", raw, ok, dbVal)
		}
	}

	// Falsy values normalize to "0" and persist without affecting other settings.
	for _, raw := range []string{"0", "false", " FALSE ", "off", "no"} {
		rec := putSettings(`{"git_co_author_enabled":` + `"` + raw + `"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("PUT falsy %q failed: %d %s", raw, rec.Code, rec.Body.String())
		}
		resp := decodeMap(rec)
		if resp["git_co_author_enabled"] != "0" {
			t.Fatalf("PUT falsy %q: got response %q, want 0", raw, resp["git_co_author_enabled"])
		}
		if resp["turn_budget"] != "30" || resp["max_concurrent_runs"] != "2" {
			t.Fatalf("PUT falsy %q altered other settings: %v", raw, resp)
		}
		got := getSettings()
		if got["git_co_author_enabled"] != "0" {
			t.Fatalf("GET after falsy %q: got %q, want 0", raw, got["git_co_author_enabled"])
		}
		if dbVal, ok := st.GetSetting(ctx, "git_co_author_enabled"); !ok || dbVal != "0" {
			t.Fatalf("store after falsy %q: ok=%v val=%q, want 0", raw, ok, dbVal)
		}
	}

	// Re-enable, then verify invalid values are rejected with 400 and leave state untouched.
	if rec := putSettings(`{"git_co_author_enabled":"1"}`); rec.Code != http.StatusOK {
		t.Fatalf("re-enable failed: %d %s", rec.Code, rec.Body.String())
	}
	for _, bad := range []string{"maybe", "", "   ", "2"} {
		rec := putSettings(`{"git_co_author_enabled":"` + bad + `","turn_budget":"99"}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("PUT invalid %q: expected 400, got %d %s", bad, rec.Code, rec.Body.String())
		}
		got := getSettings()
		if got["git_co_author_enabled"] != "1" || got["turn_budget"] != "30" || got["max_concurrent_runs"] != "2" {
			t.Fatalf("PUT invalid %q mutated settings: %v", bad, got)
		}
	}

	// Updating other settings leaves git_co_author_enabled untouched.
	if rec := putSettings(`{"turn_budget":"45"}`); rec.Code != http.StatusOK {
		t.Fatalf("PUT unrelated setting failed: %d %s", rec.Code, rec.Body.String())
	}
	after := getSettings()
	if after["git_co_author_enabled"] != "1" || after["turn_budget"] != "45" || after["max_concurrent_runs"] != "2" {
		t.Fatalf("unrelated PUT affected git_co_author_enabled: %v", after)
	}
}

func TestWebUIStartPortConflict(t *testing.T) {
	// Occupy a port, then Server.Start must return an error instead of
	// blocking or panicking — main propagates it to a non-zero exit.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()

	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	srv := NewServer(addr, "", dir, st, nil, nil, nil)
	if err := srv.Start(); err == nil {
		t.Fatal("expected Start to fail on occupied port")
	}
}

func TestWebUIThreadBatchesEndpoint(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	logDir := filepath.Join(dir, "logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, MaxIdleACPProcs: 1, TurnBudget: 12, TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", Title: "t",
		WorkspacePath: "/tmp/ws", WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThreadBatch(ctx, store.ThreadBatch{
		ID: "batch-1", ThreadID: "th-1", Goal: "批次目标", Scope: "internal/", Acceptance: "go test",
		OwnerAgentID: "executor", Status: "active", Progress: "进行中",
	}); err != nil {
		t.Fatal(err)
	}
	// One instrumented run + one legacy run without metrics in the batch.
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-b1", ThreadID: "th-1", AgentID: "executor", Status: "done",
		StartedAt: 1000, EndedAt: 1100, DurationMs: 90000, BatchID: "batch-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetRunMetrics(ctx, "run-b1", store.RunMetrics{
		QueueMs: 10, PrepareMs: 100, FirstEventMs: 0, FirstEventSeen: true,
		RuntimeMs: 90000, HandoffMs: 50,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-b2", ThreadID: "th-1", AgentID: "executor", Status: "done",
		StartedAt: 1200, EndedAt: 1250, DurationMs: 40000, BatchID: "batch-1",
	}); err != nil {
		t.Fatal(err)
	}

	coord := approval.NewCoordinator(st, nil)
	srv := NewServer("127.0.0.1:0", "secret-tok", logDir, st, nil, coord, nil)
	h := srv.Handler()

	// Unauthenticated must fail.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/threads/th-1/batches", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// Unknown thread must 404.
	req := httptest.NewRequest(http.MethodGet, "/api/threads/th-missing/batches", nil)
	req.Header.Set("Authorization", "Bearer secret-tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing thread, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/threads/th-1/batches", nil)
	req.Header.Set("Authorization", "Bearer secret-tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var batches []struct {
		ID     string `json:"id"`
		Goal   string `json:"goal"`
		Status string `json:"status"`
		Stats  struct {
			RunCount        int   `json:"run_count"`
			MetricsCount    int   `json:"metrics_count"`
			RuntimeMs       int64 `json:"runtime_ms"`
			FirstEventCount int   `json:"first_event_count"`
			AvgFirstEventMs int64 `json:"avg_first_event_ms"`
		} `json:"stats"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &batches); err != nil {
		t.Fatalf("decode response: %v body=%s", err, rec.Body.String())
	}
	if len(batches) != 1 {
		t.Fatalf("expected 1 batch, got %d: %s", len(batches), rec.Body.String())
	}
	b := batches[0]
	if b.ID != "batch-1" || b.Goal != "批次目标" || b.Status != "active" {
		t.Fatalf("batch fields mismatch: %+v", b)
	}
	if b.Stats.RunCount != 2 || b.Stats.MetricsCount != 1 {
		t.Fatalf("stats counts mismatch: %+v", b.Stats)
	}
	if b.Stats.RuntimeMs != 130000 {
		t.Fatalf("runtime_ms = %d, want 130000", b.Stats.RuntimeMs)
	}
	// The instrumented run had a measured 0ms first event: it must count as a
	// valid sample, not be dropped like an unseen event would be.
	if b.Stats.FirstEventCount != 1 || b.Stats.AvgFirstEventMs != 0 {
		t.Fatalf("first event stats mismatch: %+v", b.Stats)
	}
}

func TestWebUIThreadWorkflowRunsEndpoint(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	logDir := filepath.Join(dir, "logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, MaxIdleACPProcs: 1, TurnBudget: 12, TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", Title: "t",
		WorkspacePath: "/tmp/ws", WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateWorkflowRun(ctx, store.WorkflowRun{
		ID: "wfr-1", ThreadID: "th-1", ChannelID: "ch-1", TaskName: "tests",
		ConfigHash: "abc", WorkspaceVersion: "tree:v1", NodeID: "local",
		Status: "failed", ExitCode: 1, DurationMs: 4200, OutputTail: "FAIL pkg\n--- FAIL",
		Trigger: "handoff", AgentRunID: "run-1",
	}); err != nil {
		t.Fatal(err)
	}

	coord := approval.NewCoordinator(st, nil)
	srv := NewServer("127.0.0.1:0", "secret-tok", logDir, st, nil, coord, nil)
	h := srv.Handler()

	get := func(path string, auth bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if auth {
			req.Header.Set("Authorization", "Bearer secret-tok")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := get("/api/threads/th-1/workflow-runs", false); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}
	if rec := get("/api/threads/th-missing/workflow-runs", true); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing thread, got %d", rec.Code)
	}
	rec := get("/api/threads/th-1/workflow-runs", true)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var runs []store.WorkflowRun
	if err := json.Unmarshal(rec.Body.Bytes(), &runs); err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].TaskName != "tests" || runs[0].Status != "failed" || runs[0].ExitCode != 1 {
		t.Fatalf("unexpected runs payload: %+v", runs)
	}
}

// TestChannelVerifyTasksValidation ensures the WebUI channel create/update
// APIs enforce the same verify_tasks rules as the config seed: duplicate or
// empty names, empty commands, illegal triggers, and negative numbers are
// rejected instead of silently persisting confusing task definitions.
func TestChannelVerifyTasksValidation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults: config.Defaults{MaxConcurrentRuns: 1, MaxIdleACPProcs: 1, TurnBudget: 12, TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10},
		SeedChannels: []config.SeedChannel{
			{DiscordChannelID: "dc-1", Name: "dev"},
		},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	coord := approval.NewCoordinator(st, nil)
	srv := NewServer("127.0.0.1:0", "secret-tok", filepath.Join(dir, "logs"), st, nil, coord, nil)
	h := srv.Handler()

	post := func(path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer secret-tok")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	put := func(path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPut, path, bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer secret-tok")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	validTask := `{"name":"tests","command":"go test ./...","enabled":true,"timeout_sec":60,"trigger":"handoff","required":true}`

	// Valid create succeeds and persists trimmed/normalized tasks.
	rec := post("/api/channels", fmt.Sprintf(`{"discord_channel_id":"dc-2","name":"dev2","default_agent_id":"executor","verify_tasks":[%s],"verify_max_concurrent":2}`, validTask))
	if rec.Code != http.StatusCreated {
		t.Fatalf("valid create = %d %s", rec.Code, rec.Body.String())
	}

	invalidBodies := map[string]string{
		"duplicate names":   `[{"name":"a","command":"x"},{"name":"a","command":"y"}]`,
		"empty name":        `[{"name":"  ","command":"x"}]`,
		"empty command":     `[{"name":"a","command":" "}]`,
		"bad trigger":       `[{"name":"a","command":"x","trigger":"cron"}]`,
		"negative timeout":  `[{"name":"a","command":"x","timeout_sec":-1}]`,
		"negative task cap": `[{"name":"a","command":"x","max_concurrent":-2}]`,
	}
	for label, tasks := range invalidBodies {
		body := fmt.Sprintf(`{"discord_channel_id":"dc-x","name":"x","default_agent_id":"executor","verify_tasks":%s}`, tasks)
		if rec := post("/api/channels", body); rec.Code != http.StatusBadRequest {
			t.Fatalf("create with %s: expected 400, got %d %s", label, rec.Code, rec.Body.String())
		}
	}
	// Negative channel-level bound.
	if rec := post("/api/channels", `{"discord_channel_id":"dc-x","name":"x","default_agent_id":"executor","verify_max_concurrent":-1}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("create with negative verify_max_concurrent: expected 400, got %d", rec.Code)
	}

	// Update path enforces the same rules on the seeded channel.
	ch1, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	bad := ch1
	bad.VerifyTasks = []store.VerifyTask{{Name: "dup", Command: "x"}, {Name: "dup", Command: "y"}}
	badBody, _ := json.Marshal(bad)
	if rec := put("/api/channels/ch-1", string(badBody)); rec.Code != http.StatusBadRequest {
		t.Fatalf("update with duplicate names: expected 400, got %d %s", rec.Code, rec.Body.String())
	}

	// Valid update persists.
	good := ch1
	good.VerifyTasks = []store.VerifyTask{{Name: " build ", Command: "go build ./...", Enabled: true}}
	goodBody, _ := json.Marshal(good)
	if rec := put("/api/channels/ch-1", string(goodBody)); rec.Code != http.StatusOK {
		t.Fatalf("valid update = %d %s", rec.Code, rec.Body.String())
	}
	got, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.VerifyTasks) != 1 || got.VerifyTasks[0].Name != "build" {
		t.Fatalf("trimmed name not persisted: %+v", got.VerifyTasks)
	}
}

func TestWebUIThreadTaskGraphsEndpoint(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, MaxIdleACPProcs: 1, TurnBudget: 12, TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", Title: "t",
		WorkspacePath: "/tmp/ws", WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTaskGraph(ctx,
		store.TaskGraph{ID: "g-1", ThreadID: "th-1", CoordinatorAgentID: "planner", Status: "done", Summary: "all good"},
		[]store.DagTask{
			{GraphID: "g-1", ThreadID: "th-1", ID: "a", Goal: "分析", AgentID: "planner", AgentName: "规划者", Access: "read", Deps: "[]", Status: "succeeded", Result: "分析结果", CreatedAt: 100, StartedAt: 110, FinishedAt: 160,
				NodeHint: "auto", AssignedNode: "gpu-box", AssignReason: "least-loaded capable node", NodeSnapshot: `{"protocol_version":2}`, AssignedAt: 105, LeaseOwner: "hub", LeaseExpireAt: 7305},
			{GraphID: "g-1", ThreadID: "th-1", ID: "b", Goal: "实现", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: `["a"]`, Status: "failed", Error: "boom", CreatedAt: 100, StartedAt: 170, FinishedAt: 200, MigrateTries: 1},
		}); err != nil {
		t.Fatal(err)
	}

	coord := approval.NewCoordinator(st, nil)
	srv := NewServer("127.0.0.1:0", "secret-tok", t.TempDir(), st, nil, coord, nil)
	h := srv.Handler()

	// Unauthenticated must fail.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/threads/th-1/task-graphs", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/threads/th-1/task-graphs", nil)
	req.Header.Set("Authorization", "Bearer secret-tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var graphs []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &graphs); err != nil {
		t.Fatal(err)
	}
	if len(graphs) != 1 {
		t.Fatalf("graphs = %d", len(graphs))
	}
	g := graphs[0]
	if g["id"] != "g-1" || g["status"] != "done" || g["coordinator_agent_id"] != "planner" {
		t.Fatalf("graph = %v", g)
	}
	tasks, _ := g["tasks"].([]any)
	if len(tasks) != 2 {
		t.Fatalf("tasks = %v", tasks)
	}
	t0 := tasks[0].(map[string]any)
	if t0["id"] != "a" || t0["status"] != "succeeded" || t0["result"] != "分析结果" {
		t.Fatalf("task0 = %v", t0)
	}
	if t0["duration_s"].(float64) != 50 {
		t.Fatalf("duration_s = %v", t0["duration_s"])
	}
	depIDs, _ := t0["dep_ids"].([]any)
	if len(depIDs) != 0 {
		t.Fatalf("dep_ids = %v", depIDs)
	}
	t1 := tasks[1].(map[string]any)
	deps, _ := t1["dep_ids"].([]any)
	if len(deps) != 1 || deps[0] != "a" {
		t.Fatalf("task1 dep_ids = %v", deps)
	}
	if t1["error"] != "boom" {
		t.Fatalf("task1 error = %v", t1["error"])
	}
	if t1["migrate_attempts"].(float64) != 1 {
		t.Fatalf("task1 migrate_attempts = %v", t1["migrate_attempts"])
	}
	// P2-3 node assignment fields must be exposed for the WebUI.
	if t0["assigned_node"] != "gpu-box" || t0["node_hint"] != "auto" ||
		t0["assign_reason"] != "least-loaded capable node" || t0["lease_owner"] != "hub" {
		t.Fatalf("task0 assignment fields = %v", t0)
	}
	if t0["assigned_at"].(float64) != 105 || t0["lease_expires_at"].(float64) != 7305 {
		t.Fatalf("task0 lease timestamps = %v", t0)
	}
}

func TestWebUINodesLoadEndpoint(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, MaxIdleACPProcs: 1, TurnBudget: 12, TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	coord := approval.NewCoordinator(st, nil)
	// No scheduler wired: the endpoint must still answer with an empty
	// list rather than failing, so old WebUI builds keep working.
	srv := NewServer("127.0.0.1:0", "secret-tok", t.TempDir(), st, nil, coord, nil)
	h := srv.Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/nodes/load", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/nodes/load", nil)
	req.Header.Set("Authorization", "Bearer secret-tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var loads []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &loads); err != nil {
		t.Fatal(err)
	}
	if len(loads) != 0 {
		t.Fatalf("loads = %v", loads)
	}
}

func TestSubmitThreadTaskBoardAPI(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	logDir := filepath.Join(dir, "logs")
	_ = os.MkdirAll(logDir, 0o755)
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 4, MaxIdleACPProcs: 1, TurnBudget: 20, TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-board", ChannelID: "ch-1", DiscordThreadID: "dth-board",
		Title: "board", WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open", TurnBudget: 20,
	}); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	rt := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(p, "第一张卡") {
			select {
			case <-started:
			default:
				close(started)
			}
			<-release
		}
		return "done", nil
	})
	coord := approval.NewCoordinator(st, nil)
	sched := scheduler.New(st, map[string]runtime.Runtime{"mock": rt}, coord, nil, logDir)
	sched.SetWorkspaceManager(workspace.NewManager(filepath.Join(dir, "ws")))
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	srv := NewServer("127.0.0.1:0", "secret-tok", logDir, st, sched, coord, nil)
	h := srv.Handler()

	post := func(path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer secret-tok")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := post("/api/threads/th-missing/task-board", `{"tasks":[{"goal":"x"}]}`); rec.Code != http.StatusNotFound {
		t.Fatalf("missing thread code=%d, want 404", rec.Code)
	}
	if rec := post("/api/threads/th-board/task-board", `{"tasks":[]}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("empty tasks code=%d, want 400", rec.Code)
	}

	rec1 := post("/api/threads/th-board/task-board", `{"auto_report":true,"tasks":[{"id":"c1","agent":"auto","goal":"第一张卡"}]}`)
	if rec1.Code != http.StatusOK {
		t.Fatalf("create board code=%d body=%s", rec1.Code, rec1.Body.String())
	}
	var res1 scheduler.SubmitBoardResult
	if err := json.Unmarshal(rec1.Body.Bytes(), &res1); err != nil || res1.GraphID == "" || res1.Appended {
		t.Fatalf("unexpected res1=%+v err=%v", res1, err)
	}

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first board task to start")
	}
	rec2 := post("/api/threads/th-board/task-board", `{"append":true,"tasks":[{"id":"c2","agent":"auto","goal":"第二张卡","deps":["c1"]}]}`)
	if rec2.Code != http.StatusOK {
		t.Fatalf("append board code=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var res2 scheduler.SubmitBoardResult
	if err := json.Unmarshal(rec2.Body.Bytes(), &res2); err != nil || !res2.Appended || res2.GraphID != res1.GraphID {
		t.Fatalf("unexpected res2=%+v err=%v", res2, err)
	}
	close(release)

	// Verify agent_pool_ids exposed via GET /api/threads/{id}/task-graphs.
	getReq := httptest.NewRequest(http.MethodGet, "/api/threads/th-board/task-graphs", nil)
	getReq.Header.Set("Authorization", "Bearer secret-tok")
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("get task-graphs=%d", getRec.Code)
	}
	var graphs []map[string]any
	if err := json.Unmarshal(getRec.Body.Bytes(), &graphs); err != nil || len(graphs) != 1 {
		t.Fatalf("graphs=%v err=%v", graphs, err)
	}
	tasks, _ := graphs[0]["tasks"].([]any)
	if len(tasks) != 2 {
		t.Fatalf("expected 2 tasks after append, got %d", len(tasks))
	}
	t0 := tasks[0].(map[string]any)
	if pool, ok := t0["agent_pool_ids"].([]any); !ok || len(pool) == 0 {
		t.Fatalf("expected non-empty agent_pool_ids on auto task, got %v", t0["agent_pool_ids"])
	}
}

type runtimeModelsFakeWorker struct {
	nodeID string
	connID string
	fail   atomic.Bool
	calls  chan node.Envelope
}

func connectRuntimeModelsFakeWorker(t *testing.T, hubURL, token, nodeID string, fail bool) *runtimeModelsFakeWorker {
	t.Helper()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	wsURL := "ws" + strings.TrimPrefix(hubURL, "http")
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, header)
	if err != nil {
		if resp != nil {
			t.Fatalf("dial worker websocket: %v (status %d)", err, resp.StatusCode)
		}
		t.Fatalf("dial worker websocket: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	infoPayload, err := json.Marshal(node.NodeInfo{
		ID:       nodeID,
		Name:     nodeID,
		Runtimes: []string{"pi"},
		Online:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteJSON(node.Envelope{Type: "hello", Payload: infoPayload}); err != nil {
		t.Fatal(err)
	}
	var ack node.Envelope
	if err := conn.ReadJSON(&ack); err != nil || ack.Type != "hello_ack" || ack.ConnID == "" {
		t.Fatalf("unexpected hello_ack: %+v err=%v", ack, err)
	}

	fw := &runtimeModelsFakeWorker{
		nodeID: nodeID,
		connID: ack.ConnID,
		calls:  make(chan node.Envelope, 16),
	}
	fw.fail.Store(fail)
	go func() {
		for {
			var env node.Envelope
			if err := conn.ReadJSON(&env); err != nil {
				return
			}
			switch env.Type {
			case "ping":
				_ = conn.WriteJSON(node.Envelope{Type: "pong", ConnID: fw.connID})
			case "req":
				if env.Method != "runtime.models" {
					continue
				}
				fw.calls <- env
				respEnv := node.Envelope{Type: "resp", ID: env.ID, ConnID: fw.connID}
				if fw.fail.Load() {
					respEnv.Error = fw.nodeID + " probe failed"
				} else {
					payload, _ := json.Marshal(runtime.ModelListResult{
						Runtime: "pi",
						Models:  []runtime.ModelOption{{ID: "model-" + fw.nodeID, Name: "Model " + fw.nodeID}},
					})
					respEnv.Payload = payload
				}
				_ = conn.WriteJSON(respEnv)
			}
		}
	}()
	return fw
}

func waitForRuntimeModelsNode(t *testing.T, mgr *node.Manager, nodeID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := mgr.Get(nodeID); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("worker %s did not register", nodeID)
}

func TestWebUIRuntimeModelsNodeFallback(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	local := node.NewLocalNode(workspace.NewManager(filepath.Join(dir, "hub-ws")), map[string]runtime.Runtime{
		"mock": runtime.NewMockRuntime(nil),
	})
	nm := node.NewManager(local, nil, "worker-tok", nil)
	t.Cleanup(nm.Shutdown)
	workerHub := httptest.NewServer(http.HandlerFunc(nm.HandleWorkerWS))
	t.Cleanup(workerHub.Close)

	srv := NewServer("127.0.0.1:0", "", dir, st, nil, nil, nil)
	srv.SetNodeManager(nm)

	binDir := t.TempDir()
	piBin := filepath.Join(binDir, "pi")
	if err := os.WriteFile(piBin, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	srv.SetModelDiscoverer(runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{
		PiCommand:    "definitely-not-pi-xyz",
		TTL:          time.Minute,
		ProbeTimeout: 2 * time.Second,
	}))

	workerA := connectRuntimeModelsFakeWorker(t, workerHub.URL, "worker-tok", "worker-a", true)
	workerB := connectRuntimeModelsFakeWorker(t, workerHub.URL, "worker-tok", "worker-b", false)
	waitForRuntimeModelsNode(t, nm, "worker-a")
	waitForRuntimeModelsNode(t, nm, "worker-b")
	h := srv.Handler()

	doReq := func(method, path, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, path, bytes.NewBufferString(body)))
		return rec
	}

	// node_id=all is auto mode: the local probe fails and falls back
	// through worker-a (failure) to worker-b (success).
	rec := doReq(http.MethodGet, "/api/runtimes/pi/models?node_id=all", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "model-worker-b") {
		t.Fatalf("fallback probe failed: %d %s", rec.Code, rec.Body.String())
	}
	if got := len(workerA.calls) + len(workerB.calls); got != 2 {
		t.Fatalf("expected one probe on each worker, got a=%d b=%d", len(workerA.calls), len(workerB.calls))
	}

	// Explicit local is strict: workers must not be contacted.
	rec = doReq(http.MethodGet, "/api/runtimes/pi/models?node_id=local", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "definitely-not-pi-xyz") {
		t.Fatalf("explicit local probe failed: %d %s", rec.Code, rec.Body.String())
	}
	if got := len(workerA.calls) + len(workerB.calls); got != 2 {
		t.Fatalf("explicit local contacted workers: a=%d b=%d", len(workerA.calls), len(workerB.calls))
	}

	// Explicit worker is strict and skips the failing worker-a.
	rec = doReq(http.MethodGet, "/api/runtimes/pi/models?node_id=worker-b", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "model-worker-b") {
		t.Fatalf("explicit worker probe failed: %d %s", rec.Code, rec.Body.String())
	}
	if got := len(workerA.calls); got != 1 {
		t.Fatalf("explicit worker-b contacted worker-a %d times", got)
	}

	// POST accepts node_id in the JSON body for CLI runtimes.
	rec = doReq(http.MethodPost, "/api/runtimes/pi/models", `{"node_id":"worker-b"}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "model-worker-b") {
		t.Fatalf("POST node_id body probe failed: %d %s", rec.Code, rec.Body.String())
	}

	// POST also accepts node_id as a query parameter.
	rec = doReq(http.MethodPost, "/api/runtimes/pi/models?node_id=worker-a", "{}")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "worker-a probe failed") {
		t.Fatalf("POST node_id query probe failed: %d %s", rec.Code, rec.Body.String())
	}

	// When every candidate fails, the aggregate names each node and reason.
	workerB.fail.Store(true)
	rec = doReq(http.MethodGet, "/api/runtimes/pi/models", "")
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(body, `"error"`) ||
		!strings.Contains(body, "local:") || !strings.Contains(body, "worker-a:") || !strings.Contains(body, "worker-b:") {
		t.Fatalf("aggregate probe failure unexpected: %d %s", rec.Code, body)
	}
}
