package webui

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/discord"
	"cordloom/internal/store"
)

type stubRoleManager struct {
	syncCalls int32
	bindCalls int32
	st        *store.Store
	guilds    []discord.GuildInfo
	roles     map[string][]discord.RemoteRoleInfo
	results   []*discord.GuildSyncResult
	listErr   error
}

func (s *stubRoleManager) SyncAll(context.Context) []*discord.GuildSyncResult {
	atomic.AddInt32(&s.syncCalls, 1)
	return s.results
}
func (s *stubRoleManager) SyncAllAuto(ctx context.Context) []*discord.GuildSyncResult {
	return s.SyncAll(ctx)
}
func (s *stubRoleManager) SubmitAutoSync() {
	atomic.AddInt32(&s.syncCalls, 1)
}

// ReplaceBinding mirrors *discord.RoleManager.ReplaceBinding: the
// one-role-one-agent check plus the atomic store replace.
func (s *stubRoleManager) ReplaceBinding(ctx context.Context, agentID, guildID string, b *store.AgentRole) error {
	atomic.AddInt32(&s.bindCalls, 1)
	if b != nil && b.RoleID != "" {
		if existing, err := s.st.GetAgentIDByRole(ctx, b.RoleID); err == nil && existing != agentID {
			return discord.ErrRoleBindingConflict
		}
	}
	return s.st.ReplaceAgentRoleBinding(ctx, agentID, guildID, b)
}
func (s *stubRoleManager) ListGuilds(context.Context) []discord.GuildInfo { return s.guilds }
func (s *stubRoleManager) ListRemoteRoles(_ context.Context, guildID string) ([]discord.RemoteRoleInfo, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.roles[guildID], nil
}
func (s *stubRoleManager) LastSync() (int64, []*discord.GuildSyncResult) {
	return 1700000000, s.results
}

func setupRolesTestServer(t *testing.T) (*Server, http.Handler, *store.Store, *stubRoleManager) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns: 1, MaxIdleACPProcs: 1, TurnBudget: 12,
			TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	coord := approval.NewCoordinator(st, nil)
	srv := NewServer("127.0.0.1:0", "secret-tok", t.TempDir(), st, nil, coord, nil)
	stub := &stubRoleManager{
		st:     st,
		guilds: []discord.GuildInfo{{ID: "g1", Name: "Test Guild"}},
		roles: map[string][]discord.RemoteRoleInfo{
			"g1": {
				{ID: "r-exec", Name: "执行者角色", Mentionable: true},
				{ID: "r-other", Name: "其他角色"},
			},
		},
		results: []*discord.GuildSyncResult{{
			GuildID: "g1",
			Entries: []discord.RoleSyncEntry{{AgentID: "planner", AgentName: "规划者", Action: discord.RoleSyncCreated}},
		}},
	}
	srv.SetRoleManager(stub)
	return srv, srv.Handler(), st, stub
}

func authedReq(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var rdr *bytes.Reader
	if body != "" {
		rdr = bytes.NewReader([]byte(body))
	} else {
		rdr = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rdr)
	req.Header.Set("Authorization", "Bearer secret-tok")
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func waitSyncCalls(t *testing.T, stub *stubRoleManager, want int32) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if atomic.LoadInt32(&stub.syncCalls) >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected %d sync calls, got %d", want, atomic.LoadInt32(&stub.syncCalls))
}

func TestDiscordRolesOverviewAndSync(t *testing.T) {
	_, h, st, _ := setupRolesTestServer(t)

	rec := authedReq(t, h, http.MethodGet, "/api/discord/roles", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("overview: %d %s", rec.Code, rec.Body.String())
	}
	var ov discordRolesOverview
	if err := json.Unmarshal(rec.Body.Bytes(), &ov); err != nil {
		t.Fatal(err)
	}
	if !ov.Configured || !ov.Enabled || ov.LastSyncAt == 0 || len(ov.Guilds) != 1 || ov.Guilds[0].Name != "Test Guild" {
		t.Fatalf("bad overview: %+v", ov)
	}
	if len(ov.LastResults) != 1 || ov.LastResults[0].GuildID != "g1" {
		t.Fatalf("bad last results: %+v", ov.LastResults)
	}

	// Bindings are returned even before any sync.
	if err := st.UpsertAgentRole(context.Background(), store.AgentRole{RoleID: "r1", AgentID: "planner", GuildID: "g1", RoleName: "规划者", Managed: true}); err != nil {
		t.Fatal(err)
	}
	rec = authedReq(t, h, http.MethodGet, "/api/discord/roles", "")
	var ov2 discordRolesOverview
	_ = json.Unmarshal(rec.Body.Bytes(), &ov2)
	if len(ov2.Bindings) != 1 || ov2.Bindings[0].RoleName != "规划者" {
		t.Fatalf("bad bindings: %+v", ov2.Bindings)
	}

	rec = authedReq(t, h, http.MethodGet, "/api/discord/guilds/g1/roles", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("guild roles: %d", rec.Code)
	}
	var roles []discord.RemoteRoleInfo
	_ = json.Unmarshal(rec.Body.Bytes(), &roles)
	if len(roles) != 2 || roles[0].ID != "r-exec" {
		t.Fatalf("bad roles: %+v", roles)
	}

	rec = authedReq(t, h, http.MethodPost, "/api/discord/roles/sync", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("sync: %d %s", rec.Code, rec.Body.String())
	}
	var syncResp struct {
		Results []*discord.GuildSyncResult `json:"results"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &syncResp)
	if len(syncResp.Results) != 1 || syncResp.Results[0].GuildID != "g1" {
		t.Fatalf("bad sync results: %+v", syncResp.Results)
	}
}

func TestDiscordRolesWithoutManager(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, MaxIdleACPProcs: 1, TurnBudget: 12, TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	_ = st.SeedIfEmpty(ctx, cfg, "mock")
	srv := NewServer("127.0.0.1:0", "secret-tok", t.TempDir(), st, nil, approval.NewCoordinator(st, nil), nil)
	h := srv.Handler()

	rec := authedReq(t, h, http.MethodGet, "/api/discord/roles", "")
	var ov discordRolesOverview
	_ = json.Unmarshal(rec.Body.Bytes(), &ov)
	if ov.Configured {
		t.Fatalf("expected configured=false without role manager")
	}
	if rec := authedReq(t, h, http.MethodPost, "/api/discord/roles/sync", ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
	if rec := authedReq(t, h, http.MethodGet, "/api/discord/guilds/g1/roles", ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
}

func TestAgentRoleBindingEndpoints(t *testing.T) {
	ctx := context.Background()
	_, h, st, _ := setupRolesTestServer(t)

	// Missing guild_id -> 400
	if rec := authedReq(t, h, http.MethodPut, "/api/agents/executor/role-binding", `{"role_id":"r-exec"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	// Role not in guild -> 400
	if rec := authedReq(t, h, http.MethodPut, "/api/agents/executor/role-binding", `{"guild_id":"g1","role_id":"nope"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown role, got %d", rec.Code)
	}
	// Valid manual bind
	if rec := authedReq(t, h, http.MethodPut, "/api/agents/executor/role-binding", `{"guild_id":"g1","role_id":"r-exec"}`); rec.Code != http.StatusOK {
		t.Fatalf("bind failed: %d %s", rec.Code, rec.Body.String())
	}
	bindings, _ := st.ListAgentRoles(ctx)
	if len(bindings) != 1 || bindings[0].AgentID != "executor" || bindings[0].Managed || bindings[0].RoleName != "执行者角色" {
		t.Fatalf("bad binding: %+v", bindings)
	}
	// Same role cannot bind to another agent -> 409
	if rec := authedReq(t, h, http.MethodPut, "/api/agents/reviewer/role-binding", `{"guild_id":"g1","role_id":"r-exec"}`); rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", rec.Code)
	}
	// Clear binding
	if rec := authedReq(t, h, http.MethodPut, "/api/agents/executor/role-binding", `{"guild_id":"g1","role_id":""}`); rec.Code != http.StatusOK {
		t.Fatalf("unbind failed: %d", rec.Code)
	}
	if bindings, _ := st.ListAgentRoles(ctx); len(bindings) != 0 {
		t.Fatalf("expected bindings cleared, got %+v", bindings)
	}
	// Unknown agent -> 404
	if rec := authedReq(t, h, http.MethodPut, "/api/agents/ghost/role-binding", `{"guild_id":"g1","role_id":""}`); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestAgentMutationTriggersRoleSync(t *testing.T) {
	_, h, _, stub := setupRolesTestServer(t)

	// Agent create triggers an async sync.
	if rec := authedReq(t, h, http.MethodPost, "/api/agents", `{"name":"新人","runtime":"mock","mode":"plan","role_prompt":"x"}`); rec.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", rec.Code, rec.Body.String())
	}
	waitSyncCalls(t, stub, 1)

	// Disable sync -> further mutations must not trigger.
	if rec := authedReq(t, h, http.MethodPut, "/api/settings", `{"role_sync_enabled":"0"}`); rec.Code != http.StatusOK {
		t.Fatalf("disable setting: %d %s", rec.Code, rec.Body.String())
	}
	before := atomic.LoadInt32(&stub.syncCalls)
	if rec := authedReq(t, h, http.MethodPost, "/api/agents", `{"name":"新人2","runtime":"mock","mode":"plan","role_prompt":"x"}`); rec.Code != http.StatusCreated {
		t.Fatalf("create agent 2: %d", rec.Code)
	}
	time.Sleep(100 * time.Millisecond)
	if got := atomic.LoadInt32(&stub.syncCalls); got != before {
		t.Fatalf("expected no sync while disabled, calls=%d want=%d", got, before)
	}

	// Invalid bool rejected.
	if rec := authedReq(t, h, http.MethodPut, "/api/settings", `{"role_sync_enabled":"maybe"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid bool, got %d", rec.Code)
	}
	// Re-enable writes "1" and triggers sync again.
	if rec := authedReq(t, h, http.MethodPut, "/api/settings", `{"role_sync_enabled":"true"}`); rec.Code != http.StatusOK {
		t.Fatalf("enable setting: %d", rec.Code)
	}
	waitSyncCalls(t, stub, before+1)
}

func TestAgentRoleBindingRejectsEveryone(t *testing.T) {
	ctx := context.Background()
	_, h, st, _ := setupRolesTestServer(t)

	// Seed an existing manual binding that must survive the rejected request.
	if err := st.ReplaceAgentRoleBinding(ctx, "executor", "g1", &store.AgentRole{
		RoleID: "r-exec", AgentID: "executor", GuildID: "g1", RoleName: "执行者角色", Managed: false,
	}); err != nil {
		t.Fatal(err)
	}

	// @everyone's role ID equals the guild ID; binding it must be rejected.
	rec := authedReq(t, h, http.MethodPut, "/api/agents/executor/role-binding", `{"guild_id":"g1","role_id":"g1"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for @everyone, got %d %s", rec.Code, rec.Body.String())
	}
	bindings, err := st.ListAgentRoles(ctx)
	if err != nil || len(bindings) != 1 || bindings[0].RoleID != "r-exec" {
		t.Fatalf("existing binding must be preserved, got %+v err=%v", bindings, err)
	}
}
