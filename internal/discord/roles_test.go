package discord

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cordloom/internal/config"
	"cordloom/internal/store"
	"github.com/bwmarrin/discordgo"
)

type fakeRoleAPI struct {
	mu      sync.Mutex
	roles   map[string]map[string]*discordgo.Role // guildID -> roleID -> role
	channel map[string]*discordgo.Channel
	guild   map[string]*discordgo.Guild
	nextID  int
	calls   int // total Discord API invocations, for "zero auto calls" assertions

	// hangRoles, when non-nil, makes GuildRoles block until the channel closes
	// or the request context is cancelled; rolesEntered signals call arrival.
	hangRoles    chan struct{}
	rolesEntered chan struct{}

	listErr        error
	createErr      error
	createErrName  string
	editErr        error
	channelErrByID map[string]error
}

func newFakeRoleAPI() *fakeRoleAPI {
	return &fakeRoleAPI{
		roles:          make(map[string]map[string]*discordgo.Role),
		channel:        make(map[string]*discordgo.Channel),
		guild:          make(map[string]*discordgo.Guild),
		channelErrByID: make(map[string]error),
	}
}

func (f *fakeRoleAPI) addRole(guildID, roleID, name string, mentionable bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.roles[guildID] == nil {
		f.roles[guildID] = make(map[string]*discordgo.Role)
	}
	f.roles[guildID][roleID] = &discordgo.Role{ID: roleID, Name: name, Mentionable: mentionable}
}

func (f *fakeRoleAPI) deleteRole(guildID, roleID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.roles[guildID], roleID)
}

func (f *fakeRoleAPI) role(guildID, roleID string) *discordgo.Role {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.roles[guildID][roleID]
}

func (f *fakeRoleAPI) roleCount(guildID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.roles[guildID])
}

func (f *fakeRoleAPI) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// requestCtx extracts the context a real discordgo request would carry by
// applying the RequestOptions to a throwaway RequestConfig.
func requestCtx(opts []discordgo.RequestOption) context.Context {
	cfg := &discordgo.RequestConfig{Request: httptest.NewRequest(http.MethodGet, "http://discord.test/", nil)}
	for _, o := range opts {
		o(cfg)
	}
	return cfg.Request.Context()
}

func (f *fakeRoleAPI) GuildRoles(guildID string, opts ...discordgo.RequestOption) ([]*discordgo.Role, error) {
	f.mu.Lock()
	f.calls++
	hang := f.hangRoles
	entered := f.rolesEntered
	f.mu.Unlock()

	if hang != nil {
		if entered != nil {
			select {
			case entered <- struct{}{}:
			default:
			}
		}
		ctx := requestCtx(opts)
		select {
		case <-hang:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	var out []*discordgo.Role
	for _, r := range f.roles[guildID] {
		out = append(out, r)
	}
	return out, nil
}

func (f *fakeRoleAPI) GuildRoleCreate(guildID string, data *discordgo.RoleParams, _ ...discordgo.RequestOption) (*discordgo.Role, error) {
	f.mu.Lock()
	f.calls++
	defer f.mu.Unlock()
	if f.createErr != nil {
		return nil, f.createErr
	}
	if f.createErrName != "" && data.Name == f.createErrName {
		return nil, fmt.Errorf("discord 403 Missing Permissions")
	}
	f.nextID++
	id := fmt.Sprintf("role-%d", f.nextID)
	r := &discordgo.Role{ID: id, Name: data.Name}
	if data.Mentionable != nil {
		r.Mentionable = *data.Mentionable
	}
	if data.Hoist != nil {
		r.Hoist = *data.Hoist
	}
	if f.roles[guildID] == nil {
		f.roles[guildID] = make(map[string]*discordgo.Role)
	}
	f.roles[guildID][id] = r
	return r, nil
}

func (f *fakeRoleAPI) GuildRoleEdit(guildID, roleID string, data *discordgo.RoleParams, _ ...discordgo.RequestOption) (*discordgo.Role, error) {
	f.mu.Lock()
	f.calls++
	defer f.mu.Unlock()
	if f.editErr != nil {
		return nil, f.editErr
	}
	r, ok := f.roles[guildID][roleID]
	if !ok {
		return nil, fmt.Errorf("unknown role %s", roleID)
	}
	if data.Name != "" {
		r.Name = data.Name
	}
	if data.Mentionable != nil {
		r.Mentionable = *data.Mentionable
	}
	if data.Hoist != nil {
		r.Hoist = *data.Hoist
	}
	return r, nil
}

func (f *fakeRoleAPI) Guild(guildID string, _ ...discordgo.RequestOption) (*discordgo.Guild, error) {
	f.mu.Lock()
	f.calls++
	defer f.mu.Unlock()
	if g, ok := f.guild[guildID]; ok {
		return g, nil
	}
	return &discordgo.Guild{ID: guildID, Name: "guild-" + guildID}, nil
}

func (f *fakeRoleAPI) Channel(channelID string, _ ...discordgo.RequestOption) (*discordgo.Channel, error) {
	f.mu.Lock()
	f.calls++
	chErr := f.channelErrByID[channelID]
	ch, ok := f.channel[channelID]
	f.mu.Unlock()
	if chErr != nil {
		return nil, chErr
	}
	if !ok {
		return nil, fmt.Errorf("unknown channel %s", channelID)
	}
	return ch, nil
}

func setupRoleSyncStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    1,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
	}
	if err := st.SeedIfEmpty(context.Background(), cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	return st
}

func entriesByAgent(res *GuildSyncResult) map[string]RoleSyncEntry {
	out := make(map[string]RoleSyncEntry, len(res.Entries))
	for _, e := range res.Entries {
		out[e.AgentID] = e
	}
	return out
}

func TestRoleSyncCreatesAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	res := rm.SyncGuild(ctx, "g1")
	if res.Err != "" {
		t.Fatalf("guild error: %s", res.Err)
	}
	if len(res.Entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(res.Entries))
	}
	for _, e := range res.Entries {
		if e.Action != RoleSyncCreated {
			t.Fatalf("agent %s: expected created, got %s (%s)", e.AgentID, e.Action, e.Err)
		}
		if e.RoleID == "" {
			t.Fatalf("agent %s: missing role id", e.AgentID)
		}
		r := api.role("g1", e.RoleID)
		if r == nil || !r.Mentionable {
			t.Fatalf("agent %s: role not mentionable: %+v", e.AgentID, r)
		}
	}
	bindings, err := st.ListAgentRoles(ctx)
	if err != nil || len(bindings) != 3 {
		t.Fatalf("expected 3 bindings, got %d err=%v", len(bindings), err)
	}
	for _, b := range bindings {
		if !b.Managed || b.GuildID != "g1" {
			t.Fatalf("bad binding: %+v", b)
		}
	}

	// Second pass must be a no-op.
	res2 := rm.SyncGuild(ctx, "g1")
	for _, e := range res2.Entries {
		if e.Action != RoleSyncUnchanged {
			t.Fatalf("agent %s: expected unchanged on resync, got %s", e.AgentID, e.Action)
		}
	}
	if got := api.roleCount("g1"); got != 3 {
		t.Fatalf("expected 3 roles after resync, got %d", got)
	}
}

func TestRoleSyncRenamesManagedRole(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	rm.SyncGuild(ctx, "g1")
	ex, err := st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Name = "执行者甲"
	if err := st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}

	res := rm.SyncGuild(ctx, "g1")
	e := entriesByAgent(res)["executor"]
	if e.Action != RoleSyncRenamed {
		t.Fatalf("expected renamed, got %s (%s)", e.Action, e.Err)
	}
	if r := api.role("g1", e.RoleID); r == nil || r.Name != "执行者甲" {
		t.Fatalf("remote role not renamed: %+v", r)
	}
}

func TestRoleSyncRecreatesRemotelyDeletedRole(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	res := rm.SyncGuild(ctx, "g1")
	e := entriesByAgent(res)["planner"]
	oldRoleID := e.RoleID
	api.deleteRole("g1", oldRoleID)

	res2 := rm.SyncGuild(ctx, "g1")
	e2 := entriesByAgent(res2)["planner"]
	if e2.Action != RoleSyncRecreated {
		t.Fatalf("expected recreated, got %s (%s)", e2.Action, e2.Err)
	}
	if e2.RoleID == "" || e2.RoleID == oldRoleID {
		t.Fatalf("expected new role id, got %q (old %q)", e2.RoleID, oldRoleID)
	}
	if _, err := st.GetAgentIDByRole(ctx, oldRoleID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("old binding should be gone, got %v", err)
	}
	if id, err := st.GetAgentIDByRole(ctx, e2.RoleID); err != nil || id != "planner" {
		t.Fatalf("new binding missing: %q %v", id, err)
	}
}

func TestRoleSyncSkipsManualBinding(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	// User manually bound an existing Discord role; we must not rename it.
	api.addRole("g1", "manual-1", "自定义角色", true)
	if err := st.UpsertAgentRole(ctx, store.AgentRole{RoleID: "manual-1", AgentID: "executor", GuildID: "g1", Managed: false}); err != nil {
		t.Fatal(err)
	}

	res := rm.SyncGuild(ctx, "g1")
	entries := entriesByAgent(res)
	if e := entries["executor"]; e.Action != RoleSyncSkipped {
		t.Fatalf("expected executor skipped, got %s", e.Action)
	}
	if r := api.role("g1", "manual-1"); r == nil || r.Name != "自定义角色" {
		t.Fatalf("manual role was modified: %+v", r)
	}
	// Other agents still get managed roles.
	if e := entries["planner"]; e.Action != RoleSyncCreated {
		t.Fatalf("expected planner created, got %s", e.Action)
	}
	if got := api.roleCount("g1"); got != 3 { // manual-1 + created planner & reviewer
		t.Fatalf("expected 3 roles, got %d", got)
	}
}

func TestRoleSyncDisabledAgentGetsNoRole(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	ex, err := st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Enabled = false
	if err := st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}

	res := rm.SyncGuild(ctx, "g1")
	if len(res.Entries) != 2 {
		t.Fatalf("expected entries only for enabled agents, got %d", len(res.Entries))
	}
	for _, e := range res.Entries {
		if e.AgentID == "executor" {
			t.Fatalf("disabled agent should not be synced")
		}
	}
	if got := api.roleCount("g1"); got != 2 {
		t.Fatalf("expected 2 roles, got %d", got)
	}
}

func TestRoleSyncRestoresMentionable(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	res := rm.SyncGuild(ctx, "g1")
	e := entriesByAgent(res)["reviewer"]
	// Simulate the flag being flipped off remotely.
	api.mu.Lock()
	api.roles["g1"][e.RoleID].Mentionable = false
	api.mu.Unlock()

	res2 := rm.SyncGuild(ctx, "g1")
	e2 := entriesByAgent(res2)["reviewer"]
	if e2.Action != RoleSyncUpdated {
		t.Fatalf("expected updated, got %s (%s)", e2.Action, e2.Err)
	}
	if r := api.role("g1", e.RoleID); r == nil || !r.Mentionable {
		t.Fatalf("mentionable not restored: %+v", r)
	}
}

func TestRoleSyncCreateErrorIsPerAgent(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	api.createErrName = "执行者"
	res := rm.SyncGuild(ctx, "g1")
	entries := entriesByAgent(res)
	if e := entries["executor"]; e.Action != RoleSyncError || e.Err == "" {
		t.Fatalf("expected executor error entry, got %+v", e)
	}
	if e := entries["planner"]; e.Action != RoleSyncCreated {
		t.Fatalf("expected planner still created, got %s", e.Action)
	}
	bindings, _ := st.ListAgentRoles(ctx)
	for _, b := range bindings {
		if b.AgentID == "executor" {
			t.Fatalf("failed agent must not get a binding: %+v", b)
		}
	}
}

func TestRoleSyncListErrorFailsGuild(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	api.listErr = errors.New("discord 403 Missing Permissions")
	rm := NewRoleManager(st, api, nil)

	res := rm.SyncGuild(ctx, "g1")
	if res.Err == "" {
		t.Fatalf("expected guild-level error")
	}
	if len(res.Entries) != 0 {
		t.Fatalf("expected no entries, got %d", len(res.Entries))
	}
}

func TestSyncAllResolvesGuildsFromChannels(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	if err := st.CreateChannel(ctx, store.Channel{ID: "ch-a", DiscordChannelID: "dc-a", Name: "a", DefaultAgentID: "planner"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateChannel(ctx, store.Channel{ID: "ch-b", DiscordChannelID: "dc-b", Name: "b", DefaultAgentID: "planner"}); err != nil {
		t.Fatal(err)
	}
	api.channel["dc-a"] = &discordgo.Channel{ID: "dc-a", GuildID: "g1"}
	api.channel["dc-b"] = &discordgo.Channel{ID: "dc-b", GuildID: "g1"} // same guild deduped
	api.channel["dc-c"] = &discordgo.Channel{ID: "dc-c", GuildID: "g2"}
	// Unresolvable channel is skipped.
	api.channelErrByID["dc-x"] = errors.New("not found")

	results := rm.SyncAll(ctx)
	if len(results) != 1 || results[0].GuildID != "g1" {
		t.Fatalf("expected single g1 result, got %+v", results)
	}
	if len(results[0].Entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(results[0].Entries))
	}
}

// bindChannelForSync registers a store channel whose Discord channel resolves
// to guildID through the fake API, so SyncAll has a guild to reconcile.
func bindChannelForSync(t *testing.T, st *store.Store, api *fakeRoleAPI, channelID, guildID string) {
	t.Helper()
	ctx := context.Background()
	if err := st.CreateChannel(ctx, store.Channel{ID: channelID, DiscordChannelID: "dc-" + channelID, Name: channelID, DefaultAgentID: "planner"}); err != nil {
		t.Fatal(err)
	}
	api.channel["dc-"+channelID] = &discordgo.Channel{ID: "dc-" + channelID, GuildID: guildID}
}

func TestAutoSyncDisabledMakesZeroAPICalls(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	bindChannelForSync(t, st, api, "ch-a", "g1")
	if err := st.SetSetting(ctx, RoleSyncSettingKey, "0"); err != nil {
		t.Fatal(err)
	}

	// A fresh RoleManager on the same DB simulates a daemon restart: the
	// persisted "off" value must prevent even guild-resolution API calls.
	rm := NewRoleManager(st, api, nil)
	if res := rm.SyncAllAuto(ctx); res != nil {
		t.Fatalf("expected nil results while disabled, got %+v", res)
	}
	if got := api.callCount(); got != 0 {
		t.Fatalf("expected zero Discord API calls while disabled, got %d", got)
	}

	// The async submission path must be equally inert.
	rm.SubmitAutoSync()
	time.Sleep(100 * time.Millisecond)
	if got := api.callCount(); got != 0 {
		t.Fatalf("async auto sync touched Discord while disabled: %d calls", got)
	}
	rm.Shutdown(time.Second)
}

func TestAutoSyncToggleManualSyncAndReenable(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	bindChannelForSync(t, st, api, "ch-a", "g1")
	rm := NewRoleManager(st, api, nil)

	if err := st.SetSetting(ctx, RoleSyncSettingKey, "0"); err != nil {
		t.Fatal(err)
	}

	// Manual sync ignores the toggle: the WebUI "sync now" button stays usable.
	res := rm.SyncAll(ctx)
	if len(res) != 1 || res[0].GuildID != "g1" {
		t.Fatalf("manual sync should run while disabled: %+v", res)
	}
	if got := api.roleCount("g1"); got != 3 {
		t.Fatalf("expected 3 roles from manual sync, got %d", got)
	}
	// And the auto path stays inert while disabled.
	if res := rm.SyncAllAuto(ctx); res != nil {
		t.Fatalf("expected nil auto results while disabled, got %+v", res)
	}

	// Re-enable -> a fresh manager (restart) syncs again.
	if err := st.SetSetting(ctx, RoleSyncSettingKey, "1"); err != nil {
		t.Fatal(err)
	}
	rm2 := NewRoleManager(st, api, nil)
	res2 := rm2.SyncAllAuto(ctx)
	if len(res2) != 1 || res2[0].GuildID != "g1" {
		t.Fatalf("expected auto sync results after re-enable, got %+v", res2)
	}
	for _, e := range res2[0].Entries {
		if e.Action != RoleSyncUnchanged {
			t.Fatalf("expected unchanged after manual sync, got %s (%s)", e.Action, e.Err)
		}
	}
	rm.Shutdown(time.Second)
	rm2.Shutdown(time.Second)
}

func TestRoleSyncShutdownCancelsInFlightPass(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	bindChannelForSync(t, st, api, "ch-a", "g1")

	// GuildRoles blocks until the request context is cancelled, simulating a
	// slow Discord REST call in flight during shutdown.
	api.hangRoles = make(chan struct{})
	api.rolesEntered = make(chan struct{}, 1)
	rm := NewRoleManager(st, api, nil)

	done := make(chan []*GuildSyncResult, 1)
	go func() { done <- rm.SyncAllAuto(context.Background()) }()

	select {
	case <-api.rolesEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("sync pass did not reach GuildRoles")
	}

	start := time.Now()
	rm.Shutdown(3 * time.Second)
	elapsed := time.Since(start)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight sync did not return after shutdown")
	}
	if elapsed > 2500*time.Millisecond {
		t.Fatalf("shutdown took too long waiting for sync: %v", elapsed)
	}
	if got := api.roleCount("g1"); got != 0 {
		t.Fatalf("cancelled pass must not create roles, got %d", got)
	}

	// A closed manager rejects new passes of every kind.
	if res := rm.SyncAllAuto(ctx); res != nil {
		t.Fatalf("expected nil auto sync after close, got %+v", res)
	}
	if res := rm.SyncAll(ctx); res != nil {
		t.Fatalf("expected nil manual sync after close, got %+v", res)
	}
	before := api.callCount()
	rm.SubmitAutoSync()
	time.Sleep(100 * time.Millisecond)
	if got := api.callCount(); got != before {
		t.Fatalf("SubmitAutoSync after close touched Discord: %d -> %d calls", before, got)
	}
}

func TestListRemoteRolesExcludesEveryone(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	// Discord's @everyone role always uses the guild ID itself.
	api.addRole("g1", "g1", "@everyone", false)
	api.addRole("g1", "r-1", "普通角色", true)

	roles, err := rm.ListRemoteRoles(ctx, "g1")
	if err != nil {
		t.Fatal(err)
	}
	if len(roles) != 1 || roles[0].ID != "r-1" {
		t.Fatalf("expected only r-1, got %+v", roles)
	}
	rm.Shutdown(time.Second)
}

func TestReplaceBindingConflictAndClear(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	rm := NewRoleManager(st, api, nil)

	bind := &store.AgentRole{RoleID: "r-shared", AgentID: "planner", GuildID: "g1", RoleName: "共享", Managed: false}
	if err := rm.ReplaceBinding(ctx, "planner", "g1", bind); err != nil {
		t.Fatal(err)
	}
	// Same role cannot back a different agent.
	err := rm.ReplaceBinding(ctx, "executor", "g1", &store.AgentRole{RoleID: "r-shared", AgentID: "executor", GuildID: "g1", Managed: false})
	if !errors.Is(err, ErrRoleBindingConflict) {
		t.Fatalf("expected ErrRoleBindingConflict, got %v", err)
	}
	// Re-binding the same role to the same agent is fine.
	if err := rm.ReplaceBinding(ctx, "planner", "g1", bind); err != nil {
		t.Fatal(err)
	}
	// Clearing removes the binding.
	if err := rm.ReplaceBinding(ctx, "planner", "g1", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetAgentIDByRole(ctx, "r-shared"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected binding cleared, got %v", err)
	}
	rm.Shutdown(time.Second)
}

// TestReplaceBindingSerializesWithSyncPass proves a manual bind queued behind
// an in-flight sync waits for the pass, then atomically replaces the managed
// binding — leaving exactly one (agent, guild) row and preserving the manual
// choice.
func TestReplaceBindingSerializesWithSyncPass(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	bindChannelForSync(t, st, api, "ch-a", "g1")

	api.hangRoles = make(chan struct{})
	api.rolesEntered = make(chan struct{}, 1)
	rm := NewRoleManager(st, api, nil)

	done := make(chan []*GuildSyncResult, 1)
	go func() { done <- rm.SyncAllAuto(context.Background()) }()
	select {
	case <-api.rolesEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("sync pass did not reach GuildRoles")
	}

	// The manual bind must block on the sync mutex while the pass is in flight.
	bindDone := make(chan error, 1)
	go func() {
		bindDone <- rm.ReplaceBinding(ctx, "planner", "g1", &store.AgentRole{
			RoleID: "r-manual", AgentID: "planner", GuildID: "g1", RoleName: "手动", Managed: false,
		})
	}()
	select {
	case err := <-bindDone:
		t.Fatalf("bind returned while sync held the mutex: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	close(api.hangRoles)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("sync pass did not finish")
	}
	select {
	case err := <-bindDone:
		if err != nil {
			t.Fatalf("bind failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("bind did not complete after sync")
	}

	// Planner ends with exactly one binding: the manual one (it replaced the
	// managed row the sync had just written). Other agents keep managed roles.
	bindings, err := st.ListAgentRoles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var plannerRows int
	for _, b := range bindings {
		if b.AgentID == "planner" && b.GuildID == "g1" {
			plannerRows++
			if b.Managed || b.RoleID != "r-manual" {
				t.Fatalf("planner binding should be the manual one, got %+v", b)
			}
		}
	}
	if plannerRows != 1 {
		t.Fatalf("expected exactly 1 planner binding, got %d (all: %+v)", plannerRows, bindings)
	}
	rm.Shutdown(time.Second)
}

func TestRoleSyncAdoptsExistingUnboundSameNameRole(t *testing.T) {
	ctx := context.Background()
	st := setupRoleSyncStore(t)
	api := newFakeRoleAPI()
	// Pre-populate an unbound remote role matching "规划者" (plus a bot-managed
	// role matching "执行者" that must NOT be adopted).
	api.addRole("g1", "r-existing-planner", "规划者", false)
	api.addRole("g1", "r-managed-exec", "执行者", true)
	api.roles["g1"]["r-managed-exec"].Managed = true
	api.addRole("g1", "g1", "@everyone", false)

	rm := NewRoleManager(st, api, nil)
	res := rm.SyncGuild(ctx, "g1")
	if res.Err != "" {
		t.Fatalf("guild error: %s", res.Err)
	}
	byAg := entriesByAgent(res)

	// "规划者" must adopt r-existing-planner (and flip Mentionable=true) instead of creating a duplicate.
	if e := byAg["planner"]; e.RoleID != "r-existing-planner" || e.Action != RoleSyncUpdated {
		t.Fatalf("planner should adopt existing role, got %+v", e)
	}
	if r := api.role("g1", "r-existing-planner"); r == nil || !r.Mentionable {
		t.Fatalf("adopted role should be mentionable, got %+v", r)
	}
	// Count remote roles named "规划者": must be exactly 1.
	var plannerRoleCount int
	for _, r := range api.roles["g1"] {
		if r.Name == "规划者" {
			plannerRoleCount++
		}
	}
	if plannerRoleCount != 1 {
		t.Fatalf("expected 1 remote role named 规划者, got %d", plannerRoleCount)
	}

	// "执行者" must NOT adopt the bot-managed role r-managed-exec; it must create a new one.
	if e := byAg["executor"]; e.RoleID == "r-managed-exec" || e.Action != RoleSyncCreated {
		t.Fatalf("executor must not adopt bot-managed role, got %+v", e)
	}
	rm.Shutdown(time.Second)
}

