package webui

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"cordloom/internal/discord"
	"cordloom/internal/store"
)

// discordRoleManager is the subset of *discord.RoleManager the WebUI needs.
// It is an interface so handler tests can stub Discord interactions.
type discordRoleManager interface {
	SyncAll(ctx context.Context) []*discord.GuildSyncResult
	SyncAllAuto(ctx context.Context) []*discord.GuildSyncResult
	SubmitAutoSync()
	ReplaceBinding(ctx context.Context, agentID, guildID string, b *store.AgentRole) error
	ListGuilds(ctx context.Context) []discord.GuildInfo
	ListRemoteRoles(ctx context.Context, guildID string) ([]discord.RemoteRoleInfo, error)
	LastSync() (int64, []*discord.GuildSyncResult)
}

// SetRoleManager wires the Discord role manager. Passing nil disables the
// Discord role endpoints (configured=false) while bindings remain readable.
func (s *Server) SetRoleManager(rm discordRoleManager) {
	s.roleMgr = rm
}

const roleSyncSettingKey = discord.RoleSyncSettingKey

func (s *Server) roleSyncEnabled(ctx context.Context) bool {
	// Shared with the daemon startup path: missing key = enabled, explicit off
	// or a store read failure disables automatic syncing (fail closed).
	enabled, err := discord.RoleSyncEnabled(ctx, s.store)
	if err != nil {
		s.logger.Warn("role sync: cannot read role_sync_enabled", "component", "webui", "err", err)
		return false
	}
	return enabled
}

// triggerRoleSync queues an asynchronous auto sync. The RoleManager serializes
// it against other passes, re-checks role_sync_enabled before mutating, and
// tracks it for bounded shutdown.
func (s *Server) triggerRoleSync() {
	if s.roleMgr == nil {
		return
	}
	s.roleMgr.SubmitAutoSync()
}

// maybeTriggerRoleSync gates the async sync on the role_sync_enabled setting.
func (s *Server) maybeTriggerRoleSync(ctx context.Context) {
	if s.roleSyncEnabled(ctx) {
		s.triggerRoleSync()
	}
}

// replaceAgentBinding writes a binding through the RoleManager mutex when a
// bot is configured so manual binds serialize with in-flight sync passes. With
// no bot token no sync can run, so the store is written directly.
func (s *Server) replaceAgentBinding(ctx context.Context, agentID, guildID string, b *store.AgentRole) error {
	if s.roleMgr != nil {
		return s.roleMgr.ReplaceBinding(ctx, agentID, guildID, b)
	}
	return s.store.ReplaceAgentRoleBinding(ctx, agentID, guildID, b)
}

type discordRolesOverview struct {
	Configured  bool                       `json:"configured"`
	Enabled     bool                       `json:"enabled"`
	LastSyncAt  int64                      `json:"last_sync_at"`
	LastResults []*discord.GuildSyncResult `json:"last_results"`
	Guilds      []discord.GuildInfo        `json:"guilds"`
	Bindings    []store.AgentRole          `json:"bindings"`
}

func (s *Server) handleDiscordRolesOverview(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	out := discordRolesOverview{Enabled: s.roleSyncEnabled(ctx)}
	if s.roleMgr != nil {
		out.Configured = true
		out.Guilds = s.roleMgr.ListGuilds(ctx)
		out.LastSyncAt, out.LastResults = s.roleMgr.LastSync()
	}
	bindings, err := s.store.ListAgentRoles(ctx)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	out.Bindings = bindings
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleGuildRoles(w http.ResponseWriter, r *http.Request) {
	if s.roleMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "discord bot not configured"})
		return
	}
	guildID := r.PathValue("guildID")
	roles, err := s.roleMgr.ListRemoteRoles(r.Context(), guildID)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, roles)
}

// handleSetAgentRoleBinding replaces the (agent, guild) role binding.
// role_id="" clears the binding so the next sync auto-creates a managed role.
func (s *Server) handleSetAgentRoleBinding(w http.ResponseWriter, r *http.Request) {
	agentID := r.PathValue("id")
	if _, err := s.store.GetAgent(r.Context(), agentID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	var body struct {
		GuildID string `json:"guild_id"`
		RoleID  string `json:"role_id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	guildID := strings.TrimSpace(body.GuildID)
	roleID := strings.TrimSpace(body.RoleID)
	if guildID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "guild_id is required"})
		return
	}

	ctx := r.Context()
	if roleID == "" {
		// Clear binding: next sync (manual or automatic) recreates a managed role.
		if err := s.replaceAgentBinding(ctx, agentID, guildID, nil); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		s.maybeTriggerRoleSync(ctx)
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
		return
	}

	// The @everyone role shares the guild ID and is never bindable; reject it
	// explicitly so the existing binding stays untouched.
	if roleID == guildID {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "cannot bind the @everyone role"})
		return
	}
	if s.roleMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "discord bot not configured"})
		return
	}
	// Validate the role exists in the target guild and take its live name.
	remote, err := s.roleMgr.ListRemoteRoles(ctx, guildID)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	var roleName string
	found := false
	for _, rr := range remote {
		if rr.ID == roleID {
			roleName = rr.Name
			found = true
			break
		}
	}
	if !found {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "role not found in guild"})
		return
	}

	binding := &store.AgentRole{
		RoleID:   roleID,
		AgentID:  agentID,
		GuildID:  guildID,
		RoleName: roleName,
		Managed:  false,
	}
	// ReplaceBinding performs the one-role-one-agent check and the atomic
	// replace under the sync mutex.
	if err := s.replaceAgentBinding(ctx, agentID, guildID, binding); err != nil {
		if errors.Is(err, discord.ErrRoleBindingConflict) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "该身份组已绑定到其他 Agent"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.maybeTriggerRoleSync(ctx)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleSyncDiscordRoles runs a full role sync synchronously and returns the
// per-guild results. Manual sync is allowed even when automatic sync is off.
func (s *Server) handleSyncDiscordRoles(w http.ResponseWriter, r *http.Request) {
	if s.roleMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "discord bot not configured"})
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	results := s.roleMgr.SyncAll(ctx)
	writeJSON(w, http.StatusOK, map[string]any{"results": results})
}
