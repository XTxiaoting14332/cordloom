package discord

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"cordloom/internal/store"
	"github.com/bwmarrin/discordgo"
)

// RoleSyncSettingKey is the settings key gating automatic agent-role syncing.
const RoleSyncSettingKey = "role_sync_enabled"

// ErrRoleBindingConflict is returned when a role is already bound to a
// different agent.
var ErrRoleBindingConflict = errors.New("role already bound to another agent")

// RoleSyncEnabled reports whether automatic role syncing is enabled. A missing
// key defaults to enabled; explicit off values disable it. Store read failures
// return an error so callers can fail closed and log a warning.
func RoleSyncEnabled(ctx context.Context, st *store.Store) (bool, error) {
	m, err := st.GetAllSettings(ctx)
	if err != nil {
		return false, err
	}
	switch strings.ToLower(strings.TrimSpace(m[RoleSyncSettingKey])) {
	case "0", "false", "off", "no":
		return false, nil
	default:
		return true, nil
	}
}

// roleAPI is the subset of discordgo.Session needed for agent role management.
// *discordgo.Session satisfies it; tests inject a fake implementation.
type roleAPI interface {
	Guild(guildID string, options ...discordgo.RequestOption) (*discordgo.Guild, error)
	GuildRoles(guildID string, options ...discordgo.RequestOption) ([]*discordgo.Role, error)
	GuildRoleCreate(guildID string, data *discordgo.RoleParams, options ...discordgo.RequestOption) (*discordgo.Role, error)
	GuildRoleEdit(guildID, roleID string, data *discordgo.RoleParams, options ...discordgo.RequestOption) (*discordgo.Role, error)
	Channel(channelID string, options ...discordgo.RequestOption) (*discordgo.Channel, error)
}

// RoleSyncAction describes the outcome for one agent binding during a sync pass.
type RoleSyncAction string

const (
	RoleSyncCreated   RoleSyncAction = "created"   // managed role created and bound
	RoleSyncRecreated RoleSyncAction = "recreated" // bound role was deleted remotely; recreated and rebound
	RoleSyncRenamed   RoleSyncAction = "renamed"   // managed role name synced to agent name
	RoleSyncUpdated   RoleSyncAction = "updated"   // managed role flags fixed (e.g. mentionable restored)
	RoleSyncUnchanged RoleSyncAction = "unchanged"
	RoleSyncSkipped   RoleSyncAction = "skipped" // user-bound (unmanaged) role or nothing to do
	RoleSyncError     RoleSyncAction = "error"
)

// RoleSyncEntry reports what sync did for a single agent in a guild.
type RoleSyncEntry struct {
	AgentID   string         `json:"agent_id"`
	AgentName string         `json:"agent_name"`
	RoleID    string         `json:"role_id,omitempty"`
	Action    RoleSyncAction `json:"action"`
	Err       string         `json:"err,omitempty"`
}

// GuildSyncResult summarizes one guild sync pass. Err is set for guild-level
// failures (e.g. missing Manage Roles permission); per-agent failures live in Entries.
type GuildSyncResult struct {
	GuildID string          `json:"guild_id"`
	Err     string          `json:"err,omitempty"`
	Entries []RoleSyncEntry `json:"entries"`
}

// GuildInfo identifies a Discord server the bot can manage roles in.
type GuildInfo struct {
	ID   string `json:"guild_id"`
	Name string `json:"name"`
}

// RemoteRoleInfo describes a live Discord role for the WebUI bind selector.
type RemoteRoleInfo struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Mentionable bool   `json:"mentionable"`
	Managed     bool   `json:"managed"`
	Position    int    `json:"position"`
}

// RoleManager keeps Discord roles in sync with enabled agents so users can pick
// agents from the native @-mention panel. Only bindings marked managed=true are
// created/renamed by us; user-bound roles are never modified.
type RoleManager struct {
	store  *store.Store
	api    roleAPI
	logger *slog.Logger

	mu          sync.Mutex // serializes sync passes so concurrent triggers cannot double-create roles
	cacheMu     sync.Mutex // guards lastSyncAt/lastResults
	lastSyncAt  int64
	lastResults []*GuildSyncResult

	lifeMu    sync.Mutex // guards closed and serializes wg.Add against Close
	closed    bool
	wg        sync.WaitGroup  // tracks in-flight sync passes for bounded shutdown
	runCtx    context.Context // cancelled by Close; bound into every pass context
	runCancel context.CancelFunc
}

func NewRoleManager(st *store.Store, api roleAPI, logger *slog.Logger) *RoleManager {
	if logger == nil {
		logger = slog.Default()
	}
	runCtx, runCancel := context.WithCancel(context.Background())
	return &RoleManager{store: st, api: api, logger: logger, runCtx: runCtx, runCancel: runCancel}
}

// tryStart registers a new sync pass unless the manager is closed. The
// wait-group Add happens under lifeMu so Close can never miss a concurrent
// submission: after Close returns, no new pass can start.
func (m *RoleManager) tryStart() bool {
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()
	if m.closed {
		return false
	}
	m.wg.Add(1)
	return true
}

// Close stops accepting new sync passes and cancels all in-flight ones.
func (m *RoleManager) Close() {
	m.lifeMu.Lock()
	m.closed = true
	m.lifeMu.Unlock()
	m.runCancel()
}

// Wait blocks until every tracked sync pass has finished. Call after Close.
func (m *RoleManager) Wait() {
	m.wg.Wait()
}

// Shutdown closes the manager and waits up to timeout for in-flight passes,
// logging a warning when they do not finish in time.
func (m *RoleManager) Shutdown(timeout time.Duration) {
	m.Close()
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		m.logger.Warn("agent role sync did not finish before shutdown", "component", "discord")
	}
}

// liveGate allows work while the context is alive.
func liveGate(ctx context.Context) bool { return ctx.Err() == nil }

// SyncGuild reconciles agent role bindings for one guild. Sync passes are
// serialized: concurrent triggers queue instead of racing role creation.
// Failures are reported via GuildSyncResult.Err or per-entry Err.
func (m *RoleManager) SyncGuild(ctx context.Context, guildID string) *GuildSyncResult {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.syncGuildLocked(ctx, guildID, liveGate)
}

func (m *RoleManager) syncGuildLocked(ctx context.Context, guildID string, gate func(context.Context) bool) *GuildSyncResult {
	res := &GuildSyncResult{GuildID: guildID}

	remoteRoles, err := m.api.GuildRoles(guildID, discordgo.WithContext(ctx))
	if err != nil {
		res.Err = fmt.Sprintf("list guild roles: %v", err)
		m.logger.Warn("role sync: list guild roles failed", "component", "discord", "guild_id", guildID, "err", err)
		return res
	}
	byID := make(map[string]*discordgo.Role, len(remoteRoles))
	for _, r := range remoteRoles {
		byID[r.ID] = r
	}

	agents, err := m.store.ListAgents(ctx, true)
	if err != nil {
		res.Err = fmt.Sprintf("list agents: %v", err)
		return res
	}
	bindings, err := m.store.ListAgentRoles(ctx)
	if err != nil {
		res.Err = fmt.Sprintf("list agent roles: %v", err)
		return res
	}
	// Index bindings for this guild by agent; prefer the managed one when an
	// agent somehow has both a manual and an auto binding. Also track every
	// role ID already bound in this guild so we never adopt another agent's role.
	bindByAgent := make(map[string]store.AgentRole)
	boundRoleIDs := make(map[string]bool)
	for _, b := range bindings {
		if b.GuildID != guildID {
			continue
		}
		if b.RoleID != "" {
			boundRoleIDs[b.RoleID] = true
		}
		if cur, ok := bindByAgent[b.AgentID]; !ok || (b.Managed && !cur.Managed) {
			bindByAgent[b.AgentID] = b
		}
	}

	for _, a := range agents {
		// Stop before the next remote mutation when the pass was cancelled or
		// (for automatic passes) the sync toggle was switched off mid-pass.
		if !gate(ctx) {
			break
		}
		entry := RoleSyncEntry{AgentID: a.ID, AgentName: a.Name}
		b, bound := bindByAgent[a.ID]
		if bound {
			entry.RoleID = b.RoleID
		}

		// User-bound roles are never created, renamed, or deleted by us.
		if bound && !b.Managed {
			entry.Action = RoleSyncSkipped
			res.Entries = append(res.Entries, entry)
			continue
		}

		remote, exists := byID[b.RoleID]
		switch {
		case bound && exists:
			m.syncManagedRole(ctx, guildID, a, b, remote, &entry)
		case bound && !exists:
			// Bound role was deleted on Discord; adopt an unbound same-name role if
			// one already exists, otherwise recreate and rebind.
			if reusable := findReusableRole(remoteRoles, guildID, a.Name, boundRoleIDs); reusable != nil {
				m.adoptAndBind(ctx, guildID, a, reusable, &entry)
			} else {
				m.createAndBind(ctx, guildID, a, &entry, RoleSyncRecreated)
			}
			if entry.RoleID != "" {
				boundRoleIDs[entry.RoleID] = true
			}
		default:
			// Before creating a brand-new role, check if an unbound non-managed role
			// with the same name already exists in this guild (e.g. from an earlier
			// interrupted create, DB reset, or recreated agent) to avoid duplicates.
			if reusable := findReusableRole(remoteRoles, guildID, a.Name, boundRoleIDs); reusable != nil {
				m.adoptAndBind(ctx, guildID, a, reusable, &entry)
			} else {
				m.createAndBind(ctx, guildID, a, &entry, RoleSyncCreated)
			}
			if entry.RoleID != "" {
				boundRoleIDs[entry.RoleID] = true
			}
		}
		res.Entries = append(res.Entries, entry)
	}
	return res
}

// findReusableRole locates an existing unbound, non-bot-managed, non-@everyone
// role matching agentName in the guild so sync adopts it instead of creating a
// duplicate role. Exact name match takes precedence over case-insensitive match.
func findReusableRole(remoteRoles []*discordgo.Role, guildID, agentName string, boundRoleIDs map[string]bool) *discordgo.Role {
	target := strings.TrimSpace(agentName)
	if target == "" {
		return nil
	}
	var exact, ci *discordgo.Role
	for _, r := range remoteRoles {
		if r == nil || r.ID == "" || r.ID == guildID || r.Managed || boundRoleIDs[r.ID] {
			continue
		}
		if r.Name == agentName {
			if exact == nil || r.ID < exact.ID {
				exact = r
			}
		} else if strings.EqualFold(strings.TrimSpace(r.Name), target) {
			if ci == nil || r.ID < ci.ID {
				ci = r
			}
		}
	}
	if exact != nil {
		return exact
	}
	return ci
}

// adoptAndBind binds an already-existing unbound remote role to the agent,
// ensuring mentionable=true and persisting the binding even if ctx cancels.
func (m *RoleManager) adoptAndBind(ctx context.Context, guildID string, a store.Agent, remote *discordgo.Role, entry *RoleSyncEntry) {
	action := RoleSyncUnchanged
	params := &discordgo.RoleParams{}
	needEdit := false
	if remote.Name != a.Name {
		params.Name = a.Name
		action = RoleSyncRenamed
		needEdit = true
	}
	if !remote.Mentionable {
		t := true
		params.Mentionable = &t
		if action == RoleSyncUnchanged {
			action = RoleSyncUpdated
		}
		needEdit = true
	}
	if needEdit {
		if _, err := m.api.GuildRoleEdit(guildID, remote.ID, params, discordgo.WithContext(ctx)); err != nil {
			entry.Action = RoleSyncError
			entry.Err = fmt.Sprintf("edit adopted role: %v", err)
			return
		}
	}
	entry.RoleID = remote.ID
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := m.store.ReplaceAgentRoleBinding(saveCtx, a.ID, guildID, &store.AgentRole{
		RoleID:   remote.ID,
		AgentID:  a.ID,
		GuildID:  guildID,
		RoleName: a.Name,
		Managed:  true,
	}); err != nil {
		entry.Action = RoleSyncError
		entry.Err = fmt.Sprintf("save adopted binding: %v", err)
		return
	}
	entry.Action = action
}

// syncManagedRole ensures a managed binding's remote role matches the agent:
// same name and mentionable. Name/flag drift is fixed with a single edit.
func (m *RoleManager) syncManagedRole(ctx context.Context, guildID string, a store.Agent, b store.AgentRole, remote *discordgo.Role, entry *RoleSyncEntry) {
	params := &discordgo.RoleParams{}
	var action RoleSyncAction
	if remote.Name != a.Name {
		params.Name = a.Name
		action = RoleSyncRenamed
	}
	if !remote.Mentionable {
		t := true
		params.Mentionable = &t
		if action == "" {
			action = RoleSyncUpdated
		}
	}
	if action == "" {
		entry.Action = RoleSyncUnchanged
		return
	}
	if _, err := m.api.GuildRoleEdit(guildID, b.RoleID, params, discordgo.WithContext(ctx)); err != nil {
		entry.Action = RoleSyncError
		entry.Err = fmt.Sprintf("edit role: %v", err)
		return
	}
	entry.Action = action
	// Keep the denormalized role_name fresh so the WebUI can render bindings
	// without a live Discord lookup.
	_ = m.store.UpsertAgentRole(ctx, store.AgentRole{
		RoleID:   b.RoleID,
		AgentID:  a.ID,
		GuildID:  guildID,
		RoleName: a.Name,
		Managed:  b.Managed,
	})
}

// createAndBind creates a fresh mentionable role for the agent and persists
// the managed binding via ReplaceAgentRoleBinding, which atomically replaces
// every (agent, guild) binding row — so a concurrent manual bind can never
// leave duplicate rows behind. On create failure the previous binding (if
// any) is kept and the next pass retries.
func (m *RoleManager) createAndBind(ctx context.Context, guildID string, a store.Agent, entry *RoleSyncEntry, action RoleSyncAction) {
	mentionable := true
	hoist := false
	perms := int64(0)
	role, err := m.api.GuildRoleCreate(guildID, &discordgo.RoleParams{
		Name:        a.Name,
		Mentionable: &mentionable,
		Hoist:       &hoist,
		Permissions: &perms,
	}, discordgo.WithContext(ctx))
	if err != nil {
		entry.Action = RoleSyncError
		entry.Err = fmt.Sprintf("create role: %v", err)
		return
	}
	entry.RoleID = role.ID
	// Persist using a non-cancellable bounded context so a caller disconnect or
	// shutdown right after GuildRoleCreate never leaves an unrecorded orphan role.
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := m.store.ReplaceAgentRoleBinding(saveCtx, a.ID, guildID, &store.AgentRole{
		RoleID:   role.ID,
		AgentID:  a.ID,
		GuildID:  guildID,
		RoleName: a.Name,
		Managed:  true,
	}); err != nil {
		entry.Action = RoleSyncError
		entry.Err = fmt.Sprintf("save binding: %v", err)
		return
	}
	entry.Action = action
}

// ReplaceBinding atomically replaces the (agentID, guildID) role binding under
// the sync mutex, so a manual bind cannot interleave with an in-flight sync
// pass: it either lands before the pass reads bindings (sync then skips the
// manual role) or after the pass finishes (replacing the managed binding).
// A non-nil binding whose role is already bound to a different agent is
// rejected with ErrRoleBindingConflict; b == nil clears the binding.
func (m *RoleManager) ReplaceBinding(ctx context.Context, agentID, guildID string, b *store.AgentRole) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b != nil && b.RoleID != "" {
		if existing, err := m.store.GetAgentIDByRole(ctx, b.RoleID); err == nil {
			if existing != agentID {
				return ErrRoleBindingConflict
			}
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}
	return m.store.ReplaceAgentRoleBinding(ctx, agentID, guildID, b)
}

// SyncAll runs a full manual sync pass. It ignores role_sync_enabled so the
// WebUI "sync now" button stays usable while automatic sync is off, but it is
// still tracked by the manager lifecycle: Close cancels it and Shutdown waits.
func (m *RoleManager) SyncAll(ctx context.Context) []*GuildSyncResult {
	return m.doSync(ctx, false)
}

// SyncAllAuto runs a full automatic sync pass gated by role_sync_enabled,
// tracked by the manager lifecycle like SyncAll.
func (m *RoleManager) SyncAllAuto(ctx context.Context) []*GuildSyncResult {
	return m.doSync(ctx, true)
}

// SubmitAutoSync queues an asynchronous automatic sync pass on the manager
// lifecycle context. It is a no-op once Close has run; the toggle is
// re-checked inside the pass before any remote mutation.
func (m *RoleManager) SubmitAutoSync() {
	if !m.tryStart() {
		return
	}
	go func() {
		defer m.wg.Done()
		_ = m.syncAll(m.runCtx, true)
	}()
}

func (m *RoleManager) doSync(ctx context.Context, auto bool) []*GuildSyncResult {
	if !m.tryStart() {
		return nil
	}
	defer m.wg.Done()
	// Bind the caller's context to the manager lifecycle so shutdown cancels
	// in-flight foreground passes as well.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(m.runCtx, cancel)
	defer stop()
	return m.syncAll(ctx, auto)
}

// syncAll resolves guilds and reconciles each one under the sync mutex. For
// automatic passes the gate re-reads role_sync_enabled before every remote
// mutation, so a toggle flipped while the pass was queued cannot create or
// modify roles. A disabled or cancelled pass returns nil without caching.
func (m *RoleManager) syncAll(ctx context.Context, auto bool) []*GuildSyncResult {
	gate := liveGate
	if auto {
		var warnOnce sync.Once
		gate = func(c context.Context) bool {
			if c.Err() != nil {
				return false
			}
			enabled, err := RoleSyncEnabled(c, m.store)
			if err != nil {
				warnOnce.Do(func() {
					m.logger.Warn("role sync: cannot read role_sync_enabled, pausing auto sync", "component", "discord", "err", err)
				})
				return false
			}
			return enabled
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	// A pass queued behind another sync must not start mutating roles after
	// shutdown cancellation or (for auto passes) a disabled toggle.
	if !gate(ctx) {
		return nil
	}
	guildIDs := m.resolveGuildIDs(ctx)
	results := make([]*GuildSyncResult, 0, len(guildIDs))
	for _, gid := range guildIDs {
		if !gate(ctx) {
			break
		}
		results = append(results, m.syncGuildLocked(ctx, gid, gate))
	}
	m.cacheMu.Lock()
	m.lastSyncAt = time.Now().Unix()
	m.lastResults = results
	m.cacheMu.Unlock()
	m.logSyncResults(results)
	return results
}

// logSyncResults emits per-guild and per-agent outcomes for a completed pass.
func (m *RoleManager) logSyncResults(results []*GuildSyncResult) {
	for _, r := range results {
		if r == nil {
			continue
		}
		if r.Err != "" {
			m.logger.Warn("agent role sync failed", "component", "discord", "guild_id", r.GuildID, "err", r.Err)
			continue
		}
		var created, renamed, errs int
		for _, e := range r.Entries {
			switch e.Action {
			case RoleSyncCreated, RoleSyncRecreated:
				created++
			case RoleSyncRenamed, RoleSyncUpdated:
				renamed++
			case RoleSyncError:
				errs++
				m.logger.Warn("agent role sync entry failed",
					"component", "discord",
					"guild_id", r.GuildID,
					"agent_id", e.AgentID,
					"err", e.Err,
				)
			}
		}
		m.logger.Info("agent role sync complete",
			"component", "discord",
			"guild_id", r.GuildID,
			"created", created,
			"updated", renamed,
			"errors", errs,
		)
	}
}

// LastSync returns the timestamp and results of the most recent SyncAll pass.
func (m *RoleManager) LastSync() (int64, []*GuildSyncResult) {
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	return m.lastSyncAt, m.lastResults
}

// resolveGuildIDs maps bound channels to their Discord guild IDs (deduped,
// order-stable). Channel lookup failures are logged and skipped.
func (m *RoleManager) resolveGuildIDs(ctx context.Context) []string {
	channels, err := m.store.ListChannels(ctx)
	if err != nil {
		m.logger.Warn("role sync: list channels failed", "component", "discord", "err", err)
		return nil
	}
	var guildIDs []string
	seen := make(map[string]bool)
	for _, ch := range channels {
		if ch.DiscordChannelID == "" {
			continue
		}
		dc, err := m.api.Channel(ch.DiscordChannelID, discordgo.WithContext(ctx))
		if err != nil {
			m.logger.Warn("role sync: resolve channel guild failed", "component", "discord", "channel", ch.DiscordChannelID, "err", err)
			continue
		}
		if dc == nil || dc.GuildID == "" || seen[dc.GuildID] {
			continue
		}
		seen[dc.GuildID] = true
		guildIDs = append(guildIDs, dc.GuildID)
	}
	return guildIDs
}

// ListGuilds returns the Discord servers the bot can manage roles in, with
// display names resolved live (empty name when the lookup fails).
func (m *RoleManager) ListGuilds(ctx context.Context) []GuildInfo {
	guildIDs := m.resolveGuildIDs(ctx)
	out := make([]GuildInfo, 0, len(guildIDs))
	for _, gid := range guildIDs {
		info := GuildInfo{ID: gid}
		if g, err := m.api.Guild(gid, discordgo.WithContext(ctx)); err == nil && g != nil {
			info.Name = g.Name
		}
		out = append(out, info)
	}
	return out
}

// ListRemoteRoles returns the live role list of a guild for the bind selector,
// sorted by hierarchy position (highest first).
func (m *RoleManager) ListRemoteRoles(ctx context.Context, guildID string) ([]RemoteRoleInfo, error) {
	roles, err := m.api.GuildRoles(guildID, discordgo.WithContext(ctx))
	if err != nil {
		return nil, err
	}
	out := make([]RemoteRoleInfo, 0, len(roles))
	for _, r := range roles {
		// The @everyone role shares the guild ID and is never bindable.
		if r.ID == guildID {
			continue
		}
		out = append(out, RemoteRoleInfo{
			ID:          r.ID,
			Name:        r.Name,
			Mentionable: r.Mentionable,
			Managed:     r.Managed,
			Position:    r.Position,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Position > out[j].Position })
	return out, nil
}
