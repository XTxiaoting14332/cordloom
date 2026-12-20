package config

import (
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/BurntSushi/toml"
)

// Config holds infrastructure settings, secrets, and first-boot seed defaults.
type Config struct {
	Discord      DiscordConfig   `toml:"discord"`
	Server       ServerConfig    `toml:"server"`
	Worker       WorkerConfig    `toml:"worker"`
	Workers      []WorkerConfig  `toml:"workers"`
	Log          LogConfig       `toml:"log"`
	Defaults     Defaults        `toml:"defaults"`
	Providers    ProvidersConfig `toml:"providers"`
	MCP          MCPConfig       `toml:"mcp"`
	Update       UpdateConfig    `toml:"update"`
	SeedChannels []SeedChannel   `toml:"seed_channels"`
}

// UpdateConfig controls the built-in auto-updater. The WebUI settings page
// can override enabled/interval at runtime via DB settings; these values
// are the cold-start defaults.
type UpdateConfig struct {
	// Enabled defaults to true when unset (nil). Explicit false disables
	// automatic checks AND auto-install; manual checks still work.
	Enabled *bool `toml:"enabled"`
	// CheckIntervalMin is the automatic check cadence, clamped to
	// [5, 1440] minutes. Zero/unset → 30.
	CheckIntervalMin int `toml:"check_interval_min"`
	// Channel selects the release channel; only "stable" exists today.
	Channel string `toml:"channel"`
}

// AutoEnabled resolves the effective default: unset → true.
func (u UpdateConfig) AutoEnabled() bool {
	return u.Enabled == nil || *u.Enabled
}

// EffectiveWorkers returns all configured standalone worker entries, supporting
// both single [worker] and multi-Hub [[workers]] declarations.
func (c *Config) EffectiveWorkers() []WorkerConfig {
	var out []WorkerConfig
	if strings.TrimSpace(c.Worker.Hub) != "" {
		out = append(out, c.Worker)
	}
	for _, w := range c.Workers {
		if strings.TrimSpace(w.Hub) != "" {
			out = append(out, w)
		}
	}
	return out
}

// WorkerConfig holds standalone remote worker settings when configured via TOML.
type WorkerConfig struct {
	Hub           string `toml:"hub"`
	Token         string `toml:"token"`
	Node          string `toml:"node"`
	Name          string `toml:"name"`
	WorkspaceRoot string `toml:"workspace_root"`
	MaxIdleACP    int    `toml:"max_idle_acp"`
	// MaxWarmProcs is tri-state: nil (unset) defaults to 1 warm process per
	// runtime; an explicit 0 disables warm processes; negative clamps to 0.
	MaxWarmProcs    *int `toml:"max_warm_procs"`
	ACPIdleTimeout  int  `toml:"acp_idle_timeout"`
	ApprovalTimeout int  `toml:"approval_timeout"`
	// MaxConcurrent advertises the worker's own execution-slot ceiling
	// to the Hub (capabilities.max_concurrent). 0 means "use the Hub's
	// max_concurrent_runs setting" — the effective per-node cap is the
	// smaller of the two.
	MaxConcurrent int `toml:"max_concurrent"`
	// StateDir locates the worker's local update state (settings, verified
	// payloads, suppression). Empty defaults to a per-user cordloom
	// directory — never inside workspace_root, which holds task trees.
	StateDir string `toml:"state_dir"`
	// AutoUpdate is the worker's LOCAL update authorization: nil (unset)
	// defaults to enabled, matching the Hub default; an explicit false
	// keeps the worker detect-only — Hubs must defer it, never force.
	AutoUpdate *bool `toml:"auto_update"`
}

// LogConfig controls daemon log output format, minimum level, and ANSI colors.
type LogConfig struct {
	Format string `toml:"format"` // "text" (default, logrus-style) | "json" | "logfmt"
	Level  string `toml:"level"`  // "debug" | "info" (default) | "warn" | "error"
	Color  string `toml:"color"`  // "auto" (default) | "always" | "never"
}

// ProviderEntry stores optional fallback credentials and base URL for a direct API provider.
type ProviderEntry struct {
	APIKey  string `toml:"api_key"`
	BaseURL string `toml:"base_url"`
}

// ProvidersConfig configures direct LLM API runtimes (overrideable at runtime via DB/WebUI settings).
type ProvidersConfig struct {
	OpenAI    ProviderEntry `toml:"openai"`
	Anthropic ProviderEntry `toml:"anthropic"`
	Gemini    ProviderEntry `toml:"gemini"`
}

// MCPConfig declares MCP servers exposed as tools to direct API runtimes.
type MCPConfig struct {
	Servers []MCPServer `toml:"servers"`
	// ConnectParallelism bounds how many servers connect concurrently during
	// per-turn tool preparation. Values <= 0 use the default (4).
	ConnectParallelism int `toml:"connect_parallelism"`
	// IdleTimeoutSec controls pooled MCP connection reuse: an idle pooled
	// connection is closed after this many seconds without an active turn.
	// 0 uses the default (300); a negative value disables pooling entirely
	// (legacy per-turn connect/close).
	IdleTimeoutSec int `toml:"idle_timeout_sec"`
	// MaxConnections caps pooled MCP connections. Values <= 0 use the default (32).
	MaxConnections int `toml:"max_connections"`
}

// MCPServer describes one MCP server reachable over stdio or Streamable HTTP.
// The stdio child inherits the daemon environment plus the explicit Env
// entries. For HTTP, auth headers reference daemon environment variables via
// HeadersEnv so secrets stay out of config.toml.
type MCPServer struct {
	Name          string            `toml:"name"`
	Transport     string            `toml:"transport"` // "stdio" | "http"
	Command       string            `toml:"command"`   // stdio: argv[0], resolved via daemon PATH
	Args          []string          `toml:"args"`      // stdio: argv[1:]
	Env           map[string]string `toml:"env"`       // stdio: extra env vars for the child
	URL           string            `toml:"url"`       // http: Streamable HTTP endpoint
	HeadersEnv    map[string]string `toml:"headers_env"`
	Tools         []string          `toml:"tools"`          // whitelist; empty = all tools
	ReadonlyTools []string          `toml:"readonly_tools"` // admin-marked read-only tools
	// NoReuse opts the server out of connection pooling: every turn gets a
	// fresh connection, for stateful servers that must not share a session.
	NoReuse bool `toml:"no_reuse"`
	// Scope controls pooled-connection sharing: "agent" (default) isolates
	// connections per agent+workspace+mode so server-side session state never
	// crosses agents, workspaces, or permission contexts; "global" shares one
	// connection across all turns and must only be set for servers declared
	// stateless. no_reuse still forces a fresh connection per turn.
	Scope string `toml:"scope"`
}

// DiscordConfig holds Discord bot credentials and human owner ID.
type DiscordConfig struct {
	BotToken    string `toml:"bot_token"`
	HumanUserID string `toml:"human_user_id"`
}

// ServerConfig holds daemon paths, WebUI listen address, and attachment limits.
type ServerConfig struct {
	WebUIAddr       string            `toml:"webui_addr"`
	WebUIPublicURL  string            `toml:"webui_public_url"`
	WebUIToken      string            `toml:"webui_token"`
	WorkerToken     string            `toml:"worker_token"`
	WorkerTokens    map[string]string `toml:"worker_tokens"`
	AppRoot         string            `toml:"app_root"`
	WorkspaceRoot   string            `toml:"workspace_root"`
	DBPath          string            `toml:"db_path"`
	LogDir          string            `toml:"log_dir"`
	MaxAttachmentMB int               `toml:"max_attachment_mb"`
}

// EffectiveWorkerToken returns the legacy shared worker_token if configured.
// When per-node worker_tokens are configured, it does not fall back to webui_token.
func (s ServerConfig) EffectiveWorkerToken() string {
	if tok := strings.TrimSpace(s.WorkerToken); tok != "" {
		return tok
	}
	if len(s.WorkerTokens) > 0 {
		return ""
	}
	return strings.TrimSpace(s.WebUIToken)
}

// Defaults provides initial DB seed settings on cold start.
type Defaults struct {
	MaxConcurrentRuns int `toml:"max_concurrent_runs"`
	MaxIdleACPProcs   int `toml:"max_idle_acp_procs"`
	// MaxWarmProcs is tri-state: nil (unset) seeds the default of 1 warm
	// process per runtime; an explicit 0 disables warm processes; negative
	// clamps to 0. See WarmProcsDefault.
	MaxWarmProcs       *int `toml:"max_warm_procs"`
	TurnBudget         int  `toml:"turn_budget"`
	TurnTimeoutMin     int  `toml:"turn_timeout_min"`
	ApprovalTimeoutMin int  `toml:"approval_timeout_min"`
	ACPIdleTimeoutMin  int  `toml:"acp_idle_timeout_min"`
}

// WarmProcsDefault resolves the seed value for the max_warm_procs setting:
// unset → 1 (one warm process per runtime), explicit 0 → disabled,
// negative → 0.
func (d Defaults) WarmProcsDefault() int {
	if d.MaxWarmProcs == nil {
		return 1
	}
	if *d.MaxWarmProcs < 0 {
		return 0
	}
	return *d.MaxWarmProcs
}

// VerifyTask describes one automated verification command seeded for a
// channel (tests, build, static checks). Tasks only come from this trusted
// admin configuration or the WebUI channel settings — agent output can never
// inject executable commands.
type VerifyTask struct {
	Name          string `toml:"name"`
	Command       string `toml:"command"`
	Enabled       bool   `toml:"enabled"`
	TimeoutSec    int    `toml:"timeout_sec"`
	Trigger       string `toml:"trigger"`        // "handoff" (default) | "always"
	Required      bool   `toml:"required"`       // must pass before auto-push/final acceptance
	MaxConcurrent int    `toml:"max_concurrent"` // 0 = runner default
}

// SeedChannel describes an initial Discord channel binding seeded into empty DB.
type SeedChannel struct {
	DiscordChannelID    string       `toml:"discord_channel_id"`
	Name                string       `toml:"name"`
	DefaultAgentID      string       `toml:"default_agent_id"`
	NodeID              string       `toml:"node_id"`
	RepoURL             string       `toml:"repo_url"`
	RepoPath             string       `toml:"repo_path"`
	LocalWorktreeEnabled bool         `toml:"local_worktree_enabled"`
	CopyFiles            string       `toml:"copy_files"`
	SetupCmd            string       `toml:"setup_cmd"`
	AutoPushBranch      bool         `toml:"auto_push_branch"`
	ChannelPrompt       string       `toml:"channel_prompt"`
	TurnBudget          int          `toml:"turn_budget"`
	VerifyTasks         []VerifyTask `toml:"verify_tasks"`
	VerifyMaxConcurrent int          `toml:"verify_max_concurrent"`
}

// Load reads and validates a TOML config file and applies default values.
func Load(path string, logger *slog.Logger) (*Config, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat config %s: %w", path, err)
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		if logger != nil {
			logger.Warn("config file permissions are too permissive; recommend chmod 0600",
				"path", path, "mode", fmt.Sprintf("%04o", mode))
		}
	}

	var cfg Config
	if _, err := toml.DecodeFile(path, &cfg); err != nil {
		return nil, fmt.Errorf("decode config %s: %w", path, err)
	}

	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// LoadWorker reads a worker TOML config file (using [worker] and optional [log])
// without requiring Hub [server]/[discord] fields.
func LoadWorker(path string, logger *slog.Logger) (*Config, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat worker config %s: %w", path, err)
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		if logger != nil {
			logger.Warn("config file permissions are too permissive; recommend chmod 0600",
				"path", path, "mode", fmt.Sprintf("%04o", mode))
		}
	}

	var cfg Config
	if _, err := toml.DecodeFile(path, &cfg); err != nil {
		return nil, fmt.Errorf("decode worker config %s: %w", path, err)
	}
	cfg.Log.Format = strings.ToLower(strings.TrimSpace(cfg.Log.Format))
	if cfg.Log.Format == "" {
		cfg.Log.Format = "text"
	}
	cfg.Log.Level = strings.ToLower(strings.TrimSpace(cfg.Log.Level))
	if cfg.Log.Level == "" {
		cfg.Log.Level = "info"
	}
	cfg.Log.Color = strings.ToLower(strings.TrimSpace(cfg.Log.Color))
	if cfg.Log.Color == "" {
		cfg.Log.Color = "auto"
	}
	return &cfg, nil
}

// IsWorkerConfig reports whether the TOML file at path declares one or more
// standalone [worker] / [[workers]] entries (with no discord bot_token).
func IsWorkerConfig(path string) bool {
	var cfg Config
	if _, err := toml.DecodeFile(path, &cfg); err != nil {
		return false
	}
	return len(cfg.EffectiveWorkers()) > 0 && strings.TrimSpace(cfg.Discord.BotToken) == ""
}

func (c *Config) applyDefaults() {
	if root := strings.TrimSpace(c.Server.AppRoot); root != "" {
		c.Server.AppRoot = root
		if strings.TrimSpace(c.Server.WorkspaceRoot) == "" {
			c.Server.WorkspaceRoot = filepath.Join(root, "workspaces")
		}
		if strings.TrimSpace(c.Server.DBPath) == "" {
			c.Server.DBPath = filepath.Join(root, "db", "cordloom.db")
		}
		if strings.TrimSpace(c.Server.LogDir) == "" {
			c.Server.LogDir = filepath.Join(root, "logs")
		}
	}
	if c.Server.WebUIAddr == "" {
		c.Server.WebUIAddr = "127.0.0.1:8787"
	}
	if c.Server.WebUIPublicURL == "" {
		c.Server.WebUIPublicURL = "http://" + c.Server.WebUIAddr
	}
	if c.Server.MaxAttachmentMB <= 0 {
		c.Server.MaxAttachmentMB = 20
	}
	if c.Defaults.MaxConcurrentRuns <= 0 {
		c.Defaults.MaxConcurrentRuns = 1
	}
	if c.Defaults.MaxIdleACPProcs <= 0 {
		c.Defaults.MaxIdleACPProcs = 1
	}
	// MaxWarmProcs stays nil when unset so WarmProcsDefault can apply the
	// default of 1; an explicit TOML 0 disables warm processes.
	if c.Defaults.TurnBudget <= 0 {
		c.Defaults.TurnBudget = 12
	}
	if c.Defaults.TurnTimeoutMin <= 0 {
		c.Defaults.TurnTimeoutMin = 15
	}
	if c.Defaults.ApprovalTimeoutMin <= 0 {
		c.Defaults.ApprovalTimeoutMin = 5
	}
	if c.Defaults.ACPIdleTimeoutMin <= 0 {
		c.Defaults.ACPIdleTimeoutMin = 10
	}
	c.Log.Format = strings.ToLower(strings.TrimSpace(c.Log.Format))
	if c.Log.Format == "" {
		c.Log.Format = "text"
	}
	c.Log.Level = strings.ToLower(strings.TrimSpace(c.Log.Level))
	if c.Log.Level == "" {
		c.Log.Level = "info"
	}
	c.Log.Color = strings.ToLower(strings.TrimSpace(c.Log.Color))
	if c.Log.Color == "" {
		c.Log.Color = "auto"
	}
	if c.Update.CheckIntervalMin <= 0 {
		c.Update.CheckIntervalMin = 30
	}
	if c.Update.CheckIntervalMin < 5 {
		c.Update.CheckIntervalMin = 5
	}
	if c.Update.CheckIntervalMin > 1440 {
		c.Update.CheckIntervalMin = 1440
	}
	c.Update.Channel = strings.ToLower(strings.TrimSpace(c.Update.Channel))
	if c.Update.Channel == "" {
		c.Update.Channel = "stable"
	}
}

func (c *Config) validate() error {
	if c.Server.WorkspaceRoot == "" {
		return fmt.Errorf("server.workspace_root (or server.app_root) is required")
	}
	if c.Server.DBPath == "" {
		return fmt.Errorf("server.db_path (or server.app_root) is required")
	}
	if c.Server.LogDir == "" {
		return fmt.Errorf("server.log_dir (or server.app_root) is required")
	}
	switch c.Log.Format {
	case "text", "json", "logfmt":
	default:
		return fmt.Errorf("log.format must be one of text|json|logfmt, got %q", c.Log.Format)
	}
	switch c.Log.Level {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log.level must be one of debug|info|warn|error, got %q", c.Log.Level)
	}
	switch c.Log.Color {
	case "auto", "always", "never":
	default:
		return fmt.Errorf("log.color must be one of auto|always|never, got %q", c.Log.Color)
	}
	switch c.Update.Channel {
	case "stable":
	default:
		return fmt.Errorf("update.channel must be stable, got %q", c.Update.Channel)
	}
	if err := c.validateWorkerTokens(); err != nil {
		return err
	}
	if err := c.validateVerifyTasks(); err != nil {
		return err
	}
	return c.validateMCP()
}

// validateVerifyTasks checks seeded verification task definitions. Commands
// are trusted admin input, but malformed entries fail fast at startup rather
// than silently skipping verification later.
func (c *Config) validateVerifyTasks() error {
	for ci := range c.SeedChannels {
		sc := &c.SeedChannels[ci]
		if err := ValidateVerifyTaskSet(sc.VerifyTasks, sc.VerifyMaxConcurrent); err != nil {
			return fmt.Errorf("seed_channels[%d]: %w", ci, err)
		}
	}
	return nil
}

// ValidateVerifyTaskSet validates one channel's verification task list and
// concurrency bound. It is the single source of truth shared by the config
// seed and the WebUI channel API so both enforce identical rules: names
// unique/non-empty/bounded, commands non-empty/bounded, non-negative
// timeout/concurrency, and trigger restricted to handoff|always. Names are
// trimmed in place.
func ValidateVerifyTaskSet(tasks []VerifyTask, maxConcurrent int) error {
	if maxConcurrent < 0 {
		return fmt.Errorf("verify_max_concurrent must be >= 0")
	}
	seen := make(map[string]bool, len(tasks))
	for ti := range tasks {
		t := &tasks[ti]
		name := strings.TrimSpace(t.Name)
		if name == "" {
			return fmt.Errorf("verify_tasks[%d].name must not be empty", ti)
		}
		if len(name) > 64 {
			return fmt.Errorf("verify_tasks[%d].name too long (max 64)", ti)
		}
		if seen[name] {
			return fmt.Errorf("verify_tasks: duplicate name %q", name)
		}
		seen[name] = true
		t.Name = name
		if strings.TrimSpace(t.Command) == "" {
			return fmt.Errorf("verify_tasks[%d] (%s): command must not be empty", ti, name)
		}
		if len(t.Command) > 4096 {
			return fmt.Errorf("verify_tasks[%d] (%s): command too long (max 4096)", ti, name)
		}
		if t.TimeoutSec < 0 {
			return fmt.Errorf("verify_tasks[%d] (%s): timeout_sec must be >= 0", ti, name)
		}
		switch t.Trigger {
		case "", "handoff", "always":
		default:
			return fmt.Errorf("verify_tasks[%d] (%s): trigger must be handoff|always, got %q", ti, name, t.Trigger)
		}
		if t.MaxConcurrent < 0 {
			return fmt.Errorf("verify_tasks[%d] (%s): max_concurrent must be >= 0", ti, name)
		}
	}
	return nil
}

func (c *Config) validateWorkerTokens() error {
	if len(c.Server.WorkerTokens) == 0 {
		return nil
	}
	normalized := make(map[string]string, len(c.Server.WorkerTokens))
	seenTokens := make(map[string]string, len(c.Server.WorkerTokens))
	for rawNodeID, rawTok := range c.Server.WorkerTokens {
		nid := strings.TrimSpace(rawNodeID)
		if nid == "" || nid == "local" {
			return fmt.Errorf("server.worker_tokens: invalid node_id %q (must be non-empty and not \"local\")", rawNodeID)
		}
		if _, dupNode := normalized[nid]; dupNode {
			return fmt.Errorf("server.worker_tokens: duplicate node_id %q", nid)
		}
		tok := strings.TrimSpace(rawTok)
		if tok == "" {
			return fmt.Errorf("server.worker_tokens[%q]: token must not be empty", nid)
		}
		if prevNode, dupTok := seenTokens[tok]; dupTok {
			return fmt.Errorf("server.worker_tokens: token for %q duplicates token for %q", nid, prevNode)
		}
		seenTokens[tok] = nid
		normalized[nid] = tok
	}
	c.Server.WorkerTokens = normalized
	return nil
}

var mcpNameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)
var mcpToolNameRe = regexp.MustCompile(`^[A-Za-z0-9_.\-]{1,128}$`)
var mcpEnvNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
var mcpHeaderNameRe = regexp.MustCompile(`^[!#$%&'*+\-.^_` + "`" + `|~0-9A-Za-z]+$`)

func (c *Config) validateMCP() error {
	seen := make(map[string]bool, len(c.MCP.Servers))
	for i := range c.MCP.Servers {
		s := &c.MCP.Servers[i]
		if !mcpNameRe.MatchString(s.Name) {
			return fmt.Errorf("mcp.servers[%d].name %q must match [A-Za-z0-9_-]{1,32}", i, s.Name)
		}
		if seen[s.Name] {
			return fmt.Errorf("mcp.servers: duplicate server name %q", s.Name)
		}
		seen[s.Name] = true

		switch s.Transport {
		case "stdio":
			if strings.TrimSpace(s.Command) == "" {
				return fmt.Errorf("mcp.servers[%d] (%s): transport stdio requires command", i, s.Name)
			}
			if strings.TrimSpace(s.URL) != "" {
				return fmt.Errorf("mcp.servers[%d] (%s): url is only valid for transport http", i, s.Name)
			}
			if len(s.HeadersEnv) > 0 {
				return fmt.Errorf("mcp.servers[%d] (%s): headers_env is only valid for transport http", i, s.Name)
			}
		case "http":
			u := strings.TrimSpace(s.URL)
			if u == "" {
				return fmt.Errorf("mcp.servers[%d] (%s): transport http requires url", i, s.Name)
			}
			parsed, err := url.Parse(u)
			if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
				return fmt.Errorf("mcp.servers[%d] (%s): invalid http url %q", i, s.Name, u)
			}
			if strings.TrimSpace(s.Command) != "" || len(s.Args) > 0 {
				return fmt.Errorf("mcp.servers[%d] (%s): command/args are only valid for transport stdio", i, s.Name)
			}
			if len(s.Env) > 0 {
				return fmt.Errorf("mcp.servers[%d] (%s): env is only valid for transport stdio", i, s.Name)
			}
			for h, ev := range s.HeadersEnv {
				if !mcpHeaderNameRe.MatchString(h) {
					return fmt.Errorf("mcp.servers[%d] (%s): invalid header name %q", i, s.Name, h)
				}
				if !mcpEnvNameRe.MatchString(ev) {
					return fmt.Errorf("mcp.servers[%d] (%s): headers_env[%q] must be an environment variable name, got %q", i, s.Name, h, ev)
				}
			}
		default:
			return fmt.Errorf("mcp.servers[%d] (%s): transport must be stdio|http, got %q", i, s.Name, s.Transport)
		}
		for k := range s.Env {
			if !mcpEnvNameRe.MatchString(k) {
				return fmt.Errorf("mcp.servers[%d] (%s): invalid env var name %q", i, s.Name, k)
			}
		}
		for _, tn := range s.Tools {
			if !mcpToolNameRe.MatchString(tn) {
				return fmt.Errorf("mcp.servers[%d] (%s): invalid tool name %q", i, s.Name, tn)
			}
		}
		whitelist := make(map[string]bool, len(s.Tools))
		for _, tn := range s.Tools {
			whitelist[tn] = true
		}
		for _, tn := range s.ReadonlyTools {
			if !mcpToolNameRe.MatchString(tn) {
				return fmt.Errorf("mcp.servers[%d] (%s): invalid readonly tool name %q", i, s.Name, tn)
			}
			if len(whitelist) > 0 && !whitelist[tn] {
				return fmt.Errorf("mcp.servers[%d] (%s): readonly_tools entry %q is not in tools whitelist", i, s.Name, tn)
			}
		}
		switch s.Scope {
		case "", "agent", "global":
		default:
			return fmt.Errorf("mcp.servers[%d] (%s): scope must be agent|global, got %q", i, s.Name, s.Scope)
		}
	}
	return nil
}
