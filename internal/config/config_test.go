package config

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const validBase = `
[server]
workspace_root = "/tmp/ws"
db_path = "/tmp/db/x.db"
log_dir = "/tmp/logs"
`

func TestLoadLogConfigValidation(t *testing.T) {
	// Defaults: empty [log] -> text/info/auto.
	cfg, err := Load(writeConfig(t, validBase), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Log.Format != "text" || cfg.Log.Level != "info" || cfg.Log.Color != "auto" {
		t.Fatalf("expected text/info/auto defaults, got %q/%q/%q", cfg.Log.Format, cfg.Log.Level, cfg.Log.Color)
	}

	// Explicit json/debug/always and logfmt/never accepted.
	cfg, err = Load(writeConfig(t, validBase+"\n[log]\nformat = \"json\"\nlevel = \"debug\"\ncolor = \"always\"\n"), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Log.Format != "json" || cfg.Log.Level != "debug" || cfg.Log.Color != "always" {
		t.Fatalf("expected json/debug/always, got %q/%q/%q", cfg.Log.Format, cfg.Log.Level, cfg.Log.Color)
	}
	cfg, err = Load(writeConfig(t, validBase+"\n[log]\nformat = \"logfmt\"\ncolor = \"never\"\n"), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Log.Format != "logfmt" || cfg.Log.Color != "never" {
		t.Fatalf("expected logfmt/never, got %q/%q", cfg.Log.Format, cfg.Log.Color)
	}

	for _, bad := range []string{
		"\n[log]\nformat = \"xml\"\n",
		"\n[log]\nlevel = \"loud\"\n",
		"\n[log]\ncolor = \"rainbow\"\n",
		"\n[log]\nformat = \"yaml\"\nlevel = \"trace\"\n",
	} {
		if _, err := Load(writeConfig(t, validBase+bad), slog.Default()); err == nil {
			t.Fatalf("expected validation error for %q", bad)
		} else if !strings.Contains(err.Error(), "log.") {
			t.Fatalf("expected error to name the log field, got %v", err)
		}
	}
}

func TestLoadMCPServers(t *testing.T) {
	valid := validBase + `
[[mcp.servers]]
name = "fs"
transport = "stdio"
command = "npx"
args = ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"]
env = { EXTRA = "1" }
tools = ["read", "list"]
readonly_tools = ["read"]

[[mcp.servers]]
name = "remote"
transport = "http"
url = "https://mcp.example.com/mcp"
headers_env = { "Authorization" = "MCP_REMOTE_TOKEN" }
`
	cfg, err := Load(writeConfig(t, valid), slog.Default())
	if err != nil {
		t.Fatalf("valid mcp config rejected: %v", err)
	}
	if len(cfg.MCP.Servers) != 2 {
		t.Fatalf("expected 2 mcp servers, got %d", len(cfg.MCP.Servers))
	}
	if cfg.MCP.Servers[0].Command != "npx" || cfg.MCP.Servers[1].URL == "" {
		t.Fatalf("mcp servers not parsed: %+v", cfg.MCP.Servers)
	}

	for _, bad := range []string{
		// duplicate names
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"stdio\"\ncommand = \"x\"\n[[mcp.servers]]\nname = \"a\"\ntransport = \"stdio\"\ncommand = \"y\"\n",
		// bad transport
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"tcp\"\ncommand = \"x\"\n",
		// stdio without command
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"stdio\"\n",
		// http without url
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"http\"\n",
		// http with bad url
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"http\"\nurl = \"ftp://x\"\n",
		// http url on stdio
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"stdio\"\ncommand = \"x\"\nurl = \"https://x\"\n",
		// command on http
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"http\"\nurl = \"https://x\"\ncommand = \"y\"\n",
		// invalid name
		validBase + "\n[[mcp.servers]]\nname = \"bad name!\"\ntransport = \"stdio\"\ncommand = \"x\"\n",
		// readonly not in whitelist
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"stdio\"\ncommand = \"x\"\ntools = [\"t1\"]\nreadonly_tools = [\"t2\"]\n",
		// headers_env value must be env var name
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"http\"\nurl = \"https://x\"\nheaders_env = { \"Authorization\" = \"not a var!\" }\n",
		// http transport rejects stdio-only fields
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"http\"\nurl = \"https://x\"\nargs = [\"-y\"]\n",
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"http\"\nurl = \"https://x\"\nenv = { \"A\" = \"b\" }\n",
		// stdio transport rejects http-only headers_env
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"stdio\"\ncommand = \"x\"\nheaders_env = { \"Authorization\" = \"ENV_VAR\" }\n",
		// invalid pool scope
		validBase + "\n[[mcp.servers]]\nname = \"a\"\ntransport = \"stdio\"\ncommand = \"x\"\nscope = \"everyone\"\n",
	} {
		if _, err := Load(writeConfig(t, bad), slog.Default()); err == nil {
			t.Fatalf("expected mcp validation error for:\n%s", bad)
		}
	}
}

func TestLoadAppRootDefaultsAndOverrides(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
[server]
app_root = "/opt/cordloom/data"
`), slog.Default())
	if err != nil {
		t.Fatalf("expected app_root config to load: %v", err)
	}
	if cfg.Server.WorkspaceRoot != "/opt/cordloom/data/workspaces" {
		t.Fatalf("unexpected workspace_root: %q", cfg.Server.WorkspaceRoot)
	}
	if cfg.Server.DBPath != "/opt/cordloom/data/db/cordloom.db" {
		t.Fatalf("unexpected db_path: %q", cfg.Server.DBPath)
	}
	if cfg.Server.LogDir != "/opt/cordloom/data/logs" {
		t.Fatalf("unexpected log_dir: %q", cfg.Server.LogDir)
	}

	// Explicit field overrides app_root derivation.
	cfg, err = Load(writeConfig(t, `
[server]
app_root = "/opt/cordloom/data"
db_path = "/custom/my.db"
`), slog.Default())
	if err != nil {
		t.Fatalf("expected app_root + override config to load: %v", err)
	}
	if cfg.Server.DBPath != "/custom/my.db" {
		t.Fatalf("expected explicit db_path override, got %q", cfg.Server.DBPath)
	}
	if cfg.Server.WorkspaceRoot != "/opt/cordloom/data/workspaces" || cfg.Server.LogDir != "/opt/cordloom/data/logs" {
		t.Fatalf("expected other paths derived from app_root, got ws=%q log=%q", cfg.Server.WorkspaceRoot, cfg.Server.LogDir)
	}
}

func TestLoadWorkerConfig(t *testing.T) {
	p := writeConfig(t, `
[worker]
hub = "ws://100.64.0.1:8787/api/worker/ws"
token = "secret-123"
node = "gpu-box"
name = "GPU Box"
workspace_root = "/opt/cordloom/workspaces"
max_idle_acp = 2
acp_idle_timeout = 15
approval_timeout = 8
max_concurrent = 3

[log]
format = "json"
level = "debug"
`)
	if !IsWorkerConfig(p) {
		t.Fatalf("expected IsWorkerConfig=true for worker.toml")
	}
	cfg, err := LoadWorker(p, slog.Default())
	if err != nil {
		t.Fatalf("LoadWorker failed: %v", err)
	}
	if cfg.Worker.Hub != "ws://100.64.0.1:8787/api/worker/ws" || cfg.Worker.Node != "gpu-box" || cfg.Worker.MaxIdleACP != 2 {
		t.Fatalf("unexpected worker config: %+v", cfg.Worker)
	}
	if cfg.Worker.MaxConcurrent != 3 {
		t.Fatalf("expected worker max_concurrent=3, got %d", cfg.Worker.MaxConcurrent)
	}
	if cfg.Log.Format != "json" || cfg.Log.Level != "debug" {
		t.Fatalf("unexpected worker log config: %+v", cfg.Log)
	}

	hubPath := writeConfig(t, validBase)
	if IsWorkerConfig(hubPath) {
		t.Fatalf("expected IsWorkerConfig=false for hub config")
	}

	multi := writeConfig(t, `
[[workers]]
hub = "ws://100.64.0.1:8787/api/worker/ws"
token = "tok-a"
node = "gpu-box"

[[workers]]
hub = "ws://100.64.0.2:8787/api/worker/ws"
token = "tok-b"
node = "gpu-box"
workspace_root = "/opt/cordloom/ws-hub2"
`)
	if !IsWorkerConfig(multi) {
		t.Fatalf("expected IsWorkerConfig=true for multi-hub [[workers]]")
	}
	mcfg, err := LoadWorker(multi, slog.Default())
	if err != nil {
		t.Fatalf("LoadWorker multi failed: %v", err)
	}
	eff := mcfg.EffectiveWorkers()
	if len(eff) != 2 || eff[0].Hub != "ws://100.64.0.1:8787/api/worker/ws" || eff[1].WorkspaceRoot != "/opt/cordloom/ws-hub2" {
		t.Fatalf("unexpected effective workers: %+v", eff)
	}
}

func TestLoadMaxWarmProcsTriState(t *testing.T) {
	// Unset -> WarmProcsDefault is 1 and the pointer stays nil.
	cfg, err := Load(writeConfig(t, validBase), slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Defaults.MaxWarmProcs != nil {
		t.Fatalf("expected nil MaxWarmProcs when unset, got %v", *cfg.Defaults.MaxWarmProcs)
	}
	if got := cfg.Defaults.WarmProcsDefault(); got != 1 {
		t.Fatalf("expected default 1, got %d", got)
	}

	// Explicit 0 -> disabled (distinguishable from unset).
	cfg, err = Load(writeConfig(t, validBase+"\n[defaults]\nmax_warm_procs = 0\n"), slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Defaults.MaxWarmProcs == nil || *cfg.Defaults.MaxWarmProcs != 0 {
		t.Fatalf("expected explicit 0, got %+v", cfg.Defaults.MaxWarmProcs)
	}
	if got := cfg.Defaults.WarmProcsDefault(); got != 0 {
		t.Fatalf("expected 0 for explicit disable, got %d", got)
	}

	// Explicit value passes through; negative clamps to 0.
	cfg, err = Load(writeConfig(t, validBase+"\n[defaults]\nmax_warm_procs = 3\n"), slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Defaults.WarmProcsDefault(); got != 3 {
		t.Fatalf("expected 3, got %d", got)
	}
	cfg, err = Load(writeConfig(t, validBase+"\n[defaults]\nmax_warm_procs = -2\n"), slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Defaults.WarmProcsDefault(); got != 0 {
		t.Fatalf("expected negative to clamp to 0, got %d", got)
	}
}

func TestLoadWorkerMaxWarmProcsTriState(t *testing.T) {
	// Worker spec: unset -> nil (resolved to 1 downstream); explicit 0 ->
	// disabled and must stay distinguishable.
	p := writeConfig(t, `
[worker]
hub = "ws://100.64.0.1:8787/api/worker/ws"
token = "t"
node = "w1"
max_warm_procs = 0
`)
	cfg, err := LoadWorker(p, slog.Default())
	if err != nil {
		t.Fatalf("LoadWorker: %v", err)
	}
	if cfg.Worker.MaxWarmProcs == nil || *cfg.Worker.MaxWarmProcs != 0 {
		t.Fatalf("expected explicit worker max_warm_procs=0, got %+v", cfg.Worker.MaxWarmProcs)
	}

	p2 := writeConfig(t, `
[worker]
hub = "ws://100.64.0.1:8787/api/worker/ws"
token = "t"
node = "w1"
`)
	cfg2, err := LoadWorker(p2, slog.Default())
	if err != nil {
		t.Fatalf("LoadWorker: %v", err)
	}
	if cfg2.Worker.MaxWarmProcs != nil {
		t.Fatalf("expected nil worker MaxWarmProcs when unset, got %d", *cfg2.Worker.MaxWarmProcs)
	}
}

func TestLoadSeedChannelVerifyTasks(t *testing.T) {
	body := validBase + `
[[seed_channels]]
discord_channel_id = "111"
name = "dev"
verify_max_concurrent = 2

[[seed_channels.verify_tasks]]
name = "tests"
command = "go test ./..."
enabled = true
timeout_sec = 120
trigger = "handoff"
required = true
max_concurrent = 1

[[seed_channels.verify_tasks]]
name = "lint"
command = "golangci-lint run"
enabled = false
`
	cfg, err := Load(writeConfig(t, body), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.SeedChannels) != 1 {
		t.Fatalf("expected 1 seed channel, got %d", len(cfg.SeedChannels))
	}
	sc := cfg.SeedChannels[0]
	if sc.VerifyMaxConcurrent != 2 || len(sc.VerifyTasks) != 2 {
		t.Fatalf("unexpected verify config: %+v", sc)
	}
	t0 := sc.VerifyTasks[0]
	if t0.Name != "tests" || t0.Command != "go test ./..." || !t0.Enabled || !t0.Required ||
		t0.TimeoutSec != 120 || t0.Trigger != "handoff" || t0.MaxConcurrent != 1 {
		t.Fatalf("unexpected task[0]: %+v", t0)
	}

	for _, bad := range []string{
		// duplicate task name
		`
[[seed_channels]]
discord_channel_id = "1"
[[seed_channels.verify_tasks]]
name = "a"
command = "x"
[[seed_channels.verify_tasks]]
name = "a"
command = "y"
`,
		// empty command
		`
[[seed_channels]]
discord_channel_id = "1"
[[seed_channels.verify_tasks]]
name = "a"
command = ""
`,
		// bad trigger
		`
[[seed_channels]]
discord_channel_id = "1"
[[seed_channels.verify_tasks]]
name = "a"
command = "x"
trigger = "cron"
`,
		// negative concurrency bound
		`
[[seed_channels]]
discord_channel_id = "1"
verify_max_concurrent = -1
`,
	} {
		if _, err := Load(writeConfig(t, validBase+bad), slog.Default()); err == nil {
			t.Fatalf("expected validation error for %q", bad)
		}
	}
}

func TestLoadUpdateConfig(t *testing.T) {
	// Defaults: enabled (nil→true), interval 30, channel stable.
	cfg, err := Load(writeConfig(t, validBase), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Update.AutoEnabled() {
		t.Fatal("update should default to enabled")
	}
	if cfg.Update.CheckIntervalMin != 30 {
		t.Fatalf("default interval=%d want 30", cfg.Update.CheckIntervalMin)
	}
	if cfg.Update.Channel != "stable" {
		t.Fatalf("default channel=%q want stable", cfg.Update.Channel)
	}

	// Explicit values honored.
	cfg, err = Load(writeConfig(t, validBase+`
[update]
enabled = false
check_interval_min = 5
channel = "stable"
`), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Update.AutoEnabled() {
		t.Fatal("explicit enabled=false should disable")
	}
	if cfg.Update.CheckIntervalMin != 5 {
		t.Fatalf("interval=%d want 5", cfg.Update.CheckIntervalMin)
	}

	// Interval clamped into [5,1440].
	cfg, err = Load(writeConfig(t, validBase+"\n[update]\ncheck_interval_min = 1\n"), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Update.CheckIntervalMin != 5 {
		t.Fatalf("low clamp interval=%d want 5", cfg.Update.CheckIntervalMin)
	}
	cfg, err = Load(writeConfig(t, validBase+"\n[update]\ncheck_interval_min = 9999\n"), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Update.CheckIntervalMin != 1440 {
		t.Fatalf("high clamp interval=%d want 1440", cfg.Update.CheckIntervalMin)
	}

	// Unknown channel rejected.
	if _, err := Load(writeConfig(t, validBase+"\n[update]\nchannel = \"nightly\"\n"), slog.Default()); err == nil {
		t.Fatal("unknown update channel should fail validation")
	}
}
