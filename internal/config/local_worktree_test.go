package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSeedChannelLocalWorktreeEnabled(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	content := `
[server]
app_root = "` + filepath.ToSlash(dir) + `"

[[seed_channels]]
discord_channel_id = "111"
name = "default-off"
repo_path = "/tmp/plain"

[[seed_channels]]
discord_channel_id = "222"
name = "explicit-on"
repo_path = "/tmp/plain2"
local_worktree_enabled = true
`
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := Load(cfgPath, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.SeedChannels) != 2 {
		t.Fatalf("expected 2 seed channels, got %d", len(cfg.SeedChannels))
	}
	if cfg.SeedChannels[0].LocalWorktreeEnabled {
		t.Fatalf("expected omitted local_worktree_enabled to default false")
	}
	if !cfg.SeedChannels[1].LocalWorktreeEnabled {
		t.Fatalf("expected explicit local_worktree_enabled=true")
	}
}
