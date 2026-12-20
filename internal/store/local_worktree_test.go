package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func TestChannelLocalWorktreeDefaultAndMigration(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	// Simulate an older database without local_worktree_enabled column.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE channels (
			id TEXT PRIMARY KEY,
			discord_channel_id TEXT NOT NULL UNIQUE,
			name TEXT NOT NULL DEFAULT '',
			default_agent_id TEXT NOT NULL,
			webhook_url TEXT NOT NULL DEFAULT '',
			repo_url TEXT NOT NULL DEFAULT '',
			repo_path TEXT NOT NULL DEFAULT '',
			auto_push_branch INTEGER NOT NULL DEFAULT 0,
			channel_prompt TEXT NOT NULL DEFAULT '',
			turn_budget INTEGER NOT NULL DEFAULT 0
		);
		INSERT INTO channels(id, discord_channel_id, name, default_agent_id, repo_path)
		VALUES('ch-legacy', 'dc-legacy', 'legacy', 'planner', '/tmp/legacy-dir');
	`)
	if err != nil {
		_ = rawDB.Close()
		t.Fatalf("seed legacy db: %v", err)
	}
	_ = rawDB.Close()

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open migrated db: %v", err)
	}
	defer st.CheckpointAndClose()

	// Legacy channel defaults to false.
	got, err := st.GetChannel(ctx, "ch-legacy")
	if err != nil {
		t.Fatalf("GetChannel legacy: %v", err)
	}
	if got.LocalWorktreeEnabled {
		t.Fatalf("expected migrated legacy channel LocalWorktreeEnabled=false")
	}

	// Create new channel defaulting to false.
	if err := st.CreateChannel(ctx, Channel{
		ID:               "ch-new",
		DiscordChannelID: "dc-new",
		Name:             "new",
		DefaultAgentID:   "planner",
	}); err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	gotNew, err := st.GetChannel(ctx, "ch-new")
	if err != nil {
		t.Fatalf("GetChannel new: %v", err)
	}
	if gotNew.LocalWorktreeEnabled {
		t.Fatalf("expected new channel LocalWorktreeEnabled=false")
	}

	// Update to true and verify persistence via GetChannel and ListChannels.
	got.LocalWorktreeEnabled = true
	if err := st.UpdateChannel(ctx, got); err != nil {
		t.Fatalf("UpdateChannel: %v", err)
	}
	gotAfter, err := st.GetChannel(ctx, "ch-legacy")
	if err != nil {
		t.Fatalf("GetChannel after update: %v", err)
	}
	if !gotAfter.LocalWorktreeEnabled {
		t.Fatalf("expected updated channel LocalWorktreeEnabled=true")
	}
	list, err := st.ListChannels(ctx)
	if err != nil {
		t.Fatalf("ListChannels: %v", err)
	}
	found := false
	for _, ch := range list {
		if ch.ID == "ch-legacy" {
			found = true
			if !ch.LocalWorktreeEnabled {
				t.Fatalf("ListChannels did not return LocalWorktreeEnabled=true")
			}
		}
	}
	if !found {
		t.Fatalf("ch-legacy not found in ListChannels")
	}
}
