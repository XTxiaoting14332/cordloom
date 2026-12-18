package store

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// seedBackupFixture creates a store with a channel, checkpoints, and
// returns the db path plus a verified backup copy of the main file.
func seedBackupFixture(t *testing.T) (dbPath, backupPath string) {
	t.Helper()
	dir := t.TempDir()
	dbPath = filepath.Join(dir, "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := st.CreateChannel(ctx, Channel{ID: "ch-1", DiscordChannelID: "dc-1", Name: "dev"}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetSetting(ctx, "restore_probe", "v1"); err != nil {
		t.Fatal(err)
	}
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	backupPath = filepath.Join(dir, "backup.db")
	if err := copyFileRaw(dbPath, backupPath); err != nil {
		t.Fatal(err)
	}
	return dbPath, backupPath
}

func shaOf(t *testing.T, path string) string {
	t.Helper()
	sum, err := fileSHA256Hex(path)
	if err != nil {
		t.Fatal(err)
	}
	return sum
}

// A corrupt live database is replaced by the verified backup; the failed
// database and its WAL/SHM sidecars are preserved under .failed- names.
func TestRestoreBackupReplacesCorruptDB(t *testing.T) {
	dbPath, backupPath := seedBackupFixture(t)
	wantSHA := shaOf(t, backupPath)

	// Corrupt the live database and drop WAL/SHM sidecar markers.
	if err := os.WriteFile(dbPath, []byte("not-a-sqlite-database-at-all"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, suf := range []string{"-wal", "-shm"} {
		if err := os.WriteFile(dbPath+suf, []byte("sidecar"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := RestoreBackup(dbPath, backupPath, wantSHA); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen after restore: %v", err)
	}
	defer func() { _ = st.CheckpointAndClose() }()
	ctx := context.Background()
	chs, err := st.ListChannels(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(chs) != 1 || chs[0].ID != "ch-1" {
		t.Fatalf("channels=%+v", chs)
	}
	if v, ok, err := func() (string, bool, error) {
		v, ok := st.GetSetting(ctx, "restore_probe")
		return v, ok, nil
	}(); err != nil || !ok || v != "v1" {
		t.Fatalf("setting=%q ok=%v err=%v", v, ok, err)
	}

	// Failed scene preserved: main file + both sidecars.
	matches, _ := filepath.Glob(dbPath + "*failed-*")
	if len(matches) < 3 {
		t.Fatalf("expected main+wal+shm preserved files, got %v", matches)
	}
	for _, m := range matches {
		b, err := os.ReadFile(m)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(m, "-wal") || strings.Contains(m, "-shm") {
			if string(b) != "sidecar" {
				t.Fatalf("sidecar %s content=%q", m, b)
			}
		}
	}
}

// A backup whose hash does not match the journal record is refused before
// any byte is staged; the live database is untouched.
func TestRestoreBackupRejectsHashMismatch(t *testing.T) {
	dbPath, backupPath := seedBackupFixture(t)
	liveBefore, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	err = RestoreBackup(dbPath, backupPath, strings.Repeat("0", 64))
	if err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("expected sha256 mismatch, got %v", err)
	}
	liveAfter, _ := os.ReadFile(dbPath)
	if string(liveBefore) != string(liveAfter) {
		t.Fatal("live database modified despite refused restore")
	}
	if _, err := os.Stat(dbPath + ".restore-tmp"); !os.IsNotExist(err) {
		t.Fatal("staging file leaked")
	}
}

// A backup that passes the hash check but fails sqlite integrity_check is
// refused; the live database is untouched and the corrupt backup is never
// opened as the live file.
func TestRestoreBackupRejectsCorruptBackup(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := st.CreateChannel(ctx, Channel{ID: "ch-1", DiscordChannelID: "dc-1", Name: "dev"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}

	backupPath := filepath.Join(dir, "backup.db")
	if err := os.WriteFile(backupPath, []byte("garbage-not-sqlite"), 0o600); err != nil {
		t.Fatal(err)
	}
	wantSHA := shaOf(t, backupPath) // hash matches — integrity must catch it

	if err := RestoreBackup(dbPath, backupPath, wantSHA); err == nil {
		t.Fatal("expected integrity failure, got nil")
	}
	// Live db still opens and still has its data.
	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("live db damaged by refused restore: %v", err)
	}
	chs, _ := st2.ListChannels(ctx)
	_ = st2.CheckpointAndClose()
	if len(chs) != 1 {
		t.Fatalf("channels after refused restore=%+v", chs)
	}
}

// A missing backup is an error, not a panic.
func TestRestoreBackupMissing(t *testing.T) {
	err := RestoreBackup(filepath.Join(t.TempDir(), "x.db"), filepath.Join(t.TempDir(), "none.db"), "")
	if err == nil {
		t.Fatal("expected error for missing backup")
	}
}
