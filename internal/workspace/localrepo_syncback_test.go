package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cordloom/internal/store"
)

func mustCommitAll(t *testing.T, wsPath, msg string) {
	t.Helper()
	ctx := context.Background()
	if _, err := runGit(ctx, wsPath, "add", "-A"); err != nil {
		t.Fatalf("git add -A: %v", err)
	}
	if _, err := runGit(ctx, wsPath, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", msg); err != nil {
		t.Fatalf("git commit: %v", err)
	}
}

func mustPerm(t *testing.T, path string) os.FileMode {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	return info.Mode().Perm()
}

func mustChmod(t *testing.T, path string, perm os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, perm); err != nil {
		t.Fatalf("chmod %s %o: %v", path, perm, err)
	}
}

func TestSyncBackResolveTargetPermUnit(t *testing.T) {
	cases := []struct {
		name       string
		orig       os.FileMode
		oldGitMode string
		newGitMode string
		want       os.FileMode
	}{
		{"0600 content only", 0o600, "100644", "100644", 0o600},
		{"0640 content only", 0o640, "100644", "100644", 0o640},
		{"0700 content only", 0o700, "100755", "100755", 0o700},
		{"0750 content only", 0o750, "100755", "100755", 0o750},
		{"0610 content only", 0o610, "100755", "100755", 0o610},
		{"0600 add exec", 0o600, "100644", "100755", 0o700},
		{"0640 add exec", 0o640, "100644", "100755", 0o750},
		{"0644 add exec", 0o644, "100644", "100755", 0o755},
		{"0660 add exec", 0o660, "100644", "100755", 0o770},
		{"0664 add exec", 0o664, "100644", "100755", 0o775},
		{"0400 add exec", 0o400, "100644", "100755", 0o500},
		{"0200 add exec fallback owner", 0o200, "100644", "100755", 0o300},
		{"0700 remove exec", 0o700, "100755", "100644", 0o600},
		{"0750 remove exec", 0o750, "100755", "100644", 0o640},
		{"0755 remove exec", 0o755, "100755", "100644", 0o644},
		{"0775 remove exec", 0o775, "100755", "100644", 0o664},
		{"0610 remove exec", 0o610, "100755", "100644", 0o600},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveTargetPerm(tc.orig, tc.oldGitMode, tc.newGitMode)
			if got != tc.want {
				t.Fatalf("resolveTargetPerm(%04o, %s, %s) = %04o, want %04o", tc.orig, tc.oldGitMode, tc.newGitMode, got, tc.want)
			}
		})
	}
}

func TestSyncBackPreserves0600AndHandlesExecBitChanges(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	src := t.TempDir()

	// Create files with restricted permissions (explicitly chmod to bypass process umask).
	files := map[string]struct {
		content string
		perm    os.FileMode
	}{
		"private.cfg":     {"secret=v1\n", 0o600},
		"group.cfg":       {"group=v1\n", 0o640},
		"priv-run.sh":     {"#!/bin/sh\necho v1\n", 0o700},
		"become-exec.sh":  {"#!/bin/sh\necho go\n", 0o600},
		"group-exec.sh":   {"#!/bin/sh\necho grp\n", 0o640},
		"drop-exec.txt":   {"plain\n", 0o700},
		"drop-grp-ex.txt": {"plain2\n", 0o750},
		"public-exec.sh":  {"#!/bin/sh\necho pub\n", 0o644},
		"public-drop.txt": {"pub\n", 0o755},
	}
	for name, f := range files {
		p := filepath.Join(src, name)
		mustWriteFile(t, p, f.content, f.perm)
		mustChmod(t, p, f.perm)
	}

	prep, err := mgr.Prepare(ctx, "th-perm", store.Channel{ID: "ch-perm", RepoPath: src, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	// Content-only edits keep exact original permissions.
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "private.cfg"), "secret=v2\n", 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "group.cfg"), "group=v2\n", 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "priv-run.sh"), "#!/bin/sh\necho v2\n", 0o755)

	// Exec bit additions (mode-only and content+mode).
	mustChmod(t, filepath.Join(prep.WorkspacePath, "become-exec.sh"), 0o755)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "group-exec.sh"), "#!/bin/sh\necho grp2\n", 0o755)
	mustChmod(t, filepath.Join(prep.WorkspacePath, "group-exec.sh"), 0o755)
	mustChmod(t, filepath.Join(prep.WorkspacePath, "public-exec.sh"), 0o755)

	// Exec bit removals (mode-only and content+mode).
	mustChmod(t, filepath.Join(prep.WorkspacePath, "drop-exec.txt"), 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "drop-grp-ex.txt"), "plain2-edited\n", 0o644)
	mustChmod(t, filepath.Join(prep.WorkspacePath, "drop-grp-ex.txt"), 0o644)
	mustChmod(t, filepath.Join(prep.WorkspacePath, "public-drop.txt"), 0o644)

	mustCommitAll(t, prep.WorkspacePath, "perm and content edits")

	prev, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef})
	if err != nil || prev.Status != "preview" || len(prev.Changes) != len(files) {
		t.Fatalf("unexpected preview: %+v err=%v", prev, err)
	}

	applied, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev.PlanID,
	})
	if err != nil || applied.Status != "applied" || applied.AppliedCount != len(files) {
		t.Fatalf("unexpected apply: %+v err=%v", applied, err)
	}

	wantPerms := map[string]os.FileMode{
		"private.cfg":     0o600,
		"group.cfg":       0o640,
		"priv-run.sh":     0o700,
		"become-exec.sh":  0o700,
		"group-exec.sh":   0o750,
		"drop-exec.txt":   0o600,
		"drop-grp-ex.txt": 0o640,
		"public-exec.sh":  0o755,
		"public-drop.txt": 0o644,
	}
	for name, want := range wantPerms {
		got := mustPerm(t, filepath.Join(src, name))
		if got != want {
			t.Errorf("file %s perm = %04o, want %04o", name, got, want)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(src, "private.cfg")); string(b) != "secret=v2\n" {
		t.Fatalf("private.cfg content = %q", b)
	}
}

func TestSyncBackDetectsExternalPermissionAndContentChangesAfterPreview(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	src := t.TempDir()

	modPath := filepath.Join(src, "secret.cfg")
	delPath := filepath.Join(src, "old.cfg")
	mustWriteFile(t, modPath, "v1\n", 0o600)
	mustChmod(t, modPath, 0o600)
	mustWriteFile(t, delPath, "bye\n", 0o600)
	mustChmod(t, delPath, 0o600)

	prep, err := mgr.Prepare(ctx, "th-ext-perm", store.Channel{ID: "ch-ep", RepoPath: src, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "secret.cfg"), "v2\n", 0o644)
	if err := os.Remove(filepath.Join(prep.WorkspacePath, "old.cfg")); err != nil {
		t.Fatalf("remove old.cfg: %v", err)
	}
	mustCommitAll(t, prep.WorkspacePath, "update secret and delete old")

	prev, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef})
	if err != nil || prev.Status != "preview" {
		t.Fatalf("unexpected preview: %+v err=%v", prev, err)
	}

	// 1. Non-exec permission change on modified file after preview invalidates PlanID.
	mustChmod(t, modPath, 0o640)
	res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev.PlanID,
	})
	if err != nil || res.Status != "conflict" {
		t.Fatalf("expected stale plan conflict after 0600->0640 on secret.cfg, got %+v err=%v", res, err)
	}
	if got := mustPerm(t, modPath); got != 0o640 {
		t.Fatalf("secret.cfg perm changed to %04o", got)
	}
	if b, _ := os.ReadFile(modPath); string(b) != "v1\n" {
		t.Fatalf("secret.cfg content overwritten: %q", b)
	}

	// Re-preview after 0640 picks up new PlanID.
	prev2, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef})
	if err != nil || prev2.Status != "preview" || prev2.PlanID == prev.PlanID {
		t.Fatalf("expected new preview PlanID after perm change, prev=%s prev2=%+v err=%v", prev.PlanID, prev2, err)
	}

	// 2. Non-exec permission change on deleted file after preview invalidates PlanID.
	mustChmod(t, delPath, 0o644)
	res, err = mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev2.PlanID,
	})
	if err != nil || res.Status != "conflict" {
		t.Fatalf("expected stale plan conflict after perm change on old.cfg, got %+v err=%v", res, err)
	}
	if _, err := os.Stat(delPath); err != nil {
		t.Fatalf("old.cfg should not be deleted: %v", err)
	}

	// 3. Exec bit flip compared to initial snapshot conflicts even WITHOUT ExpectedPlanID.
	mustChmod(t, modPath, 0o740)
	res, err = mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath: prep.WorkspacePath,
		BaseRef:       prep.BaseRef,
		Confirm:       true,
	})
	if err != nil || res.Status != "conflict" || len(res.Conflicts) == 0 || res.Conflicts[0].Path != "secret.cfg" {
		t.Fatalf("expected exec-bit conflict on secret.cfg, got %+v err=%v", res, err)
	}
	mustChmod(t, modPath, 0o640)

	// 4. External content change after preview conflicts.
	prev3, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef})
	if err != nil || prev3.Status != "preview" {
		t.Fatalf("unexpected prev3: %+v err=%v", prev3, err)
	}
	mustWriteFile(t, modPath, "external\n", 0o640)
	mustChmod(t, modPath, 0o640)
	res, err = mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev3.PlanID,
	})
	if err != nil || res.Status != "conflict" {
		t.Fatalf("expected conflict after external content change, got %+v err=%v", res, err)
	}
	if b, _ := os.ReadFile(modPath); string(b) != "external\n" {
		t.Fatalf("external edit overwritten: %q", b)
	}

	// Restore content (keep 0640) -> fresh preview and apply preserves 0640!
	mustWriteFile(t, modPath, "v1\n", 0o640)
	mustChmod(t, modPath, 0o640)
	prev4, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef})
	if err != nil || prev4.Status != "preview" {
		t.Fatalf("unexpected prev4: %+v err=%v", prev4, err)
	}
	applied, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev4.PlanID,
	})
	if err != nil || applied.Status != "applied" {
		t.Fatalf("expected applied success, got %+v err=%v", applied, err)
	}
	if got := mustPerm(t, modPath); got != 0o640 {
		t.Fatalf("expected secret.cfg perm preserved as 0640, got %04o", got)
	}
}

func TestSyncBackDetectsConcurrentModificationBeforeWrite(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	src := t.TempDir()

	aPath := filepath.Join(src, "a.txt")
	bPath := filepath.Join(src, "b.txt")
	mustWriteFile(t, aPath, "a1\n", 0o600)
	mustChmod(t, aPath, 0o600)
	mustWriteFile(t, bPath, "b1\n", 0o600)
	mustChmod(t, bPath, 0o600)

	prep, err := mgr.Prepare(ctx, "th-conc-write", store.Channel{ID: "ch-cw", RepoPath: src, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "a.txt"), "a2\n", 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "b.txt"), "b2\n", 0o644)
	mustCommitAll(t, prep.WorkspacePath, "edit a and b")

	prev, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef})
	if err != nil || prev.Status != "preview" {
		t.Fatalf("preview: %+v err=%v", prev, err)
	}

	// Simulate concurrent permission change on b.txt right before writing b.txt (after a.txt written).
	mgr.beforeApplyWrite = func(rel string) error {
		if rel == "b.txt" {
			return os.Chmod(bPath, 0o640)
		}
		return nil
	}
	res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev.PlanID,
	})
	mgr.beforeApplyWrite = nil
	if err != nil || res.Status != "failed" || res.BackupDir != "" {
		t.Fatalf("expected clean rollback failure on concurrent perm change, got %+v err=%v", res, err)
	}
	if got := mustPerm(t, bPath); got != 0o640 {
		t.Fatalf("b.txt concurrent perm change was overwritten: %04o", got)
	}
	if b, _ := os.ReadFile(bPath); string(b) != "b1\n" {
		t.Fatalf("b.txt content overwritten: %q", b)
	}
	if b, _ := os.ReadFile(aPath); string(b) != "a1\n" {
		t.Fatalf("a.txt not rolled back: %q", b)
	}
	if got := mustPerm(t, aPath); got != 0o600 {
		t.Fatalf("a.txt perm not rolled back to 0600: %04o", got)
	}
}

func TestSyncBackRollbackConflictsAndPreservesBackup(t *testing.T) {
	ctx := context.Background()

	t.Run("modify content conflict on rollback", func(t *testing.T) {
		wsRoot := t.TempDir()
		mgr := NewManager(wsRoot)
		src := t.TempDir()

		aPath := filepath.Join(src, "a.txt")
		bPath := filepath.Join(src, "b.txt")
		mustWriteFile(t, aPath, "a-orig\n", 0o600)
		mustChmod(t, aPath, 0o600)
		mustWriteFile(t, bPath, "b-orig\n", 0o644)

		prep, err := mgr.Prepare(ctx, "th-rb-mod", store.Channel{ID: "ch-rbm", RepoPath: src, LocalWorktreeEnabled: true})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "a.txt"), "a-new\n", 0o644)
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "b.txt"), "b-new\n", 0o644)
		mustCommitAll(t, prep.WorkspacePath, "edit a and b")

		mgr.beforeApplyWrite = func(rel string) error {
			if rel == "b.txt" {
				// Concurrent external edit to already-written a.txt before failure triggers rollback.
				if err := os.WriteFile(aPath, []byte("a-external-concurrent\n"), 0o600); err != nil {
					return err
				}
				return errors.New("boom on b.txt")
			}
			return nil
		}
		res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef, Confirm: true})
		mgr.beforeApplyWrite = nil
		if err != nil || res.Status != "failed" || res.BackupDir == "" {
			t.Fatalf("expected failed with preserved backup, got %+v err=%v", res, err)
		}
		if b, _ := os.ReadFile(aPath); string(b) != "a-external-concurrent\n" {
			t.Fatalf("rollback overwrote concurrent external edit on a.txt: %q", b)
		}
		if !strings.Contains(res.Reason, res.BackupDir) || !strings.Contains(res.Reason, "a.txt") {
			t.Fatalf("expected clear rollback conflict report with backup dir, got %q", res.Reason)
		}
		if _, err := os.Stat(filepath.Join(res.BackupDir, "0.bak")); err != nil {
			t.Fatalf("expected backup file 0.bak preserved in %s: %v", res.BackupDir, err)
		}
	})

	t.Run("modify permission conflict on rollback", func(t *testing.T) {
		wsRoot := t.TempDir()
		mgr := NewManager(wsRoot)
		src := t.TempDir()

		aPath := filepath.Join(src, "a.txt")
		bPath := filepath.Join(src, "b.txt")
		mustWriteFile(t, aPath, "a-orig\n", 0o600)
		mustChmod(t, aPath, 0o600)
		mustWriteFile(t, bPath, "b-orig\n", 0o644)

		prep, err := mgr.Prepare(ctx, "th-rb-perm", store.Channel{ID: "ch-rbp", RepoPath: src, LocalWorktreeEnabled: true})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "a.txt"), "a-new\n", 0o644)
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "b.txt"), "b-new\n", 0o644)
		mustCommitAll(t, prep.WorkspacePath, "edit a and b")

		mgr.beforeApplyWrite = func(rel string) error {
			if rel == "b.txt" {
				if err := os.Chmod(aPath, 0o644); err != nil {
					return err
				}
				return errors.New("boom on b.txt")
			}
			return nil
		}
		res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef, Confirm: true})
		mgr.beforeApplyWrite = nil
		if err != nil || res.Status != "failed" || res.BackupDir == "" {
			t.Fatalf("expected failed with preserved backup, got %+v err=%v", res, err)
		}
		if got := mustPerm(t, aPath); got != 0o644 {
			t.Fatalf("rollback overwrote concurrent perm change on a.txt: %04o", got)
		}
		if _, err := os.Stat(res.BackupDir); err != nil {
			t.Fatalf("expected backup dir preserved: %v", err)
		}
	})

	t.Run("add conflict on rollback refuses to delete external edit", func(t *testing.T) {
		wsRoot := t.TempDir()
		mgr := NewManager(wsRoot)
		src := t.TempDir()
		mustWriteFile(t, filepath.Join(src, "z.txt"), "z-orig\n", 0o644)

		prep, err := mgr.Prepare(ctx, "th-rb-add", store.Channel{ID: "ch-rba", RepoPath: src, LocalWorktreeEnabled: true})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "a-added.txt"), "added\n", 0o644)
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "z.txt"), "z-new\n", 0o644)
		mustCommitAll(t, prep.WorkspacePath, "add and modify")

		addedPath := filepath.Join(src, "a-added.txt")
		mgr.beforeApplyWrite = func(rel string) error {
			if rel == "z.txt" {
				if err := os.WriteFile(addedPath, []byte("user-wrote-here\n"), 0o644); err != nil {
					return err
				}
				return errors.New("boom on z.txt")
			}
			return nil
		}
		res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef, Confirm: true})
		mgr.beforeApplyWrite = nil
		if err != nil || res.Status != "failed" || res.BackupDir == "" {
			t.Fatalf("expected failed with preserved backup, got %+v err=%v", res, err)
		}
		if b, err := os.ReadFile(addedPath); err != nil || string(b) != "user-wrote-here\n" {
			t.Fatalf("rollback deleted or altered external edit on a-added.txt: %q err=%v", b, err)
		}
	})

	t.Run("delete conflict on rollback refuses to overwrite recreated file", func(t *testing.T) {
		wsRoot := t.TempDir()
		mgr := NewManager(wsRoot)
		src := t.TempDir()
		delPath := filepath.Join(src, "a-del.txt")
		mustWriteFile(t, delPath, "del-orig\n", 0o644)
		mustWriteFile(t, filepath.Join(src, "z.txt"), "z-orig\n", 0o644)

		prep, err := mgr.Prepare(ctx, "th-rb-del", store.Channel{ID: "ch-rbd", RepoPath: src, LocalWorktreeEnabled: true})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		if err := os.Remove(filepath.Join(prep.WorkspacePath, "a-del.txt")); err != nil {
			t.Fatalf("remove: %v", err)
		}
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "z.txt"), "z-new\n", 0o644)
		mustCommitAll(t, prep.WorkspacePath, "delete and modify")

		mgr.beforeApplyWrite = func(rel string) error {
			if rel == "z.txt" {
				if err := os.WriteFile(delPath, []byte("external-recreated\n"), 0o644); err != nil {
					return err
				}
				return errors.New("boom on z.txt")
			}
			return nil
		}
		res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef, Confirm: true})
		mgr.beforeApplyWrite = nil
		if err != nil || res.Status != "failed" || res.BackupDir == "" {
			t.Fatalf("expected failed with preserved backup, got %+v err=%v", res, err)
		}
		if b, err := os.ReadFile(delPath); err != nil || string(b) != "external-recreated\n" {
			t.Fatalf("rollback overwrote recreated file a-del.txt: %q err=%v", b, err)
		}
		if _, err := os.Stat(filepath.Join(res.BackupDir, "0.bak")); err != nil {
			t.Fatalf("expected backup file preserved in %s: %v", res.BackupDir, err)
		}
	})

	t.Run("restore io failure preserves backup", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root bypasses read-only directory permission checks")
		}
		wsRoot := t.TempDir()
		mgr := NewManager(wsRoot)
		src := t.TempDir()
		subDir := filepath.Join(src, "ro")
		aPath := filepath.Join(subDir, "a.txt")
		mustWriteFile(t, aPath, "orig\n", 0o600)
		mustChmod(t, aPath, 0o600)
		mustWriteFile(t, filepath.Join(src, "z.txt"), "z-orig\n", 0o644)
		t.Cleanup(func() { _ = os.Chmod(subDir, 0o755) })

		prep, err := mgr.Prepare(ctx, "th-rb-io", store.Channel{ID: "ch-rbio", RepoPath: src, LocalWorktreeEnabled: true})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "ro", "a.txt"), "new\n", 0o644)
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "z.txt"), "z-new\n", 0o644)
		mustCommitAll(t, prep.WorkspacePath, "edit ro/a and z")

		mgr.beforeApplyWrite = func(rel string) error {
			if rel == "z.txt" {
				if err := os.Chmod(subDir, 0o555); err != nil {
					return err
				}
				return errors.New("boom on z.txt")
			}
			return nil
		}
		res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef, Confirm: true})
		mgr.beforeApplyWrite = nil
		if err != nil || res.Status != "failed" || res.BackupDir == "" {
			t.Fatalf("expected failed with preserved backup, got %+v err=%v", res, err)
		}
		if !strings.Contains(res.Reason, res.BackupDir) {
			t.Fatalf("expected backup path in reason, got %q", res.Reason)
		}
		if b, err := os.ReadFile(filepath.Join(res.BackupDir, "0.bak")); err != nil || string(b) != "orig\n" {
			t.Fatalf("expected original backup preserved, got %q err=%v", b, err)
		}
	})
}

func TestSyncBackConstrainedToSourceRootAndRejectsReplacedParentSymlink(t *testing.T) {
	ctx := context.Background()

	t.Run("parent subdir replaced by symlink during apply and rollback", func(t *testing.T) {
		wsRoot := t.TempDir()
		mgr := NewManager(wsRoot)
		src := t.TempDir()
		outside := t.TempDir()

		outsideA := filepath.Join(outside, "a.txt")
		outsideB := filepath.Join(outside, "b.txt")
		mustWriteFile(t, outsideA, "outside-a\n", 0o644)
		mustWriteFile(t, outsideB, "outside-b\n", 0o644)

		mustWriteFile(t, filepath.Join(src, "sub", "a.txt"), "src-a\n", 0o600)
		mustChmod(t, filepath.Join(src, "sub", "a.txt"), 0o600)
		mustWriteFile(t, filepath.Join(src, "sub", "b.txt"), "src-b\n", 0o600)
		mustChmod(t, filepath.Join(src, "sub", "b.txt"), 0o600)

		prep, err := mgr.Prepare(ctx, "th-sym-sub", store.Channel{ID: "ch-ss", RepoPath: src, LocalWorktreeEnabled: true})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "sub", "a.txt"), "new-a\n", 0o644)
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "sub", "b.txt"), "new-b\n", 0o644)
		mustCommitAll(t, prep.WorkspacePath, "edit sub files")

		subPath := filepath.Join(src, "sub")
		subMoved := filepath.Join(src, "sub.moved")
		mgr.beforeApplyWrite = func(rel string) error {
			if rel == "sub/b.txt" {
				if err := os.Rename(subPath, subMoved); err != nil {
					return err
				}
				return os.Symlink(outside, subPath)
			}
			return nil
		}
		res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef, Confirm: true})
		mgr.beforeApplyWrite = nil
		if err != nil || res.Status != "failed" || res.BackupDir == "" {
			t.Fatalf("expected failed with preserved backup when parent swapped to symlink, got %+v err=%v", res, err)
		}
		if b, _ := os.ReadFile(outsideA); string(b) != "outside-a\n" {
			t.Fatalf("outside/a.txt was touched via replaced symlink: %q", b)
		}
		if b, _ := os.ReadFile(outsideB); string(b) != "outside-b\n" {
			t.Fatalf("outside/b.txt was touched via replaced symlink: %q", b)
		}
		if _, err := os.Stat(filepath.Join(res.BackupDir, "0.bak")); err != nil {
			t.Fatalf("expected backup preserved: %v", err)
		}
	})

	t.Run("source root replaced by symlink mid-apply stays pinned to original inode", func(t *testing.T) {
		wsRoot := t.TempDir()
		mgr := NewManager(wsRoot)
		parent := t.TempDir()
		src := filepath.Join(parent, "src")
		srcMoved := filepath.Join(parent, "src.moved")
		outside := t.TempDir()

		mustWriteFile(t, filepath.Join(outside, "a.txt"), "outside-a\n", 0o644)
		mustWriteFile(t, filepath.Join(outside, "b.txt"), "outside-b\n", 0o644)
		mustWriteFile(t, filepath.Join(src, "a.txt"), "src-a\n", 0o600)
		mustChmod(t, filepath.Join(src, "a.txt"), 0o600)
		mustWriteFile(t, filepath.Join(src, "b.txt"), "src-b\n", 0o600)
		mustChmod(t, filepath.Join(src, "b.txt"), 0o600)

		prep, err := mgr.Prepare(ctx, "th-sym-root", store.Channel{ID: "ch-sr", RepoPath: src, LocalWorktreeEnabled: true})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "a.txt"), "new-a\n", 0o644)
		mustWriteFile(t, filepath.Join(prep.WorkspacePath, "b.txt"), "new-b\n", 0o644)
		mustCommitAll(t, prep.WorkspacePath, "edit root files")

		mgr.beforeApplyWrite = func(rel string) error {
			if rel == "b.txt" {
				if err := os.Rename(src, srcMoved); err != nil {
					return err
				}
				if err := os.Symlink(outside, src); err != nil {
					return err
				}
				return errors.New("abort after root swap")
			}
			return nil
		}
		res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef, Confirm: true})
		mgr.beforeApplyWrite = nil
		if err != nil || res.Status != "failed" || res.BackupDir != "" {
			t.Fatalf("expected clean rollback inside original root inode, got %+v err=%v", res, err)
		}
		if b, _ := os.ReadFile(filepath.Join(outside, "a.txt")); string(b) != "outside-a\n" {
			t.Fatalf("outside/a.txt was modified: %q", b)
		}
		if b, _ := os.ReadFile(filepath.Join(outside, "b.txt")); string(b) != "outside-b\n" {
			t.Fatalf("outside/b.txt was modified: %q", b)
		}
		if b, _ := os.ReadFile(filepath.Join(srcMoved, "a.txt")); string(b) != "src-a\n" {
			t.Fatalf("original source inode a.txt not restored: %q", b)
		}
		if got := mustPerm(t, filepath.Join(srcMoved, "a.txt")); got != 0o600 {
			t.Fatalf("original source inode a.txt perm = %04o, want 0600", got)
		}
	})
}

func TestSyncBackMissingPinnedBaseDoesNotFallbackToLatestSnapshot(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	src := t.TempDir()

	mustWriteFile(t, filepath.Join(src, "a.txt"), "v1\n", 0o644)
	ch := store.Channel{ID: "ch-base", RepoPath: src, LocalWorktreeEnabled: true}

	// Thread A pinned to snapshot S1.
	prepA, err := mgr.Prepare(ctx, "th-base-a", ch)
	if err != nil {
		t.Fatalf("prepare A: %v", err)
	}
	mustWriteFile(t, filepath.Join(prepA.WorkspacePath, "a.txt"), "thread-a-edit\n", 0o644)
	mustCommitAll(t, prepA.WorkspacePath, "thread A edit")

	// Source changes and Thread B creates newer snapshot S2 (updating localSnapshotLatestRef).
	mustWriteFile(t, filepath.Join(src, "a.txt"), "v2\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "from-v2.txt"), "do-not-delete\n", 0o644)
	prepB, err := mgr.Prepare(ctx, "th-base-b", ch)
	if err != nil {
		t.Fatalf("prepare B: %v", err)
	}
	if prepB.BaseRef == prepA.BaseRef {
		t.Fatalf("expected distinct snapshot commits for A and B")
	}

	// Delete Thread A's pinned base ref.
	commonDir, err := repoCommonDir(ctx, prepA.WorkspacePath)
	if err != nil {
		t.Fatalf("repoCommonDir: %v", err)
	}
	if _, err := runGit(ctx, commonDir, "update-ref", "-d", threadBaseRefName("th-base-a")); err != nil {
		t.Fatalf("delete pinned base ref: %v", err)
	}

	// Preview and Apply without BaseRef must fail rather than falling back to Thread B's latest snapshot.
	if _, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prepA.WorkspacePath}); err == nil {
		t.Fatalf("expected error on preview with missing pinned base (without BaseRef)")
	}
	if _, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prepA.WorkspacePath, Confirm: true}); err == nil {
		t.Fatalf("expected error on apply with missing pinned base (without BaseRef)")
	}

	// Even providing an explicit BaseRef (S1 or S2) must fail when the pinned base ref is missing.
	for _, explicitRef := range []string{prepA.BaseRef, prepB.BaseRef} {
		if _, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prepA.WorkspacePath, BaseRef: explicitRef}); err == nil {
			t.Fatalf("expected error on preview with missing pinned base (BaseRef=%s)", explicitRef)
		}
		if _, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prepA.WorkspacePath, BaseRef: explicitRef, Confirm: true}); err == nil {
			t.Fatalf("expected error on apply with missing pinned base (BaseRef=%s)", explicitRef)
		}
	}

	// Source directory must remain untouched.
	if b, _ := os.ReadFile(filepath.Join(src, "a.txt")); string(b) != "v2\n" {
		t.Fatalf("source a.txt modified despite missing base: %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(src, "from-v2.txt")); string(b) != "do-not-delete\n" {
		t.Fatalf("source from-v2.txt modified despite missing base: %q", b)
	}
}
