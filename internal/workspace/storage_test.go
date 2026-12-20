package workspace

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"cordloom/internal/store"
)

func initStorageTestRepo(t *testing.T, gitignore string) string {
	t.Helper()
	dir := initTestRepo(t)
	if gitignore != "" {
		if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(gitignore), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, c := range [][]string{{"git", "add", ".gitignore"}, {"git", "commit", "-m", "add gitignore"}} {
			cmd := exec.Command(c[0], c[1:]...)
			cmd.Dir = dir
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%v failed: %v %s", c, err, out)
			}
		}
	}
	return dir
}

func writeSizedFile(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte('a' + (i % 26))
	}
	if err := os.WriteFile(path, buf, 0o644); err != nil {
		t.Fatal(err)
	}
}

func commitFile(t *testing.T, dir, rel, content string) {
	t.Helper()
	full := filepath.Join(dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][]string{{"git", "add", rel}, {"git", "commit", "-m", "add " + rel}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v failed: %v %s", c, err, out)
		}
	}
}

func findCandidate(cands []DepCleanupCandidate, wsRel, depRel string) (DepCleanupCandidate, bool) {
	for _, c := range cands {
		if c.WorkspaceRelPath == wsRel && c.DepRelPath == depRel {
			return c, true
		}
	}
	return DepCleanupCandidate{}, false
}

func TestInspectStorageCategoriesAndReconciliation(t *testing.T) {
	ctx := context.Background()
	repo := initStorageTestRepo(t, "node_modules/\n.venv/\n")
	commitFile(t, repo, "package.json", `{"name":"demo"}`)
	commitFile(t, repo, "py/pyproject.toml", "[project]\nname='demo'\n")

	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)

	// 1. Thread worktree with independent node_modules + internal .bin symlink + inbox attachment.
	th1, err := mgr.Prepare(ctx, "th-1", store.Channel{ID: "ch-1", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(th1.WorkspacePath, "node_modules", "pkg", "index.js"), 1024)
	if err := os.MkdirAll(filepath.Join(th1.WorkspacePath, "node_modules", ".bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../pkg/index.js", filepath.Join(th1.WorkspacePath, "node_modules", ".bin", "pkg")); err != nil {
		t.Fatal(err)
	}
	inboxAbs, _, err := InboxPath(th1.WorkspacePath, "123", "spec.bin")
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, inboxAbs, 512)

	// 2. Empty workspace.
	emptyWS, err := mgr.Prepare(ctx, "th-empty", store.Channel{ID: "ch-empty"})
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(emptyWS.WorkspacePath, "notes.txt"), 256)

	// 3. DAG task worktree with independent py/.venv.
	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: th1.WorkspacePath,
		GraphID:  "g1",
		TaskID:   "t1",
	})
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(tw.Path, "py", ".venv", "lib", "mod.py"), 2048)

	// 4. Bare repo metadata (_repos) and memory (_memory).
	writeSizedFile(t, filepath.Join(wsRoot, "_repos", "abc.git", "objects", "obj"), 300)
	if err := mgr.WriteChannelMemory("ch-1", strings.Repeat("m", 128)); err != nil {
		t.Fatal(err)
	}

	// 5. Standalone git repo inside _dag-merge (should classify .git dir as git_objects).
	mergeDir := filepath.Join(wsRoot, "_dag-merge", "g1")
	if err := os.MkdirAll(filepath.Join(mergeDir, ".git", "objects"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(mergeDir, ".git", "objects", "pack1"), 400)
	writeSizedFile(t, filepath.Join(mergeDir, "merged.txt"), 100)

	report, err := mgr.InspectStorage(ctx, StorageStatsRequest{
		IncludeCandidates:        true,
		IncludeSharedTargetSizes: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	if report.Accounting.CleanupPhase != StorageCleanupPhase {
		t.Fatalf("unexpected cleanup phase: %d", report.Accounting.CleanupPhase)
	}
	if report.Accounting.SharedTargetPolicy == "" || report.Accounting.SymlinkPolicy == "" {
		t.Fatalf("accounting policies must be populated: %+v", report.Accounting)
	}

	// Verify exact reconciliation across all 6 mutually exclusive categories.
	var sumLogical, sumAlloc, sumUnique, sumFiles int64
	for _, cat := range allStorageCategories {
		u, ok := report.Categories[cat]
		if !ok {
			t.Fatalf("missing category %q", cat)
		}
		sumLogical += u.LogicalBytes
		sumAlloc += u.AllocatedBytes
		sumUnique += u.UniqueFiles
		sumFiles += u.FileCount
	}
	if sumLogical != report.Snapshot.TotalLogicalBytes {
		t.Fatalf("logical mismatch: sum=%d total=%d", sumLogical, report.Snapshot.TotalLogicalBytes)
	}
	if sumAlloc != report.Snapshot.TotalAllocated {
		t.Fatalf("allocated mismatch: sum=%d total=%d", sumAlloc, report.Snapshot.TotalAllocated)
	}
	if sumUnique != report.Snapshot.UniqueFiles || sumFiles != report.Snapshot.TotalFiles {
		t.Fatalf("file count mismatch: sumUnique=%d totalUnique=%d sumFiles=%d totalFiles=%d",
			sumUnique, report.Snapshot.UniqueFiles, sumFiles, report.Snapshot.TotalFiles)
	}

	// Verify each major category has expected contents.
	if report.Categories[StorageCategoryWorktreeFiles].LogicalBytes == 0 {
		t.Fatalf("expected non-zero worktree_files")
	}
	if report.Categories[StorageCategoryIndependentDeps].LogicalBytes < 1024+2048 {
		t.Fatalf("expected independent_deps >= 3072, got %d", report.Categories[StorageCategoryIndependentDeps].LogicalBytes)
	}
	if report.Categories[StorageCategorySharedLinks].SymlinkCount != 1 {
		t.Fatalf("expected 1 shared link (DAG task -> th-1/node_modules), got %+v", report.Categories[StorageCategorySharedLinks])
	}
	if report.Categories[StorageCategoryGitObjects].LogicalBytes < 300+400 {
		t.Fatalf("expected git_objects >= 700, got %d", report.Categories[StorageCategoryGitObjects].LogicalBytes)
	}
	if report.Categories[StorageCategoryDAGTemp].LogicalBytes < 100 {
		t.Fatalf("expected dag_temp >= 100, got %d", report.Categories[StorageCategoryDAGTemp].LogicalBytes)
	}
	if report.AttachmentsBytes != 512 || report.AttachmentsFiles != 1 {
		t.Fatalf("expected attachments 512/1, got %d/%d", report.AttachmentsBytes, report.AttachmentsFiles)
	}
	if report.Categories[StorageCategoryOther].LogicalBytes < 512+128 {
		t.Fatalf("expected other >= 640, got %d", report.Categories[StorageCategoryOther].LogicalBytes)
	}

	// th-1/node_modules IS referenced by DAG task worktree's symlink -> MUST be protected!
	c1, ok := findCandidate(report.CleanupCandidates, "th-1", "node_modules")
	if !ok {
		t.Fatalf("expected candidate th-1/node_modules in %+v", report.CleanupCandidates)
	}
	if c1.Eligible || c1.ReasonCode != StorageReasonSharedTarget || !c1.SharedTargetRef {
		t.Fatalf("expected th-1/node_modules protected as shared target, got %+v", c1)
	}

	// DAG task py/.venv IS unshared, ignored, untracked, rebuildable -> MUST be eligible!
	twRel, err := filepath.Rel(report.Root, tw.Path)
	if err != nil {
		t.Fatal(err)
	}
	c2, ok := findCandidate(report.CleanupCandidates, filepath.ToSlash(twRel), "py/.venv")
	if !ok {
		t.Fatalf("expected candidate %s/py/.venv in %+v", twRel, report.CleanupCandidates)
	}
	if !c2.Eligible || c2.RebuildManifest != "pyproject.toml" {
		t.Fatalf("expected %s/py/.venv eligible, got %+v", twRel, c2)
	}

	// Verify shared target size measured once and NOT added into total.
	if len(report.SharedTargets) != 1 {
		t.Fatalf("expected 1 unique shared target, got %+v", report.SharedTargets)
	}
	st := report.SharedTargets[0]
	if !st.InManagedRoot || st.RefCount != 1 || !st.SizeMeasured || st.LogicalBytes != 1024 {
		t.Fatalf("unexpected shared target info: %+v", st)
	}
}

func TestHardlinkDeduplication(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("inode hardlink dedup is Unix-only")
	}
	ctx := context.Background()
	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{"name":"hl"}`)

	mgr := NewManager(t.TempDir())
	ws1, err := mgr.Prepare(ctx, "th-a", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	ws2, err := mgr.Prepare(ctx, "th-b", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}

	srcFile := filepath.Join(ws1.WorkspacePath, "node_modules", "big.js")
	dstFile := filepath.Join(ws2.WorkspacePath, "node_modules", "big.js")
	writeSizedFile(t, srcFile, 4096)
	if err := os.MkdirAll(filepath.Dir(dstFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(srcFile, dstFile); err != nil {
		t.Fatal(err)
	}

	report, err := mgr.InspectStorage(ctx, StorageStatsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Accounting.HardlinkDedupSupported {
		t.Fatal("expected hardlink dedup supported on Unix")
	}
	if report.Snapshot.HardlinkDedupCount != 1 || report.Snapshot.HardlinkDedupBytes != 4096 {
		t.Fatalf("expected 1 deduped hardlink (4096B), got count=%d bytes=%d",
			report.Snapshot.HardlinkDedupCount, report.Snapshot.HardlinkDedupBytes)
	}
	if report.Categories[StorageCategoryIndependentDeps].LogicalBytes != 4096 {
		t.Fatalf("expected independent_deps logical=4096 (deduped), got %d",
			report.Categories[StorageCategoryIndependentDeps].LogicalBytes)
	}
	if report.Categories[StorageCategoryIndependentDeps].FileCount != 2 ||
		report.Categories[StorageCategoryIndependentDeps].UniqueFiles != 1 {
		t.Fatalf("expected FileCount=2 UniqueFiles=1, got %+v", report.Categories[StorageCategoryIndependentDeps])
	}

	// Clean ws1 only: hardlink target survives in ws2, so measured global delta should NOT drop by 4096.
	res1, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-a", DepRelPath: "node_modules"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res1.RemovedCount != 1 || res1.RemovedLogicalBytes != 4096 {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if res1.MeasuredLogicalDelta != 0 {
		t.Fatalf("expected 0 global logical delta while ws2 still holds hardlink, got %d", res1.MeasuredLogicalDelta)
	}

	// Clean ws2 now: global logical delta MUST drop by 4096.
	res2, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-b", DepRelPath: "node_modules"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res2.RemovedCount != 1 || res2.MeasuredLogicalDelta != 4096 {
		t.Fatalf("expected measured delta 4096 after removing last hardlink, got %+v", res2)
	}
}

func TestSharedSymlinkTargetDedupAndProtection(t *testing.T) {
	ctx := context.Background()
	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{"name":"shared"}`)
	// Create shared node_modules in source repo so Prepare symlinks both worktrees to it.
	sharedNM := filepath.Join(repo, "node_modules")
	writeSizedFile(t, filepath.Join(sharedNM, "lib", "a.js"), 8192)

	mgr := NewManager(t.TempDir())
	ws1, err := mgr.Prepare(ctx, "th-1", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	ws2, err := mgr.Prepare(ctx, "th-2", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}

	// Sanity: both worktrees should have symlinks.
	for _, ws := range []string{ws1.WorkspacePath, ws2.WorkspacePath} {
		info, err := os.Lstat(filepath.Join(ws, "node_modules"))
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("expected shared symlink in %s", ws)
		}
	}

	report, err := mgr.InspectStorage(ctx, StorageStatsRequest{
		IncludeCandidates:        true,
		IncludeSharedTargetSizes: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.SharedTargets) != 1 {
		t.Fatalf("expected 1 deduplicated shared target, got %+v", report.SharedTargets)
	}
	st := report.SharedTargets[0]
	if st.InManagedRoot || st.Broken || st.RefCount != 2 || !st.SizeMeasured || st.LogicalBytes != 8192 {
		t.Fatalf("unexpected shared target: %+v", st)
	}
	// Shared target bytes (8192) must NEVER be included in managed total!
	if report.Snapshot.TotalLogicalBytes >= 8192 {
		t.Fatalf("shared target bytes leaked into managed total: %d", report.Snapshot.TotalLogicalBytes)
	}
	if report.Categories[StorageCategorySharedLinks].SymlinkCount != 2 {
		t.Fatalf("expected 2 shared links, got %+v", report.Categories[StorageCategorySharedLinks])
	}

	// Attempt to clean symlinks explicitly and via AllEligible: must be refused.
	res, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{
			{WorkspaceRelPath: "th-1", DepRelPath: "node_modules"},
			{WorkspaceRelPath: "th-2", DepRelPath: "node_modules"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.RemovedCount != 0 || res.SkippedCount != 2 {
		t.Fatalf("symlinks must not be removed: %+v", res)
	}
	for _, it := range res.Items {
		if it.ReasonCode != StorageReasonSymlink {
			t.Fatalf("expected is_symlink reason, got %+v", it)
		}
	}
	if _, err := os.Stat(filepath.Join(sharedNM, "lib", "a.js")); err != nil {
		t.Fatalf("source shared target was damaged: %v", err)
	}
}

func TestCleanupNormalFlowAndFingerprint(t *testing.T) {
	ctx := context.Background()
	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{"name":"clean"}`)

	mgr := NewManager(t.TempDir())
	ws, err := mgr.Prepare(ctx, "th-clean", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	nm := filepath.Join(ws.WorkspacePath, "node_modules")
	writeSizedFile(t, filepath.Join(nm, "pkg", "index.js"), 3000)
	// Internal symlink inside node_modules/.bin must NOT block cleanup.
	if err := os.MkdirAll(filepath.Join(nm, ".bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../pkg/index.js", filepath.Join(nm, ".bin", "pkg")); err != nil {
		t.Fatal(err)
	}
	// Attachment in inbox must stay untouched and must not make workspace dirty.
	inboxAbs, _, err := InboxPath(ws.WorkspacePath, "1", "a.png")
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, inboxAbs, 200)

	preview, err := mgr.PreviewDepCleanup(ctx, DepCleanupPreviewRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if preview.EligibleCount != 1 || preview.ReclaimableLogical != 3000 {
		t.Fatalf("unexpected preview: %+v", preview)
	}
	cand := preview.Candidates[0]

	// DryRun must not delete anything.
	dry, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets:            []DepCleanupTarget{{WorkspaceRelPath: cand.WorkspaceRelPath, DepRelPath: cand.DepRelPath, ExpectedFingerprint: cand.Fingerprint}},
		DryRun:             true,
		RequireFingerprint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if dry.RemovedCount != 0 || dry.SkippedCount != 1 {
		t.Fatalf("unexpected dry run: %+v", dry)
	}
	if _, err := os.Stat(nm); err != nil {
		t.Fatalf("dry run deleted dir: %v", err)
	}

	// Missing fingerprint when RequireFingerprint=true must skip.
	missFP, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets:            []DepCleanupTarget{{WorkspaceRelPath: cand.WorkspaceRelPath, DepRelPath: cand.DepRelPath}},
		RequireFingerprint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if missFP.RemovedCount != 0 || missFP.Items[0].ReasonCode != StorageReasonStateChanged {
		t.Fatalf("expected state changed on missing fingerprint: %+v", missFP)
	}

	// Mutate node_modules after preview -> fingerprint mismatch must skip!
	writeSizedFile(t, filepath.Join(nm, "pkg", "extra.js"), 100)
	stale, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets:            []DepCleanupTarget{{WorkspaceRelPath: cand.WorkspaceRelPath, DepRelPath: cand.DepRelPath, ExpectedFingerprint: cand.Fingerprint}},
		RequireFingerprint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if stale.RemovedCount != 0 || stale.Items[0].ReasonCode != StorageReasonStateChanged {
		t.Fatalf("expected state changed on stale fingerprint: %+v", stale)
	}

	// Re-preview and clean with fresh fingerprint + duplicate entry.
	preview2, err := mgr.PreviewDepCleanup(ctx, DepCleanupPreviewRequest{})
	if err != nil {
		t.Fatal(err)
	}
	cand2 := preview2.Candidates[0]
	target := DepCleanupTarget{
		WorkspaceRelPath:    cand2.WorkspaceRelPath,
		DepRelPath:          cand2.DepRelPath,
		ExpectedFingerprint: cand2.Fingerprint,
	}
	res, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets:            []DepCleanupTarget{target, target},
		RequireFingerprint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.RemovedCount != 1 || res.SkippedCount != 1 || res.FailedCount != 0 {
		t.Fatalf("unexpected cleanup result: %+v", res)
	}
	if res.Items[1].ReasonCode != StorageReasonDuplicateTarget {
		t.Fatalf("expected duplicate_target for second item, got %+v", res.Items[1])
	}
	if res.RemovedLogicalBytes != 3100 || res.MeasuredLogicalDelta != 3100 {
		t.Fatalf("expected 3100 removed/delta, got removed=%d delta=%d", res.RemovedLogicalBytes, res.MeasuredLogicalDelta)
	}
	if _, err := os.Stat(nm); !os.IsNotExist(err) {
		t.Fatalf("node_modules should be removed, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(ws.WorkspacePath, "package.json")); err != nil {
		t.Fatalf("package.json missing: %v", err)
	}
	if _, err := os.Stat(inboxAbs); err != nil {
		t.Fatalf("inbox attachment missing: %v", err)
	}
	if mgr.InFlight() != 0 {
		t.Fatalf("expected InFlight=0, got %d", mgr.InFlight())
	}
}

func TestDirtyAndGitPolicyRejections(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)

	// Case 1: tracked file inside node_modules.
	repoTracked := initStorageTestRepo(t, "")
	commitFile(t, repoTracked, "package.json", `{}`)
	commitFile(t, repoTracked, "node_modules/tracked.js", "keep")
	if _, err := mgr.Prepare(ctx, "th-tracked", store.Channel{ID: "c", RepoPath: repoTracked}); err != nil {
		t.Fatal(err)
	}

	// Case 2: unignored node_modules.
	repoUnignored := initStorageTestRepo(t, "")
	commitFile(t, repoUnignored, "package.json", `{}`)
	wsUnignored, err := mgr.Prepare(ctx, "th-unignored", store.Channel{ID: "c", RepoPath: repoUnignored})
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(wsUnignored.WorkspacePath, "node_modules", "a.js"), 100)

	// Case 3: negated gitignore rule inside node_modules.
	repoNeg := initStorageTestRepo(t, "node_modules/*\n!node_modules/keep.txt\n")
	commitFile(t, repoNeg, "package.json", `{}`)
	wsNeg, err := mgr.Prepare(ctx, "th-neg", store.Channel{ID: "c", RepoPath: repoNeg})
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(wsNeg.WorkspacePath, "node_modules", "drop.js"), 100)
	writeSizedFile(t, filepath.Join(wsNeg.WorkspacePath, "node_modules", "keep.txt"), 50)

	// Case 4: missing rebuild manifest.
	repoNoManifest := initStorageTestRepo(t, "node_modules/\n")
	wsNoManifest, err := mgr.Prepare(ctx, "th-nomanifest", store.Channel{ID: "c", RepoPath: repoNoManifest})
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(wsNoManifest.WorkspacePath, "node_modules", "a.js"), 100)

	// Case 5: dirty worktree outside node_modules.
	repoDirty := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repoDirty, "package.json", `{}`)
	wsDirty, err := mgr.Prepare(ctx, "th-dirty", store.Channel{ID: "c", RepoPath: repoDirty})
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(wsDirty.WorkspacePath, "node_modules", "a.js"), 100)
	if err := os.WriteFile(filepath.Join(wsDirty.WorkspacePath, "README.md"), []byte("modified\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	preview, err := mgr.PreviewDepCleanup(ctx, DepCleanupPreviewRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if preview.EligibleCount != 0 {
		t.Fatalf("expected 0 eligible candidates, got %+v", preview)
	}

	wantCodes := map[string]string{
		"th-tracked":    StorageReasonHasTrackedFiles,
		"th-unignored":  StorageReasonNotGitIgnored,
		"th-neg":        StorageReasonHasUnignoredFiles,
		"th-nomanifest": StorageReasonNotRebuildable,
		"th-dirty":      StorageReasonWorkspaceDirty,
	}
	for wsRel, want := range wantCodes {
		c, ok := findCandidate(preview.Candidates, wsRel, "node_modules")
		if !ok {
			t.Fatalf("missing candidate for %s", wsRel)
		}
		if c.Eligible || c.ReasonCode != want {
			t.Fatalf("%s: got eligible=%v code=%q (reason=%q), want %q", wsRel, c.Eligible, c.ReasonCode, c.Reason, want)
		}
	}

	// AllEligible must delete nothing.
	res, err := mgr.CleanDeps(ctx, DepCleanupRequest{AllEligible: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.RemovedCount != 0 || res.FailedCount != 0 {
		t.Fatalf("expected nothing removed, got %+v", res)
	}
}

func TestOutOfBoundsProtectedAndAbnormalTargets(t *testing.T) {
	ctx := context.Background()
	outside := t.TempDir()
	writeSizedFile(t, filepath.Join(outside, "node_modules", "secret.js"), 500)

	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{}`)
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)

	ws, err := mgr.Prepare(ctx, "th-ok", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	// Symlink escape inside workspace: ws/sub -> outside.
	if err := os.Symlink(outside, filepath.Join(ws.WorkspacePath, "sub")); err != nil {
		t.Fatal(err)
	}
	// Broken symlink at web/node_modules.
	if err := os.MkdirAll(filepath.Join(ws.WorkspacePath, "web"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "missing"), filepath.Join(ws.WorkspacePath, "web", "node_modules")); err != nil {
		t.Fatal(err)
	}
	// Regular file named venv.
	if err := os.WriteFile(filepath.Join(ws.WorkspacePath, "venv"), []byte("not a dir"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Standalone main git repo inside wsRoot (must NOT be treated as managed worktree).
	standalone := initStorageTestRepo(t, "node_modules/\n")
	standaloneDst := filepath.Join(wsRoot, "th-standalone")
	if err := os.Rename(standalone, standaloneDst); err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(standaloneDst, "package.json"), 2)
	writeSizedFile(t, filepath.Join(standaloneDst, "node_modules", "x.js"), 100)

	// Empty (non-git) workspace.
	emptyWS, err := mgr.Prepare(ctx, "th-empty", store.Channel{ID: "e"})
	if err != nil {
		t.Fatal(err)
	}
	writeSizedFile(t, filepath.Join(emptyWS.WorkspacePath, "package.json"), 2)
	writeSizedFile(t, filepath.Join(emptyWS.WorkspacePath, "node_modules", "x.js"), 100)

	// Require targets or all_eligible.
	if _, err := mgr.CleanDeps(ctx, DepCleanupRequest{}); err == nil {
		t.Fatal("expected error when neither targets nor all_eligible is set")
	}

	cases := []struct {
		target DepCleanupTarget
		want   string
	}{
		{DepCleanupTarget{WorkspaceRelPath: "../outside", DepRelPath: "node_modules"}, StorageReasonOutsideRoot},
		{DepCleanupTarget{WorkspaceRelPath: outside, DepRelPath: "node_modules"}, StorageReasonOutsideRoot},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: "../secret"}, StorageReasonOutsideRoot},
		{DepCleanupTarget{WorkspaceRelPath: "_repos/abc.git", DepRelPath: "node_modules"}, StorageReasonProtectedPath},
		{DepCleanupTarget{WorkspaceRelPath: "_memory", DepRelPath: "node_modules"}, StorageReasonProtectedPath},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: ".agent-channel-inbox"}, StorageReasonProtectedPath},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: ".git"}, StorageReasonProtectedPath},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: "src"}, StorageReasonUnsupportedDepDir},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: "a/b/c/node_modules"}, StorageReasonDepDepthExceeded},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: "sub/node_modules"}, StorageReasonSymlink},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: "web/node_modules"}, StorageReasonSymlink},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: "venv"}, StorageReasonNotDirectory},
		{DepCleanupTarget{WorkspaceRelPath: "th-ok", DepRelPath: ".venv"}, StorageReasonNotFound},
		{DepCleanupTarget{WorkspaceRelPath: "th-standalone", DepRelPath: "node_modules"}, StorageReasonNotManagedWorktree},
		{DepCleanupTarget{WorkspaceRelPath: "th-empty", DepRelPath: "node_modules"}, StorageReasonNotManagedWorktree},
	}

	targets := make([]DepCleanupTarget, 0, len(cases))
	for _, tc := range cases {
		targets = append(targets, tc.target)
	}
	res, err := mgr.CleanDeps(ctx, DepCleanupRequest{Targets: targets})
	if err != nil {
		t.Fatal(err)
	}
	if res.RemovedCount != 0 || res.FailedCount != 0 || res.SkippedCount != len(cases) {
		t.Fatalf("unexpected counts: removed=%d skipped=%d failed=%d", res.RemovedCount, res.SkippedCount, res.FailedCount)
	}
	for i, tc := range cases {
		if res.Items[i].ReasonCode != tc.want {
			t.Fatalf("case %d (%s / %s): got %q (%s), want %q",
				i, tc.target.WorkspaceRelPath, tc.target.DepRelPath, res.Items[i].ReasonCode, res.Items[i].Reason, tc.want)
		}
	}
	if _, err := os.Stat(filepath.Join(outside, "node_modules", "secret.js")); err != nil {
		t.Fatalf("outside directory was affected: %v", err)
	}

	// Broken symlink should be visible in SharedTargets with Broken=true.
	report, err := mgr.InspectStorage(ctx, StorageStatsRequest{IncludeSharedTargetSizes: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.SharedTargets) != 1 || !report.SharedTargets[0].Broken {
		t.Fatalf("expected 1 broken shared target, got %+v", report.SharedTargets)
	}
}

func TestPermissionErrorReported(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("permission test requires non-root Unix")
	}
	ctx := context.Background()
	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{}`)
	mgr := NewManager(t.TempDir())
	ws, err := mgr.Prepare(ctx, "th-perm", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	lockedSub := filepath.Join(ws.WorkspacePath, "node_modules", "ro")
	writeSizedFile(t, filepath.Join(lockedSub, "file.js"), 100)
	if err := os.Chmod(lockedSub, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(lockedSub, 0o755)
	})

	res, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-perm", DepRelPath: "node_modules"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.FailedCount != 1 || res.Items[0].Status != StorageCleanStatusFailed {
		t.Fatalf("expected failed status on permission error, got %+v", res)
	}
	if res.Items[0].ReasonCode != StorageReasonPermissionDenied {
		t.Fatalf("expected permission_denied, got %+v", res.Items[0])
	}
}

func TestConcurrentCleanupAndInspect(t *testing.T) {
	ctx := context.Background()
	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{}`)
	mgr := NewManager(t.TempDir())
	ws, err := mgr.Prepare(ctx, "th-race", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		writeSizedFile(t, filepath.Join(ws.WorkspacePath, "node_modules", "pkg", "f"+string(rune('a'+i))+".js"), 256)
	}

	const workers = 6
	var wg sync.WaitGroup
	var mu sync.Mutex
	totalRemoved := 0
	var errs []error

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := mgr.CleanDeps(ctx, DepCleanupRequest{
				Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-race", DepRelPath: "node_modules"}},
			})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			totalRemoved += res.RemovedCount
		}()
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := mgr.InspectStorage(ctx, StorageStatsRequest{IncludeCandidates: true})
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(errs) != 0 {
		t.Fatalf("unexpected concurrent errors: %v", errs)
	}
	if totalRemoved != 1 {
		t.Fatalf("expected exact-once removal, got totalRemoved=%d", totalRemoved)
	}
	if mgr.InFlight() != 0 {
		t.Fatalf("expected InFlight=0, got %d", mgr.InFlight())
	}
}

func TestMissingManagedRootHandledCleanly(t *testing.T) {
	ctx := context.Background()
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	mgr := NewManager(missing)

	report, err := mgr.InspectStorage(ctx, StorageStatsRequest{IncludeCandidates: true})
	if err != nil {
		t.Fatal(err)
	}
	if report.Snapshot.TotalLogicalBytes != 0 || len(report.Workspaces) != 0 {
		t.Fatalf("expected empty report, got %+v", report)
	}
	preview, err := mgr.PreviewDepCleanup(ctx, DepCleanupPreviewRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if preview.EligibleCount != 0 {
		t.Fatalf("expected empty preview, got %+v", preview)
	}
	res, err := mgr.CleanDeps(ctx, DepCleanupRequest{AllEligible: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.RemovedCount != 0 || res.FailedCount != 0 {
		t.Fatalf("expected empty cleanup result, got %+v", res)
	}
}

func TestCollectSymlinkRefsIncompleteScanRejectsCleanup(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("permission test requires non-root Unix")
	}
	ctx := context.Background()
	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{"name":"scan-incomplete"}`)

	mgr := NewManager(t.TempDir())
	wsClean, err := mgr.Prepare(ctx, "th-clean", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	wsOther, err := mgr.Prepare(ctx, "th-other", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}

	nmClean := filepath.Join(wsClean.WorkspacePath, "node_modules")
	writeSizedFile(t, filepath.Join(nmClean, "pkg", "index.js"), 1024)

	// Subcase 1: unreadable directory hides a symlink pointing to th-clean/node_modules.
	secretDir := filepath.Join(wsOther.WorkspacePath, "secret")
	if err := os.MkdirAll(secretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	hiddenLink := filepath.Join(secretDir, "ref-to-clean")
	if err := os.Symlink(nmClean, hiddenLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(secretDir, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(secretDir, 0o755)
	})

	rootReal, _, err := resolveManagedRoot(mgr.root)
	if err != nil {
		t.Fatal(err)
	}
	scanRes := mgr.collectSymlinkRefs(ctx, rootReal)
	if len(scanRes.errors) == 0 {
		t.Fatalf("expected collectSymlinkRefs to report permission error on %s", secretDir)
	}

	preview, err := mgr.PreviewDepCleanup(ctx, DepCleanupPreviewRequest{})
	if err != nil {
		t.Fatal(err)
	}
	cand, ok := findCandidate(preview.Candidates, "th-clean", "node_modules")
	if !ok {
		t.Fatalf("expected th-clean/node_modules candidate in %+v", preview.Candidates)
	}
	if cand.Eligible || cand.ReasonCode != StorageReasonScanError {
		t.Fatalf("expected preview rejection with scan_error, got %+v", cand)
	}
	if !strings.Contains(cand.Reason, "symlink reference scan incomplete") {
		t.Fatalf("expected clear incomplete scan reason, got %q", cand.Reason)
	}

	resExplicit, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-clean", DepRelPath: "node_modules"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resExplicit.RemovedCount != 0 || resExplicit.SkippedCount != 1 || resExplicit.Items[0].ReasonCode != StorageReasonScanError {
		t.Fatalf("expected explicit cleanup blocked by scan_error, got %+v", resExplicit)
	}
	if len(resExplicit.Errors) == 0 {
		t.Fatalf("expected cleanup errors to include scan failure")
	}

	resAll, err := mgr.CleanDeps(ctx, DepCleanupRequest{AllEligible: true})
	if err != nil {
		t.Fatal(err)
	}
	if resAll.RemovedCount != 0 || len(resAll.Errors) == 0 {
		t.Fatalf("expected all_eligible cleanup blocked with errors, got %+v", resAll)
	}
	if _, err := os.Stat(filepath.Join(nmClean, "pkg", "index.js")); err != nil {
		t.Fatalf("th-clean/node_modules must survive incomplete scan: %v", err)
	}

	// Restore dir and remove hidden link; now introduce an unresolvable symlink loop.
	if err := os.Chmod(secretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(hiddenLink); err != nil {
		t.Fatal(err)
	}
	loopLink := filepath.Join(secretDir, "loop")
	if err := os.Symlink("loop", loopLink); err != nil {
		t.Fatal(err)
	}

	loopScan := mgr.collectSymlinkRefs(ctx, rootReal)
	if len(loopScan.errors) == 0 {
		t.Fatalf("expected collectSymlinkRefs to report unresolvable symlink loop")
	}
	resLoop, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-clean", DepRelPath: "node_modules"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resLoop.RemovedCount != 0 || resLoop.Items[0].ReasonCode != StorageReasonScanError {
		t.Fatalf("expected cleanup blocked on symlink loop scan error, got %+v", resLoop)
	}

	// Canceled context must also report incomplete scan rather than silently succeeding.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	canceledScan := mgr.collectSymlinkRefs(canceledCtx, rootReal)
	if len(canceledScan.errors) == 0 {
		t.Fatalf("expected collectSymlinkRefs to report error on canceled context")
	}

	// Remove loop symlink; scan is now complete and cleanup should succeed.
	if err := os.Remove(loopLink); err != nil {
		t.Fatal(err)
	}
	resOK, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-clean", DepRelPath: "node_modules"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resOK.RemovedCount != 1 {
		t.Fatalf("expected cleanup to succeed once scan is complete, got %+v", resOK)
	}
}

func TestCleanupDetectsReplacedCandidateDirectory(t *testing.T) {
	ctx := context.Background()

	t.Run("dep_replaced_with_new_dir", func(t *testing.T) {
		repo := initStorageTestRepo(t, "node_modules/\n")
		commitFile(t, repo, "package.json", `{"name":"replace-dir"}`)
		mgr := NewManager(t.TempDir())
		ws, err := mgr.Prepare(ctx, "th-replace-dir", store.Channel{ID: "c", RepoPath: repo})
		if err != nil {
			t.Fatal(err)
		}
		nm := filepath.Join(ws.WorkspacePath, "node_modules")
		writeSizedFile(t, filepath.Join(nm, "old.js"), 256)
		moved := filepath.Join(ws.WorkspacePath, "node_modules.orig")
		sentinel := filepath.Join(nm, "sentinel.txt")

		res, err := mgr.cleanDepsWithHook(ctx, DepCleanupRequest{
			Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-replace-dir", DepRelPath: "node_modules"}},
		}, func(cand DepCleanupCandidate) {
			if rerr := os.Rename(cand.DepPath, moved); rerr != nil {
				t.Fatalf("rename orig dep dir: %v", rerr)
			}
			writeSizedFile(t, sentinel, 64)
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.RemovedCount != 0 || res.SkippedCount != 1 || res.FailedCount != 0 {
			t.Fatalf("expected replaced dir skipped, got %+v", res)
		}
		if res.Items[0].ReasonCode != StorageReasonIdentityMismatch {
			t.Fatalf("expected candidate_identity_mismatch, got %+v", res.Items[0])
		}
		if _, err := os.Stat(sentinel); err != nil {
			t.Fatalf("replacement directory sentinel must survive: %v", err)
		}
		if _, err := os.Stat(filepath.Join(moved, "old.js")); err != nil {
			t.Fatalf("original directory must survive: %v", err)
		}
	})

	t.Run("dep_replaced_with_symlink", func(t *testing.T) {
		repo := initStorageTestRepo(t, "node_modules/\n")
		commitFile(t, repo, "package.json", `{"name":"replace-sym"}`)
		outside := t.TempDir()
		sharedFile := filepath.Join(outside, "shared.txt")
		writeSizedFile(t, sharedFile, 128)

		mgr := NewManager(t.TempDir())
		ws, err := mgr.Prepare(ctx, "th-replace-sym", store.Channel{ID: "c", RepoPath: repo})
		if err != nil {
			t.Fatal(err)
		}
		nm := filepath.Join(ws.WorkspacePath, "node_modules")
		writeSizedFile(t, filepath.Join(nm, "old.js"), 256)
		moved := filepath.Join(ws.WorkspacePath, "node_modules.orig")

		res, err := mgr.cleanDepsWithHook(ctx, DepCleanupRequest{
			Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-replace-sym", DepRelPath: "node_modules"}},
		}, func(cand DepCleanupCandidate) {
			if rerr := os.Rename(cand.DepPath, moved); rerr != nil {
				t.Fatalf("rename orig dep dir: %v", rerr)
			}
			if serr := os.Symlink(outside, cand.DepPath); serr != nil {
				t.Fatalf("symlink replacement: %v", serr)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.RemovedCount != 0 || res.SkippedCount != 1 || res.Items[0].ReasonCode != StorageReasonSymlink {
			t.Fatalf("expected symlink replacement rejected as is_symlink, got %+v", res)
		}
		if _, err := os.Stat(sharedFile); err != nil {
			t.Fatalf("symlink target must survive: %v", err)
		}
		if _, err := os.Stat(filepath.Join(moved, "old.js")); err != nil {
			t.Fatalf("original directory must survive: %v", err)
		}
	})

	t.Run("workspace_replaced_with_new_dir", func(t *testing.T) {
		repo := initStorageTestRepo(t, "node_modules/\n")
		commitFile(t, repo, "package.json", `{"name":"replace-ws"}`)
		mgr := NewManager(t.TempDir())
		ws, err := mgr.Prepare(ctx, "th-replace-ws", store.Channel{ID: "c", RepoPath: repo})
		if err != nil {
			t.Fatal(err)
		}
		writeSizedFile(t, filepath.Join(ws.WorkspacePath, "node_modules", "old.js"), 256)
		movedWS := ws.WorkspacePath + ".orig"
		keepFile := filepath.Join(ws.WorkspacePath, "node_modules", "keep.txt")

		res, err := mgr.cleanDepsWithHook(ctx, DepCleanupRequest{
			Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-replace-ws", DepRelPath: "node_modules"}},
		}, func(cand DepCleanupCandidate) {
			if rerr := os.Rename(cand.WorkspacePath, movedWS); rerr != nil {
				t.Fatalf("rename orig ws: %v", rerr)
			}
			writeSizedFile(t, keepFile, 64)
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.RemovedCount != 0 || res.SkippedCount != 1 || res.Items[0].ReasonCode != StorageReasonIdentityMismatch {
			t.Fatalf("expected replaced workspace rejected as candidate_identity_mismatch, got %+v", res)
		}
		if _, err := os.Stat(keepFile); err != nil {
			t.Fatalf("replacement workspace file must survive: %v", err)
		}
		if _, err := os.Stat(filepath.Join(movedWS, "node_modules", "old.js")); err != nil {
			t.Fatalf("original workspace must survive: %v", err)
		}
	})
}

func TestSharedReferenceProtectionAcrossWorkspacesAndNonDepLinks(t *testing.T) {
	ctx := context.Background()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "node_modules", "orig.js")
	writeSizedFile(t, outsideFile, 512)

	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{"name":"shared-ref"}`)
	mgr := NewManager(t.TempDir())

	wsOrig, err := mgr.Prepare(ctx, "th-orig", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	wsRef, err := mgr.Prepare(ctx, "th-ref", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	wsRef2, err := mgr.Prepare(ctx, "th-ref2", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}

	// Real dir in th-orig.
	origSub := filepath.Join(wsOrig.WorkspacePath, "node_modules", "pkg")
	writeSizedFile(t, filepath.Join(origSub, "index.js"), 1024)

	// Non-dep-named symlink pointing to subdirectory inside th-orig/node_modules.
	if err := os.Symlink(origSub, filepath.Join(wsRef.WorkspacePath, "custom-link")); err != nil {
		t.Fatal(err)
	}
	// Chained symlink pointing to th-orig/node_modules.
	hop := filepath.Join(wsRef2.WorkspacePath, "hop")
	if err := os.Symlink(filepath.Join("..", "th-orig", "node_modules"), hop); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("hop", filepath.Join(wsRef2.WorkspacePath, "alias")); err != nil {
		t.Fatal(err)
	}
	// Worktree symlink pointing to external original directory.
	if err := os.Symlink(filepath.Join(outside, "node_modules"), filepath.Join(wsRef.WorkspacePath, "node_modules")); err != nil {
		t.Fatal(err)
	}

	preview, err := mgr.PreviewDepCleanup(ctx, DepCleanupPreviewRequest{})
	if err != nil {
		t.Fatal(err)
	}
	cOrig, ok := findCandidate(preview.Candidates, "th-orig", "node_modules")
	if !ok || cOrig.Eligible || cOrig.ReasonCode != StorageReasonSharedTarget || !cOrig.SharedTargetRef {
		t.Fatalf("expected th-orig/node_modules protected as shared target, got %+v", cOrig)
	}
	cExt, ok := findCandidate(preview.Candidates, "th-ref", "node_modules")
	if !ok || cExt.Eligible || cExt.ReasonCode != StorageReasonSymlink {
		t.Fatalf("expected th-ref/node_modules rejected as symlink, got %+v", cExt)
	}

	res, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{
			{WorkspaceRelPath: "th-orig", DepRelPath: "node_modules"},
			{WorkspaceRelPath: "th-ref", DepRelPath: "node_modules"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.RemovedCount != 0 || res.SkippedCount != 2 {
		t.Fatalf("expected both protected targets skipped, got %+v", res)
	}
	if _, err := os.Stat(filepath.Join(origSub, "index.js")); err != nil {
		t.Fatalf("shared target directory damaged: %v", err)
	}
	if _, err := os.Stat(outsideFile); err != nil {
		t.Fatalf("external original directory damaged: %v", err)
	}
}

func TestCleanupRespectsUntrackedFilesWhenGitStatusHidesThem(t *testing.T) {
	ctx := context.Background()
	repo := initStorageTestRepo(t, "node_modules/\n")
	commitFile(t, repo, "package.json", `{"name":"hidden-untracked"}`)

	cfgCmd := exec.Command("git", "config", "status.showUntrackedFiles", "no")
	cfgCmd.Dir = repo
	if out, err := cfgCmd.CombinedOutput(); err != nil {
		t.Fatalf("git config failed: %v %s", err, out)
	}

	mgr := NewManager(t.TempDir())
	ws, err := mgr.Prepare(ctx, "th-hidden", store.Channel{ID: "c", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	nm := filepath.Join(ws.WorkspacePath, "node_modules")
	writeSizedFile(t, filepath.Join(nm, "pkg", "index.js"), 512)

	// Subcase A: untracked file at worktree root.
	rootUntracked := filepath.Join(ws.WorkspacePath, "draft.txt")
	writeSizedFile(t, rootUntracked, 32)

	// Confirm git status --porcelain alone really hides the untracked file.
	statusCmd := exec.Command("git", "status", "--porcelain")
	statusCmd.Dir = ws.WorkspacePath
	statusOut, err := statusCmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(statusOut)) != "" {
		t.Fatalf("expected status.showUntrackedFiles=no to hide untracked file, got %q", string(statusOut))
	}

	report, err := mgr.InspectStorage(ctx, StorageStatsRequest{IncludeCandidates: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Workspaces) != 1 || !report.Workspaces[0].Dirty {
		t.Fatalf("expected workspace marked dirty despite showUntrackedFiles=no, got %+v", report.Workspaces)
	}
	cand, ok := findCandidate(report.CleanupCandidates, "th-hidden", "node_modules")
	if !ok || cand.Eligible || cand.ReasonCode != StorageReasonWorkspaceDirty {
		t.Fatalf("expected node_modules rejected as workspace_dirty, got %+v", cand)
	}

	resRoot, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-hidden", DepRelPath: "node_modules"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resRoot.RemovedCount != 0 || resRoot.Items[0].ReasonCode != StorageReasonWorkspaceDirty {
		t.Fatalf("expected cleanup refused with hidden root untracked file, got %+v", resRoot)
	}

	// Subcase B: untracked file in a subdirectory.
	if err := os.Remove(rootUntracked); err != nil {
		t.Fatal(err)
	}
	subUntracked := filepath.Join(ws.WorkspacePath, "src", "new.go")
	writeSizedFile(t, subUntracked, 32)

	resSub, err := mgr.CleanDeps(ctx, DepCleanupRequest{AllEligible: true})
	if err != nil {
		t.Fatal(err)
	}
	if resSub.RemovedCount != 0 {
		t.Fatalf("expected all_eligible cleanup refused with hidden subdir untracked file, got %+v", resSub)
	}
	if _, err := os.Stat(filepath.Join(nm, "pkg", "index.js")); err != nil {
		t.Fatalf("node_modules must survive hidden untracked file: %v", err)
	}

	// Subcase C: remove untracked file while keeping showUntrackedFiles=no -> cleanup succeeds.
	if err := os.Remove(subUntracked); err != nil {
		t.Fatal(err)
	}
	resClean, err := mgr.CleanDeps(ctx, DepCleanupRequest{
		Targets: []DepCleanupTarget{{WorkspaceRelPath: "th-hidden", DepRelPath: "node_modules"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resClean.RemovedCount != 1 {
		t.Fatalf("expected cleanup to succeed when no untracked files remain, got %+v", resClean)
	}
}
