package workspace

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// LocalReposDirName holds managed bare snapshot repositories under workspace root.
	LocalReposDirName = "_local_repos"

	localRepoMetaFile      = "cordloom-localrepo.json"
	localSnapshotLatestRef = "refs/heads/local-snapshot-latest"
	localBaseRefPrefix     = "refs/cordloom/bases/"
	emptyGitTreeSHA        = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	zeroGitSHA             = "0000000000000000000000000000000000000000"
	maxApplyPatchBytes     = 128 * 1024
	maxFilePatchBytes      = 16 * 1024
)

var (
	// ErrLocalSnapshotPushDisabled is returned when attempting to push a managed local snapshot branch.
	ErrLocalSnapshotPushDisabled = errors.New("managed local snapshot workspace cannot be pushed to a remote")
	// ErrApplyConfirmRequired is returned when ApplyLocalChanges is called without explicit confirmation.
	ErrApplyConfirmRequired = errors.New("explicit confirmation (confirm=true) is required to apply changes back to source")
	// ErrNotLocalSnapshotWorkspace is returned when an apply-back operation targets a non-snapshot workspace.
	ErrNotLocalSnapshotWorkspace = errors.New("workspace is not a managed local snapshot worktree")
)

type localRepoMeta struct {
	Version    int    `json:"version"`
	SourcePath string `json:"source_path"`
	CreatedAt  int64  `json:"created_at"`
}

// LocalChangeAction describes the change kind for a single file when applying thread changes back to source.
type LocalChangeAction string

const (
	LocalChangeAdd    LocalChangeAction = "add"
	LocalChangeModify LocalChangeAction = "modify"
	LocalChangeDelete LocalChangeAction = "delete"
)

// ApplyLocalChangesRequest configures a preview or confirmed apply-back of a managed local snapshot thread.
type ApplyLocalChangesRequest struct {
	WorkspacePath  string `json:"workspace_path"`
	BaseRef        string `json:"base_ref,omitempty"`
	SourcePath     string `json:"source_path,omitempty"`
	Confirm        bool   `json:"confirm,omitempty"`
	ExpectedPlanID string `json:"expected_plan_id,omitempty"`
}

// LocalChangeEntry describes one changed path and whether applying it conflicts with the source directory.
type LocalChangeEntry struct {
	Path     string            `json:"path"`
	Action   LocalChangeAction `json:"action"`
	Mode     string            `json:"mode,omitempty"`
	OldSHA   string            `json:"old_sha,omitempty"`
	NewSHA   string            `json:"new_sha,omitempty"`
	Conflict bool              `json:"conflict,omitempty"`
	Reason   string            `json:"reason,omitempty"`
	Patch    string            `json:"patch,omitempty"`
}

// ApplyLocalChangesResult is the structured result returned by PreviewApplyLocalChanges and ApplyLocalChanges.
// Status is one of: "preview" | "applied" | "no_changes" | "conflict" | "failed".
type ApplyLocalChangesResult struct {
	Status       string             `json:"status"`
	SourcePath   string             `json:"source_path"`
	BaseRef      string             `json:"base_ref"`
	TargetHead   string             `json:"target_head,omitempty"`
	PlanID       string             `json:"plan_id,omitempty"`
	Dirty        bool               `json:"dirty"`
	DirtyStatus  string             `json:"dirty_status,omitempty"`
	Changes      []LocalChangeEntry `json:"changes,omitempty"`
	Conflicts    []LocalChangeEntry `json:"conflicts,omitempty"`
	AppliedCount int                `json:"applied_count,omitempty"`
	BackupDir    string             `json:"backup_dir,omitempty"`
	Reason       string             `json:"reason,omitempty"`
}

var localExcludedDirNames = map[string]bool{
	// VCS / workspace / inbox
	".git":                 true,
	".agent-channel-inbox": true,
	"_local_repos":         true,
	// Dependencies
	"node_modules":     true,
	".venv":            true,
	"venv":             true,
	"vendor":           true,
	".pnpm-store":      true,
	".yarn":            true,
	"bower_components": true,
	"__pypackages__":   true,
	".bundle":          true,
	// Caches
	"__pycache__":   true,
	".pytest_cache": true,
	".mypy_cache":   true,
	".ruff_cache":   true,
	".tox":          true,
	".cache":        true,
	".turbo":        true,
	".parcel-cache": true,
	".gradle":       true,
	".m2":           true,
	".npm":          true,
	".cargo":        true,
	// Build artifacts
	"dist":        true,
	"build":       true,
	"out":         true,
	"target":      true,
	".next":       true,
	".nuxt":       true,
	".output":     true,
	".svelte-kit": true,
	"coverage":    true,
	"htmlcov":     true,
	// Credential directories
	".ssh":   true,
	".aws":   true,
	".gnupg": true,
	".kube":  true,
	".azure": true,
}

var localExcludedFileNames = map[string]bool{
	".git":             true,
	".ds_store":        true,
	"thumbs.db":        true,
	".eslintcache":     true,
	".env":             true,
	".netrc":           true,
	".npmrc":           true,
	".pypirc":          true,
	".pgpass":          true,
	".htpasswd":        true,
	".git-credentials": true,
	"id_rsa":           true,
	"id_dsa":           true,
	"id_ecdsa":         true,
	"id_ed25519":       true,
	"credentials.json": true,
	"secrets.yaml":     true,
	"secrets.yml":      true,
	"secrets.json":     true,
	"secrets.toml":     true,
}

var localExcludedFileSuffixes = []string{
	".pem", ".key", ".p12", ".pfx", ".jks", ".keystore", ".ppk",
	".pyc", ".pyo", ".swp", ".swo", "~",
	".o", ".a", ".so", ".dylib", ".dll", ".exe", ".class", ".jar", ".war",
}

var localDefaultExcludePatterns = []string{
	InboxDirName + "/",
	LocalReposDirName + "/",
	"node_modules/",
	".venv/",
	"venv/",
	"vendor/",
	"__pycache__/",
	".pytest_cache/",
	".mypy_cache/",
	".ruff_cache/",
	".cache/",
	".turbo/",
	"dist/",
	"build/",
	"out/",
	"target/",
	".next/",
	".nuxt/",
	".output/",
	".svelte-kit/",
	"coverage/",
	".DS_Store",
}

func isEnvTemplateName(lower string) bool {
	return lower == ".env.example" || lower == ".env.sample" || lower == ".env.template"
}

func shouldExcludeLocalComponent(name string, isDir bool) bool {
	lower := strings.ToLower(name)
	if isDir {
		if skipWalkDirNames[name] || localExcludedDirNames[lower] {
			return true
		}
		return false
	}
	if localExcludedFileNames[lower] {
		return true
	}
	if strings.HasPrefix(lower, ".env.") && !isEnvTemplateName(lower) {
		return true
	}
	for _, prefix := range []string{"id_rsa.", "id_dsa.", "id_ecdsa.", "id_ed25519."} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	if strings.HasPrefix(lower, "service-account") && strings.HasSuffix(lower, ".json") {
		return true
	}
	for _, suffix := range localExcludedFileSuffixes {
		if strings.HasSuffix(lower, suffix) {
			return true
		}
	}
	return false
}

func shouldExcludeLocalRelPath(relSlash string, isLastDir bool) bool {
	norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(relSlash)), "./")
	if norm == "" || norm == "." {
		return false
	}
	lowerNorm := strings.ToLower(norm)
	if lowerNorm == ".config/gcloud" || strings.HasPrefix(lowerNorm, ".config/gcloud/") ||
		strings.Contains(lowerNorm, "/.config/gcloud/") || strings.HasSuffix(lowerNorm, "/.config/gcloud") {
		return true
	}
	parts := strings.Split(norm, "/")
	for i, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			return true
		}
		isDir := i < len(parts)-1 || isLastDir
		if shouldExcludeLocalComponent(part, isDir) {
			return true
		}
	}
	return false
}

func isSafeRelativeLocalPath(rel string) bool {
	if rel == "" || strings.ContainsRune(rel, 0) {
		return false
	}
	if strings.HasPrefix(rel, "/") || strings.HasPrefix(rel, `\`) {
		return false
	}
	slash := filepath.ToSlash(rel)
	if strings.HasPrefix(slash, "/") {
		return false
	}
	cleaned := filepath.ToSlash(filepath.Clean(filepath.FromSlash(slash)))
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || cleaned != slash {
		return false
	}
	if filepath.IsAbs(filepath.FromSlash(slash)) {
		return false
	}
	for _, part := range strings.Split(cleaned, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

func isSameOrUnder(path, root string) bool {
	p := filepath.Clean(path)
	r := filepath.Clean(root)
	if p == r {
		return true
	}
	rel, err := filepath.Rel(r, p)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel))
}

func evalDeepestPath(raw string) (string, error) {
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	cur := abs
	var tail []string
	for {
		_, lerr := os.Lstat(cur)
		if lerr == nil {
			break
		}
		if !os.IsNotExist(lerr) {
			return "", lerr
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
	}
	resolved, err := filepath.EvalSymlinks(cur)
	if err != nil {
		return "", err
	}
	parts := append([]string{resolved}, tail...)
	return filepath.Clean(filepath.Join(parts...)), nil
}

func canonicalLocalSourcePath(rawPath, wsRoot string) (string, error) {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return "", fmt.Errorf("empty source path")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return "", fmt.Errorf("resolve source path %q: %w", rawPath, err)
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("eval source path %q: %w", rawPath, err)
	}
	real = filepath.Clean(real)
	info, err := os.Stat(real)
	if err != nil {
		return "", fmt.Errorf("stat source path %q: %w", rawPath, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("source path %q is not a directory", real)
	}
	if strings.TrimSpace(wsRoot) != "" {
		if rootReal, rerr := evalDeepestPath(wsRoot); rerr == nil {
			if isSameOrUnder(real, rootReal) {
				return "", fmt.Errorf("source path %q must not be inside workspace root %q", real, rootReal)
			}
		}
	}
	return real, nil
}

func localRepoKey(sourceReal string) string {
	sum := sha256.Sum256([]byte(sourceReal))
	return hex.EncodeToString(sum[:8])
}

func (m *Manager) localRepoBareDir(sourceReal string) string {
	return filepath.Join(m.root, LocalReposDirName, localRepoKey(sourceReal)+".git")
}

func (m *Manager) localRepoBackupRoot(sourceReal string) string {
	return filepath.Join(m.root, LocalReposDirName, localRepoKey(sourceReal)+".backups")
}

func (m *Manager) isManagedLocalSnapshotCommonDir(commonDir string) bool {
	if strings.TrimSpace(m.root) == "" || strings.TrimSpace(commonDir) == "" {
		return false
	}
	reposRoot := filepath.Join(m.root, LocalReposDirName)
	rootReal, err := evalDeepestPath(reposRoot)
	if err != nil {
		return false
	}
	dirReal, err := evalDeepestPath(commonDir)
	if err != nil {
		return false
	}
	return dirReal != rootReal && isSameOrUnder(dirReal, rootReal)
}

func readLocalRepoMeta(commonDir string) (localRepoMeta, bool) {
	var meta localRepoMeta
	b, err := os.ReadFile(filepath.Join(commonDir, localRepoMetaFile))
	if err != nil {
		return meta, false
	}
	if err := json.Unmarshal(b, &meta); err != nil {
		return meta, false
	}
	if strings.TrimSpace(meta.SourcePath) == "" {
		return meta, false
	}
	return meta, true
}

func detectLocalSnapshotRepo(ctx context.Context, wsPath string) (localRepoMeta, string, bool) {
	if strings.TrimSpace(wsPath) == "" {
		return localRepoMeta{}, "", false
	}
	commonDir, err := repoCommonDir(ctx, wsPath)
	if err != nil {
		return localRepoMeta{}, "", false
	}
	meta, ok := readLocalRepoMeta(commonDir)
	if !ok {
		return localRepoMeta{}, "", false
	}
	return meta, commonDir, true
}

func threadBaseRefName(threadID string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(threadID)))
	return localBaseRefPrefix + hex.EncodeToString(sum[:8])
}

func (m *Manager) ensureLocalSnapshotRepo(ctx context.Context, sourceReal string) (string, error) {
	bareDir := m.localRepoBareDir(sourceReal)
	if err := os.MkdirAll(filepath.Dir(bareDir), 0o755); err != nil {
		return "", fmt.Errorf("create _local_repos dir: %w", err)
	}
	metaPath := filepath.Join(bareDir, localRepoMetaFile)
	if _, err := os.Stat(bareDir); os.IsNotExist(err) {
		if _, err := runGit(ctx, "", "init", "--bare", bareDir); err != nil {
			return "", fmt.Errorf("init local snapshot repo: %w", err)
		}
		meta := localRepoMeta{
			Version:    1,
			SourcePath: sourceReal,
			CreatedAt:  time.Now().Unix(),
		}
		b, err := json.MarshalIndent(meta, "", "  ")
		if err != nil {
			return "", err
		}
		if err := os.WriteFile(metaPath, append(b, '\n'), 0o600); err != nil {
			return "", fmt.Errorf("write local snapshot metadata: %w", err)
		}
	} else if err != nil {
		return "", err
	} else {
		meta, ok := readLocalRepoMeta(bareDir)
		if !ok {
			return "", fmt.Errorf("managed snapshot repo %s is missing valid metadata", bareDir)
		}
		if filepath.Clean(meta.SourcePath) != filepath.Clean(sourceReal) {
			return "", fmt.Errorf("managed snapshot repo %s source mismatch (%q != %q)", bareDir, meta.SourcePath, sourceReal)
		}
	}

	// Ensure no remotes exist in managed local snapshot repos.
	if remotes, err := runGit(ctx, bareDir, "remote"); err == nil {
		for _, r := range strings.Fields(remotes) {
			if r != "" {
				return "", fmt.Errorf("managed snapshot repo %s must not configure remote %q", bareDir, r)
			}
		}
	}

	// Seed default exclude entries into bareDir/info/exclude so shared deps and inbox stay clean.
	for _, entry := range localDefaultExcludePatterns {
		if err := ensureGitExcludeEntry(ctx, bareDir, entry); err != nil {
			return "", fmt.Errorf("seed local snapshot exclude %q: %w", entry, err)
		}
	}
	return bareDir, nil
}

type snapshotEntry struct {
	relSlash string
	fullPath string
	mode     string // "100644" | "100755"
}

func (m *Manager) snapshotLocalSource(ctx context.Context, bareDir, sourceReal string) (string, error) {
	tmpDir, err := os.MkdirTemp(bareDir, "snap-*")
	if err != nil {
		return "", fmt.Errorf("create snapshot temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	tmpIndex := filepath.Join(tmpDir, "index")
	tmpExclude := filepath.Join(tmpDir, "exclude")
	if err := writeSourceExcludeFile(sourceReal, tmpExclude); err != nil {
		return "", fmt.Errorf("prepare snapshot exclude file: %w", err)
	}

	var rootReal string
	if strings.TrimSpace(m.root) != "" {
		if rr, rerr := evalDeepestPath(m.root); rerr == nil {
			rootReal = rr
		}
	}

	var candidates []snapshotEntry
	var walkErr error
	var walk func(absDir, relDir string)
	walk = func(absDir, relDir string) {
		if walkErr != nil {
			return
		}
		if ctx.Err() != nil {
			walkErr = ctx.Err()
			return
		}
		entries, err := os.ReadDir(absDir)
		if err != nil {
			walkErr = fmt.Errorf("read dir %s: %w", absDir, err)
			return
		}
		var subdirs []struct {
			abs string
			rel string
		}
		var fileCandidates []snapshotEntry
		for _, entry := range entries {
			name := entry.Name()
			entryAbs := filepath.Join(absDir, name)
			entryRel := name
			if relDir != "" {
				entryRel = relDir + "/" + name
			}
			// Never follow symlinks (check entry.Type first, then confirm with Lstat).
			if entry.Type()&os.ModeSymlink != 0 {
				continue
			}
			linfo, lerr := os.Lstat(entryAbs)
			if lerr != nil {
				if os.IsNotExist(lerr) {
					continue
				}
				walkErr = fmt.Errorf("lstat %s: %w", entryAbs, lerr)
				return
			}
			if linfo.Mode()&os.ModeSymlink != 0 {
				continue
			}
			if rootReal != "" && isSameOrUnder(entryAbs, rootReal) {
				continue
			}
			if linfo.IsDir() {
				if shouldExcludeLocalComponent(name, true) || shouldExcludeLocalRelPath(entryRel, true) {
					continue
				}
				subdirs = append(subdirs, struct {
					abs string
					rel string
				}{abs: entryAbs, rel: entryRel})
				continue
			}
			if !linfo.Mode().IsRegular() {
				continue
			}
			if shouldExcludeLocalComponent(name, false) || shouldExcludeLocalRelPath(entryRel, false) {
				continue
			}
			mode := "100644"
			if linfo.Mode().Perm()&0o111 != 0 {
				mode = "100755"
			}
			fileCandidates = append(fileCandidates, snapshotEntry{
				relSlash: entryRel,
				fullPath: entryAbs,
				mode:     mode,
			})
		}

		// Batch check .gitignore (plus source .git/info/exclude copy) for directories and files.
		if len(subdirs) > 0 {
			dirPaths := make([]string, len(subdirs))
			for i, d := range subdirs {
				dirPaths[i] = d.rel + "/"
			}
			ignored, err := checkIgnoredInSource(ctx, bareDir, sourceReal, tmpIndex, tmpExclude, dirPaths)
			if err != nil {
				walkErr = err
				return
			}
			for _, d := range subdirs {
				if ignored[d.rel+"/"] {
					continue
				}
				walk(d.abs, d.rel)
			}
		}
		if len(fileCandidates) > 0 {
			filePaths := make([]string, len(fileCandidates))
			for i, f := range fileCandidates {
				filePaths[i] = f.relSlash
			}
			ignored, err := checkIgnoredInSource(ctx, bareDir, sourceReal, tmpIndex, tmpExclude, filePaths)
			if err != nil {
				walkErr = err
				return
			}
			for _, f := range fileCandidates {
				if ignored[f.relSlash] {
					continue
				}
				candidates = append(candidates, f)
			}
		}
	}
	walk(sourceReal, "")
	if walkErr != nil {
		return "", walkErr
	}

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].relSlash < candidates[j].relSlash
	})

	treeSHA := emptyGitTreeSHA
	if len(candidates) > 0 {
		var indexInfo bytes.Buffer
		for _, entry := range candidates {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			blobSHA, ok, err := writeGitBlobFromRegularFile(bareDir, entry.fullPath)
			if err != nil {
				return "", fmt.Errorf("snapshot file %q: %w", entry.relSlash, err)
			}
			if !ok {
				continue // vanished or turned non-regular during snapshot
			}
			fmt.Fprintf(&indexInfo, "%s blob %s\t%s\x00", entry.mode, blobSHA, entry.relSlash)
		}
		if indexInfo.Len() > 0 {
			if _, err := runGitEnv(ctx, bareDir, []string{"GIT_DIR=" + bareDir, "GIT_INDEX_FILE=" + tmpIndex, "GIT_OPTIONAL_LOCKS=0"}, indexInfo.Bytes(), "update-index", "-z", "--index-info"); err != nil {
				return "", fmt.Errorf("update snapshot index: %w", err)
			}
			out, err := runGitEnv(ctx, bareDir, []string{"GIT_DIR=" + bareDir, "GIT_INDEX_FILE=" + tmpIndex, "GIT_OPTIONAL_LOCKS=0"}, nil, "write-tree")
			if err != nil {
				return "", fmt.Errorf("write snapshot tree: %w", err)
			}
			treeSHA = strings.TrimSpace(out)
		}
	}

	// Reuse latest snapshot commit when the filtered tree is unchanged.
	prevCommit := ""
	if out, err := runGit(ctx, bareDir, "rev-parse", "--verify", localSnapshotLatestRef+"^{commit}"); err == nil {
		prevCommit = strings.TrimSpace(out)
		if prevTree, terr := runGit(ctx, bareDir, "rev-parse", "--verify", prevCommit+"^{tree}"); terr == nil {
			if strings.TrimSpace(prevTree) == treeSHA {
				return prevCommit, nil
			}
		}
	}

	args := []string{"commit-tree", treeSHA}
	if prevCommit != "" {
		args = append(args, "-p", prevCommit)
	}
	args = append(args, "-m", "local snapshot")
	env := []string{
		"GIT_DIR=" + bareDir,
		"GIT_AUTHOR_NAME=cordloom-snapshot",
		"GIT_AUTHOR_EMAIL=snapshot@cordloom.local",
		"GIT_COMMITTER_NAME=cordloom-snapshot",
		"GIT_COMMITTER_EMAIL=snapshot@cordloom.local",
	}
	out, err := runGitEnv(ctx, bareDir, env, nil, args...)
	if err != nil {
		return "", fmt.Errorf("commit snapshot tree: %w", err)
	}
	commitSHA := strings.TrimSpace(out)
	if _, err := runGit(ctx, bareDir, "update-ref", localSnapshotLatestRef, commitSHA); err != nil {
		return "", fmt.Errorf("update local snapshot ref: %w", err)
	}
	return commitSHA, nil
}

// writeSourceExcludeFile copies sourceReal/.git/info/exclude (read-only) if it exists and stays inside sourceReal.
func writeSourceExcludeFile(sourceReal, dstExclude string) error {
	srcExclude := filepath.Join(sourceReal, ".git", "info", "exclude")
	var content []byte
	if linfo, err := os.Lstat(srcExclude); err == nil && linfo.Mode().IsRegular() {
		if _, verr := ValidatePathInWorkspace(sourceReal, filepath.Join(".git", "info", "exclude")); verr == nil {
			if data, rerr := os.ReadFile(srcExclude); rerr == nil {
				content = data
			}
		}
	}
	return os.WriteFile(dstExclude, content, 0o600)
}

func checkIgnoredInSource(ctx context.Context, bareDir, sourceReal, tmpIndex, tmpExclude string, relPaths []string) (map[string]bool, error) {
	ignored := make(map[string]bool)
	if len(relPaths) == 0 {
		return ignored, nil
	}
	var stdin bytes.Buffer
	for _, p := range relPaths {
		stdin.WriteString(p)
		stdin.WriteByte(0)
	}
	env := []string{
		"GIT_DIR=" + bareDir,
		"GIT_WORK_TREE=" + sourceReal,
		"GIT_INDEX_FILE=" + tmpIndex,
		"GIT_OPTIONAL_LOCKS=0",
	}
	cmd := exec.CommandContext(ctx, "git", "-c", "core.excludesFile="+tmpExclude, "check-ignore", "--no-index", "--stdin", "-z")
	cmd.Dir = sourceReal
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdin = &stdin
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		// git check-ignore exits 1 when no paths are ignored.
		if exitErr, ok := err.(*exec.ExitError); !ok || exitErr.ExitCode() != 1 {
			return nil, fmt.Errorf("git check-ignore: %w (%s)", err, strings.TrimSpace(stderr.String()))
		}
		return ignored, nil
	}
	for _, item := range strings.Split(stdout.String(), "\x00") {
		if item != "" {
			ignored[item] = true
		}
	}
	return ignored, nil
}

// writeGitBlobFromRegularFile safely reads a regular file without following symlinks and stores
// it as a loose SHA-1 blob object directly inside bareDir/objects.
func writeGitBlobFromRegularFile(bareDir, fullPath string) (string, bool, error) {
	linfo, err := os.Lstat(fullPath)
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, err
	}
	if !linfo.Mode().IsRegular() {
		return "", false, nil
	}
	f, err := os.Open(fullPath)
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, err
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return "", false, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return "", false, nil
	}

	tmpObj, err := os.CreateTemp(bareDir, "blobtmp-*")
	if err != nil {
		return "", false, err
	}
	tmpName := tmpObj.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpName)
		}
	}()

	h := sha1.New()
	zw := zlib.NewWriter(tmpObj)
	mw := io.MultiWriter(h, zw)
	if _, err := fmt.Fprintf(mw, "blob %d\x00", finfo.Size()); err != nil {
		_ = zw.Close()
		_ = tmpObj.Close()
		return "", false, err
	}
	written, err := io.Copy(mw, f)
	if err != nil {
		_ = zw.Close()
		_ = tmpObj.Close()
		return "", false, err
	}
	if written != finfo.Size() {
		_ = zw.Close()
		_ = tmpObj.Close()
		return "", false, fmt.Errorf("file size changed while snapshotting %s", fullPath)
	}
	if err := zw.Close(); err != nil {
		_ = tmpObj.Close()
		return "", false, err
	}
	if err := tmpObj.Close(); err != nil {
		return "", false, err
	}

	sha := hex.EncodeToString(h.Sum(nil))
	objDir := filepath.Join(bareDir, "objects", sha[:2])
	objPath := filepath.Join(objDir, sha[2:])
	if _, err := os.Stat(objPath); err == nil {
		return sha, true, nil
	}
	if err := os.MkdirAll(objDir, 0o755); err != nil {
		return "", false, err
	}
	_ = os.Chmod(tmpName, 0o444)
	if err := os.Rename(tmpName, objPath); err != nil {
		if _, statErr := os.Stat(objPath); statErr == nil {
			return sha, true, nil
		}
		return "", false, err
	}
	cleanupTmp = false
	return sha, true, nil
}

func computeGitBlobSHA(fullPath string) (string, os.FileMode, error) {
	linfo, err := os.Lstat(fullPath)
	if err != nil {
		return "", 0, err
	}
	if !linfo.Mode().IsRegular() {
		return "", linfo.Mode(), fmt.Errorf("not a regular file")
	}
	f, err := os.Open(fullPath)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	finfo, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return "", finfo.Mode(), fmt.Errorf("file changed during inspection")
	}
	h := sha1.New()
	if _, err := fmt.Fprintf(h, "blob %d\x00", finfo.Size()); err != nil {
		return "", 0, err
	}
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	if n != finfo.Size() {
		return "", 0, fmt.Errorf("file size changed during inspection")
	}
	return hex.EncodeToString(h.Sum(nil)), finfo.Mode().Perm(), nil
}

func pinThreadBaseRef(ctx context.Context, bareDir, threadID, commitSHA string) error {
	_, err := runGit(ctx, bareDir, "update-ref", threadBaseRefName(threadID), commitSHA)
	return err
}

func getThreadBaseRef(ctx context.Context, bareDir, threadID string) (string, error) {
	out, err := runGit(ctx, bareDir, "rev-parse", "--verify", threadBaseRefName(threadID)+"^{commit}")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

func resolvePinnedBaseRefForWorktree(ctx context.Context, bareDir, wsPath string) (string, error) {
	// Derive thread ID from workspace directory basename (root/<threadID>).
	threadID := filepath.Base(filepath.Clean(wsPath))
	if sha, err := getThreadBaseRef(ctx, bareDir, threadID); err == nil && sha != "" {
		return sha, nil
	}
	if out, err := runGit(ctx, bareDir, "rev-parse", "--verify", localSnapshotLatestRef+"^{commit}"); err == nil {
		return strings.TrimSpace(out), nil
	}
	return "", fmt.Errorf("cannot resolve pinned base ref for %s", wsPath)
}

func runGitEnv(ctx context.Context, dir string, extraEnv []string, stdin []byte, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func checkNoSymlinkPathComponents(rootReal, relSlash string) error {
	cur := filepath.Clean(rootReal)
	parts := strings.Split(relSlash, "/")
	for _, part := range parts {
		cur = filepath.Join(cur, part)
		linfo, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				break
			}
			return err
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("path component %q is a symlink", relSlash)
		}
	}
	return nil
}

func checkNoSymlinkAncestors(rootReal, relSlash string) error {
	parts := strings.Split(relSlash, "/")
	cur := filepath.Clean(rootReal)
	for i := 0; i < len(parts)-1; i++ {
		cur = filepath.Join(cur, parts[i])
		linfo, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("ancestor directory of %q is a symlink", relSlash)
		}
		if !linfo.IsDir() {
			return fmt.Errorf("ancestor path of %q is not a directory", relSlash)
		}
	}
	return nil
}

type rawDiffEntry struct {
	oldMode string
	newMode string
	oldSHA  string
	newSHA  string
	status  string
	path    string
}

func parseRawDiffZ(raw string) ([]rawDiffEntry, error) {
	if raw == "" {
		return nil, nil
	}
	tokens := strings.Split(raw, "\x00")
	var out []rawDiffEntry
	for i := 0; i < len(tokens); {
		meta := tokens[i]
		if meta == "" {
			i++
			continue
		}
		if !strings.HasPrefix(meta, ":") {
			return nil, fmt.Errorf("unexpected git diff --raw record %q", meta)
		}
		fields := strings.Fields(meta[1:])
		if len(fields) < 5 {
			return nil, fmt.Errorf("malformed git diff --raw record %q", meta)
		}
		if i+1 >= len(tokens) {
			return nil, fmt.Errorf("truncated git diff --raw path for %q", meta)
		}
		out = append(out, rawDiffEntry{
			oldMode: fields[0],
			newMode: fields[1],
			oldSHA:  fields[2],
			newSHA:  fields[3],
			status:  fields[4],
			path:    tokens[i+1],
		})
		i += 2
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].path < out[j].path
	})
	return out, nil
}

func (m *Manager) inspectApplyPlan(ctx context.Context, req ApplyLocalChangesRequest) (ApplyLocalChangesResult, string, string, error) {
	wsPath := filepath.Clean(strings.TrimSpace(req.WorkspacePath))
	if wsPath == "" || wsPath == "." {
		return ApplyLocalChangesResult{}, "", "", fmt.Errorf("%w: empty workspace path", ErrNotLocalSnapshotWorkspace)
	}
	meta, commonDir, ok := detectLocalSnapshotRepo(ctx, wsPath)
	if !ok {
		return ApplyLocalChangesResult{}, "", "", ErrNotLocalSnapshotWorkspace
	}
	if !m.isManagedLocalSnapshotCommonDir(commonDir) {
		return ApplyLocalChangesResult{}, "", "", fmt.Errorf("%w: repository %s is outside managed _local_repos", ErrNotLocalSnapshotWorkspace, commonDir)
	}
	sourceReal, err := canonicalLocalSourcePath(meta.SourcePath, m.root)
	if err != nil {
		return ApplyLocalChangesResult{}, "", "", fmt.Errorf("validate source path: %w", err)
	}
	if strings.TrimSpace(req.SourcePath) != "" {
		reqSourceReal, serr := canonicalLocalSourcePath(req.SourcePath, m.root)
		if serr != nil {
			return ApplyLocalChangesResult{}, "", "", fmt.Errorf("validate requested source path: %w", serr)
		}
		if reqSourceReal != sourceReal {
			return ApplyLocalChangesResult{}, "", "", fmt.Errorf("source path mismatch: workspace belongs to %s, got %s", sourceReal, reqSourceReal)
		}
	}

	pinnedBase, pinnedErr := resolvePinnedBaseRefForWorktree(ctx, commonDir, wsPath)
	baseRef := strings.TrimSpace(req.BaseRef)
	if baseRef == "" {
		if pinnedErr != nil {
			return ApplyLocalChangesResult{}, "", "", pinnedErr
		}
		baseRef = pinnedBase
	} else {
		resolved, err := runGit(ctx, commonDir, "rev-parse", "--verify", baseRef+"^{commit}")
		if err != nil {
			return ApplyLocalChangesResult{}, "", "", fmt.Errorf("resolve base_ref %q: %w", baseRef, err)
		}
		baseRef = strings.TrimSpace(resolved)
		if pinnedErr == nil && baseRef != pinnedBase {
			res := ApplyLocalChangesResult{
				Status:     "conflict",
				SourcePath: sourceReal,
				BaseRef:    pinnedBase,
				Reason:     fmt.Sprintf("初始快照基准不匹配：工作区基准为 %s，请求基准为 %s", pinnedBase, baseRef),
			}
			return res, commonDir, sourceReal, nil
		}
	}

	headOut, err := runGit(ctx, wsPath, "rev-parse", "HEAD")
	if err != nil {
		return ApplyLocalChangesResult{}, "", "", fmt.Errorf("resolve workspace HEAD: %w", err)
	}
	headSHA := strings.TrimSpace(headOut)

	dirty, dirtyStatus, err := CheckDirty(ctx, wsPath)
	if err != nil {
		return ApplyLocalChangesResult{}, "", "", fmt.Errorf("check workspace status: %w", err)
	}

	res := ApplyLocalChangesResult{
		SourcePath:  sourceReal,
		BaseRef:     baseRef,
		TargetHead:  headSHA,
		Dirty:       dirty,
		DirtyStatus: dirtyStatus,
	}

	rawDiff, err := runGit(ctx, commonDir, "diff", "--raw", "--no-abbrev", "--no-renames", "-z", baseRef, headSHA)
	if err != nil {
		return ApplyLocalChangesResult{}, "", "", fmt.Errorf("diff snapshot against HEAD: %w", err)
	}
	rawEntries, err := parseRawDiffZ(rawDiff)
	if err != nil {
		return ApplyLocalChangesResult{}, "", "", err
	}

	totalPatchBytes := 0
	var planHash bytes.Buffer
	planHash.WriteString(sourceReal + "\x00" + baseRef + "\x00" + headSHA + "\x00")

	for _, re := range rawEntries {
		entry := LocalChangeEntry{
			Path:   re.path,
			OldSHA: re.oldSHA,
			NewSHA: re.newSHA,
			Mode:   re.newMode,
		}
		if entry.OldSHA == zeroGitSHA {
			entry.OldSHA = ""
		}
		if entry.NewSHA == zeroGitSHA {
			entry.NewSHA = ""
		}

		switch re.status {
		case "A":
			entry.Action = LocalChangeAdd
		case "M":
			entry.Action = LocalChangeModify
		case "D":
			entry.Action = LocalChangeDelete
			entry.Mode = re.oldMode
		case "T":
			entry.Action = LocalChangeModify
			entry.Conflict = true
			if re.newMode == "120000" {
				entry.Reason = "禁止将符号链接应用回源目录"
			} else {
				entry.Reason = "不支持类型变更（例如符号链接与普通文件互换）"
			}
		default:
			entry.Action = LocalChangeModify
			entry.Conflict = true
			entry.Reason = fmt.Sprintf("不支持的变更类型 %q", re.status)
		}

		if !entry.Conflict {
			switch {
			case !isSafeRelativeLocalPath(re.path):
				entry.Conflict = true
				entry.Reason = "路径非法或存在路径逃逸风险"
			case shouldExcludeLocalRelPath(re.path, false):
				entry.Conflict = true
				entry.Reason = "路径属于排除或敏感文件规则，禁止写回源目录"
			case re.newMode == "120000" || re.oldMode == "120000":
				entry.Conflict = true
				entry.Reason = "禁止应用符号链接到源目录"
			case re.newMode == "160000" || re.oldMode == "160000":
				entry.Conflict = true
				entry.Reason = "禁止应用子模块到源目录"
			}
		}

		if !entry.Conflict {
			if err := checkNoSymlinkAncestors(sourceReal, re.path); err != nil {
				entry.Conflict = true
				entry.Reason = "源目录父路径包含符号链接或非目录：" + err.Error()
			} else if _, verr := ValidatePathInWorkspace(sourceReal, re.path); verr != nil {
				entry.Conflict = true
				entry.Reason = "目标路径超出源目录范围：" + verr.Error()
			}
		}

		if !entry.Conflict {
			target := filepath.Join(sourceReal, filepath.FromSlash(re.path))
			linfo, lerr := os.Lstat(target)
			switch entry.Action {
			case LocalChangeAdd:
				if lerr == nil {
					entry.Conflict = true
					if linfo.Mode()&os.ModeSymlink != 0 {
						entry.Reason = "源目录已存在同名符号链接，禁止写入"
					} else {
						entry.Reason = "源目录已存在外部新建的同名文件或目录，禁止覆盖"
					}
				} else if !os.IsNotExist(lerr) {
					entry.Conflict = true
					entry.Reason = "无法检查源目录目标状态：" + lerr.Error()
				}
			case LocalChangeModify:
				if lerr != nil {
					entry.Conflict = true
					if os.IsNotExist(lerr) {
						entry.Reason = "源目录中的文件已被外部删除，禁止覆盖"
					} else {
						entry.Reason = "无法检查源目录目标状态：" + lerr.Error()
					}
				} else if linfo.Mode()&os.ModeSymlink != 0 {
					entry.Conflict = true
					entry.Reason = "源目录中的目标已变为符号链接，禁止写入"
				} else if !linfo.Mode().IsRegular() {
					entry.Conflict = true
					entry.Reason = "源目录中的目标不是普通文件，禁止覆盖"
				} else {
					curSHA, _, serr := computeGitBlobSHA(target)
					if serr != nil {
						entry.Conflict = true
						entry.Reason = "无法校验源目录文件哈希：" + serr.Error()
					} else if curSHA != entry.OldSHA {
						entry.Conflict = true
						entry.Reason = "源目录中的文件已在初始快照后被外部修改，禁止覆盖"
					}
				}
			case LocalChangeDelete:
				if lerr != nil {
					entry.Conflict = true
					if os.IsNotExist(lerr) {
						entry.Reason = "源目录中的文件已被外部删除，请核对后重试"
					} else {
						entry.Reason = "无法检查源目录目标状态：" + lerr.Error()
					}
				} else if linfo.Mode()&os.ModeSymlink != 0 {
					entry.Conflict = true
					entry.Reason = "源目录中的目标已变为符号链接，禁止删除"
				} else if !linfo.Mode().IsRegular() {
					entry.Conflict = true
					entry.Reason = "源目录中的目标不是普通文件，禁止删除"
				} else {
					curSHA, _, serr := computeGitBlobSHA(target)
					if serr != nil {
						entry.Conflict = true
						entry.Reason = "无法校验源目录文件哈希：" + serr.Error()
					} else if curSHA != entry.OldSHA {
						entry.Conflict = true
						entry.Reason = "源目录中的文件已在初始快照后被外部修改，禁止删除"
					}
				}
			}
		}

		if totalPatchBytes < maxApplyPatchBytes && isSafeRelativeLocalPath(re.path) {
			if patch, perr := runGit(ctx, commonDir, "diff", "--no-renames", baseRef, headSHA, "--", re.path); perr == nil && patch != "" {
				if len(patch) > maxFilePatchBytes {
					patch = patch[:maxFilePatchBytes] + "\n... [truncated]"
				}
				if totalPatchBytes+len(patch) > maxApplyPatchBytes {
					rem := maxApplyPatchBytes - totalPatchBytes
					if rem > 0 {
						patch = patch[:rem] + "\n... [truncated]"
					} else {
						patch = ""
					}
				}
				if patch != "" {
					entry.Patch = patch
					totalPatchBytes += len(patch)
				}
			}
		}

		fmt.Fprintf(&planHash, "%s\x00%s\x00%s\x00%s\x00%s\x00%t\n", entry.Path, entry.Action, entry.Mode, entry.OldSHA, entry.NewSHA, entry.Conflict)
		res.Changes = append(res.Changes, entry)
		if entry.Conflict {
			res.Conflicts = append(res.Conflicts, entry)
		}
	}

	sum := sha256.Sum256(planHash.Bytes())
	res.PlanID = hex.EncodeToString(sum[:8])

	switch {
	case res.Dirty:
		res.Status = "conflict"
		res.Reason = "工作区存在未提交改动，请先提交后再预览或应用回源"
	case len(res.Changes) == 0:
		res.Status = "no_changes"
		res.Reason = "当前工作区相对初始快照暂无已提交变更"
	case len(res.Conflicts) > 0:
		res.Status = "conflict"
		res.Reason = fmt.Sprintf("检测到 %d 处冲突或不安全变更，已拒绝覆盖源目录", len(res.Conflicts))
	default:
		res.Status = "preview"
		res.Reason = fmt.Sprintf("预览就绪：共 %d 个文件可安全应用回源", len(res.Changes))
	}
	return res, commonDir, sourceReal, nil
}

// PreviewApplyLocalChanges inspects committed thread changes relative to its fixed initial snapshot
// and checks the source directory for conflicts without modifying anything.
func (m *Manager) PreviewApplyLocalChanges(ctx context.Context, req ApplyLocalChangesRequest) (ApplyLocalChangesResult, error) {
	res, _, _, err := m.inspectApplyPlan(ctx, req)
	return res, err
}

// ApplyLocalChanges applies committed thread changes back to the canonical source directory after
// explicit confirmation (req.Confirm=true), validating against the fixed initial snapshot and rolling
// back all modified/added/deleted files if any step fails.
func (m *Manager) ApplyLocalChanges(ctx context.Context, req ApplyLocalChangesRequest) (ApplyLocalChangesResult, error) {
	defer m.track()()
	if !req.Confirm {
		return ApplyLocalChangesResult{}, ErrApplyConfirmRequired
	}
	wsPath := filepath.Clean(strings.TrimSpace(req.WorkspacePath))
	meta, _, ok := detectLocalSnapshotRepo(ctx, wsPath)
	if !ok {
		return ApplyLocalChangesResult{}, ErrNotLocalSnapshotWorkspace
	}
	sourceKey, err := canonicalLocalSourcePath(meta.SourcePath, m.root)
	if err != nil {
		return ApplyLocalChangesResult{}, err
	}
	unlock := m.lockRepo("localrepo:" + sourceKey)
	defer unlock()

	plan, commonDir, sourceReal, err := m.inspectApplyPlan(ctx, req)
	if err != nil {
		return ApplyLocalChangesResult{}, err
	}
	if req.ExpectedPlanID != "" && plan.PlanID != strings.TrimSpace(req.ExpectedPlanID) {
		plan.Status = "conflict"
		plan.Reason = "预览结果已过期（源目录或工作区状态已变化），请重新预览后再应用"
		return plan, nil
	}
	if plan.Status != "preview" {
		return plan, nil
	}

	backupRoot := m.localRepoBackupRoot(sourceReal)
	if err := os.MkdirAll(backupRoot, 0o700); err != nil {
		plan.Status = "failed"
		plan.Reason = "创建备份目录失败：" + err.Error()
		return plan, nil
	}
	var randBuf [4]byte
	_, _ = rand.Read(randBuf[:])
	backupDir := filepath.Join(backupRoot, fmt.Sprintf("%d-%s", time.Now().UnixNano(), hex.EncodeToString(randBuf[:])))
	if err := os.MkdirAll(backupDir, 0o700); err != nil {
		plan.Status = "failed"
		plan.Reason = "创建备份目录失败：" + err.Error()
		return plan, nil
	}

	type stagedFile struct {
		entry      LocalChangeEntry
		targetPath string
		backupPath string
		origMode   os.FileMode
		newMode    os.FileMode
		newData    []byte
	}

	staged := make([]stagedFile, 0, len(plan.Changes))
	for i, ch := range plan.Changes {
		target := filepath.Join(sourceReal, filepath.FromSlash(ch.Path))
		sf := stagedFile{
			entry:      ch,
			targetPath: target,
			newMode:    gitModeToPerm(ch.Mode),
		}
		if ch.Action == LocalChangeModify || ch.Action == LocalChangeDelete {
			data, err := os.ReadFile(target)
			if err != nil {
				_ = os.RemoveAll(backupDir)
				plan.Status = "failed"
				plan.Reason = fmt.Sprintf("备份原文件 %s 失败：%v", ch.Path, err)
				return plan, nil
			}
			linfo, lerr := os.Lstat(target)
			if lerr != nil || !linfo.Mode().IsRegular() {
				_ = os.RemoveAll(backupDir)
				plan.Status = "failed"
				plan.Reason = fmt.Sprintf("原文件 %s 状态异常，已取消应用", ch.Path)
				return plan, nil
			}
			sf.origMode = linfo.Mode().Perm()
			sf.backupPath = filepath.Join(backupDir, strconv.Itoa(i)+".bak")
			if err := os.WriteFile(sf.backupPath, data, 0o600); err != nil {
				_ = os.RemoveAll(backupDir)
				plan.Status = "failed"
				plan.Reason = fmt.Sprintf("写入备份 %s 失败：%v", ch.Path, err)
				return plan, nil
			}
		}
		if ch.Action == LocalChangeAdd || ch.Action == LocalChangeModify {
			blobData, err := readGitBlobBytes(ctx, commonDir, ch.NewSHA)
			if err != nil {
				_ = os.RemoveAll(backupDir)
				plan.Status = "failed"
				plan.Reason = fmt.Sprintf("读取新文件 %s 内容失败：%v", ch.Path, err)
				return plan, nil
			}
			sf.newData = blobData
		}
		staged = append(staged, sf)
	}

	var applied []stagedFile
	var createdDirs []string
	mkdirTracked := func(dir string) error {
		var toCreate []string
		cur := filepath.Clean(dir)
		rootClean := filepath.Clean(sourceReal)
		for cur != rootClean {
			if _, err := os.Lstat(cur); err == nil {
				break
			} else if !os.IsNotExist(err) {
				return err
			}
			toCreate = append(toCreate, cur)
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
		for i := len(toCreate) - 1; i >= 0; i-- {
			if err := os.Mkdir(toCreate[i], 0o755); err != nil {
				return err
			}
			createdDirs = append(createdDirs, toCreate[i])
		}
		return nil
	}

	rollback := func() []string {
		var errs []string
		for i := len(applied) - 1; i >= 0; i-- {
			sf := applied[i]
			switch sf.entry.Action {
			case LocalChangeAdd:
				if err := os.Remove(sf.targetPath); err != nil && !os.IsNotExist(err) {
					errs = append(errs, fmt.Sprintf("remove %s: %v", sf.entry.Path, err))
				}
			case LocalChangeModify, LocalChangeDelete:
				origData, err := os.ReadFile(sf.backupPath)
				if err != nil {
					errs = append(errs, fmt.Sprintf("read backup %s: %v", sf.entry.Path, err))
					continue
				}
				if err := atomicReplaceRegularFile(sf.targetPath, origData, sf.origMode); err != nil {
					errs = append(errs, fmt.Sprintf("restore %s: %v", sf.entry.Path, err))
				}
			}
		}
		for i := len(createdDirs) - 1; i >= 0; i-- {
			_ = os.Remove(createdDirs[i]) // only removes if empty
		}
		return errs
	}

	for _, sf := range staged {
		if m.beforeApplyWrite != nil {
			if err := m.beforeApplyWrite(sf.entry.Path); err != nil {
				rbErrs := rollback()
				return buildRollbackFailureResult(plan, backupDir, sf.entry.Path, err, rbErrs), nil
			}
		}
		if err := checkNoSymlinkAncestors(sourceReal, sf.entry.Path); err != nil {
			rbErrs := rollback()
			return buildRollbackFailureResult(plan, backupDir, sf.entry.Path, err, rbErrs), nil
		}
		switch sf.entry.Action {
		case LocalChangeAdd:
			if err := mkdirTracked(filepath.Dir(sf.targetPath)); err != nil {
				rbErrs := rollback()
				return buildRollbackFailureResult(plan, backupDir, sf.entry.Path, err, rbErrs), nil
			}
			if err := atomicCreateNewRegularFile(sf.targetPath, sf.newData, sf.newMode); err != nil {
				rbErrs := rollback()
				return buildRollbackFailureResult(plan, backupDir, sf.entry.Path, err, rbErrs), nil
			}
		case LocalChangeModify:
			// Re-check right before replacing to narrow TOCTOU window.
			curSHA, _, err := computeGitBlobSHA(sf.targetPath)
			if err != nil || curSHA != sf.entry.OldSHA {
				if err == nil {
					err = fmt.Errorf("source file changed concurrently before write")
				}
				rbErrs := rollback()
				return buildRollbackFailureResult(plan, backupDir, sf.entry.Path, err, rbErrs), nil
			}
			if err := atomicReplaceRegularFile(sf.targetPath, sf.newData, sf.newMode); err != nil {
				rbErrs := rollback()
				return buildRollbackFailureResult(plan, backupDir, sf.entry.Path, err, rbErrs), nil
			}
		case LocalChangeDelete:
			curSHA, _, err := computeGitBlobSHA(sf.targetPath)
			if err != nil || curSHA != sf.entry.OldSHA {
				if err == nil {
					err = fmt.Errorf("source file changed concurrently before delete")
				}
				rbErrs := rollback()
				return buildRollbackFailureResult(plan, backupDir, sf.entry.Path, err, rbErrs), nil
			}
			if err := os.Remove(sf.targetPath); err != nil {
				rbErrs := rollback()
				return buildRollbackFailureResult(plan, backupDir, sf.entry.Path, err, rbErrs), nil
			}
		}
		applied = append(applied, sf)
	}

	_ = os.RemoveAll(backupDir)
	plan.Status = "applied"
	plan.AppliedCount = len(applied)
	plan.Reason = fmt.Sprintf("已成功应用 %d 个文件的变更回源目录", len(applied))
	return plan, nil
}

func buildRollbackFailureResult(plan ApplyLocalChangesResult, backupDir, relPath string, applyErr error, rbErrs []string) ApplyLocalChangesResult {
	plan.Status = "failed"
	if len(rbErrs) > 0 {
		plan.BackupDir = backupDir
		plan.Reason = fmt.Sprintf("应用 %s 失败（%v），且部分回滚失败（%s）；原始备份保留于 %s", relPath, applyErr, strings.Join(rbErrs, "; "), backupDir)
		return plan
	}
	_ = os.RemoveAll(backupDir)
	plan.Reason = fmt.Sprintf("应用 %s 失败（%v），已完整回滚所有变更保护原数据", relPath, applyErr)
	return plan
}

func gitModeToPerm(mode string) os.FileMode {
	if mode == "100755" {
		return 0o755
	}
	return 0o644
}

func readGitBlobBytes(ctx context.Context, bareDir, blobSHA string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", "cat-file", "blob", blobSHA)
	cmd.Dir = bareDir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git cat-file blob %s: %w (%s)", blobSHA, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func atomicCreateNewRegularFile(targetPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(targetPath)
	tmp, err := os.CreateTemp(dir, ".cordloom-apply-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	// os.Link is atomic and fails if targetPath already exists (never overwrites).
	if err := os.Link(tmpName, targetPath); err != nil {
		return err
	}
	return nil
}

func atomicReplaceRegularFile(targetPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(targetPath)
	tmp, err := os.CreateTemp(dir, ".cordloom-apply-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, targetPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}
