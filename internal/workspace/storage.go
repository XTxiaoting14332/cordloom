package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Storage categories are mutually exclusive across all files scanned under
// Manager.root so category totals always reconcile to the global snapshot.
const (
	StorageCategoryWorktreeFiles   = "worktree_files"
	StorageCategoryIndependentDeps = "independent_deps"
	StorageCategorySharedLinks     = "shared_links"
	StorageCategoryGitObjects      = "git_objects"
	StorageCategoryDAGTemp         = "dag_temp"
	StorageCategoryOther           = "other"
)

// Managed workspace kinds discovered under Manager.root.
const (
	StorageWorkspaceThread = "thread_worktree"
	StorageWorkspaceEmpty  = "empty"
	StorageWorkspaceDAG    = "dag_task"
	StorageWorkspaceMerge  = "dag_merge"
)

// Reason codes for candidate evaluation, validation errors, and cleanup results.
const (
	StorageReasonEligible           = "eligible"
	StorageReasonOutsideRoot        = "outside_managed_root"
	StorageReasonNotManagedWorktree = "not_managed_worktree"
	StorageReasonProtectedPath      = "protected_path"
	StorageReasonSymlink            = "is_symlink"
	StorageReasonNotDirectory       = "not_directory"
	StorageReasonNotFound           = "not_found"
	StorageReasonUnsupportedDepDir  = "unsupported_dep_dir"
	StorageReasonDepDepthExceeded   = "dep_depth_exceeded"
	StorageReasonSharedTarget       = "is_shared_target"
	StorageReasonNotRebuildable     = "not_confirmed_rebuildable"
	StorageReasonWorkspaceDirty     = "workspace_dirty"
	StorageReasonNotGitIgnored      = "not_git_ignored"
	StorageReasonHasTrackedFiles    = "has_tracked_files"
	StorageReasonHasUnignoredFiles  = "has_unignored_files"
	StorageReasonGitCheckFailed     = "git_check_failed"
	StorageReasonStateChanged       = "candidate_state_changed"
	StorageReasonIdentityMismatch   = "candidate_identity_mismatch"
	StorageReasonPermissionDenied   = "permission_denied"
	StorageReasonRemoveFailed       = "remove_failed"
	StorageReasonScanError          = "scan_error"
	StorageReasonDuplicateTarget    = "duplicate_target"
)

// Item statuses in CleanupResult.
const (
	StorageCleanStatusRemoved = "removed"
	StorageCleanStatusSkipped = "skipped"
	StorageCleanStatusFailed  = "failed"
)

// StorageCleanupPhase identifies the current conservative cleanup ruleset.
// Phase 1 only allows removing confirmed rebuildable, Git-ignored, untracked
// independent dependency directories inside clean managed Git worktrees.
const StorageCleanupPhase = 1

var allStorageCategories = []string{
	StorageCategoryWorktreeFiles,
	StorageCategoryIndependentDeps,
	StorageCategorySharedLinks,
	StorageCategoryGitObjects,
	StorageCategoryDAGTemp,
	StorageCategoryOther,
}

var pythonRebuildManifests = []string{
	"pyproject.toml",
	"requirements.txt",
	"requirements-dev.txt",
	"Pipfile",
	"poetry.lock",
	"uv.lock",
	"setup.py",
	"setup.cfg",
	"environment.yml",
	"environment.yaml",
}

// StorageAccounting explicitly declares how sizes, hardlinks, symlinks,
// shared targets, and cleanup candidates are measured.
type StorageAccounting struct {
	SizeBasis              string   `json:"size_basis"` // "allocated_bytes" | "logical_bytes"
	AllocatedSupported     bool     `json:"allocated_supported"`
	HardlinkDedupSupported bool     `json:"hardlink_dedup_supported"`
	HardlinkDedupPolicy    string   `json:"hardlink_dedup_policy"`
	SharedTargetPolicy     string   `json:"shared_target_policy"`
	SymlinkPolicy          string   `json:"symlink_policy"`
	CleanupPhase           int      `json:"cleanup_phase"`
	AllowedDepDirs         []string `json:"allowed_dep_dirs"`
	MaxDepDepth            int      `json:"max_dep_depth"`
}

// StorageSpaceSnapshot records point-in-time usage under Manager.root and
// optional filesystem-level space counters.
type StorageSpaceSnapshot struct {
	CapturedAt         time.Time `json:"captured_at"`
	TotalLogicalBytes  int64     `json:"total_logical_bytes"`
	TotalAllocated     int64     `json:"total_allocated_bytes"`
	TotalFiles         int64     `json:"total_files"`
	UniqueFiles        int64     `json:"unique_files"`
	HardlinkDedupCount int64     `json:"hardlink_dedup_count"`
	HardlinkDedupBytes int64     `json:"hardlink_dedup_bytes"`
	HardlinkDedupAlloc int64     `json:"hardlink_dedup_allocated_bytes"`
	DiskSupported      bool      `json:"disk_supported"`
	DiskTotalBytes     uint64    `json:"disk_total_bytes,omitempty"`
	DiskFreeBytes      uint64    `json:"disk_free_bytes,omitempty"`
	DiskAvailBytes     uint64    `json:"disk_avail_bytes,omitempty"`
}

// StorageCategoryUsage summarizes one storage category.
type StorageCategoryUsage struct {
	Category       string `json:"category"`
	LogicalBytes   int64  `json:"logical_bytes"`
	AllocatedBytes int64  `json:"allocated_bytes"`
	FileCount      int64  `json:"file_count"`
	UniqueFiles    int64  `json:"unique_files"`
	DirCount       int64  `json:"dir_count"`
	SymlinkCount   int64  `json:"symlink_count"`
}

// SharedTargetInfo describes a unique target referenced by one or more
// symlinks under managed workspaces. Shared targets are never summed into
// managed totals.
type SharedTargetInfo struct {
	TargetPath     string   `json:"target_path"`
	ResolvedPath   string   `json:"resolved_path,omitempty"`
	InManagedRoot  bool     `json:"in_managed_root"`
	Broken         bool     `json:"broken"`
	RefCount       int      `json:"ref_count"`
	Referrers      []string `json:"referrers"`
	SizeMeasured   bool     `json:"size_measured"`
	LogicalBytes   int64    `json:"logical_bytes,omitempty"`
	AllocatedBytes int64    `json:"allocated_bytes,omitempty"`
	UniqueFiles    int64    `json:"unique_files,omitempty"`
	MeasureError   string   `json:"measure_error,omitempty"`
}

// WorkspaceStorageEntry summarizes a single managed workspace under Manager.root.
type WorkspaceStorageEntry struct {
	Path              string                          `json:"path"`
	RelPath           string                          `json:"rel_path"`
	Kind              string                          `json:"kind"`
	IsManagedWorktree bool                            `json:"is_managed_worktree"`
	IsLocalSnapshot   bool                            `json:"is_local_snapshot,omitempty"`
	SourcePath        string                          `json:"source_path,omitempty"`
	Branch            string                          `json:"branch,omitempty"`
	RepoCommonDir     string                          `json:"repo_common_dir,omitempty"`
	Dirty             bool                            `json:"dirty"`
	DirtyCheckError   string                          `json:"dirty_check_error,omitempty"`
	LogicalBytes      int64                           `json:"logical_bytes"`
	AllocatedBytes    int64                           `json:"allocated_bytes"`
	AttachmentsBytes  int64                           `json:"attachments_bytes"`
	AttachmentsAlloc  int64                           `json:"attachments_allocated_bytes"`
	AttachmentsFiles  int64                           `json:"attachments_files"`
	Categories        map[string]StorageCategoryUsage `json:"categories"`
	Errors            []StorageError                  `json:"errors,omitempty"`
}

// StorageError captures a non-fatal per-path error during inspection, preview,
// or cleanup.
type StorageError struct {
	Path    string `json:"path,omitempty"`
	RelPath string `json:"rel_path,omitempty"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// StorageStatsRequest configures InspectStorage.
type StorageStatsRequest struct {
	// IncludeSharedTargetSizes opts into measuring each unique shared target
	// once without following nested symlinks and without adding it to totals.
	IncludeSharedTargetSizes bool `json:"include_shared_target_sizes,omitempty"`
	// IncludeCandidates also evaluates Phase 1 cleanup eligibility.
	IncludeCandidates bool `json:"include_candidates,omitempty"`
	// Workspaces optionally filters detailed workspace output and candidates.
	// Root Snapshot, Categories, and cross-workspace shared-target detection
	// always cover all managed workspaces under Manager.root.
	Workspaces []string `json:"workspaces,omitempty"`
}

// StorageReport is the result of InspectStorage.
type StorageReport struct {
	Root               string                          `json:"root"`
	Accounting         StorageAccounting               `json:"accounting"`
	Snapshot           StorageSpaceSnapshot            `json:"snapshot"`
	Categories         map[string]StorageCategoryUsage `json:"categories"`
	Workspaces         []WorkspaceStorageEntry         `json:"workspaces"`
	SharedTargets      []SharedTargetInfo              `json:"shared_targets"`
	CleanupCandidates  []DepCleanupCandidate           `json:"cleanup_candidates,omitempty"`
	AttachmentsBytes   int64                           `json:"attachments_bytes"`
	AttachmentsAlloc   int64                           `json:"attachments_allocated_bytes"`
	AttachmentsFiles   int64                           `json:"attachments_files"`
	ReclaimableLogical int64                           `json:"reclaimable_logical_bytes"`
	ReclaimableAlloc   int64                           `json:"reclaimable_allocated_bytes"`
	Errors             []StorageError                  `json:"errors,omitempty"`
}

// DepCleanupTarget identifies one candidate dependency directory relative to
// Manager.root.
type DepCleanupTarget struct {
	WorkspaceRelPath    string `json:"workspace_rel_path"`
	DepRelPath          string `json:"dep_rel_path"`
	ExpectedFingerprint string `json:"expected_fingerprint,omitempty"`
}

// DepCleanupCandidate describes a dependency directory discovered under a
// managed workspace along with its Phase 1 eligibility verdict.
type DepCleanupCandidate struct {
	ID                string `json:"id"`
	Fingerprint       string `json:"fingerprint"`
	WorkspacePath     string `json:"workspace_path"`
	WorkspaceRelPath  string `json:"workspace_rel_path"`
	WorkspaceKind     string `json:"workspace_kind"`
	DepPath           string `json:"dep_path"`
	DepRelPath        string `json:"dep_rel_path"`
	DepName           string `json:"dep_name"`
	Depth             int    `json:"depth"`
	RepoCommonDir     string `json:"repo_common_dir,omitempty"`
	Branch            string `json:"branch,omitempty"`
	RebuildManifest   string `json:"rebuild_manifest,omitempty"`
	IsSymlink         bool   `json:"is_symlink"`
	SharedTargetRef   bool   `json:"shared_target_ref"`
	WorkspaceDirty    bool   `json:"workspace_dirty"`
	GitIgnored        bool   `json:"git_ignored"`
	HasTrackedFiles   bool   `json:"has_tracked_files"`
	HasUnignoredFiles bool   `json:"has_unignored_files"`
	Eligible          bool   `json:"eligible"`
	ReasonCode        string `json:"reason_code"`
	Reason            string `json:"reason,omitempty"`
	LogicalBytes      int64  `json:"logical_bytes"`
	AllocatedBytes    int64  `json:"allocated_bytes"`
	FileCount         int64  `json:"file_count"`
	UniqueFiles       int64  `json:"unique_files"`
}

// DepCleanupPreviewRequest configures PreviewDepCleanup.
type DepCleanupPreviewRequest struct {
	Workspaces []string           `json:"workspaces,omitempty"`
	Targets    []DepCleanupTarget `json:"targets,omitempty"`
}

// CleanupPreview reports candidates and reclaimable bytes without mutating disk.
type CleanupPreview struct {
	Root               string                `json:"root"`
	Accounting         StorageAccounting     `json:"accounting"`
	Snapshot           StorageSpaceSnapshot  `json:"snapshot"`
	Candidates         []DepCleanupCandidate `json:"candidates"`
	EligibleCount      int                   `json:"eligible_count"`
	SkippedCount       int                   `json:"skipped_count"`
	ReclaimableLogical int64                 `json:"reclaimable_logical_bytes"`
	ReclaimableAlloc   int64                 `json:"reclaimable_allocated_bytes"`
	Errors             []StorageError        `json:"errors,omitempty"`
}

// DepCleanupRequest configures CleanDeps.
type DepCleanupRequest struct {
	Targets            []DepCleanupTarget `json:"targets,omitempty"`
	AllEligible        bool               `json:"all_eligible,omitempty"`
	Workspaces         []string           `json:"workspaces,omitempty"`
	DryRun             bool               `json:"dry_run,omitempty"`
	RequireFingerprint bool               `json:"require_fingerprint,omitempty"`
}

// DepCleanupItemResult reports the outcome for a single candidate.
type DepCleanupItemResult struct {
	ID               string `json:"id"`
	WorkspacePath    string `json:"workspace_path"`
	WorkspaceRelPath string `json:"workspace_rel_path"`
	DepPath          string `json:"dep_path"`
	DepRelPath       string `json:"dep_rel_path"`
	Status           string `json:"status"`
	ReasonCode       string `json:"reason_code"`
	Reason           string `json:"reason,omitempty"`
	LogicalBytes     int64  `json:"logical_bytes"`
	AllocatedBytes   int64  `json:"allocated_bytes"`
	FileCount        int64  `json:"file_count"`
	Error            string `json:"error,omitempty"`
}

// CleanupResult reports before/after space evidence and per-candidate outcomes.
type CleanupResult struct {
	Root                   string                 `json:"root"`
	DryRun                 bool                   `json:"dry_run"`
	Accounting             StorageAccounting      `json:"accounting"`
	Before                 StorageSpaceSnapshot   `json:"before"`
	After                  StorageSpaceSnapshot   `json:"after"`
	RemovedCount           int                    `json:"removed_count"`
	SkippedCount           int                    `json:"skipped_count"`
	FailedCount            int                    `json:"failed_count"`
	RemovedLogicalBytes    int64                  `json:"removed_logical_bytes"`
	RemovedAllocatedBytes  int64                  `json:"removed_allocated_bytes"`
	MeasuredLogicalDelta   int64                  `json:"measured_logical_delta"`
	MeasuredAllocatedDelta int64                  `json:"measured_allocated_delta"`
	DiskAvailDeltaBytes    int64                  `json:"disk_avail_delta_bytes,omitempty"`
	Items                  []DepCleanupItemResult `json:"items"`
	Errors                 []StorageError         `json:"errors,omitempty"`
}

func defaultStorageAccounting() StorageAccounting {
	allocSupported, hardlinkSupported := storagePlatformAccounting()
	sizeBasis := "logical_bytes"
	if allocSupported {
		sizeBasis = "allocated_bytes"
	}
	hardlinkPolicy := "unsupported"
	if hardlinkSupported {
		hardlinkPolicy = "first_seen_global_dev_ino"
	}
	names := make([]string, 0, len(sharedDepDirNames))
	for name := range sharedDepDirNames {
		names = append(names, name)
	}
	sort.Strings(names)
	return StorageAccounting{
		SizeBasis:              sizeBasis,
		AllocatedSupported:     allocSupported,
		HardlinkDedupSupported: hardlinkSupported,
		HardlinkDedupPolicy:    hardlinkPolicy,
		SharedTargetPolicy:     "excluded_from_total_deduped_by_real_path",
		SymlinkPolicy:          "never_follow_link_metadata_only",
		CleanupPhase:           StorageCleanupPhase,
		AllowedDepDirs:         names,
		MaxDepDepth:            maxSharedDepDepth,
	}
}

func newCategoryMap() map[string]StorageCategoryUsage {
	m := make(map[string]StorageCategoryUsage, len(allStorageCategories))
	for _, cat := range allStorageCategories {
		m[cat] = StorageCategoryUsage{Category: cat}
	}
	return m
}

// InspectStorage computes a deduplicated storage report for Manager.root.
// It is read-only and never follows symlinks into totals.
func (m *Manager) InspectStorage(ctx context.Context, req StorageStatsRequest) (*StorageReport, error) {
	if m == nil || strings.TrimSpace(m.root) == "" {
		return nil, fmt.Errorf("workspace root is not configured")
	}
	rootReal, exists, err := resolveManagedRoot(m.root)
	if err != nil {
		return nil, err
	}
	report := &StorageReport{
		Root:       rootReal,
		Accounting: defaultStorageAccounting(),
		Categories: newCategoryMap(),
	}
	if !exists {
		report.Snapshot = StorageSpaceSnapshot{CapturedAt: time.Now()}
		return report, nil
	}

	filterSet, filterErrs := m.resolveWorkspaceFilter(rootReal, req.Workspaces)
	report.Errors = append(report.Errors, filterErrs...)

	scan := m.scanStorage(ctx, rootReal)
	report.Snapshot = scan.snapshot
	report.Categories = scan.categories
	report.AttachmentsBytes = scan.attachmentsBytes
	report.AttachmentsAlloc = scan.attachmentsAlloc
	report.AttachmentsFiles = scan.attachmentsFiles
	report.Errors = append(report.Errors, scan.errors...)
	report.SharedTargets = buildSharedTargets(ctx, rootReal, scan.sharedRefs, req.IncludeSharedTargetSizes)

	for _, ws := range scan.workspaces {
		if filterSet != nil {
			if _, ok := filterSet[ws.relPath]; !ok {
				continue
			}
		}
		report.Workspaces = append(report.Workspaces, ws.entry)
		if req.IncludeCandidates {
			cands, cerrs := m.evaluateWorkspaceCandidates(ctx, rootReal, ws, scan.symlinkScan())
			report.Errors = appendUniqueStorageErrors(report.Errors, cerrs...)
			for _, c := range cands {
				report.CleanupCandidates = append(report.CleanupCandidates, c)
				if c.Eligible {
					report.ReclaimableLogical += c.LogicalBytes
					report.ReclaimableAlloc += c.AllocatedBytes
				}
			}
		}
	}
	return report, nil
}

// PreviewDepCleanup validates Phase 1 cleanup candidates without removing anything.
func (m *Manager) PreviewDepCleanup(ctx context.Context, req DepCleanupPreviewRequest) (*CleanupPreview, error) {
	if m == nil || strings.TrimSpace(m.root) == "" {
		return nil, fmt.Errorf("workspace root is not configured")
	}
	rootReal, exists, err := resolveManagedRoot(m.root)
	if err != nil {
		return nil, err
	}
	preview := &CleanupPreview{
		Root:       rootReal,
		Accounting: defaultStorageAccounting(),
	}
	if !exists {
		preview.Snapshot = StorageSpaceSnapshot{CapturedAt: time.Now()}
		for _, t := range req.Targets {
			c := rejectedCandidate(t.WorkspaceRelPath, t.DepRelPath, StorageReasonNotFound, "workspace root does not exist")
			preview.Candidates = append(preview.Candidates, c)
			preview.SkippedCount++
		}
		return preview, nil
	}

	scan := m.scanStorage(ctx, rootReal)
	preview.Snapshot = scan.snapshot
	preview.Errors = append(preview.Errors, scan.errors...)

	if len(req.Targets) > 0 {
		for _, t := range req.Targets {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			c := m.evaluateExplicitTarget(ctx, rootReal, t, scan.symlinkScan())
			preview.Candidates = append(preview.Candidates, c)
			if c.Eligible {
				preview.EligibleCount++
				preview.ReclaimableLogical += c.LogicalBytes
				preview.ReclaimableAlloc += c.AllocatedBytes
			} else {
				preview.SkippedCount++
				preview.Errors = appendUniqueStorageErrors(preview.Errors, StorageError{
					Path:    c.DepPath,
					RelPath: joinRelDisplay(c.WorkspaceRelPath, c.DepRelPath),
					Code:    c.ReasonCode,
					Message: c.Reason,
				})
			}
		}
		return preview, nil
	}

	filterSet, filterErrs := m.resolveWorkspaceFilter(rootReal, req.Workspaces)
	preview.Errors = append(preview.Errors, filterErrs...)

	for _, ws := range scan.workspaces {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if filterSet != nil {
			if _, ok := filterSet[ws.relPath]; !ok {
				continue
			}
		}
		cands, cerrs := m.evaluateWorkspaceCandidates(ctx, rootReal, ws, scan.symlinkScan())
		preview.Errors = appendUniqueStorageErrors(preview.Errors, cerrs...)
		for _, c := range cands {
			preview.Candidates = append(preview.Candidates, c)
			if c.Eligible {
				preview.EligibleCount++
				preview.ReclaimableLogical += c.LogicalBytes
				preview.ReclaimableAlloc += c.AllocatedBytes
			} else {
				preview.SkippedCount++
			}
		}
	}
	return preview, nil
}

// CleanDeps re-validates every requested candidate under per-workspace locks,
// removes only eligible Phase 1 independent dependency directories without
// following symlinks, and returns before/after space evidence and item results.
func (m *Manager) CleanDeps(ctx context.Context, req DepCleanupRequest) (*CleanupResult, error) {
	return m.cleanDepsWithHook(ctx, req, nil)
}

func (m *Manager) cleanDepsWithHook(ctx context.Context, req DepCleanupRequest, beforeRemove func(DepCleanupCandidate)) (*CleanupResult, error) {
	if m == nil || strings.TrimSpace(m.root) == "" {
		return nil, fmt.Errorf("workspace root is not configured")
	}
	if len(req.Targets) == 0 && !req.AllEligible {
		return nil, fmt.Errorf("dep cleanup requires targets or all_eligible")
	}
	if !req.DryRun {
		defer m.track()()
	}

	rootReal, exists, err := resolveManagedRoot(m.root)
	if err != nil {
		return nil, err
	}
	res := &CleanupResult{
		Root:       rootReal,
		DryRun:     req.DryRun,
		Accounting: defaultStorageAccounting(),
	}
	if !exists {
		now := StorageSpaceSnapshot{CapturedAt: time.Now()}
		res.Before = now
		res.After = now
		for _, t := range req.Targets {
			res.Items = append(res.Items, DepCleanupItemResult{
				ID:               candidateID(t.WorkspaceRelPath, t.DepRelPath),
				WorkspaceRelPath: t.WorkspaceRelPath,
				DepRelPath:       t.DepRelPath,
				Status:           StorageCleanStatusSkipped,
				ReasonCode:       StorageReasonNotFound,
				Reason:           "workspace root does not exist",
			})
			res.SkippedCount++
		}
		return res, nil
	}

	// Phase A: discover candidate list and capture Before snapshot.
	beforeScan := m.scanStorage(ctx, rootReal)
	res.Before = beforeScan.snapshot
	res.Errors = append(res.Errors, beforeScan.errors...)

	var targets []DepCleanupTarget
	if len(req.Targets) > 0 {
		targets = append(targets, req.Targets...)
	} else {
		filterSet, filterErrs := m.resolveWorkspaceFilter(rootReal, req.Workspaces)
		res.Errors = append(res.Errors, filterErrs...)
		for _, ws := range beforeScan.workspaces {
			if filterSet != nil {
				if _, ok := filterSet[ws.relPath]; !ok {
					continue
				}
			}
			for _, depRel := range ws.depRels {
				targets = append(targets, DepCleanupTarget{
					WorkspaceRelPath: ws.relPath,
					DepRelPath:       depRel,
				})
			}
		}
	}

	// Deduplicate targets and collect managed workspace lock keys in sorted
	// order to guarantee deadlock-free serialization with Prepare/Cleanup and
	// concurrent CleanDeps calls.
	type indexedTarget struct {
		target    DepCleanupTarget
		wsLockKey string
		validKey  bool
		dup       bool
	}
	seenTargets := make(map[string]struct{}, len(targets))
	wsLockSet := make(map[string]struct{})
	planned := make([]indexedTarget, 0, len(targets))
	for _, t := range targets {
		wsRel, wsErr := normalizeRelativeManagedPath(t.WorkspaceRelPath)
		depRel, depErr := normalizeRelativeManagedPath(t.DepRelPath)
		key := t.WorkspaceRelPath + "\x00" + t.DepRelPath
		if wsErr == nil && depErr == nil {
			key = wsRel + "\x00" + depRel
		}
		if _, dup := seenTargets[key]; dup {
			planned = append(planned, indexedTarget{target: t, dup: true})
			continue
		}
		seenTargets[key] = struct{}{}
		it := indexedTarget{target: t}
		if wsErr == nil {
			if _, ok := classifyManagedWorkspaceRel(wsRel); ok {
				wsAbs := filepath.Clean(filepath.Join(m.root, filepath.FromSlash(wsRel)))
				it.wsLockKey = wsAbs
				it.validKey = true
				wsLockSet[wsAbs] = struct{}{}
			}
		}
		planned = append(planned, it)
	}

	lockKeys := make([]string, 0, len(wsLockSet))
	for k := range wsLockSet {
		lockKeys = append(lockKeys, k)
	}
	sort.Strings(lockKeys)
	for _, k := range lockKeys {
		unlock := m.lockPath(k)
		defer unlock()
	}

	// Re-scan shared target references once under locks so a concurrent symlink
	// creation cannot trick us into deleting a newly shared dependency dir.
	symlinkScan := m.collectSymlinkRefs(ctx, rootReal)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	res.Errors = appendUniqueStorageErrors(res.Errors, symlinkScan.errors...)
	explicitTargets := len(req.Targets) > 0

	for _, it := range planned {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t := it.target
		if it.dup {
			res.Items = append(res.Items, DepCleanupItemResult{
				ID:               candidateID(t.WorkspaceRelPath, t.DepRelPath),
				WorkspaceRelPath: t.WorkspaceRelPath,
				DepRelPath:       t.DepRelPath,
				Status:           StorageCleanStatusSkipped,
				ReasonCode:       StorageReasonDuplicateTarget,
				Reason:           "duplicate target in request",
			})
			res.SkippedCount++
			continue
		}

		eval := m.evaluateExplicitTargetWithIdentity(ctx, rootReal, t, symlinkScan)
		cand := eval.candidate
		item := DepCleanupItemResult{
			ID:               cand.ID,
			WorkspacePath:    cand.WorkspacePath,
			WorkspaceRelPath: cand.WorkspaceRelPath,
			DepPath:          cand.DepPath,
			DepRelPath:       cand.DepRelPath,
			ReasonCode:       cand.ReasonCode,
			Reason:           cand.Reason,
			LogicalBytes:     cand.LogicalBytes,
			AllocatedBytes:   cand.AllocatedBytes,
			FileCount:        cand.FileCount,
		}
		if !cand.Eligible {
			item.Status = StorageCleanStatusSkipped
			res.SkippedCount++
			res.Items = append(res.Items, item)
			if explicitTargets || cand.ReasonCode == StorageReasonGitCheckFailed || cand.ReasonCode == StorageReasonScanError {
				res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
					Path:    cand.DepPath,
					RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
					Code:    cand.ReasonCode,
					Message: cand.Reason,
				})
			}
			continue
		}

		expectedFP := strings.TrimSpace(t.ExpectedFingerprint)
		if req.RequireFingerprint && expectedFP == "" {
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = StorageReasonStateChanged
			item.Reason = "expected_fingerprint is required"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = append(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    item.ReasonCode,
				Message: item.Reason,
			})
			continue
		}
		if expectedFP != "" && expectedFP != cand.Fingerprint {
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = StorageReasonStateChanged
			item.Reason = "candidate state changed since preview"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = append(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    item.ReasonCode,
				Message: item.Reason,
			})
			continue
		}

		if req.DryRun {
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = StorageReasonEligible
			item.Reason = "dry_run: validated eligible, not removed"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			continue
		}

		if beforeRemove != nil {
			beforeRemove(cand)
		}

		// Re-verify no symlinks exist along rootReal -> wsPath and directly
		// compare workspace directory identity against evaluation identity.
		wsPathInfo, wsPathKey, wsPathHasKey, wsVerifyErr := verifyNoSymlinkSegments(rootReal, filepath.FromSlash(cand.WorkspaceRelPath))
		if wsVerifyErr != nil {
			code := classifyVerifyErrCode(wsVerifyErr)
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = code
			item.Reason = wsVerifyErr.Error()
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.WorkspacePath,
				RelPath: cand.WorkspaceRelPath,
				Code:    code,
				Message: wsVerifyErr.Error(),
			})
			continue
		}
		if !sameDirIdentity(eval.wsInfo, eval.wsKey, eval.wsHasKey, wsPathInfo, wsPathKey, wsPathHasKey) {
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = StorageReasonIdentityMismatch
			item.Reason = "workspace directory identity changed since evaluation"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.WorkspacePath,
				RelPath: cand.WorkspaceRelPath,
				Code:    item.ReasonCode,
				Message: item.Reason,
			})
			continue
		}

		// Open workspace root and confirm its actual directory identity matches
		// the identity captured during evaluation, then re-verify no symlink
		// exists anywhere along workspace -> depPath via os.OpenRoot.
		wsRoot, openErr := os.OpenRoot(cand.WorkspacePath)
		if openErr != nil {
			item.Status = StorageCleanStatusFailed
			item.ReasonCode = classifyRemoveErrCode(openErr)
			item.Reason = "open workspace root failed"
			item.Error = openErr.Error()
			res.FailedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    item.ReasonCode,
				Message: item.Error,
			})
			continue
		}
		openedWSInfo, openStatErr := wsRoot.Stat(".")
		if openStatErr != nil {
			_ = wsRoot.Close()
			code := classifyVerifyErrCode(openStatErr)
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = code
			item.Reason = openStatErr.Error()
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.WorkspacePath,
				RelPath: cand.WorkspaceRelPath,
				Code:    code,
				Message: openStatErr.Error(),
			})
			continue
		}
		openedWSKey, openedWSHasKey, _, _ := storageFileStats(openedWSInfo)
		if !sameDirIdentity(eval.wsInfo, eval.wsKey, eval.wsHasKey, openedWSInfo, openedWSKey, openedWSHasKey) {
			_ = wsRoot.Close()
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = StorageReasonIdentityMismatch
			item.Reason = "workspace directory identity changed before removal"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.WorkspacePath,
				RelPath: cand.WorkspaceRelPath,
				Code:    item.ReasonCode,
				Message: item.Reason,
			})
			continue
		}

		depOSRel := filepath.FromSlash(cand.DepRelPath)
		preInfo, preKey, preHasKey, verifyErr := verifyNoSymlinkDirInRoot(wsRoot, depOSRel)
		if verifyErr != nil {
			_ = wsRoot.Close()
			code := classifyVerifyErrCode(verifyErr)
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = code
			item.Reason = verifyErr.Error()
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    code,
				Message: verifyErr.Error(),
			})
			continue
		}

		// Directly compare the directory identity captured during candidate
		// evaluation with the actual directory identity immediately before removal.
		if !sameDirIdentity(eval.depInfo, eval.depKey, eval.depHasKey, preInfo, preKey, preHasKey) {
			_ = wsRoot.Close()
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = StorageReasonIdentityMismatch
			item.Reason = "dependency directory identity changed since evaluation"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    item.ReasonCode,
				Message: item.Reason,
			})
			continue
		}

		postInfo, statErr := os.Lstat(cand.DepPath)
		if statErr != nil {
			_ = wsRoot.Close()
			code := classifyVerifyErrCode(statErr)
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = code
			item.Reason = "dependency directory changed before removal"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    code,
				Message: item.Reason,
			})
			continue
		}
		if postInfo.Mode()&os.ModeSymlink != 0 {
			_ = wsRoot.Close()
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = StorageReasonSymlink
			item.Reason = "dependency directory was replaced by a symlink before removal"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    item.ReasonCode,
				Message: item.Reason,
			})
			continue
		}
		postKey, postHasKey, _, _ := storageFileStats(postInfo)
		if !sameDirIdentity(eval.depInfo, eval.depKey, eval.depHasKey, postInfo, postKey, postHasKey) {
			_ = wsRoot.Close()
			item.Status = StorageCleanStatusSkipped
			item.ReasonCode = StorageReasonIdentityMismatch
			item.Reason = "dependency directory identity changed before removal"
			res.SkippedCount++
			res.Items = append(res.Items, item)
			res.Errors = appendUniqueStorageErrors(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    item.ReasonCode,
				Message: item.Reason,
			})
			continue
		}

		rmErr := wsRoot.RemoveAll(depOSRel)
		_ = wsRoot.Close()
		if rmErr != nil {
			code := classifyRemoveErrCode(rmErr)
			item.Status = StorageCleanStatusFailed
			item.ReasonCode = code
			item.Reason = "failed to remove dependency directory"
			item.Error = rmErr.Error()
			res.FailedCount++
			res.Items = append(res.Items, item)
			res.Errors = append(res.Errors, StorageError{
				Path:    cand.DepPath,
				RelPath: joinRelDisplay(cand.WorkspaceRelPath, cand.DepRelPath),
				Code:    code,
				Message: item.Error,
			})
			continue
		}

		item.Status = StorageCleanStatusRemoved
		item.ReasonCode = StorageReasonEligible
		item.Reason = "removed"
		res.RemovedCount++
		res.RemovedLogicalBytes += item.LogicalBytes
		res.RemovedAllocatedBytes += item.AllocatedBytes
		res.Items = append(res.Items, item)
	}

	afterScan := m.scanStorage(ctx, rootReal)
	res.After = afterScan.snapshot
	res.MeasuredLogicalDelta = res.Before.TotalLogicalBytes - res.After.TotalLogicalBytes
	res.MeasuredAllocatedDelta = res.Before.TotalAllocated - res.After.TotalAllocated
	if res.Before.DiskSupported && res.After.DiskSupported {
		res.DiskAvailDeltaBytes = int64(res.After.DiskAvailBytes) - int64(res.Before.DiskAvailBytes)
	}
	return res, nil
}

// --- Internal scanning & classification ---

var errStorageSymlink = errors.New("symlink encountered in managed path")

type scannedWorkspace struct {
	absPath string
	relPath string
	kind    string
	depRels []string
	entry   WorkspaceStorageEntry
}

type symlinkRef struct {
	linkPath     string
	targetPath   string
	resolvedPath string
}

type symlinkScanResult struct {
	refs   []symlinkRef
	errors []StorageError
}

type evaluatedTarget struct {
	candidate DepCleanupCandidate
	wsInfo    os.FileInfo
	wsKey     storageFileKey
	wsHasKey  bool
	depInfo   os.FileInfo
	depKey    storageFileKey
	depHasKey bool
}

type sharedRefAcc struct {
	targetPath    string
	resolvedPath  string
	inManagedRoot bool
	broken        bool
	referrers     []string
}

type scanAccumulator struct {
	rootReal         string
	snapshot         StorageSpaceSnapshot
	categories       map[string]StorageCategoryUsage
	seenInodes       map[storageFileKey]struct{}
	workspaces       []scannedWorkspace
	sharedRefs       map[string]*sharedRefAcc
	symlinkRefs      []symlinkRef
	symlinkErrors    []StorageError
	attachmentsBytes int64
	attachmentsAlloc int64
	attachmentsFiles int64
	errors           []StorageError
}

func (acc *scanAccumulator) symlinkScan() symlinkScanResult {
	return symlinkScanResult{
		refs:   acc.symlinkRefs,
		errors: acc.symlinkErrors,
	}
}

func resolveManagedRoot(root string) (string, bool, error) {
	abs, err := filepath.Abs(strings.TrimSpace(root))
	if err != nil {
		return "", false, fmt.Errorf("resolve workspace root: %w", err)
	}
	info, err := os.Lstat(abs)
	if err != nil {
		if os.IsNotExist(err) {
			return filepath.Clean(abs), false, nil
		}
		return "", false, fmt.Errorf("stat workspace root: %w", err)
	}
	realPath, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", false, fmt.Errorf("eval workspace root: %w", err)
	}
	if !info.IsDir() {
		realInfo, rerr := os.Stat(realPath)
		if rerr != nil || !realInfo.IsDir() {
			return "", false, fmt.Errorf("workspace root %s is not a directory", abs)
		}
	}
	return filepath.Clean(realPath), true, nil
}

func (m *Manager) scanStorage(ctx context.Context, rootReal string) *scanAccumulator {
	acc := &scanAccumulator{
		rootReal:   rootReal,
		categories: newCategoryMap(),
		seenInodes: make(map[storageFileKey]struct{}),
		sharedRefs: make(map[string]*sharedRefAcc),
	}
	acc.snapshot.CapturedAt = time.Now()
	if total, free, avail, ok := storageDiskSpace(rootReal); ok {
		acc.snapshot.DiskSupported = true
		acc.snapshot.DiskTotalBytes = total
		acc.snapshot.DiskFreeBytes = free
		acc.snapshot.DiskAvailBytes = avail
	}

	entries, err := os.ReadDir(rootReal)
	if err != nil {
		acc.addError(rootReal, "", StorageReasonScanError, err.Error())
		return acc
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })

	for _, entry := range entries {
		if ctx.Err() != nil {
			acc.addError(rootReal, "", StorageReasonScanError, ctx.Err().Error())
			break
		}
		name := entry.Name()
		full := filepath.Join(rootReal, name)
		info, lerr := os.Lstat(full)
		if lerr != nil {
			if !os.IsNotExist(lerr) {
				acc.addError(full, name, StorageReasonScanError, lerr.Error())
			}
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			acc.recordSymlink(StorageCategoryOther, nil, name, full, info, false)
			continue
		}
		if !info.IsDir() {
			acc.recordFile(StorageCategoryOther, nil, info, false)
			continue
		}
		switch name {
		case "_repos", LocalReposDirName:
			acc.walkRawTree(ctx, full, name, StorageCategoryGitObjects)
		case "_memory":
			acc.walkRawTree(ctx, full, name, StorageCategoryOther)
		case "_dag":
			acc.scanDAGBase(ctx, full, name)
		case "_dag-merge":
			acc.scanDAGMergeBase(ctx, full, name)
		default:
			if strings.HasPrefix(name, "_") {
				acc.walkRawTree(ctx, full, name, StorageCategoryOther)
				continue
			}
			kind := StorageWorkspaceEmpty
			if _, gerr := os.Lstat(filepath.Join(full, ".git")); gerr == nil {
				kind = StorageWorkspaceThread
			}
			acc.scanWorkspace(ctx, full, name, kind)
		}
	}
	return acc
}

func (acc *scanAccumulator) scanDAGBase(ctx context.Context, baseDir, baseRel string) {
	graphs, err := os.ReadDir(baseDir)
	if err != nil {
		if !os.IsNotExist(err) {
			acc.addError(baseDir, baseRel, StorageReasonScanError, err.Error())
		}
		return
	}
	sort.Slice(graphs, func(i, j int) bool { return graphs[i].Name() < graphs[j].Name() })
	for _, g := range graphs {
		if ctx.Err() != nil {
			acc.addError(baseDir, baseRel, StorageReasonScanError, ctx.Err().Error())
			return
		}
		gPath := filepath.Join(baseDir, g.Name())
		gRel := baseRel + "/" + g.Name()
		gInfo, lerr := os.Lstat(gPath)
		if lerr != nil {
			if !os.IsNotExist(lerr) {
				acc.addError(gPath, gRel, StorageReasonScanError, lerr.Error())
			}
			continue
		}
		if gInfo.Mode()&os.ModeSymlink != 0 {
			acc.recordSymlink(StorageCategoryDAGTemp, nil, gRel, gPath, gInfo, false)
			continue
		}
		if !gInfo.IsDir() {
			acc.recordFile(StorageCategoryDAGTemp, nil, gInfo, false)
			continue
		}
		if _, gerr := os.Lstat(filepath.Join(gPath, ".git")); gerr == nil {
			acc.scanWorkspace(ctx, gPath, gRel, StorageWorkspaceDAG)
			continue
		}
		tasks, terr := os.ReadDir(gPath)
		if terr != nil {
			if !os.IsNotExist(terr) {
				acc.addError(gPath, gRel, StorageReasonScanError, terr.Error())
			}
			continue
		}
		acc.bumpDir(StorageCategoryDAGTemp, nil)
		sort.Slice(tasks, func(i, j int) bool { return tasks[i].Name() < tasks[j].Name() })
		for _, t := range tasks {
			if ctx.Err() != nil {
				acc.addError(gPath, gRel, StorageReasonScanError, ctx.Err().Error())
				return
			}
			tPath := filepath.Join(gPath, t.Name())
			tRel := gRel + "/" + t.Name()
			tInfo, lerr := os.Lstat(tPath)
			if lerr != nil {
				if !os.IsNotExist(lerr) {
					acc.addError(tPath, tRel, StorageReasonScanError, lerr.Error())
				}
				continue
			}
			if tInfo.Mode()&os.ModeSymlink != 0 {
				acc.recordSymlink(StorageCategoryDAGTemp, nil, tRel, tPath, tInfo, false)
				continue
			}
			if !tInfo.IsDir() {
				acc.recordFile(StorageCategoryDAGTemp, nil, tInfo, false)
				continue
			}
			acc.scanWorkspace(ctx, tPath, tRel, StorageWorkspaceDAG)
		}
	}
}

func (acc *scanAccumulator) scanDAGMergeBase(ctx context.Context, baseDir, baseRel string) {
	graphs, err := os.ReadDir(baseDir)
	if err != nil {
		if !os.IsNotExist(err) {
			acc.addError(baseDir, baseRel, StorageReasonScanError, err.Error())
		}
		return
	}
	sort.Slice(graphs, func(i, j int) bool { return graphs[i].Name() < graphs[j].Name() })
	for _, g := range graphs {
		if ctx.Err() != nil {
			acc.addError(baseDir, baseRel, StorageReasonScanError, ctx.Err().Error())
			return
		}
		gPath := filepath.Join(baseDir, g.Name())
		gRel := baseRel + "/" + g.Name()
		gInfo, lerr := os.Lstat(gPath)
		if lerr != nil {
			if !os.IsNotExist(lerr) {
				acc.addError(gPath, gRel, StorageReasonScanError, lerr.Error())
			}
			continue
		}
		if gInfo.Mode()&os.ModeSymlink != 0 {
			acc.recordSymlink(StorageCategoryDAGTemp, nil, gRel, gPath, gInfo, false)
			continue
		}
		if !gInfo.IsDir() {
			acc.recordFile(StorageCategoryDAGTemp, nil, gInfo, false)
			continue
		}
		acc.scanWorkspace(ctx, gPath, gRel, StorageWorkspaceMerge)
	}
}

func (acc *scanAccumulator) scanWorkspace(ctx context.Context, wsPath, wsRel, kind string) {
	defaultCat := StorageCategoryWorktreeFiles
	if kind == StorageWorkspaceDAG || kind == StorageWorkspaceMerge {
		defaultCat = StorageCategoryDAGTemp
	}
	ws := scannedWorkspace{
		absPath: wsPath,
		relPath: wsRel,
		kind:    kind,
		entry: WorkspaceStorageEntry{
			Path:       wsPath,
			RelPath:    wsRel,
			Kind:       kind,
			Categories: newCategoryMap(),
		},
	}

	if kind != StorageWorkspaceEmpty {
		if info, err := inspectManagedWorktree(ctx, wsPath); err == nil {
			ws.entry.IsManagedWorktree = true
			ws.entry.Branch = info.branch
			ws.entry.RepoCommonDir = info.commonDir
			if meta, ok := readLocalRepoMeta(info.commonDir); ok {
				ws.entry.IsLocalSnapshot = true
				ws.entry.SourcePath = meta.SourcePath
			}
			dirty, _, derr := checkWorktreeDirty(ctx, wsPath)
			if derr != nil {
				ws.entry.DirtyCheckError = derr.Error()
			} else {
				ws.entry.Dirty = dirty
			}
		}
	}

	acc.bumpDir(defaultCat, &ws.entry)

	var walk func(dir, rel string, depth int, activeCat string, inInbox, inDep bool)
	walk = func(dir, rel string, depth int, activeCat string, inInbox, inDep bool) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			if !os.IsNotExist(err) {
				acc.addWorkspaceError(&ws.entry, dir, joinRelDisplay(wsRel, rel), StorageReasonScanError, err.Error())
			}
			return
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, entry := range entries {
			if ctx.Err() != nil {
				acc.addWorkspaceError(&ws.entry, dir, joinRelDisplay(wsRel, rel), StorageReasonScanError, ctx.Err().Error())
				return
			}
			name := entry.Name()
			childPath := filepath.Join(dir, name)
			childRel := name
			if rel != "" {
				childRel = rel + "/" + name
			}
			info, lerr := os.Lstat(childPath)
			if lerr != nil {
				if !os.IsNotExist(lerr) {
					acc.addWorkspaceError(&ws.entry, childPath, joinRelDisplay(wsRel, childRel), StorageReasonScanError, lerr.Error())
				}
				continue
			}

			isSym := info.Mode()&os.ModeSymlink != 0
			if isSym {
				if !inDep && !inInbox && sharedDepDirNames[name] && depth <= maxSharedDepDepth {
					acc.recordSymlink(StorageCategorySharedLinks, &ws.entry, joinRelDisplay(wsRel, childRel), childPath, info, true)
					ws.depRels = append(ws.depRels, childRel)
					continue
				}
				acc.recordSymlink(activeCat, &ws.entry, joinRelDisplay(wsRel, childRel), childPath, info, sharedDepDirNames[name])
				continue
			}

			if !info.IsDir() {
				acc.recordFile(activeCat, &ws.entry, info, inInbox)
				continue
			}

			if !inDep && !inInbox && name == ".git" && depth == 0 {
				acc.bumpDir(StorageCategoryGitObjects, &ws.entry)
				walk(childPath, childRel, depth+1, StorageCategoryGitObjects, false, false)
				continue
			}
			if !inDep && !inInbox && name == InboxDirName && depth == 0 {
				acc.bumpDir(StorageCategoryOther, &ws.entry)
				walk(childPath, childRel, depth+1, StorageCategoryOther, true, false)
				continue
			}
			if !inDep && !inInbox && sharedDepDirNames[name] && depth <= maxSharedDepDepth {
				ws.depRels = append(ws.depRels, childRel)
				acc.bumpDir(StorageCategoryIndependentDeps, &ws.entry)
				walk(childPath, childRel, depth+1, StorageCategoryIndependentDeps, false, true)
				continue
			}

			acc.bumpDir(activeCat, &ws.entry)
			walk(childPath, childRel, depth+1, activeCat, inInbox, inDep)
		}
	}

	walk(wsPath, "", 0, defaultCat, false, false)
	sort.Strings(ws.depRels)
	acc.workspaces = append(acc.workspaces, ws)
}

func (acc *scanAccumulator) walkRawTree(ctx context.Context, rootDir, rootRel, category string) {
	acc.bumpDir(category, nil)
	var walk func(dir, rel string)
	walk = func(dir, rel string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			if !os.IsNotExist(err) {
				acc.addError(dir, rel, StorageReasonScanError, err.Error())
			}
			return
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, entry := range entries {
			if ctx.Err() != nil {
				acc.addError(dir, rel, StorageReasonScanError, ctx.Err().Error())
				return
			}
			name := entry.Name()
			childPath := filepath.Join(dir, name)
			childRel := rel + "/" + name
			info, lerr := os.Lstat(childPath)
			if lerr != nil {
				if !os.IsNotExist(lerr) {
					acc.addError(childPath, childRel, StorageReasonScanError, lerr.Error())
				}
				continue
			}
			if info.Mode()&os.ModeSymlink != 0 {
				acc.recordSymlink(category, nil, childRel, childPath, info, false)
				continue
			}
			if !info.IsDir() {
				acc.recordFile(category, nil, info, false)
				continue
			}
			acc.bumpDir(category, nil)
			walk(childPath, childRel)
		}
	}
	walk(rootDir, rootRel)
}

func (acc *scanAccumulator) recordFile(category string, ws *WorkspaceStorageEntry, info os.FileInfo, inInbox bool) {
	logical := info.Size()
	if logical < 0 {
		logical = 0
	}
	key, hasKey, allocated, _ := storageFileStats(info)
	if allocated < 0 {
		allocated = 0
	}

	cat := acc.categories[category]
	cat.Category = category
	cat.FileCount++
	acc.snapshot.TotalFiles++

	dup := false
	if hasKey {
		if _, exists := acc.seenInodes[key]; exists {
			dup = true
		} else {
			acc.seenInodes[key] = struct{}{}
		}
	}

	if dup {
		acc.snapshot.HardlinkDedupCount++
		acc.snapshot.HardlinkDedupBytes += logical
		acc.snapshot.HardlinkDedupAlloc += allocated
	} else {
		cat.UniqueFiles++
		cat.LogicalBytes += logical
		cat.AllocatedBytes += allocated
		acc.snapshot.UniqueFiles++
		acc.snapshot.TotalLogicalBytes += logical
		acc.snapshot.TotalAllocated += allocated
		if inInbox {
			acc.attachmentsBytes += logical
			acc.attachmentsAlloc += allocated
			acc.attachmentsFiles++
		}
	}
	acc.categories[category] = cat

	if ws != nil {
		wcat := ws.Categories[category]
		wcat.Category = category
		wcat.FileCount++
		if !dup {
			wcat.UniqueFiles++
			wcat.LogicalBytes += logical
			wcat.AllocatedBytes += allocated
			ws.LogicalBytes += logical
			ws.AllocatedBytes += allocated
			if inInbox {
				ws.AttachmentsBytes += logical
				ws.AttachmentsAlloc += allocated
				ws.AttachmentsFiles++
			}
		}
		ws.Categories[category] = wcat
	}
}

func (acc *scanAccumulator) bumpDir(category string, ws *WorkspaceStorageEntry) {
	cat := acc.categories[category]
	cat.Category = category
	cat.DirCount++
	acc.categories[category] = cat
	if ws != nil {
		wcat := ws.Categories[category]
		wcat.Category = category
		wcat.DirCount++
		ws.Categories[category] = wcat
	}
}

func (acc *scanAccumulator) recordSymlink(category string, ws *WorkspaceStorageEntry, relPath, fullPath string, _ os.FileInfo, trackShared bool) {
	cat := acc.categories[category]
	cat.Category = category
	cat.SymlinkCount++
	acc.categories[category] = cat
	if ws != nil {
		wcat := ws.Categories[category]
		wcat.Category = category
		wcat.SymlinkCount++
		ws.Categories[category] = wcat
	}

	target, err := os.Readlink(fullPath)
	if err != nil {
		if !os.IsNotExist(err) {
			msg := "readlink for symlink scan: " + err.Error()
			if ws != nil {
				acc.addWorkspaceError(ws, fullPath, relPath, classifyScanErrCode(err), msg)
			} else {
				acc.addError(fullPath, relPath, classifyScanErrCode(err), msg)
			}
		}
		return
	}
	targetAbs := target
	if !filepath.IsAbs(targetAbs) {
		targetAbs = filepath.Join(filepath.Dir(fullPath), targetAbs)
	}
	targetAbs = filepath.Clean(targetAbs)

	resolved := ""
	broken := false
	if r, rerr := filepath.EvalSymlinks(fullPath); rerr == nil {
		resolved = filepath.Clean(r)
	} else if isBrokenSymlinkErr(rerr) {
		broken = true
	} else {
		msg := "resolve symlink for reference scan: " + rerr.Error()
		if ws != nil {
			acc.addWorkspaceError(ws, fullPath, relPath, classifyScanErrCode(rerr), msg)
		} else {
			acc.addError(fullPath, relPath, classifyScanErrCode(rerr), msg)
		}
	}
	acc.symlinkRefs = append(acc.symlinkRefs, symlinkRef{
		linkPath:     filepath.Clean(fullPath),
		targetPath:   targetAbs,
		resolvedPath: resolved,
	})

	if !trackShared {
		return
	}
	groupKey := resolved
	if groupKey == "" {
		groupKey = targetAbs
	}
	ref, ok := acc.sharedRefs[groupKey]
	if !ok {
		inRoot := pathWithinBase(acc.rootReal, groupKey)
		ref = &sharedRefAcc{
			targetPath:    targetAbs,
			resolvedPath:  resolved,
			inManagedRoot: inRoot,
			broken:        broken,
		}
		acc.sharedRefs[groupKey] = ref
	}
	ref.referrers = append(ref.referrers, relPath)
}

func (acc *scanAccumulator) addError(path, rel, code, msg string) {
	se := StorageError{
		Path:    path,
		RelPath: rel,
		Code:    code,
		Message: msg,
	}
	acc.errors = append(acc.errors, se)
	acc.symlinkErrors = append(acc.symlinkErrors, se)
}

func (acc *scanAccumulator) addWorkspaceError(ws *WorkspaceStorageEntry, path, rel, code, msg string) {
	se := StorageError{
		Path:    path,
		RelPath: rel,
		Code:    code,
		Message: msg,
	}
	ws.Errors = append(ws.Errors, se)
	acc.errors = append(acc.errors, se)
	acc.symlinkErrors = append(acc.symlinkErrors, se)
}

func (m *Manager) collectSymlinkRefs(ctx context.Context, rootReal string) symlinkScanResult {
	var res symlinkScanResult
	addErr := func(path, code, msg string) {
		res.errors = append(res.errors, StorageError{
			Path:    filepath.Clean(path),
			RelPath: relToRoot(rootReal, path),
			Code:    code,
			Message: msg,
		})
	}
	var walk func(dir string)
	walk = func(dir string) {
		if ctx.Err() != nil {
			addErr(dir, StorageReasonScanError, "symlink reference scan canceled: "+ctx.Err().Error())
			return
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			if dir == rootReal || !os.IsNotExist(err) {
				addErr(dir, classifyScanErrCode(err), "read directory for symlink reference scan: "+err.Error())
			}
			return
		}
		for _, entry := range entries {
			if ctx.Err() != nil {
				addErr(dir, StorageReasonScanError, "symlink reference scan canceled: "+ctx.Err().Error())
				return
			}
			full := filepath.Join(dir, entry.Name())
			info, lerr := os.Lstat(full)
			if lerr != nil {
				if !os.IsNotExist(lerr) {
					addErr(full, classifyScanErrCode(lerr), "stat entry for symlink reference scan: "+lerr.Error())
				}
				continue
			}
			if info.Mode()&os.ModeSymlink != 0 {
				ref := symlinkRef{linkPath: filepath.Clean(full)}
				target, rerr := os.Readlink(full)
				if rerr != nil {
					if !os.IsNotExist(rerr) {
						addErr(full, classifyScanErrCode(rerr), "readlink for symlink reference scan: "+rerr.Error())
					}
					continue
				}
				abs := target
				if !filepath.IsAbs(abs) {
					abs = filepath.Join(dir, abs)
				}
				ref.targetPath = filepath.Clean(abs)
				if resolved, eerr := filepath.EvalSymlinks(full); eerr == nil {
					ref.resolvedPath = filepath.Clean(resolved)
				} else if !isBrokenSymlinkErr(eerr) {
					addErr(full, classifyScanErrCode(eerr), "resolve symlink for reference scan: "+eerr.Error())
				}
				res.refs = append(res.refs, ref)
				continue
			}
			if info.IsDir() {
				if entry.Name() == ".git" {
					continue
				}
				walk(full)
			}
		}
	}
	walk(rootReal)
	return res
}

func buildSharedTargets(ctx context.Context, _ string, refs map[string]*sharedRefAcc, measure bool) []SharedTargetInfo {
	if len(refs) == 0 {
		return nil
	}
	keys := make([]string, 0, len(refs))
	for k := range refs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]SharedTargetInfo, 0, len(keys))
	for _, k := range keys {
		ref := refs[k]
		sort.Strings(ref.referrers)
		info := SharedTargetInfo{
			TargetPath:    ref.targetPath,
			ResolvedPath:  ref.resolvedPath,
			InManagedRoot: ref.inManagedRoot,
			Broken:        ref.broken,
			RefCount:      len(ref.referrers),
			Referrers:     ref.referrers,
		}
		if measure && !ref.broken && ref.resolvedPath != "" {
			sz, merr := measureDirNoFollow(ctx, ref.resolvedPath)
			if merr != nil {
				info.MeasureError = merr.Error()
			} else {
				info.SizeMeasured = true
				info.LogicalBytes = sz.logicalBytes
				info.AllocatedBytes = sz.allocatedBytes
				info.UniqueFiles = sz.uniqueFiles
			}
		}
		out = append(out, info)
	}
	return out
}

type dirMeasure struct {
	logicalBytes   int64
	allocatedBytes int64
	fileCount      int64
	uniqueFiles    int64
}

// measureDirNoFollow measures a single directory tree without following symlinks,
// deduplicating hardlinks within the measured directory.
func measureDirNoFollow(ctx context.Context, dir string) (dirMeasure, error) {
	var dm dirMeasure
	seen := make(map[storageFileKey]struct{})
	var firstErr error
	var walk func(cur string)
	walk = func(cur string) {
		entries, err := os.ReadDir(cur)
		if err != nil {
			if firstErr == nil && !os.IsNotExist(err) {
				firstErr = err
			}
			return
		}
		for _, entry := range entries {
			if ctx.Err() != nil {
				if firstErr == nil {
					firstErr = ctx.Err()
				}
				return
			}
			full := filepath.Join(cur, entry.Name())
			info, lerr := os.Lstat(full)
			if lerr != nil {
				if firstErr == nil && !os.IsNotExist(lerr) {
					firstErr = lerr
				}
				continue
			}
			if info.Mode()&os.ModeSymlink != 0 {
				continue
			}
			if info.IsDir() {
				walk(full)
				continue
			}
			dm.fileCount++
			logical := info.Size()
			if logical < 0 {
				logical = 0
			}
			key, hasKey, allocated, _ := storageFileStats(info)
			if allocated < 0 {
				allocated = 0
			}
			if hasKey {
				if _, ok := seen[key]; ok {
					continue
				}
				seen[key] = struct{}{}
			}
			dm.uniqueFiles++
			dm.logicalBytes += logical
			dm.allocatedBytes += allocated
		}
	}
	walk(dir)
	return dm, firstErr
}

// --- Candidate evaluation & path/ownership validation ---

type managedWorktreeInfo struct {
	commonDir string
	branch    string
}

// inspectManagedWorktree verifies wsPath is a real linked Git worktree (not a
// standalone main repo, not a symlink, not a subdirectory of another repo).
func inspectManagedWorktree(ctx context.Context, wsPath string) (managedWorktreeInfo, error) {
	wsReal, err := filepath.EvalSymlinks(wsPath)
	if err != nil {
		return managedWorktreeInfo{}, fmt.Errorf("eval worktree path: %w", err)
	}
	wsReal = filepath.Clean(wsReal)

	dotGit := filepath.Join(wsReal, ".git")
	dotGitInfo, err := os.Lstat(dotGit)
	if err != nil {
		return managedWorktreeInfo{}, fmt.Errorf("missing .git file: %w", err)
	}
	if dotGitInfo.Mode()&os.ModeSymlink != 0 || !dotGitInfo.Mode().IsRegular() {
		return managedWorktreeInfo{}, fmt.Errorf("not a linked git worktree (.git must be a regular file)")
	}

	top, err := runGit(ctx, wsReal, "rev-parse", "--show-toplevel")
	if err != nil {
		return managedWorktreeInfo{}, err
	}
	if !sameGitDir(strings.TrimSpace(top), wsReal) {
		return managedWorktreeInfo{}, fmt.Errorf("git toplevel %q does not match workspace %q", strings.TrimSpace(top), wsReal)
	}

	commonDir, err := repoCommonDir(ctx, wsReal)
	if err != nil {
		return managedWorktreeInfo{}, err
	}
	// Ensure commonDir is not inside wsReal itself (guards against spoofed main repos).
	if pathWithinBase(wsReal, commonDir) {
		return managedWorktreeInfo{}, fmt.Errorf("git common dir resides inside workspace")
	}

	listOut, err := runGit(ctx, wsReal, "worktree", "list", "--porcelain")
	if err != nil {
		return managedWorktreeInfo{}, err
	}
	matched := false
	prunable := false
	branch := ""
	stanzaIdx := -1
	inMatched := false
	curIsMain := false
	flush := func() {
		if inMatched {
			matched = true
		}
		inMatched = false
		curIsMain = false
	}
	for _, line := range strings.Split(listOut, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			flush()
			continue
		}
		if strings.HasPrefix(line, "worktree ") {
			stanzaIdx++
			wtPath := strings.TrimSpace(strings.TrimPrefix(line, "worktree "))
			curIsMain = stanzaIdx == 0
			if !curIsMain && sameGitDir(wtPath, wsReal) {
				inMatched = true
			}
		} else if inMatched && strings.HasPrefix(line, "branch ") {
			branch = strings.TrimPrefix(strings.TrimPrefix(line, "branch "), "refs/heads/")
		} else if inMatched && strings.HasPrefix(line, "prunable") {
			prunable = true
		}
	}
	flush()

	if !matched {
		return managedWorktreeInfo{}, fmt.Errorf("workspace is not a registered linked git worktree")
	}
	if prunable {
		return managedWorktreeInfo{}, fmt.Errorf("workspace worktree registration is prunable")
	}
	return managedWorktreeInfo{commonDir: commonDir, branch: branch}, nil
}

func (m *Manager) evaluateWorkspaceCandidates(ctx context.Context, rootReal string, ws scannedWorkspace, scan symlinkScanResult) ([]DepCleanupCandidate, []StorageError) {
	var out []DepCleanupCandidate
	var errs []StorageError
	for _, depRel := range ws.depRels {
		c := m.evaluateExplicitTarget(ctx, rootReal, DepCleanupTarget{
			WorkspaceRelPath: ws.relPath,
			DepRelPath:       depRel,
		}, scan)
		out = append(out, c)
		if !c.Eligible && (c.ReasonCode == StorageReasonGitCheckFailed || c.ReasonCode == StorageReasonScanError) {
			errs = appendUniqueStorageErrors(errs, StorageError{
				Path:    c.DepPath,
				RelPath: joinRelDisplay(c.WorkspaceRelPath, c.DepRelPath),
				Code:    c.ReasonCode,
				Message: c.Reason,
			})
		}
	}
	return out, errs
}

func (m *Manager) evaluateExplicitTarget(ctx context.Context, rootReal string, target DepCleanupTarget, scan symlinkScanResult) DepCleanupCandidate {
	return m.evaluateExplicitTargetWithIdentity(ctx, rootReal, target, scan).candidate
}

func (m *Manager) evaluateExplicitTargetWithIdentity(ctx context.Context, rootReal string, target DepCleanupTarget, scan symlinkScanResult) evaluatedTarget {
	wsRelRaw := strings.TrimSpace(target.WorkspaceRelPath)
	depRelRaw := strings.TrimSpace(target.DepRelPath)

	wsRel, err := normalizeRelativeManagedPath(wsRelRaw)
	if err != nil {
		return evaluatedTarget{candidate: rejectedCandidate(wsRelRaw, depRelRaw, StorageReasonOutsideRoot, "invalid workspace path: "+err.Error())}
	}
	depRel, err := normalizeRelativeManagedPath(depRelRaw)
	if err != nil {
		return evaluatedTarget{candidate: rejectedCandidate(wsRel, depRelRaw, StorageReasonOutsideRoot, "invalid dependency path: "+err.Error())}
	}

	kind, ok := classifyManagedWorkspaceRel(wsRel)
	if !ok {
		return evaluatedTarget{candidate: rejectedCandidate(wsRel, depRel, StorageReasonProtectedPath, "path is not a managed worktree location")}
	}

	wsPath := filepath.Clean(filepath.Join(rootReal, filepath.FromSlash(wsRel)))
	depPath := filepath.Clean(filepath.Join(wsPath, filepath.FromSlash(depRel)))
	parts := strings.Split(depRel, "/")
	depName := parts[len(parts)-1]
	depth := len(parts) - 1

	c := DepCleanupCandidate{
		ID:               candidateID(wsRel, depRel),
		WorkspacePath:    wsPath,
		WorkspaceRelPath: wsRel,
		WorkspaceKind:    kind,
		DepPath:          depPath,
		DepRelPath:       depRel,
		DepName:          depName,
		Depth:            depth,
	}

	if !pathWithinBaseStrict(rootReal, wsPath) || !pathWithinBaseStrict(wsPath, depPath) {
		c.ReasonCode = StorageReasonOutsideRoot
		c.Reason = "path escapes managed workspace root"
		return evaluatedTarget{candidate: c}
	}

	// Refuse protected segments anywhere in depRel (.git, .agent-channel-inbox).
	for _, seg := range parts {
		if seg == ".git" || seg == InboxDirName {
			c.ReasonCode = StorageReasonProtectedPath
			c.Reason = "protected directory cannot be cleaned"
			return evaluatedTarget{candidate: c}
		}
	}
	// Only top-level supported dependency dirs (never nested inside another dep dir).
	if !sharedDepDirNames[depName] {
		c.ReasonCode = StorageReasonUnsupportedDepDir
		c.Reason = fmt.Sprintf("directory %q is not an allowed phase-1 dependency directory", depName)
		return evaluatedTarget{candidate: c}
	}
	for _, seg := range parts[:len(parts)-1] {
		if sharedDepDirNames[seg] {
			c.ReasonCode = StorageReasonUnsupportedDepDir
			c.Reason = "nested dependency directory inside another dependency directory is not cleaned separately"
			return evaluatedTarget{candidate: c}
		}
	}
	if depth > maxSharedDepDepth {
		c.ReasonCode = StorageReasonDepDepthExceeded
		c.Reason = fmt.Sprintf("dependency depth %d exceeds limit %d", depth, maxSharedDepDepth)
		return evaluatedTarget{candidate: c}
	}

	// Strictly ensure no symlinks along rootReal -> wsPath and capture workspace identity.
	wsInfo, wsKey, wsHasKey, verr := verifyNoSymlinkSegments(rootReal, filepath.FromSlash(wsRel))
	if verr != nil {
		if errors.Is(verr, errStorageSymlink) {
			c.ReasonCode = StorageReasonSymlink
			c.Reason = "workspace path traverses a symlink"
		} else if os.IsNotExist(verr) {
			c.ReasonCode = StorageReasonNotFound
			c.Reason = "workspace does not exist"
		} else if errors.Is(verr, os.ErrPermission) {
			c.ReasonCode = StorageReasonPermissionDenied
			c.Reason = verr.Error()
		} else {
			c.ReasonCode = StorageReasonNotManagedWorktree
			c.Reason = verr.Error()
		}
		return evaluatedTarget{candidate: c}
	}

	// Verify ownership: linked managed Git worktree.
	wtInfo, wtErr := inspectManagedWorktree(ctx, wsPath)
	if wtErr != nil {
		c.ReasonCode = StorageReasonNotManagedWorktree
		c.Reason = wtErr.Error()
		return evaluatedTarget{candidate: c, wsInfo: wsInfo, wsKey: wsKey, wsHasKey: wsHasKey}
	}
	c.RepoCommonDir = wtInfo.commonDir
	c.Branch = wtInfo.branch

	// Strictly ensure no symlinks along wsPath -> depPath (including depPath itself).
	if depth > 0 {
		parentRel := strings.Join(parts[:len(parts)-1], "/")
		if _, _, _, verr := verifyNoSymlinkSegments(wsPath, filepath.FromSlash(parentRel)); verr != nil {
			if errors.Is(verr, errStorageSymlink) {
				c.IsSymlink = true
				c.ReasonCode = StorageReasonSymlink
				c.Reason = "dependency parent path traverses a symlink"
			} else if os.IsNotExist(verr) {
				c.ReasonCode = StorageReasonNotFound
				c.Reason = "dependency parent directory does not exist"
			} else if errors.Is(verr, os.ErrPermission) {
				c.ReasonCode = StorageReasonPermissionDenied
				c.Reason = verr.Error()
			} else {
				c.ReasonCode = StorageReasonNotDirectory
				c.Reason = verr.Error()
			}
			return evaluatedTarget{candidate: c, wsInfo: wsInfo, wsKey: wsKey, wsHasKey: wsHasKey}
		}
	}

	depInfo, lerr := os.Lstat(depPath)
	if lerr != nil {
		if os.IsNotExist(lerr) {
			c.ReasonCode = StorageReasonNotFound
			c.Reason = "dependency directory does not exist"
		} else if errors.Is(lerr, os.ErrPermission) {
			c.ReasonCode = StorageReasonPermissionDenied
			c.Reason = lerr.Error()
		} else {
			c.ReasonCode = StorageReasonScanError
			c.Reason = lerr.Error()
		}
		return evaluatedTarget{candidate: c, wsInfo: wsInfo, wsKey: wsKey, wsHasKey: wsHasKey}
	}
	if depInfo.Mode()&os.ModeSymlink != 0 {
		c.IsSymlink = true
		c.ReasonCode = StorageReasonSymlink
		c.Reason = "shared dependency symlink is never removed by dependency cleanup"
		return evaluatedTarget{candidate: c, wsInfo: wsInfo, wsKey: wsKey, wsHasKey: wsHasKey}
	}
	if !depInfo.IsDir() {
		c.ReasonCode = StorageReasonNotDirectory
		c.Reason = "target is not a directory"
		return evaluatedTarget{candidate: c, wsInfo: wsInfo, wsKey: wsKey, wsHasKey: wsHasKey}
	}

	// Measure candidate internal size without following symlinks.
	dm, _ := measureDirNoFollow(ctx, depPath)
	c.LogicalBytes = dm.logicalBytes
	c.AllocatedBytes = dm.allocatedBytes
	c.FileCount = dm.fileCount
	c.UniqueFiles = dm.uniqueFiles

	depKey, depHasKey, _, _ := storageFileStats(depInfo)
	evalRes := evaluatedTarget{
		wsInfo:    wsInfo,
		wsKey:     wsKey,
		wsHasKey:  wsHasKey,
		depInfo:   depInfo,
		depKey:    depKey,
		depHasKey: depHasKey,
	}

	// Protect against deleting a real dir referenced by any external symlink in managed workspaces.
	if isProtectedTarget(depPath, scan.refs) {
		c.SharedTargetRef = true
		c.ReasonCode = StorageReasonSharedTarget
		c.Reason = "directory is referenced as a shared symlink target"
		c.Fingerprint = candidateFingerprint(c, depKey, depHasKey)
		evalRes.candidate = c
		return evalRes
	}

	// Refuse cleanup when symlink reference scanning was incomplete anywhere
	// outside this candidate directory.
	if scanErr, blocked := affectingSymlinkScanError(depPath, scan.errors); blocked {
		c.ReasonCode = StorageReasonScanError
		c.Reason = fmt.Sprintf("symlink reference scan incomplete (%s): %s", scanErrLabel(scanErr), scanErr.Message)
		c.Fingerprint = candidateFingerprint(c, depKey, depHasKey)
		evalRes.candidate = c
		return evalRes
	}

	// Require confirmed rebuildability manifest in parent directory.
	manifest := findRebuildManifest(filepath.Dir(depPath), depName)
	c.RebuildManifest = manifest
	if manifest == "" {
		c.ReasonCode = StorageReasonNotRebuildable
		c.Reason = fmt.Sprintf("missing rebuild manifest for %s in %s", depName, filepath.Dir(depRel))
		c.Fingerprint = candidateFingerprint(c, depKey, depHasKey)
		evalRes.candidate = c
		return evalRes
	}

	// Check worktree dirty state (conservative Phase 1: keep dirty worktrees untouched),
	// explicitly checking untracked files regardless of status.showUntrackedFiles.
	dirty, _, derr := checkWorktreeDirty(ctx, wsPath)
	if derr != nil {
		c.ReasonCode = StorageReasonGitCheckFailed
		c.Reason = "check workspace dirty state: " + derr.Error()
		c.Fingerprint = candidateFingerprint(c, depKey, depHasKey)
		evalRes.candidate = c
		return evalRes
	}
	c.WorkspaceDirty = dirty

	// Check git-ignored, tracked, and unignored untracked state for the dep directory itself.
	ignored, igErr := checkGitIgnored(ctx, wsPath, depRel)
	if igErr != nil {
		c.ReasonCode = StorageReasonGitCheckFailed
		c.Reason = "git check-ignore failed: " + igErr.Error()
		c.Fingerprint = candidateFingerprint(c, depKey, depHasKey)
		evalRes.candidate = c
		return evalRes
	}
	c.GitIgnored = ignored

	trackedOut, trErr := runGit(ctx, wsPath, "ls-files", "-z", "--", depRel)
	if trErr != nil {
		c.ReasonCode = StorageReasonGitCheckFailed
		c.Reason = "git ls-files failed: " + trErr.Error()
		c.Fingerprint = candidateFingerprint(c, depKey, depHasKey)
		evalRes.candidate = c
		return evalRes
	}
	c.HasTrackedFiles = strings.Trim(trackedOut, "\x00") != ""

	unignoredOut, uiErr := runGit(ctx, wsPath, "ls-files", "--others", "--exclude-standard", "-z", "--", depRel)
	if uiErr != nil {
		c.ReasonCode = StorageReasonGitCheckFailed
		c.Reason = "git ls-files --others failed: " + uiErr.Error()
		c.Fingerprint = candidateFingerprint(c, depKey, depHasKey)
		evalRes.candidate = c
		return evalRes
	}
	c.HasUnignoredFiles = strings.Trim(unignoredOut, "\x00") != ""

	c.Fingerprint = candidateFingerprint(c, depKey, depHasKey)

	switch {
	case c.HasTrackedFiles:
		c.ReasonCode = StorageReasonHasTrackedFiles
		c.Reason = "dependency directory contains git-tracked files"
	case !c.GitIgnored:
		c.ReasonCode = StorageReasonNotGitIgnored
		c.Reason = "dependency directory is not ignored by git"
	case c.HasUnignoredFiles:
		c.ReasonCode = StorageReasonHasUnignoredFiles
		c.Reason = "dependency directory contains unignored untracked files"
	case c.WorkspaceDirty:
		c.ReasonCode = StorageReasonWorkspaceDirty
		c.Reason = "workspace has uncommitted changes"
	default:
		c.Eligible = true
		c.ReasonCode = StorageReasonEligible
		c.Reason = "confirmed rebuildable, git-ignored, untracked, and unshared"
	}
	evalRes.candidate = c
	return evalRes
}

// checkWorktreeDirty checks for any staged, unstaged, or untracked changes
// while explicitly overriding Git's status.showUntrackedFiles config so hidden
// untracked files cannot bypass cleanup safety checks.
func checkWorktreeDirty(ctx context.Context, wsPath string) (bool, string, error) {
	out, err := runGit(ctx, wsPath, "status", "--porcelain", "--untracked-files=normal")
	if err != nil {
		return false, "", err
	}
	trimmed := strings.TrimSpace(out)
	return trimmed != "", trimmed, nil
}

func checkGitIgnored(ctx context.Context, wsPath, relSlash string) (bool, error) {
	for _, probe := range []string{relSlash, relSlash + "/"} {
		cmd := exec.CommandContext(ctx, "git", "check-ignore", "-q", "--", probe)
		cmd.Dir = wsPath
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err := cmd.Run()
		if err == nil {
			return true, nil
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			continue
		}
		return false, fmt.Errorf("%w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return false, nil
}

func findRebuildManifest(parentDir, depName string) string {
	candidates := pythonRebuildManifests
	if depName == "node_modules" {
		candidates = []string{"package.json"}
	}
	for _, name := range candidates {
		info, err := os.Lstat(filepath.Join(parentDir, name))
		if err == nil && info.Mode().IsRegular() && info.Mode()&os.ModeSymlink == 0 {
			return name
		}
	}
	return ""
}

func isProtectedTarget(depPath string, refs []symlinkRef) bool {
	if len(refs) == 0 {
		return false
	}
	cleanDep := filepath.Clean(depPath)
	prefix := cleanDep + string(filepath.Separator)
	for _, ref := range refs {
		// Internal symlinks inside the candidate itself (e.g. node_modules/.bin/*)
		// must not prevent deleting the candidate directory.
		if pathWithinBaseStrict(cleanDep, ref.linkPath) {
			continue
		}
		if ref.targetPath == cleanDep || strings.HasPrefix(ref.targetPath, prefix) {
			return true
		}
		if ref.resolvedPath != "" && (ref.resolvedPath == cleanDep || strings.HasPrefix(ref.resolvedPath, prefix)) {
			return true
		}
	}
	return false
}

func (m *Manager) resolveWorkspaceFilter(rootReal string, rawList []string) (map[string]struct{}, []StorageError) {
	if len(rawList) == 0 {
		return nil, nil
	}
	filter := make(map[string]struct{}, len(rawList))
	var errs []StorageError
	for _, raw := range rawList {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		rel := trimmed
		if filepath.IsAbs(trimmed) {
			cleanAbs := filepath.Clean(trimmed)
			if !pathWithinBaseStrict(rootReal, cleanAbs) {
				// Also tolerate root-alias path (e.g. symlinked /tmp prefix).
				rootAbs, _ := filepath.Abs(m.root)
				if rootAbs != "" && pathWithinBaseStrict(rootAbs, cleanAbs) {
					r, _ := filepath.Rel(rootAbs, cleanAbs)
					rel = filepath.ToSlash(r)
				} else {
					errs = append(errs, StorageError{
						Path:    trimmed,
						Code:    StorageReasonOutsideRoot,
						Message: "workspace filter path is outside managed root",
					})
					continue
				}
			} else {
				r, _ := filepath.Rel(rootReal, cleanAbs)
				rel = filepath.ToSlash(r)
			}
		}
		norm, err := normalizeRelativeManagedPath(rel)
		if err != nil {
			errs = append(errs, StorageError{
				Path:    trimmed,
				Code:    StorageReasonOutsideRoot,
				Message: "invalid workspace filter path: " + err.Error(),
			})
			continue
		}
		if _, ok := classifyManagedWorkspaceRel(norm); !ok {
			errs = append(errs, StorageError{
				RelPath: norm,
				Code:    StorageReasonProtectedPath,
				Message: "workspace filter path is not a managed worktree location",
			})
			continue
		}
		filter[norm] = struct{}{}
	}
	return filter, errs
}

func classifyManagedWorkspaceRel(relSlash string) (string, bool) {
	parts := strings.Split(relSlash, "/")
	if len(parts) == 0 || parts[0] == "" {
		return "", false
	}
	switch parts[0] {
	case "_repos", LocalReposDirName, "_memory":
		return "", false
	case "_dag":
		if len(parts) == 2 || len(parts) == 3 {
			return StorageWorkspaceDAG, true
		}
		return "", false
	case "_dag-merge":
		if len(parts) == 2 {
			return StorageWorkspaceMerge, true
		}
		return "", false
	default:
		if strings.HasPrefix(parts[0], "_") {
			return "", false
		}
		if len(parts) == 1 {
			return StorageWorkspaceThread, true
		}
		return "", false
	}
}

func normalizeRelativeManagedPath(raw string) (string, error) {
	if strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("contains NUL byte")
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("empty path")
	}
	if filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, "\\") {
		return "", fmt.Errorf("absolute path not allowed")
	}
	slashed := strings.ReplaceAll(trimmed, "\\", "/")
	slashed = strings.TrimSuffix(slashed, "/")
	if slashed == "" {
		return "", fmt.Errorf("empty path")
	}
	parts := strings.Split(slashed, "/")
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("unsafe path segment %q", seg)
		}
	}
	return strings.Join(parts, "/"), nil
}

func verifyNoSymlinkSegments(baseDir, relOS string) (os.FileInfo, storageFileKey, bool, error) {
	parts := strings.Split(relOS, string(filepath.Separator))
	cur := baseDir
	var lastInfo os.FileInfo
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return nil, storageFileKey{}, false, fmt.Errorf("invalid segment %q", seg)
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if err != nil {
			return nil, storageFileKey{}, false, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, storageFileKey{}, false, errStorageSymlink
		}
		if !info.IsDir() {
			return nil, storageFileKey{}, false, fmt.Errorf("path component %s is not a directory", seg)
		}
		lastInfo = info
	}
	key, hasKey, _, _ := storageFileStats(lastInfo)
	return lastInfo, key, hasKey, nil
}

func verifyNoSymlinkDirInRoot(root *os.Root, relOS string) (os.FileInfo, storageFileKey, bool, error) {
	parts := strings.Split(relOS, string(filepath.Separator))
	cur := ""
	var lastInfo os.FileInfo
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return nil, storageFileKey{}, false, fmt.Errorf("invalid segment %q", seg)
		}
		if cur == "" {
			cur = seg
		} else {
			cur = filepath.Join(cur, seg)
		}
		info, err := root.Lstat(cur)
		if err != nil {
			return nil, storageFileKey{}, false, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, storageFileKey{}, false, errStorageSymlink
		}
		if !info.IsDir() {
			return nil, storageFileKey{}, false, fmt.Errorf("path component %s is not a directory", seg)
		}
		lastInfo = info
	}
	key, hasKey, _, _ := storageFileStats(lastInfo)
	return lastInfo, key, hasKey, nil
}

func pathWithinBase(base, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(base), filepath.Clean(target))
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel))
}

func pathWithinBaseStrict(base, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(base), filepath.Clean(target))
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func joinRelDisplay(a, b string) string {
	if a == "" {
		return b
	}
	if b == "" {
		return a
	}
	return a + "/" + b
}

func candidateID(wsRel, depRel string) string {
	sum := sha256.Sum256([]byte(wsRel + "\x00" + depRel))
	return hex.EncodeToString(sum[:8])
}

func candidateFingerprint(c DepCleanupCandidate, key storageFileKey, hasKey bool) string {
	keyStr := "no-key"
	if hasKey {
		keyStr = fmt.Sprintf("%d:%d", key.dev, key.ino)
	}
	raw := fmt.Sprintf("v1|%s|%s|%s|%s|%s|%d|%d|%d|%t|%t|%t|%t|%t",
		c.WorkspaceRelPath,
		c.DepRelPath,
		c.RepoCommonDir,
		c.RebuildManifest,
		keyStr,
		c.LogicalBytes,
		c.AllocatedBytes,
		c.FileCount,
		c.SharedTargetRef,
		c.WorkspaceDirty,
		c.GitIgnored,
		c.HasTrackedFiles,
		c.HasUnignoredFiles,
	)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:12])
}

func rejectedCandidate(wsRel, depRel, code, reason string) DepCleanupCandidate {
	return DepCleanupCandidate{
		ID:               candidateID(wsRel, depRel),
		WorkspaceRelPath: wsRel,
		DepRelPath:       depRel,
		ReasonCode:       code,
		Reason:           reason,
	}
}

func classifyRemoveErrCode(err error) string {
	if errors.Is(err, os.ErrPermission) {
		return StorageReasonPermissionDenied
	}
	if errors.Is(err, os.ErrNotExist) {
		return StorageReasonNotFound
	}
	return StorageReasonRemoveFailed
}

func classifyScanErrCode(err error) string {
	if errors.Is(err, os.ErrPermission) {
		return StorageReasonPermissionDenied
	}
	return StorageReasonScanError
}

func classifyVerifyErrCode(err error) string {
	if errors.Is(err, errStorageSymlink) {
		return StorageReasonSymlink
	}
	if os.IsNotExist(err) {
		return StorageReasonNotFound
	}
	if errors.Is(err, os.ErrPermission) {
		return StorageReasonPermissionDenied
	}
	return StorageReasonStateChanged
}

func sameDirIdentity(expectedInfo os.FileInfo, expectedKey storageFileKey, expectedHasKey bool, actualInfo os.FileInfo, actualKey storageFileKey, actualHasKey bool) bool {
	if expectedInfo == nil || actualInfo == nil {
		return false
	}
	if !actualInfo.IsDir() || actualInfo.Mode()&os.ModeSymlink != 0 {
		return false
	}
	if !os.SameFile(expectedInfo, actualInfo) {
		return false
	}
	if expectedHasKey != actualHasKey {
		return false
	}
	if expectedHasKey && expectedKey != actualKey {
		return false
	}
	return true
}

func affectingSymlinkScanError(depPath string, scanErrs []StorageError) (StorageError, bool) {
	if len(scanErrs) == 0 {
		return StorageError{}, false
	}
	cleanDep := filepath.Clean(depPath)
	for _, se := range scanErrs {
		if se.Path == "" {
			return se, true
		}
		if pathWithinBaseStrict(cleanDep, se.Path) {
			continue
		}
		return se, true
	}
	return StorageError{}, false
}

func scanErrLabel(se StorageError) string {
	if se.RelPath != "" {
		return se.RelPath
	}
	if se.Path != "" {
		return se.Path
	}
	return "managed root"
}

func relToRoot(rootReal, target string) string {
	rel, err := filepath.Rel(filepath.Clean(rootReal), filepath.Clean(target))
	if err != nil || rel == "." {
		return ""
	}
	return filepath.ToSlash(rel)
}

func appendUniqueStorageErrors(dst []StorageError, more ...StorageError) []StorageError {
	for _, se := range more {
		dup := false
		for _, existing := range dst {
			if existing.Path == se.Path && existing.RelPath == se.RelPath && existing.Code == se.Code && existing.Message == se.Message {
				dup = true
				break
			}
		}
		if !dup {
			dst = append(dst, se)
		}
	}
	return dst
}
