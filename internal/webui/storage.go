package webui

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

const (
	storagePreviewTTL      = 15 * time.Minute
	maxStoredPreviews      = 128
	maxStorageRequestBytes = 64 * 1024
)

type storageCategoryUsageDTO struct {
	Key   string `json:"key"`
	Label string `json:"label"`
	Bytes int64  `json:"bytes"`
	Count int64  `json:"count,omitempty"`
}

type storageNodeSummaryDTO struct {
	NodeID           string                    `json:"node_id"`
	NodeName         string                    `json:"node_name"`
	IsLocal          bool                      `json:"is_local"`
	Online           bool                      `json:"online"`
	Status           string                    `json:"status"`
	DiskTotalBytes   uint64                    `json:"disk_total_bytes"`
	DiskUsedBytes    uint64                    `json:"disk_used_bytes"`
	DiskFreeBytes    uint64                    `json:"disk_free_bytes"`
	WorkspaceBytes   int64                     `json:"workspace_bytes"`
	ReclaimableBytes int64                     `json:"reclaimable_bytes"`
	ThreadCount      int                       `json:"thread_count"`
	Categories       []storageCategoryUsageDTO `json:"categories"`
	ScannedAt        int64                     `json:"scanned_at,omitempty"`
	Error            string                    `json:"error,omitempty"`
}

type storageCleanupTargetDTO struct {
	Name  string `json:"name"`
	Path  string `json:"path,omitempty"`
	Bytes int64  `json:"bytes"`
	Kind  string `json:"kind,omitempty"`
}

type storageThreadEntryDTO struct {
	ThreadID         string                    `json:"thread_id"`
	ThreadTitle      string                    `json:"thread_title"`
	ChannelID        string                    `json:"channel_id"`
	ChannelName      string                    `json:"channel_name,omitempty"`
	NodeID           string                    `json:"node_id"`
	NodeOnline       bool                      `json:"node_online"`
	WorkspaceType    string                    `json:"workspace_type"`
	WorkspacePath    string                    `json:"workspace_path"`
	SourceRepoPath   string                    `json:"source_repo_path,omitempty"`
	BranchName       string                    `json:"branch_name,omitempty"`
	BaseRef          string                    `json:"base_ref,omitempty"`
	TotalBytes       int64                     `json:"total_bytes"`
	ReclaimableBytes int64                     `json:"reclaimable_bytes"`
	DepsBytes        int64                     `json:"deps_bytes,omitempty"`
	CleanupTargets   []storageCleanupTargetDTO `json:"cleanup_targets,omitempty"`
	Protected        bool                      `json:"protected"`
	ProtectedCode    string                    `json:"protected_code,omitempty"`
	ProtectedReason  string                    `json:"protected_reason,omitempty"`
	CanCleanDeps     bool                      `json:"can_clean_deps"`
	SyncbackAvail    bool                      `json:"syncback_available,omitempty"`
	Status           string                    `json:"status"`
	Error            string                    `json:"error,omitempty"`
	ScannedAt        int64                     `json:"scanned_at,omitempty"`
	UpdatedAt        int64                     `json:"updated_at,omitempty"`
}

type storageOverviewDTO struct {
	ScannedAt             int64                     `json:"scanned_at,omitempty"`
	Nodes                 []storageNodeSummaryDTO   `json:"nodes"`
	Categories            []storageCategoryUsageDTO `json:"categories"`
	Threads               []storageThreadEntryDTO   `json:"threads"`
	TotalWorkspaceBytes   int64                     `json:"total_workspace_bytes"`
	TotalReclaimableBytes int64                     `json:"total_reclaimable_bytes"`
}

type storageNodeScanResultDTO struct {
	NodeID    string `json:"node_id"`
	OK        bool   `json:"ok"`
	Error     string `json:"error,omitempty"`
	ScannedAt int64  `json:"scanned_at,omitempty"`
}

type storageScanResponseDTO struct {
	storageOverviewDTO
	NodeResults []storageNodeScanResultDTO `json:"node_results,omitempty"`
}

type storageCleanupPreviewReq struct {
	ThreadIDs []string `json:"thread_ids"`
	Mode      string   `json:"mode,omitempty"`
}

type storageCleanupPreviewItemDTO struct {
	ThreadID         string                    `json:"thread_id"`
	ThreadTitle      string                    `json:"thread_title"`
	NodeID           string                    `json:"node_id"`
	WorkspacePath    string                    `json:"workspace_path"`
	CanClean         bool                      `json:"can_clean"`
	ReclaimableBytes int64                     `json:"reclaimable_bytes"`
	Targets          []storageCleanupTargetDTO `json:"targets"`
	SkipReason       string                    `json:"skip_reason,omitempty"`
}

type storageCleanupPreviewRespDTO struct {
	PreviewID             string                         `json:"preview_id"`
	Mode                  string                         `json:"mode"`
	TotalReclaimableBytes int64                          `json:"total_reclaimable_bytes"`
	CleanableCount        int                            `json:"cleanable_count"`
	SkippedCount          int                            `json:"skipped_count"`
	Items                 []storageCleanupPreviewItemDTO `json:"items"`
	Warnings              []string                       `json:"warnings,omitempty"`
	CreatedAt             int64                          `json:"created_at"`
}

type storageCleanupExecuteReq struct {
	PreviewID string   `json:"preview_id"`
	ThreadIDs []string `json:"thread_ids"`
	Mode      string   `json:"mode,omitempty"`
	Confirm   bool     `json:"confirm"`
}

type storageCleanupExecuteItemDTO struct {
	ThreadID       string   `json:"thread_id"`
	ThreadTitle    string   `json:"thread_title,omitempty"`
	NodeID         string   `json:"node_id,omitempty"`
	Status         string   `json:"status"`
	FreedBytes     int64    `json:"freed_bytes"`
	RemovedTargets []string `json:"removed_targets,omitempty"`
	Reason         string   `json:"reason,omitempty"`
	Error          string   `json:"error,omitempty"`
}

type storageCleanupExecuteRespDTO struct {
	FreedBytes     int64                          `json:"freed_bytes"`
	SucceededCount int                            `json:"succeeded_count"`
	SkippedCount   int                            `json:"skipped_count"`
	FailedCount    int                            `json:"failed_count"`
	Results        []storageCleanupExecuteItemDTO `json:"results"`
}

type syncbackConflictDTO struct {
	Path   string `json:"path"`
	Type   string `json:"type"`
	Detail string `json:"detail,omitempty"`
}

type syncbackPreviewRespDTO struct {
	PreviewID    string                `json:"preview_id"`
	ThreadID     string                `json:"thread_id"`
	ThreadTitle  string                `json:"thread_title,omitempty"`
	NodeID       string                `json:"node_id"`
	SourcePath   string                `json:"source_path"`
	SourceBranch string                `json:"source_branch,omitempty"`
	TargetPath   string                `json:"target_path"`
	TargetRef    string                `json:"target_ref,omitempty"`
	SourceDirty  bool                  `json:"source_dirty"`
	TargetDirty  bool                  `json:"target_dirty"`
	ChangedFiles int                   `json:"changed_files"`
	HasConflicts bool                  `json:"has_conflicts"`
	CanApply     bool                  `json:"can_apply"`
	BlockReason  string                `json:"block_reason,omitempty"`
	Conflicts    []syncbackConflictDTO `json:"conflicts"`
	Stat         string                `json:"stat,omitempty"`
	Patch        string                `json:"patch,omitempty"`
	Truncated    bool                  `json:"truncated,omitempty"`
	CreatedAt    int64                 `json:"created_at"`
}

type syncbackExecuteReq struct {
	PreviewID string `json:"preview_id"`
	Confirm   bool   `json:"confirm"`
}

type syncbackExecuteRespDTO struct {
	OK           bool                  `json:"ok"`
	ThreadID     string                `json:"thread_id"`
	AppliedFiles int                   `json:"applied_files,omitempty"`
	CommitSHA    string                `json:"commit_sha,omitempty"`
	Message      string                `json:"message,omitempty"`
	Conflicts    []syncbackConflictDTO `json:"conflicts,omitempty"`
	Error        string                `json:"error,omitempty"`
}

type cleanupThreadPlan struct {
	ThreadID  string
	NodeID    string
	SizeBasis string
	Targets   []workspace.DepCleanupTarget
}

type cleanupPreviewSnapshot struct {
	ID        string
	CreatedAt time.Time
	Plans     map[string]cleanupThreadPlan
}

type syncbackPreviewSnapshot struct {
	ID        string
	ThreadID  string
	NodeID    string
	PlanID    string
	CreatedAt time.Time
}

type storagePreviewStore struct {
	mu       sync.Mutex
	cleanups map[string]cleanupPreviewSnapshot
	syncback map[string]syncbackPreviewSnapshot
}

func newStoragePreviewID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b[:]))
}

func (ps *storagePreviewStore) pruneLocked(now time.Time) {
	if ps.cleanups == nil {
		ps.cleanups = make(map[string]cleanupPreviewSnapshot)
	}
	if ps.syncback == nil {
		ps.syncback = make(map[string]syncbackPreviewSnapshot)
	}
	for id, p := range ps.cleanups {
		if now.Sub(p.CreatedAt) > storagePreviewTTL {
			delete(ps.cleanups, id)
		}
	}
	for len(ps.cleanups) >= maxStoredPreviews {
		var oldestID string
		var oldestAt time.Time
		for id, p := range ps.cleanups {
			if oldestID == "" || p.CreatedAt.Before(oldestAt) {
				oldestID = id
				oldestAt = p.CreatedAt
			}
		}
		if oldestID == "" {
			break
		}
		delete(ps.cleanups, oldestID)
	}
	for id, p := range ps.syncback {
		if now.Sub(p.CreatedAt) > storagePreviewTTL {
			delete(ps.syncback, id)
		}
	}
	for len(ps.syncback) >= maxStoredPreviews {
		var oldestID string
		var oldestAt time.Time
		for id, p := range ps.syncback {
			if oldestID == "" || p.CreatedAt.Before(oldestAt) {
				oldestID = id
				oldestAt = p.CreatedAt
			}
		}
		if oldestID == "" {
			break
		}
		delete(ps.syncback, oldestID)
	}
}

func (ps *storagePreviewStore) putCleanup(p cleanupPreviewSnapshot) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.pruneLocked(time.Now())
	ps.cleanups[p.ID] = p
}

func (ps *storagePreviewStore) takeCleanup(id string) (cleanupPreviewSnapshot, bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.pruneLocked(time.Now())
	p, ok := ps.cleanups[id]
	if ok {
		delete(ps.cleanups, id)
	}
	return p, ok
}

func (ps *storagePreviewStore) putSyncback(p syncbackPreviewSnapshot) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.pruneLocked(time.Now())
	ps.syncback[p.ID] = p
}

func (ps *storagePreviewStore) takeSyncback(id, threadID string) (syncbackPreviewSnapshot, bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.pruneLocked(time.Now())
	p, ok := ps.syncback[id]
	if !ok || p.ThreadID != threadID {
		return syncbackPreviewSnapshot{}, false
	}
	delete(ps.syncback, id)
	return p, true
}

func decodeStrictJSON(r io.Reader, dst any) error {
	dec := json.NewDecoder(io.LimitReader(r, maxStorageRequestBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("unexpected trailing JSON content")
	}
	return nil
}

func isValidThreadID(id string) bool {
	if id == "" || id == "." || id == ".." {
		return false
	}
	if strings.ContainsAny(id, "/\\\x00") || strings.Contains(id, "..") {
		return false
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func pickStorageSize(logical, allocated int64, basis string) int64 {
	if basis == "allocated_bytes" {
		return allocated
	}
	return logical
}

func storageCategoryMeta(raw string) (key, label string) {
	switch raw {
	case workspace.StorageCategoryWorktreeFiles:
		return "worktree", "工作树文件"
	case workspace.StorageCategoryIndependentDeps:
		return "deps", "独立依赖目录"
	case workspace.StorageCategorySharedLinks:
		return "shared_links", "共享依赖链接"
	case workspace.StorageCategoryGitObjects:
		return "git_objects", "对象库与快照"
	case workspace.StorageCategoryDAGTemp:
		return "dag_temp", "任务图临时区"
	default:
		return "other", "其他"
	}
}

func (s *Server) listAllThreads(ctx context.Context) ([]store.Thread, error) {
	var all []store.Thread
	var cursor *store.ThreadCursor
	for i := 0; i < 50; i++ {
		page, hasMore, err := s.store.ListThreadsPage(ctx, cursor, 200)
		if err != nil {
			return nil, err
		}
		all = append(all, page...)
		if !hasMore || len(page) == 0 {
			break
		}
		last := page[len(page)-1]
		cursor = &store.ThreadCursor{UpdatedAt: last.UpdatedAt, ID: last.ID}
	}
	return all, nil
}

func (s *Server) storageNodes(filterNodeID string) []node.NodeInfo {
	filterNodeID = strings.TrimSpace(filterNodeID)
	if filterNodeID == "all" {
		filterNodeID = ""
	}
	var infos []node.NodeInfo
	if s.nodeMgr != nil {
		infos = s.nodeMgr.ListNodes()
	} else {
		infos = []node.NodeInfo{{
			ID:      node.LocalNodeID,
			Name:    "本机 (Hub)",
			Online:  true,
			IsLocal: true,
			Capabilities: node.NodeCapabilities{
				WorkspaceTaskRPC: s.wsMgr != nil,
				VerifyExec:       true,
				LocalWorktree:    s.wsMgr != nil,
				StorageRPC:       s.wsMgr != nil,
			},
		}}
	}
	if filterNodeID == "" {
		return infos
	}
	filtered := make([]node.NodeInfo, 0, 1)
	for _, n := range infos {
		if n.ID == filterNodeID {
			filtered = append(filtered, n)
		}
	}
	return filtered
}

func (s *Server) executorForNode(nodeID string) (node.Executor, error) {
	nid := node.NormalizeNodeID(nodeID)
	if s.nodeMgr != nil {
		return s.nodeMgr.Get(nid)
	}
	if nid == node.LocalNodeID && s.wsMgr != nil {
		return node.NewLocalNode(s.wsMgr, nil), nil
	}
	if nid == node.LocalNodeID {
		return nil, errors.New("workspace manager not configured")
	}
	return nil, node.ErrNodeOffline
}

func (s *Server) threadProtection(ctx context.Context, threadID string) scheduler.ThreadProtection {
	if s.sched == nil {
		return scheduler.ThreadProtection{
			Protected: true,
			Code:      "state_unknown",
			Reason:    "调度器未挂载，无法可靠判断会话运行状态，受保护不可清理",
		}
	}
	return s.sched.ThreadProtection(ctx, threadID)
}

func (s *Server) buildStorageOverview(ctx context.Context, filterNodeID string) (storageScanResponseDTO, error) {
	now := time.Now().Unix()
	threads, err := s.listAllThreads(ctx)
	if err != nil {
		return storageScanResponseDTO{}, err
	}
	channels, _ := s.store.ListChannels(ctx)
	chNames := make(map[string]string, len(channels))
	for _, ch := range channels {
		chNames[ch.ID] = ch.Name
	}

	nodes := s.storageNodes(filterNodeID)
	nodeMap := make(map[string]storageNodeSummaryDTO, len(nodes))
	nodeReports := make(map[string]*workspace.StorageReport, len(nodes))
	nodeResults := make([]storageNodeScanResultDTO, 0, len(nodes))
	globalCats := make(map[string]*storageCategoryUsageDTO)
	var totalWS, totalReclaimable int64

	nodeSummaries := make([]storageNodeSummaryDTO, 0, len(nodes))
	for _, n := range nodes {
		ns := storageNodeSummaryDTO{
			NodeID:     n.ID,
			NodeName:   n.Name,
			IsLocal:    n.IsLocal,
			Online:     n.Online,
			Status:     "ok",
			Categories: []storageCategoryUsageDTO{},
			ScannedAt:  now,
		}
		if !n.Online {
			ns.Status = "offline"
			ns.Error = "节点离线"
			nodeSummaries = append(nodeSummaries, ns)
			nodeMap[n.ID] = ns
			nodeResults = append(nodeResults, storageNodeScanResultDTO{
				NodeID: n.ID, OK: false, Error: ns.Error, ScannedAt: now,
			})
			continue
		}
		exec, eErr := s.executorForNode(n.ID)
		if eErr != nil {
			ns.Status = "error"
			ns.Error = eErr.Error()
			nodeSummaries = append(nodeSummaries, ns)
			nodeMap[n.ID] = ns
			nodeResults = append(nodeResults, storageNodeScanResultDTO{
				NodeID: n.ID, OK: false, Error: ns.Error, ScannedAt: now,
			})
			continue
		}
		report, rErr := exec.InspectStorage(ctx, workspace.StorageStatsRequest{
			IncludeCandidates: true,
		})
		if rErr != nil {
			ns.Status = "error"
			if errors.Is(rErr, node.ErrStorageRPCUnsupported) {
				ns.Error = fmt.Sprintf("执行节点 %s 版本较旧，不支持存储扫描，请升级 Worker", n.ID)
			} else {
				ns.Error = rErr.Error()
			}
			nodeSummaries = append(nodeSummaries, ns)
			nodeMap[n.ID] = ns
			nodeResults = append(nodeResults, storageNodeScanResultDTO{
				NodeID: n.ID, OK: false, Error: ns.Error, ScannedAt: now,
			})
			continue
		}

		basis := report.Accounting.SizeBasis
		if report.Snapshot.DiskSupported {
			ns.DiskTotalBytes = report.Snapshot.DiskTotalBytes
			ns.DiskFreeBytes = report.Snapshot.DiskAvailBytes
			if ns.DiskFreeBytes == 0 {
				ns.DiskFreeBytes = report.Snapshot.DiskFreeBytes
			}
			if report.Snapshot.DiskTotalBytes >= report.Snapshot.DiskFreeBytes {
				ns.DiskUsedBytes = report.Snapshot.DiskTotalBytes - report.Snapshot.DiskFreeBytes
			}
		}
		ns.WorkspaceBytes = pickStorageSize(report.Snapshot.TotalLogicalBytes, report.Snapshot.TotalAllocated, basis)
		ns.ReclaimableBytes = pickStorageSize(report.ReclaimableLogical, report.ReclaimableAlloc, basis)
		totalWS += ns.WorkspaceBytes
		totalReclaimable += ns.ReclaimableBytes

		catOrder := []string{
			workspace.StorageCategoryWorktreeFiles,
			workspace.StorageCategoryIndependentDeps,
			workspace.StorageCategorySharedLinks,
			workspace.StorageCategoryGitObjects,
			workspace.StorageCategoryDAGTemp,
			workspace.StorageCategoryOther,
		}
		for _, rawCat := range catOrder {
			u, ok := report.Categories[rawCat]
			if !ok {
				continue
			}
			b := pickStorageSize(u.LogicalBytes, u.AllocatedBytes, basis)
			key, label := storageCategoryMeta(rawCat)
			if b == 0 && u.FileCount == 0 && u.SymlinkCount == 0 {
				continue
			}
			ns.Categories = append(ns.Categories, storageCategoryUsageDTO{
				Key:   key,
				Label: label,
				Bytes: b,
				Count: u.FileCount + u.SymlinkCount,
			})
			gc := globalCats[key]
			if gc == nil {
				gc = &storageCategoryUsageDTO{Key: key, Label: label}
				globalCats[key] = gc
			}
			gc.Bytes += b
			gc.Count += u.FileCount + u.SymlinkCount
		}

		nodeReports[n.ID] = report
		nodeSummaries = append(nodeSummaries, ns)
		nodeMap[n.ID] = ns
		nodeResults = append(nodeResults, storageNodeScanResultDTO{
			NodeID: n.ID, OK: true, ScannedAt: now,
		})
	}

	// Build candidate and workspace lookup by node + threadID (rel_path).
	wsByNode := make(map[string]map[string]workspace.WorkspaceStorageEntry, len(nodeReports))
	candsByNode := make(map[string]map[string][]workspace.DepCleanupCandidate, len(nodeReports))
	for nid, report := range nodeReports {
		wmap := make(map[string]workspace.WorkspaceStorageEntry, len(report.Workspaces))
		for _, ws := range report.Workspaces {
			wmap[ws.RelPath] = ws
		}
		wsByNode[nid] = wmap
		cmap := make(map[string][]workspace.DepCleanupCandidate)
		for _, c := range report.CleanupCandidates {
			cmap[c.WorkspaceRelPath] = append(cmap[c.WorkspaceRelPath], c)
		}
		candsByNode[nid] = cmap
	}

	threadCountByNode := make(map[string]int)
	threadEntries := make([]storageThreadEntryDTO, 0, len(threads))
	filterNodeID = strings.TrimSpace(filterNodeID)
	if filterNodeID == "all" {
		filterNodeID = ""
	}
	for _, th := range threads {
		nid := strings.TrimSpace(th.NodeID)
		if nid == "" {
			nid = node.LocalNodeID
		}
		if filterNodeID != "" && nid != filterNodeID {
			continue
		}
		ns, knownNode := nodeMap[nid]
		entry := storageThreadEntryDTO{
			ThreadID:      th.ID,
			ThreadTitle:   th.Title,
			ChannelID:     th.ChannelID,
			ChannelName:   chNames[th.ChannelID],
			NodeID:        nid,
			NodeOnline:    knownNode && ns.Online,
			WorkspaceType: th.WorkspaceType,
			WorkspacePath: th.WorkspacePath,
			BranchName:    th.BranchName,
			BaseRef:       th.BaseRef,
			Status:        "ok",
			ScannedAt:     now,
			UpdatedAt:     th.UpdatedAt,
		}
		if strings.TrimSpace(th.NodeID) == "" {
			entry.Protected = true
			entry.ProtectedCode = "state_unknown"
			entry.ProtectedReason = "该存量会话缺少执行节点归属，受保护不可清理"
			entry.Status = "protected"
			threadEntries = append(threadEntries, entry)
			continue
		}
		threadCountByNode[nid]++
		if !knownNode || !ns.Online {
			entry.NodeOnline = false
			entry.Protected = true
			entry.ProtectedCode = "node_offline"
			entry.ProtectedReason = "执行节点离线，无法扫描或清理"
			entry.Status = "offline"
			entry.Error = "节点离线"
			threadEntries = append(threadEntries, entry)
			continue
		}
		report := nodeReports[nid]
		if report == nil {
			entry.Protected = true
			entry.ProtectedCode = "scan_error"
			entry.ProtectedReason = "节点存储扫描失败，无法确认状态"
			entry.Status = "error"
			entry.Error = ns.Error
			threadEntries = append(threadEntries, entry)
			continue
		}

		basis := report.Accounting.SizeBasis
		ws, hasWS := wsByNode[nid][th.ID]
		if hasWS {
			entry.TotalBytes = pickStorageSize(ws.LogicalBytes, ws.AllocatedBytes, basis)
			if depCat, ok := ws.Categories[workspace.StorageCategoryIndependentDeps]; ok {
				entry.DepsBytes = pickStorageSize(depCat.LogicalBytes, depCat.AllocatedBytes, basis)
			}
			if ws.IsLocalSnapshot {
				entry.WorkspaceType = "managed_local"
				entry.SourceRepoPath = ws.SourcePath
				entry.SyncbackAvail = true
			}
			if ws.Branch != "" && entry.BranchName == "" {
				entry.BranchName = ws.Branch
			}
		}

		prot := s.threadProtection(ctx, th.ID)
		switch {
		case prot.Protected:
			entry.Protected = true
			entry.ProtectedCode = prot.Code
			entry.ProtectedReason = prot.Reason
			entry.Status = "protected"
		case th.WorkspaceType == "dir":
			entry.Protected = true
			entry.ProtectedCode = "direct_dir"
			entry.ProtectedReason = "普通目录直连模式不执行清理，以保护原目录"
			entry.Status = "protected"
		case !hasWS && th.WorkspacePath != "":
			entry.Protected = true
			entry.ProtectedCode = "not_managed_worktree"
			entry.ProtectedReason = "未在受管工作区根目录找到该会话目录"
			entry.Status = "protected"
		case hasWS && ws.DirtyCheckError != "":
			entry.Protected = true
			entry.ProtectedCode = "state_unknown"
			entry.ProtectedReason = "无法可靠判断工作区是否干净：" + ws.DirtyCheckError
			entry.Status = "protected"
		case hasWS && ws.Dirty:
			entry.Protected = true
			entry.ProtectedCode = "workspace_dirty"
			entry.ProtectedReason = "工作区存在未提交改动，受保护不可清理"
			entry.Status = "protected"
		}

		if hasWS && !entry.Protected {
			for _, c := range candsByNode[nid][th.ID] {
				if !c.Eligible {
					continue
				}
				b := pickStorageSize(c.LogicalBytes, c.AllocatedBytes, basis)
				entry.ReclaimableBytes += b
				entry.CleanupTargets = append(entry.CleanupTargets, storageCleanupTargetDTO{
					Name:  c.DepRelPath,
					Path:  c.DepRelPath,
					Bytes: b,
					Kind:  "deps",
				})
			}
			entry.CanCleanDeps = len(entry.CleanupTargets) > 0
		}

		threadEntries = append(threadEntries, entry)
	}

	for i := range nodeSummaries {
		nodeSummaries[i].ThreadCount = threadCountByNode[nodeSummaries[i].NodeID]
	}

	catOrderKeys := []string{"worktree", "deps", "shared_links", "git_objects", "dag_temp", "other"}
	categories := make([]storageCategoryUsageDTO, 0, len(globalCats))
	for _, k := range catOrderKeys {
		if c := globalCats[k]; c != nil {
			categories = append(categories, *c)
		}
	}

	return storageScanResponseDTO{
		storageOverviewDTO: storageOverviewDTO{
			ScannedAt:             now,
			Nodes:                 nodeSummaries,
			Categories:            categories,
			Threads:               threadEntries,
			TotalWorkspaceBytes:   totalWS,
			TotalReclaimableBytes: totalReclaimable,
		},
		NodeResults: nodeResults,
	}, nil
}

func (s *Server) handleStorageOverview(w http.ResponseWriter, r *http.Request) {
	res, err := s.buildStorageOverview(r.Context(), r.URL.Query().Get("node_id"))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res.storageOverviewDTO)
}

func (s *Server) handleStorageScan(w http.ResponseWriter, r *http.Request) {
	var req struct {
		NodeID string `json:"node_id,omitempty"`
	}
	if r.Body != nil {
		if err := decodeStrictJSON(r.Body, &req); err != nil && !errors.Is(err, io.EOF) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request: " + err.Error()})
			return
		}
	}
	res, err := s.buildStorageOverview(r.Context(), req.NodeID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func dedupeAndValidateThreadIDs(ids []string) ([]string, error) {
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if !isValidThreadID(id) {
			return nil, fmt.Errorf("invalid thread_id %q", raw)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	if len(out) == 0 {
		return nil, errors.New("thread_ids is required")
	}
	sort.Strings(out)
	return out, nil
}

func (s *Server) handleStorageCleanupPreview(w http.ResponseWriter, r *http.Request) {
	var req storageCleanupPreviewReq
	if err := decodeStrictJSON(r.Body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request: " + err.Error()})
		return
	}
	if req.Mode != "" && req.Mode != "deps" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unsupported cleanup mode"})
		return
	}
	threadIDs, err := dedupeAndValidateThreadIDs(req.ThreadIDs)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	ctx := r.Context()
	now := time.Now()
	resp := storageCleanupPreviewRespDTO{
		PreviewID: newStoragePreviewID("prev"),
		Mode:      "deps",
		Items:     make([]storageCleanupPreviewItemDTO, 0, len(threadIDs)),
		Warnings:  []string{"依赖目录清理后，若需再次运行测试或构建需重新安装依赖。"},
		CreatedAt: now.Unix(),
	}
	plans := make(map[string]cleanupThreadPlan)

	for _, tid := range threadIDs {
		th, terr := s.store.GetThread(ctx, tid)
		if terr != nil {
			resp.Items = append(resp.Items, storageCleanupPreviewItemDTO{
				ThreadID:   tid,
				CanClean:   false,
				Targets:    []storageCleanupTargetDTO{},
				SkipReason: "会话不存在或无法读取",
			})
			resp.SkippedCount++
			continue
		}
		item := storageCleanupPreviewItemDTO{
			ThreadID:      th.ID,
			ThreadTitle:   th.Title,
			NodeID:        strings.TrimSpace(th.NodeID),
			WorkspacePath: th.WorkspacePath,
			Targets:       []storageCleanupTargetDTO{},
		}
		if item.NodeID == "" {
			item.SkipReason = "存量会话缺少执行节点归属，受保护不可清理"
			resp.Items = append(resp.Items, item)
			resp.SkippedCount++
			continue
		}
		if th.WorkspaceType == "dir" {
			item.SkipReason = "普通目录直连模式不执行清理，以保护原目录"
			resp.Items = append(resp.Items, item)
			resp.SkippedCount++
			continue
		}
		if prot := s.threadProtection(ctx, th.ID); prot.Protected {
			item.SkipReason = prot.Reason
			resp.Items = append(resp.Items, item)
			resp.SkippedCount++
			continue
		}
		exec, eErr := s.executorForNode(item.NodeID)
		if eErr != nil {
			item.SkipReason = "执行节点离线或不可用：" + eErr.Error()
			resp.Items = append(resp.Items, item)
			resp.SkippedCount++
			continue
		}
		preview, pErr := exec.PreviewDepCleanup(ctx, workspace.DepCleanupPreviewRequest{
			Workspaces: []string{th.ID},
		})
		if pErr != nil {
			if errors.Is(pErr, node.ErrStorageRPCUnsupported) {
				item.SkipReason = fmt.Sprintf("执行节点 %s 版本较旧，不支持依赖清理，请升级 Worker", item.NodeID)
			} else {
				item.SkipReason = "预览失败：" + pErr.Error()
			}
			resp.Items = append(resp.Items, item)
			resp.SkippedCount++
			continue
		}

		basis := preview.Accounting.SizeBasis
		var targets []workspace.DepCleanupTarget
		var skipReasons []string
		for _, c := range preview.Candidates {
			if !c.Eligible {
				if c.Reason != "" {
					skipReasons = append(skipReasons, fmt.Sprintf("%s: %s", c.DepRelPath, c.Reason))
				}
				continue
			}
			b := pickStorageSize(c.LogicalBytes, c.AllocatedBytes, basis)
			item.ReclaimableBytes += b
			item.Targets = append(item.Targets, storageCleanupTargetDTO{
				Name:  c.DepRelPath,
				Path:  c.DepRelPath,
				Bytes: b,
				Kind:  "deps",
			})
			targets = append(targets, workspace.DepCleanupTarget{
				WorkspaceRelPath:    c.WorkspaceRelPath,
				DepRelPath:          c.DepRelPath,
				ExpectedFingerprint: c.Fingerprint,
			})
		}
		if len(targets) == 0 {
			if len(skipReasons) > 0 {
				item.SkipReason = strings.Join(skipReasons, "；")
			} else if len(preview.Errors) > 0 {
				item.SkipReason = preview.Errors[0].Message
			} else {
				item.SkipReason = "无符合第一阶段安全条件的可清理依赖目录"
			}
			resp.Items = append(resp.Items, item)
			resp.SkippedCount++
			continue
		}
		item.CanClean = true
		resp.CleanableCount++
		resp.TotalReclaimableBytes += item.ReclaimableBytes
		resp.Items = append(resp.Items, item)
		plans[th.ID] = cleanupThreadPlan{
			ThreadID:  th.ID,
			NodeID:    item.NodeID,
			SizeBasis: basis,
			Targets:   targets,
		}
	}

	s.previews.putCleanup(cleanupPreviewSnapshot{
		ID:        resp.PreviewID,
		CreatedAt: now,
		Plans:     plans,
	})
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleStorageCleanupExecute(w http.ResponseWriter, r *http.Request) {
	var req storageCleanupExecuteReq
	if err := decodeStrictJSON(r.Body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request: " + err.Error()})
		return
	}
	if req.Mode != "" && req.Mode != "deps" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unsupported cleanup mode"})
		return
	}
	if !req.Confirm {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "必须显式确认（confirm=true）后才能执行清理"})
		return
	}
	previewID := strings.TrimSpace(req.PreviewID)
	if previewID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请先执行预览并传入 preview_id"})
		return
	}
	threadIDs, err := dedupeAndValidateThreadIDs(req.ThreadIDs)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	snap, ok := s.previews.takeCleanup(previewID)
	if !ok {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "清理预览不存在或已过期，请重新预览后再执行"})
		return
	}
	for _, tid := range threadIDs {
		if _, exists := snap.Plans[tid]; !exists {
			writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("会话 %s 不在当前有效预览的可清理列表中，请重新预览", tid)})
			return
		}
	}

	ctx := r.Context()
	resp := storageCleanupExecuteRespDTO{
		Results: make([]storageCleanupExecuteItemDTO, 0, len(threadIDs)),
	}
	for _, tid := range threadIDs {
		plan := snap.Plans[tid]
		item := storageCleanupExecuteItemDTO{
			ThreadID: tid,
			NodeID:   plan.NodeID,
		}
		th, terr := s.store.GetThread(ctx, tid)
		if terr != nil {
			item.Status = "skipped"
			item.Reason = "会话不存在或无法读取"
			resp.SkippedCount++
			resp.Results = append(resp.Results, item)
			continue
		}
		item.ThreadTitle = th.Title
		if node.NormalizeNodeID(th.NodeID) != node.NormalizeNodeID(plan.NodeID) || strings.TrimSpace(th.NodeID) == "" {
			item.Status = "skipped"
			item.Reason = "会话执行节点已变化或归属不明，已跳过清理"
			resp.SkippedCount++
			resp.Results = append(resp.Results, item)
			continue
		}
		if th.WorkspaceType == "dir" {
			item.Status = "skipped"
			item.Reason = "普通目录直连模式不执行清理，以保护原目录"
			resp.SkippedCount++
			resp.Results = append(resp.Results, item)
			continue
		}
		if s.sched == nil {
			item.Status = "skipped"
			item.Reason = "调度器未挂载，无法可靠判断会话运行状态，已拒绝清理"
			resp.SkippedCount++
			resp.Results = append(resp.Results, item)
			continue
		}

		exec, eErr := s.executorForNode(plan.NodeID)
		if eErr != nil {
			item.Status = "failed"
			item.Error = "执行节点离线或不可用：" + eErr.Error()
			resp.FailedCount++
			resp.Results = append(resp.Results, item)
			continue
		}

		var cleanRes *workspace.CleanupResult
		prot, cleanErr := s.sched.WithThreadCleanupLock(ctx, tid, func() error {
			var cerr error
			cleanRes, cerr = exec.CleanDeps(ctx, workspace.DepCleanupRequest{
				Targets:            plan.Targets,
				RequireFingerprint: true,
			})
			return cerr
		})
		if prot.Protected {
			item.Status = "skipped"
			item.Reason = prot.Reason
			resp.SkippedCount++
			resp.Results = append(resp.Results, item)
			continue
		}
		if cleanErr != nil {
			item.Status = "failed"
			if errors.Is(cleanErr, node.ErrStorageRPCUnsupported) {
				item.Error = fmt.Sprintf("执行节点 %s 版本较旧，不支持依赖清理，请升级 Worker", plan.NodeID)
			} else {
				item.Error = cleanErr.Error()
			}
			resp.FailedCount++
			resp.Results = append(resp.Results, item)
			continue
		}

		basis := cleanRes.Accounting.SizeBasis
		item.FreedBytes = pickStorageSize(cleanRes.RemovedLogicalBytes, cleanRes.RemovedAllocatedBytes, basis)
		var skipReasons, failMsgs []string
		for _, rItem := range cleanRes.Items {
			switch rItem.Status {
			case workspace.StorageCleanStatusRemoved:
				item.RemovedTargets = append(item.RemovedTargets, rItem.DepRelPath)
			case workspace.StorageCleanStatusSkipped:
				reason := rItem.Reason
				if reason == "" {
					reason = rItem.ReasonCode
				}
				skipReasons = append(skipReasons, fmt.Sprintf("%s: %s", rItem.DepRelPath, reason))
			case workspace.StorageCleanStatusFailed:
				msg := rItem.Error
				if msg == "" {
					msg = rItem.Reason
				}
				failMsgs = append(failMsgs, fmt.Sprintf("%s: %s", rItem.DepRelPath, msg))
			}
		}

		switch {
		case cleanRes.RemovedCount > 0:
			item.Status = "cleaned"
			if len(skipReasons) > 0 {
				item.Reason = "部分跳过：" + strings.Join(skipReasons, "；")
			}
			if len(failMsgs) > 0 {
				item.Error = "部分失败：" + strings.Join(failMsgs, "；")
			}
			resp.SucceededCount++
			resp.FreedBytes += item.FreedBytes
		case cleanRes.FailedCount > 0:
			item.Status = "failed"
			item.Error = strings.Join(failMsgs, "；")
			resp.FailedCount++
		default:
			item.Status = "skipped"
			if len(skipReasons) > 0 {
				item.Reason = strings.Join(skipReasons, "；")
			} else {
				item.Reason = "执行复核后无可清理项"
			}
			resp.SkippedCount++
		}
		resp.Results = append(resp.Results, item)
	}
	writeJSON(w, http.StatusOK, resp)
}

func mapApplyConflicts(entries []workspace.LocalChangeEntry, dirty bool, dirtyStatus string) []syncbackConflictDTO {
	out := make([]syncbackConflictDTO, 0, len(entries)+1)
	if dirty {
		detail := "托管工作区存在未提交改动，请先提交后再回源"
		if strings.TrimSpace(dirtyStatus) != "" {
			detail += "\n" + strings.TrimSpace(dirtyStatus)
		}
		out = append(out, syncbackConflictDTO{
			Path:   ".",
			Type:   "dirty_target",
			Detail: detail,
		})
	}
	for _, c := range entries {
		kind := "content"
		if c.Action == workspace.LocalChangeDelete || strings.Contains(c.Reason, "删除") {
			kind = "delete_modify"
		} else if strings.Contains(c.Reason, "外部修改") || strings.Contains(c.Reason, "外部新增") {
			kind = "both_modified"
		}
		out = append(out, syncbackConflictDTO{
			Path:   c.Path,
			Type:   kind,
			Detail: c.Reason,
		})
	}
	return out
}

func buildApplyPatchAndStat(changes []workspace.LocalChangeEntry) (stat, patch string, truncated bool) {
	if len(changes) == 0 {
		return "", "", false
	}
	var adds, mods, dels int
	var patchBuf strings.Builder
	for _, c := range changes {
		switch c.Action {
		case workspace.LocalChangeAdd:
			adds++
		case workspace.LocalChangeDelete:
			dels++
		default:
			mods++
		}
		if c.Patch != "" {
			if strings.Contains(c.Patch, "... [truncated]") {
				truncated = true
			}
			if patchBuf.Len() > 0 && !strings.HasSuffix(patchBuf.String(), "\n") {
				patchBuf.WriteByte('\n')
			}
			patchBuf.WriteString(c.Patch)
		}
	}
	stat = fmt.Sprintf("共 %d 个文件变更（新增 %d，修改 %d，删除 %d）", len(changes), adds, mods, dels)
	return stat, patchBuf.String(), truncated
}

func (s *Server) handleSyncbackPreview(w http.ResponseWriter, r *http.Request) {
	threadID := strings.TrimSpace(r.PathValue("id"))
	if !isValidThreadID(threadID) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid thread id"})
		return
	}
	if r.Body != nil {
		var body struct{}
		if err := decodeStrictJSON(r.Body, &body); err != nil && !errors.Is(err, io.EOF) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "回源预览不接受自定义路径参数"})
			return
		}
	}
	ctx := r.Context()
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if th.WorkspaceType != "worktree" || strings.TrimSpace(th.WorkspacePath) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "该会话不是托管本地工作树"})
		return
	}
	if strings.TrimSpace(th.NodeID) == "" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "存量会话缺少执行节点归属"})
		return
	}
	exec, err := s.executorForNode(th.NodeID)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "执行节点离线或不可用：" + err.Error()})
		return
	}
	res, err := exec.PreviewApplyLocalChanges(ctx, workspace.ApplyLocalChangesRequest{
		WorkspacePath: filepath.Clean(th.WorkspacePath),
		BaseRef:       th.BaseRef,
	})
	if err != nil {
		switch {
		case errors.Is(err, workspace.ErrNotLocalSnapshotWorkspace):
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "该会话不是托管本地快照工作树"})
		case errors.Is(err, node.ErrLocalWorktreeUnsupported):
			writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("执行节点 %s 版本较旧，不支持本地托管工作树回源，请升级 Worker", th.NodeID)})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		return
	}

	now := time.Now()
	stat, patch, truncated := buildApplyPatchAndStat(res.Changes)
	conflicts := mapApplyConflicts(res.Conflicts, res.Dirty, res.DirtyStatus)
	hasConflicts := res.Status == "conflict" || len(conflicts) > 0
	canApply := res.Status == "preview" && !hasConflicts && res.PlanID != ""
	blockReason := ""
	if !canApply {
		blockReason = res.Reason
	}
	previewID := newStoragePreviewID("sb")
	if canApply {
		s.previews.putSyncback(syncbackPreviewSnapshot{
			ID:        previewID,
			ThreadID:  th.ID,
			NodeID:    th.NodeID,
			PlanID:    res.PlanID,
			CreatedAt: now,
		})
	}
	writeJSON(w, http.StatusOK, syncbackPreviewRespDTO{
		PreviewID:    previewID,
		ThreadID:     th.ID,
		ThreadTitle:  th.Title,
		NodeID:       th.NodeID,
		SourcePath:   th.WorkspacePath,
		SourceBranch: th.BranchName,
		TargetPath:   res.SourcePath,
		TargetRef:    res.BaseRef,
		SourceDirty:  res.Dirty,
		ChangedFiles: len(res.Changes),
		HasConflicts: hasConflicts,
		CanApply:     canApply,
		BlockReason:  blockReason,
		Conflicts:    conflicts,
		Stat:         stat,
		Patch:        patch,
		Truncated:    truncated,
		CreatedAt:    now.Unix(),
	})
}

func (s *Server) handleSyncbackExecute(w http.ResponseWriter, r *http.Request) {
	threadID := strings.TrimSpace(r.PathValue("id"))
	if !isValidThreadID(threadID) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid thread id"})
		return
	}
	var req syncbackExecuteReq
	if err := decodeStrictJSON(r.Body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request: " + err.Error()})
		return
	}
	if !req.Confirm {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "必须显式确认（confirm=true）后才能执行回源"})
		return
	}
	previewID := strings.TrimSpace(req.PreviewID)
	if previewID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请先预览回源并传入 preview_id"})
		return
	}
	snap, ok := s.previews.takeSyncback(previewID, threadID)
	if !ok {
		writeJSON(w, http.StatusConflict, syncbackExecuteRespDTO{
			OK:       false,
			ThreadID: threadID,
			Error:    "回源预览不存在、与当前会话不匹配或已过期，请重新预览",
		})
		return
	}

	ctx := r.Context()
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if strings.TrimSpace(th.NodeID) == "" || node.NormalizeNodeID(th.NodeID) != node.NormalizeNodeID(snap.NodeID) {
		writeJSON(w, http.StatusConflict, syncbackExecuteRespDTO{
			OK:       false,
			ThreadID: threadID,
			Error:    "会话执行节点已变化或归属不明，请重新预览",
		})
		return
	}
	exec, err := s.executorForNode(th.NodeID)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, syncbackExecuteRespDTO{
			OK:       false,
			ThreadID: threadID,
			Error:    "执行节点离线或不可用：" + err.Error(),
		})
		return
	}
	if s.sched == nil {
		writeJSON(w, http.StatusConflict, syncbackExecuteRespDTO{
			OK:       false,
			ThreadID: threadID,
			Error:    "调度器未挂载，无法可靠判断会话运行状态，已拒绝回源",
		})
		return
	}

	var res workspace.ApplyLocalChangesResult
	prot, applyErr := s.sched.WithThreadCleanupLock(ctx, threadID, func() error {
		var aerr error
		res, aerr = exec.ApplyLocalChanges(ctx, workspace.ApplyLocalChangesRequest{
			WorkspacePath:  filepath.Clean(th.WorkspacePath),
			BaseRef:        th.BaseRef,
			Confirm:        true,
			ExpectedPlanID: snap.PlanID,
		})
		return aerr
	})
	if prot.Protected {
		writeJSON(w, http.StatusConflict, syncbackExecuteRespDTO{
			OK:       false,
			ThreadID: threadID,
			Error:    prot.Reason,
		})
		return
	}
	if applyErr != nil {
		status := http.StatusInternalServerError
		msg := applyErr.Error()
		if errors.Is(applyErr, workspace.ErrApplyConfirmRequired) || errors.Is(applyErr, workspace.ErrNotLocalSnapshotWorkspace) {
			status = http.StatusBadRequest
		} else if errors.Is(applyErr, node.ErrLocalWorktreeUnsupported) {
			status = http.StatusConflict
			msg = fmt.Sprintf("执行节点 %s 版本较旧，不支持本地托管工作树回源，请升级 Worker", th.NodeID)
		}
		writeJSON(w, status, syncbackExecuteRespDTO{
			OK:       false,
			ThreadID: threadID,
			Error:    msg,
		})
		return
	}

	switch res.Status {
	case "applied":
		writeJSON(w, http.StatusOK, syncbackExecuteRespDTO{
			OK:           true,
			ThreadID:     threadID,
			AppliedFiles: res.AppliedCount,
			CommitSHA:    res.TargetHead,
			Message:      fmt.Sprintf("已成功回源 %d 个文件至原目录", res.AppliedCount),
		})
	case "no_changes":
		writeJSON(w, http.StatusOK, syncbackExecuteRespDTO{
			OK:       true,
			ThreadID: threadID,
			Message:  res.Reason,
		})
	case "conflict":
		writeJSON(w, http.StatusConflict, syncbackExecuteRespDTO{
			OK:        false,
			ThreadID:  threadID,
			Conflicts: mapApplyConflicts(res.Conflicts, res.Dirty, res.DirtyStatus),
			Error:     res.Reason,
		})
	default:
		writeJSON(w, http.StatusInternalServerError, syncbackExecuteRespDTO{
			OK:       false,
			ThreadID: threadID,
			Error:    res.Reason,
		})
	}
}
