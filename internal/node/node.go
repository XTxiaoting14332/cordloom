package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	goruntime "runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// LocalNodeID identifies the Hub machine itself.
const LocalNodeID = store.DefaultNodeID

// ErrNodeOffline is returned when a channel is bound to a worker node that is not connected.
var ErrNodeOffline = errors.New("execution node is offline")

// ErrTurnOutcomeUnknown is returned when a remote runtime.run_turn request had already been
// sent over WebSocket and the connection dropped before a response arrived.
var ErrTurnOutcomeUnknown = errors.New("turn execution outcome unknown after disconnect")

// ErrLocalWorktreeUnsupported is returned when a channel enables managed local
// worktree isolation or requests local snapshot syncback on a node that does
// not advertise the local_worktree capability.
var ErrLocalWorktreeUnsupported = errors.New("execution node does not support managed local worktree isolation; upgrade worker")

// ErrStorageRPCUnsupported is returned when storage inspection or cleanup is
// requested on a node that does not advertise the storage_rpc capability.
var ErrStorageRPCUnsupported = errors.New("execution node does not support storage management RPC; upgrade worker")

// ErrPushTransportUnsupported is returned when bounded checked push or remote
// branch SHA query is requested on a node that does not advertise the
// push_transport capability. Callers must not silently fall back to legacy
// unchecked workspace.push.
var ErrPushTransportUnsupported = errors.New("execution node does not support bounded push transport; upgrade worker")

// InFlightDisconnectError indicates a request was written to the worker WebSocket
// and the connection closed before its response was received.
type InFlightDisconnectError struct {
	NodeID string
	Method string
	Cause  error
}

func (e *InFlightDisconnectError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("node %s disconnected while %s was in flight: %v", e.NodeID, e.Method, e.Cause)
	}
	return fmt.Sprintf("node %s disconnected while %s was in flight", e.NodeID, e.Method)
}

func (e *InFlightDisconnectError) Unwrap() []error {
	if e.Cause != nil {
		return []error{ErrNodeOffline, e.Cause}
	}
	return []error{ErrNodeOffline}
}

// Node protocol/capability versions. Workers that predate the capability
// handshake report ProtocolVersion 0 and empty Capabilities — the Hub must
// treat every capability as absent (safe degrade, never assume support).
const (
	// NodeProtocolVersion is the current Hub<->Worker protocol level.
	NodeProtocolVersion = 2
	// NodeCapabilityVersion fingerprints the capability schema itself.
	NodeCapabilityVersion = 1
)

// NodeCapabilities declares which execution features a node supports.
// Absence (zero value / old worker) means "unknown" — callers must not
// assume the feature exists.
type NodeCapabilities struct {
	// WorkspaceTaskRPC marks support for the managed per-task worktree
	// RPCs (workspace.task_prepare/commit/release, workspace.integrate,
	// workspace.parent_update). DAG write tasks require it on remote
	// nodes; without it they degrade explicitly, never silently to Hub.
	WorkspaceTaskRPC bool `json:"workspace_task_rpc"`
	// VerifyExec marks support for workspace.version/diff/exec — the
	// automated verification path (P1-1/P2-2).
	VerifyExec bool `json:"verify_exec"`
	// LocalWorktree marks support for managed local snapshot worktree
	// isolation (non-git / unborn-git) and preview/apply syncback RPCs.
	// Old workers omit it (false) and MUST be rejected explicitly when
	// local_worktree_enabled is true — never silently degraded to dir.
	LocalWorktree bool `json:"local_worktree"`
	// StorageRPC marks support for read-only storage inspection and
	// Phase-1 dependency cleanup preview/execute RPCs.
	StorageRPC bool `json:"storage_rpc"`
	// PushTransport marks support for bounded checked push
	// (workspace.push_checked), cancel propagation (workspace.push_cancel)
	// and real remote branch SHA query (workspace.remote_ref).
	PushTransport bool `json:"push_transport"`
	// MaxConcurrent is the node's own execution-slot ceiling advertised
	// by the worker. 0 means "use hub default" — the Hub's global
	// max_concurrent_runs remains the authoritative cap either way.
	MaxConcurrent int `json:"max_concurrent"`
}

// NodeInfo describes an execution node (either the local Hub or a connected remote Worker).
type NodeInfo struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Hostname    string   `json:"hostname"`
	OS          string   `json:"os"`
	Arch        string   `json:"arch"`
	Runtimes    []string `json:"runtimes"`
	Online      bool     `json:"online"`
	IsLocal     bool     `json:"is_local"`
	ConnectedAt int64    `json:"connected_at,omitempty"`
	LastSeen    int64    `json:"last_seen,omitempty"`
	// ProtocolVersion/Capabilities are omitted by old workers; the Hub
	// records them verbatim so capability snapshots stay auditable.
	ProtocolVersion int              `json:"protocol_version,omitempty"`
	Capabilities    NodeCapabilities `json:"capabilities,omitempty"`
	// ConnID identifies the live WebSocket connection serving this node
	// (hub-assigned, empty for the local node and for offline entries).
	// Task assignment snapshots capture it so a delayed offline callback
	// can prove which connection generation a claim belonged to.
	ConnID string `json:"conn_id,omitempty"`
	// Version is the node's cordloom build version, reported in hello by
	// workers new enough to include it. Empty means "too old to report" —
	// coordinators must treat the node as not safely upgradable.
	Version string `json:"version,omitempty"`
	// Update is the worker's live auto-update snapshot (capability,
	// local enablement, current phase). Absent/zero on old workers and
	// on the local Hub node.
	Update NodeUpdateInfo `json:"update,omitempty"`
}

// NodeUpdateInfo is the update-relevant slice of a worker's hello/status.
// It lets the Hub decide — before sending any coordination frame — whether
// a node can participate in a rolling upgrade at all.
type NodeUpdateInfo struct {
	// Capable marks a worker that implements the update_coord protocol
	// and runs its own verified update pipeline. Old workers report false.
	Capable bool `json:"capable"`
	// Enabled mirrors the worker's LOCAL auto-update setting. A hub can
	// never override it — disabled workers are deferred, not forced.
	Enabled bool `json:"enabled"`
	// State is the coarse lifecycle phase: "" (idle/unknown), "held",
	// "checking", "downloading", "ready", "switching", "upgraded",
	// "failed", "deferred".
	State  string `json:"state,omitempty"`
	Target string `json:"target,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// Executor abstracts all machine-local operations (workspace + runtimes) for a single node.
type Executor interface {
	Info() NodeInfo
	InspectLocalPath(ctx context.Context, repoPath string) (workspace.LocalPathInfo, error)
	InspectLocalPathWithOptions(ctx context.Context, repoPath string, localWorktreeEnabled bool) (workspace.LocalPathInfo, error)
	PrepareWorkspace(ctx context.Context, threadID string, ch store.Channel) (workspace.PrepareResult, error)
	CollectDiff(ctx context.Context, wsPath, baseRef string, maxBytes int) (workspace.DiffSummary, error)
	CollectDiffSummary(ctx context.Context, wsPath, baseRef string) (workspace.DiffSummary, error)
	PushBranch(ctx context.Context, wsPath, branchName string) error
	QueryRemoteBranch(ctx context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error)
	PushBranchChecked(ctx context.Context, req workspace.PushBranchRequest) (workspace.PushBranchResult, error)
	CleanupWorkspace(ctx context.Context, wsPath, wsType string) error
	PreviewApplyLocalChanges(ctx context.Context, req workspace.ApplyLocalChangesRequest) (workspace.ApplyLocalChangesResult, error)
	ApplyLocalChanges(ctx context.Context, req workspace.ApplyLocalChangesRequest) (workspace.ApplyLocalChangesResult, error)
	InspectStorage(ctx context.Context, req workspace.StorageStatsRequest) (*workspace.StorageReport, error)
	PreviewDepCleanup(ctx context.Context, req workspace.DepCleanupPreviewRequest) (*workspace.CleanupPreview, error)
	CleanDeps(ctx context.Context, req workspace.DepCleanupRequest) (*workspace.CleanupResult, error)
	PrepareTaskWorktree(ctx context.Context, req workspace.TaskWorktreeRequest) (workspace.TaskWorktree, error)
	CommitTaskWorktree(ctx context.Context, tw workspace.TaskWorktree, message string) (workspace.TaskCommitResult, error)
	ReleaseTaskWorktree(ctx context.Context, tw workspace.TaskWorktree) (workspace.TaskWorktreeRelease, error)
	IntegrateTaskGraph(ctx context.Context, req workspace.IntegrationRequest) (workspace.IntegrationResult, error)
	UpdateParentWorkspace(ctx context.Context, parentWS, expectedHEAD, targetSHA string) error
	ReleaseIntegrationWorktree(ctx context.Context, res workspace.IntegrationResult) error
	WriteInboxFile(ctx context.Context, wsPath, msgID, filename string, data []byte) (string, error)
	WorkspaceVersion(ctx context.Context, wsPath string) (string, error)
	RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, error)
	Runtime(name string) (runtime.Runtime, bool)
	DiscoverModels(ctx context.Context, rtID string, refresh bool) (runtime.ModelListResult, error)
}

var cliBinaryByRuntime = map[string]string{
	"acp":      "agy",
	"codex":    "codex",
	"claude":   "claude",
	"devin":    "devin",
	"opencode": "opencode",
	"kimi":     "kimi",
	"pi":       "pi",
}

// CLIBinaryForRuntime returns the CLI executable name for a CLI runtime ID, or "" for non-CLI runtimes.
func CLIBinaryForRuntime(rtID string) string {
	return cliBinaryByRuntime[strings.TrimSpace(rtID)]
}

// DetectAvailableRuntimes returns the sorted runtime IDs from runtimes that are
// actually available on this machine (checking PATH for CLI-backed runtimes).
func DetectAvailableRuntimes(runtimes map[string]runtime.Runtime) []string {
	out := make([]string, 0, len(runtimes))
	for k := range runtimes {
		if bin, isCLI := cliBinaryByRuntime[k]; isCLI {
			if _, err := exec.LookPath(bin); err != nil {
				continue
			}
		}
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// NormalizeNodeID returns LocalNodeID when nodeID is blank.
func NormalizeNodeID(nodeID string) string {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return LocalNodeID
	}
	return nodeID
}

// LocalNode executes workspace and runtime operations directly on the Hub machine.
type LocalNode struct {
	wsMgr     *workspace.Manager
	runtimes  map[string]runtime.Runtime
	info      NodeInfo
	discMu    sync.Mutex
	modelDisc *runtime.ModelDiscoverer
}

// NewLocalNode constructs a LocalNode wrapping the Hub's workspace manager and runtimes.
func NewLocalNode(wsMgr *workspace.Manager, runtimes map[string]runtime.Runtime) *LocalNode {
	host, _ := os.Hostname()
	rtNames := DetectAvailableRuntimes(runtimes)
	now := time.Now().Unix()
	return &LocalNode{
		wsMgr:    wsMgr,
		runtimes: runtimes,
		info: NodeInfo{
			ID:              LocalNodeID,
			Name:            "本机 (Hub)",
			Hostname:        host,
			OS:              goruntime.GOOS,
			Arch:            goruntime.GOARCH,
			Runtimes:        rtNames,
			Online:          true,
			IsLocal:         true,
			ConnectedAt:     now,
			LastSeen:        now,
			ProtocolVersion: NodeProtocolVersion,
			Capabilities: NodeCapabilities{
				WorkspaceTaskRPC: wsMgr != nil,
				VerifyExec:       true,
				LocalWorktree:    wsMgr != nil,
				StorageRPC:       wsMgr != nil,
				PushTransport:    true,
			},
		},
	}
}

func (l *LocalNode) Info() NodeInfo {
	info := l.info
	info.LastSeen = time.Now().Unix()
	return info
}

func (l *LocalNode) InspectLocalPath(ctx context.Context, repoPath string) (workspace.LocalPathInfo, error) {
	return workspace.InspectLocalPath(ctx, repoPath), nil
}

func (l *LocalNode) InspectLocalPathWithOptions(ctx context.Context, repoPath string, localWorktreeEnabled bool) (workspace.LocalPathInfo, error) {
	return workspace.InspectLocalPathWithOptions(ctx, repoPath, localWorktreeEnabled), nil
}

func (l *LocalNode) PreviewApplyLocalChanges(ctx context.Context, req workspace.ApplyLocalChangesRequest) (workspace.ApplyLocalChangesResult, error) {
	if l.wsMgr == nil {
		return workspace.ApplyLocalChangesResult{}, errors.New("workspace manager not configured")
	}
	return l.wsMgr.PreviewApplyLocalChanges(ctx, req)
}

func (l *LocalNode) ApplyLocalChanges(ctx context.Context, req workspace.ApplyLocalChangesRequest) (workspace.ApplyLocalChangesResult, error) {
	if l.wsMgr == nil {
		return workspace.ApplyLocalChangesResult{}, errors.New("workspace manager not configured")
	}
	return l.wsMgr.ApplyLocalChanges(ctx, req)
}

func (l *LocalNode) InspectStorage(ctx context.Context, req workspace.StorageStatsRequest) (*workspace.StorageReport, error) {
	if l.wsMgr == nil {
		return nil, errors.New("workspace manager not configured")
	}
	return l.wsMgr.InspectStorage(ctx, req)
}

func (l *LocalNode) PreviewDepCleanup(ctx context.Context, req workspace.DepCleanupPreviewRequest) (*workspace.CleanupPreview, error) {
	if l.wsMgr == nil {
		return nil, errors.New("workspace manager not configured")
	}
	return l.wsMgr.PreviewDepCleanup(ctx, req)
}

func (l *LocalNode) CleanDeps(ctx context.Context, req workspace.DepCleanupRequest) (*workspace.CleanupResult, error) {
	if l.wsMgr == nil {
		return nil, errors.New("workspace manager not configured")
	}
	return l.wsMgr.CleanDeps(ctx, req)
}

func (l *LocalNode) PrepareWorkspace(ctx context.Context, threadID string, ch store.Channel) (workspace.PrepareResult, error) {
	if l.wsMgr == nil {
		return workspace.PrepareResult{}, errors.New("workspace manager not configured")
	}
	return l.wsMgr.Prepare(ctx, threadID, ch)
}

func (l *LocalNode) CollectDiff(ctx context.Context, wsPath, baseRef string, maxBytes int) (workspace.DiffSummary, error) {
	return workspace.CollectDiff(ctx, wsPath, baseRef, maxBytes)
}

func (l *LocalNode) CollectDiffSummary(ctx context.Context, wsPath, baseRef string) (workspace.DiffSummary, error) {
	return workspace.CollectDiffSummary(ctx, wsPath, baseRef)
}

func (l *LocalNode) PushBranch(ctx context.Context, wsPath, branchName string) error {
	return workspace.PushBranch(ctx, wsPath, branchName)
}

func (l *LocalNode) QueryRemoteBranch(ctx context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
	return workspace.QueryRemoteBranch(ctx, req)
}

func (l *LocalNode) PushBranchChecked(ctx context.Context, req workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
	return workspace.PushBranchChecked(ctx, req)
}

func (l *LocalNode) CleanupWorkspace(ctx context.Context, wsPath, wsType string) error {
	if l.wsMgr == nil {
		return nil
	}
	return l.wsMgr.Cleanup(ctx, wsPath, wsType)
}

func (l *LocalNode) PrepareTaskWorktree(ctx context.Context, req workspace.TaskWorktreeRequest) (workspace.TaskWorktree, error) {
	if l.wsMgr == nil {
		return workspace.TaskWorktree{}, errors.New("workspace manager not configured")
	}
	tw, err := l.wsMgr.PrepareTaskWorktree(ctx, req)
	if err != nil {
		return workspace.TaskWorktree{}, err
	}
	return *tw, nil
}

func (l *LocalNode) CommitTaskWorktree(ctx context.Context, tw workspace.TaskWorktree, message string) (workspace.TaskCommitResult, error) {
	if l.wsMgr == nil {
		return workspace.TaskCommitResult{}, errors.New("workspace manager not configured")
	}
	sha, err := l.wsMgr.CommitTaskWorktree(ctx, tw, message)
	if err != nil {
		return workspace.TaskCommitResult{}, err
	}
	summary, err := l.wsMgr.TaskChangeSummary(ctx, tw)
	if err != nil {
		return workspace.TaskCommitResult{SHA: sha}, err
	}
	return workspace.TaskCommitResult{SHA: sha, Summary: summary}, nil
}

func (l *LocalNode) IntegrateTaskGraph(ctx context.Context, req workspace.IntegrationRequest) (workspace.IntegrationResult, error) {
	if l.wsMgr == nil {
		return workspace.IntegrationResult{}, errors.New("workspace manager not configured")
	}
	res, err := l.wsMgr.IntegrateTaskGraph(ctx, req)
	if err != nil {
		return workspace.IntegrationResult{}, err
	}
	return *res, nil
}

func (l *LocalNode) UpdateParentWorkspace(ctx context.Context, parentWS, expectedHEAD, targetSHA string) error {
	if l.wsMgr == nil {
		return errors.New("workspace manager not configured")
	}
	return l.wsMgr.UpdateParentWorkspace(ctx, parentWS, expectedHEAD, targetSHA)
}

func (l *LocalNode) ReleaseIntegrationWorktree(ctx context.Context, res workspace.IntegrationResult) error {
	if l.wsMgr == nil {
		return errors.New("workspace manager not configured")
	}
	return l.wsMgr.ReleaseIntegrationWorktree(ctx, &res)
}

func (l *LocalNode) ReleaseTaskWorktree(ctx context.Context, tw workspace.TaskWorktree) (workspace.TaskWorktreeRelease, error) {
	if l.wsMgr == nil {
		return workspace.TaskWorktreeRelease{}, errors.New("workspace manager not configured")
	}
	return l.wsMgr.ReleaseTaskWorktree(ctx, tw)
}

func (l *LocalNode) WriteInboxFile(_ context.Context, wsPath, msgID, filename string, data []byte) (string, error) {
	absPath, relPath, err := workspace.InboxPath(wsPath, msgID, filename)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(absPath, data, 0o644); err != nil {
		return "", err
	}
	return relPath, nil
}

func (l *LocalNode) WorkspaceVersion(ctx context.Context, wsPath string) (string, error) {
	return workspace.WorkspaceVersion(ctx, wsPath)
}

func (l *LocalNode) RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, error) {
	return workspace.RunCommand(ctx, wsPath, command, timeoutSec)
}

func (l *LocalNode) Runtime(name string) (runtime.Runtime, bool) {
	rt, ok := l.runtimes[name]
	return rt, ok
}

func (l *LocalNode) DiscoverModels(ctx context.Context, rtID string, refresh bool) (runtime.ModelListResult, error) {
	l.discMu.Lock()
	if l.modelDisc == nil {
		l.modelDisc = runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{})
	}
	disc := l.modelDisc
	l.discMu.Unlock()
	return disc.Discover(ctx, rtID, refresh)
}
