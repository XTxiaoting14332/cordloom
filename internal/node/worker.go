package node

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	goruntime "runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/workspace"
	"github.com/gorilla/websocket"
)

// WorkerConfig configures a remote execution worker that dials back to a Hub.
type WorkerConfig struct {
	HubURL          string
	Token           string
	NodeID          string
	NodeName        string
	WorkspaceRoot   string
	MaxIdleACPProcs int
	// MaxWarmProcs is tri-state: nil (unset) defaults to 1 warm process per
	// runtime; an explicit 0 disables warm processes; negative clamps to 0.
	MaxWarmProcs    *int
	ACPIdleTimeout  time.Duration
	ApprovalTimeout time.Duration
	// MaxConcurrent advertises the worker's execution-slot ceiling in
	// its hello capabilities. <=0 means "no node-specific cap" — the
	// Hub's max_concurrent_runs remains authoritative.
	MaxConcurrent int
	Logger        *slog.Logger
	// Runtimes optionally overrides the default runtime map (mainly for tests).
	Runtimes map[string]runtime.Runtime
}

// Worker runs on a remote machine, connects to the Hub over WebSocket, and executes
// workspace and runtime operations locally.
type Worker struct {
	cfg       WorkerConfig
	wsMgr     *workspace.Manager
	coord     *approval.Coordinator
	runtimes  map[string]runtime.Runtime
	modelDisc *runtime.ModelDiscoverer
	shutdown  []func()
	logger    *slog.Logger

	seq atomic.Int64
}

type workerConnCtxKey struct{}

func withWorkerConn(ctx context.Context, wc *workerConn) context.Context {
	return context.WithValue(ctx, workerConnCtxKey{}, wc)
}

func workerConnFromContext(ctx context.Context) *workerConn {
	wc, _ := ctx.Value(workerConnCtxKey{}).(*workerConn)
	return wc
}

// workerConn owns all state scoped to a single Hub <-> Worker WebSocket connection.
type workerConn struct {
	w        *Worker
	conn     *websocket.Conn
	connID   string
	ctx      context.Context
	cancel   context.CancelFunc
	writeMu  sync.Mutex
	closedMu sync.Mutex
	closed   bool
	appMu    sync.Mutex
	appWait  map[string]chan approvalRespPayload
	turnMu   sync.Mutex
	turns    map[string]context.CancelFunc // runID -> cancel
	sessTurn map[string]context.CancelFunc // sessionID -> cancel
	execMu   sync.Mutex
	execs    map[string]context.CancelFunc // execID -> cancel (workspace.exec)
	execDead map[string]struct{}           // cancel seen before exec registered
	// bypass tracks the hub-side !bypass state per thread for this
	// connection, tagged with the hub-side per-thread generation (seq).
	// Both bypass_sync frames and runtime.run_turn snapshots go through
	// applyThreadBypass, which keeps only the newest seq — a snapshot
	// sampled before a !bypass toggle can arrive on the wire AFTER the
	// newer sync frame and must never roll it back. Hubs that predate
	// bypass_sync send no seq (always 0), so every run_turn applies and
	// the map degrades to per-turn snapshot semantics.
	bypassMu sync.RWMutex
	bypass   map[string]bypassState // threadID -> newest known state
}

// bypassState is one thread's bypass flag plus the hub-side generation it
// was sampled at. A higher seq always supersedes a lower one regardless of
// arrival order.
type bypassState struct {
	on  bool
	seq uint64
}

func newWorkerConn(w *Worker, conn *websocket.Conn, ctx context.Context, cancel context.CancelFunc) *workerConn {
	return &workerConn{
		w:        w,
		conn:     conn,
		ctx:      ctx,
		cancel:   cancel,
		appWait:  make(map[string]chan approvalRespPayload),
		turns:    make(map[string]context.CancelFunc),
		sessTurn: make(map[string]context.CancelFunc),
		execs:    make(map[string]context.CancelFunc),
		execDead: make(map[string]struct{}),
		bypass:   make(map[string]bypassState),
	}
}

// resolveMaxWarmProcs maps the tri-state WorkerConfig.MaxWarmProcs to a
// concrete per-runtime cap: unset → 1, explicit 0 → disabled, negative → 0.
func resolveMaxWarmProcs(p *int) int {
	if p == nil {
		return 1
	}
	if *p < 0 {
		return 0
	}
	return *p
}

// NewWorker initializes a Worker with its local workspace manager and runtimes.
func NewWorker(cfg WorkerConfig) (*Worker, error) {
	cfg.NodeID = strings.TrimSpace(cfg.NodeID)
	if cfg.NodeID == "" || cfg.NodeID == LocalNodeID {
		return nil, fmt.Errorf("invalid worker node id %q (must be non-empty and not %q)", cfg.NodeID, LocalNodeID)
	}
	if strings.TrimSpace(cfg.HubURL) == "" {
		return nil, errors.New("hub url is required")
	}
	if strings.TrimSpace(cfg.NodeName) == "" {
		cfg.NodeName = cfg.NodeID
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.MaxIdleACPProcs <= 0 {
		cfg.MaxIdleACPProcs = 1
	}
	maxWarm := resolveMaxWarmProcs(cfg.MaxWarmProcs)
	if cfg.ACPIdleTimeout <= 0 {
		cfg.ACPIdleTimeout = 10 * time.Minute
	}
	if cfg.ApprovalTimeout <= 0 {
		cfg.ApprovalTimeout = 5 * time.Minute
	}

	w := &Worker{
		cfg:       cfg,
		wsMgr:     workspace.NewManager(cfg.WorkspaceRoot),
		modelDisc: runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{}),
		logger:    cfg.Logger,
	}
	w.coord = approval.NewRemoteCoordinator(w.requestApproval)

	if cfg.Runtimes != nil {
		w.runtimes = cfg.Runtimes
	} else {
		maxIdleFn := func() int { return cfg.MaxIdleACPProcs }
		maxWarmFn := func() int { return maxWarm }
		idleTimeoutFn := func() time.Duration { return cfg.ACPIdleTimeout }
		approvalTimeoutFn := func() time.Duration { return cfg.ApprovalTimeout }

		acpRT := runtime.NewACPRuntime(runtime.ACPOptions{
			Command:         "agy",
			Args:            []string{"acp"},
			Coordinator:     w.coord,
			MaxIdleProcs:    maxIdleFn,
			IdleTimeout:     idleTimeoutFn,
			ApprovalTimeout: approvalTimeoutFn,
			MaxWarmProcs:    maxWarmFn,
		})
		devinRT := runtime.NewACPRuntime(runtime.ACPOptions{
			Command:         "devin",
			Args:            []string{"acp"},
			ModeMap:         map[string]string{"plan": "plan", "accept-edits": "accept-edits", "auto": "bypass"},
			Coordinator:     w.coord,
			MaxIdleProcs:    maxIdleFn,
			IdleTimeout:     idleTimeoutFn,
			ApprovalTimeout: approvalTimeoutFn,
			MaxWarmProcs:    maxWarmFn,
		})
		opencodeRT := runtime.NewACPRuntime(runtime.ACPOptions{
			Command:         "opencode",
			Args:            []string{"acp"},
			ModeMap:         map[string]string{"plan": "plan", "accept-edits": "build", "auto": "build"},
			Coordinator:     w.coord,
			MaxIdleProcs:    maxIdleFn,
			IdleTimeout:     idleTimeoutFn,
			ApprovalTimeout: approvalTimeoutFn,
			MaxWarmProcs:    maxWarmFn,
		})
		kimiRT := runtime.NewACPRuntime(runtime.ACPOptions{
			Command:          "kimi",
			Args:             []string{"acp"},
			ModeMap:          map[string]string{"plan": "plan", "accept-edits": "default", "auto": "auto"},
			ThinkingConfigID: "thinking",
			PrefixInitPrompt: true,
			Coordinator:      w.coord,
			MaxIdleProcs:     maxIdleFn,
			IdleTimeout:      idleTimeoutFn,
			ApprovalTimeout:  approvalTimeoutFn,
			MaxWarmProcs:     maxWarmFn,
		})
		piRT := runtime.NewPiRuntime(runtime.PiOptions{
			Command:      "pi",
			Args:         []string{"--mode", "rpc"},
			MaxIdleProcs: maxIdleFn,
			IdleTimeout:  idleTimeoutFn,
			MaxWarmProcs: maxWarmFn,
		})
		claudeRT := runtime.NewClaudeRuntime(runtime.ClaudeOptions{
			Command:      "claude",
			MaxIdleProcs: maxIdleFn,
			IdleTimeout:  idleTimeoutFn,
		})
		w.runtimes = map[string]runtime.Runtime{
			"acp":      acpRT,
			"devin":    devinRT,
			"opencode": opencodeRT,
			"kimi":     kimiRT,
			"pi":       piRT,
			"codex":    runtime.NewCodexRuntime("codex"),
			"claude":   claudeRT,
			"mock":     runtime.NewMockRuntime(nil),
		}
		w.shutdown = []func(){acpRT.Shutdown, devinRT.Shutdown, opencodeRT.Shutdown, kimiRT.Shutdown, piRT.Shutdown, claudeRT.Shutdown}
	}
	return w, nil
}

// Shutdown terminates any idle local runtime processes on the worker.
func (w *Worker) Shutdown() {
	for _, fn := range w.shutdown {
		fn()
	}
}

// Run connects to the Hub and automatically reconnects with exponential backoff until ctx is canceled.
func (w *Worker) Run(ctx context.Context) error {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := w.connectAndServe(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		w.logger.Warn("worker disconnected from hub, reconnecting",
			"component", "worker",
			"node_id", w.cfg.NodeID,
			"backoff", backoff.String(),
			"err", err,
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
}

func (w *Worker) nodeInfo() NodeInfo {
	host, _ := os.Hostname()
	var rts []string
	if w.cfg.Runtimes != nil {
		rts = make([]string, 0, len(w.runtimes))
		for k := range w.runtimes {
			rts = append(rts, k)
		}
		sort.Strings(rts)
	} else {
		rts = DetectAvailableRuntimes(w.runtimes)
	}
	return NodeInfo{
		ID:              w.cfg.NodeID,
		Name:            w.cfg.NodeName,
		Hostname:        host,
		OS:              goruntime.GOOS,
		Arch:            goruntime.GOARCH,
		Runtimes:        rts,
		Online:          true,
		ProtocolVersion: NodeProtocolVersion,
		Capabilities: NodeCapabilities{
			WorkspaceTaskRPC: true, // worker always runs a workspace.Manager
			VerifyExec:       true,
			MaxConcurrent:    max(0, w.cfg.MaxConcurrent),
		},
	}
}

func (wc *workerConn) writeEnvelope(env Envelope) error {
	wc.writeMu.Lock()
	defer wc.writeMu.Unlock()
	wc.closedMu.Lock()
	closed := wc.closed
	wc.closedMu.Unlock()
	if closed || wc.conn == nil {
		return ErrNodeOffline
	}
	if wc.connID != "" {
		env.ConnID = wc.connID
	}
	_ = wc.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	return wc.conn.WriteJSON(env)
}

func (wc *workerConn) close() {
	wc.closedMu.Lock()
	if wc.closed {
		wc.closedMu.Unlock()
		return
	}
	wc.closed = true
	wc.closedMu.Unlock()
	wc.cancel()
	wc.cancelAllApprovals()
	wc.cancelAllTurns()
	_ = wc.conn.Close()
}

func (w *Worker) connectAndServe(ctx context.Context) error {
	headers := http.Header{}
	if tok := strings.TrimSpace(w.cfg.Token); tok != "" {
		headers.Set("Authorization", "Bearer "+tok)
	}
	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
	}
	conn, resp, err := dialer.DialContext(ctx, w.cfg.HubURL, headers)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("dial hub http %d: %w", resp.StatusCode, err)
		}
		return fmt.Errorf("dial hub: %w", err)
	}
	conn.SetReadLimit(wsMaxMessageSize)

	connCtx, connCancel := context.WithCancel(ctx)
	wc := newWorkerConn(w, conn, connCtx, connCancel)
	defer wc.close()

	if err := wc.writeEnvelope(Envelope{
		Type:    msgTypeHello,
		Payload: mustMarshal(w.nodeInfo()),
	}); err != nil {
		return fmt.Errorf("send hello: %w", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	var ack Envelope
	if err := conn.ReadJSON(&ack); err != nil {
		return fmt.Errorf("read hello_ack: %w", err)
	}
	if ack.Type != msgTypeHelloAck || ack.Error != "" {
		return fmt.Errorf("hub rejected hello: %s", ack.Error)
	}
	wc.connID = ack.ConnID

	w.logger.Info("worker registered with hub",
		"component", "worker",
		"node_id", w.cfg.NodeID,
		"conn_id", wc.connID,
		"hub_url", w.cfg.HubURL,
	)

	// Cancel connection when parent ctx is canceled.
	go func() {
		<-connCtx.Done()
		_ = conn.Close()
	}()

	// Periodic ping from worker side as well.
	go func() {
		tk := time.NewTicker(wsPingInterval)
		defer tk.Stop()
		for {
			select {
			case <-connCtx.Done():
				return
			case <-tk.C:
				if err := wc.writeEnvelope(Envelope{Type: msgTypePing}); err != nil {
					connCancel()
					return
				}
			}
		}
	}()

	for {
		_ = conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
		var env Envelope
		if err := conn.ReadJSON(&env); err != nil {
			return err
		}
		switch env.Type {
		case msgTypePing:
			_ = wc.writeEnvelope(Envelope{Type: msgTypePong})
		case msgTypePong:
			// keepalive
		case msgTypeApprovalResp:
			var resp approvalRespPayload
			if err := json.Unmarshal(env.Payload, &resp); err == nil {
				wc.appMu.Lock()
				ch := wc.appWait[env.ID]
				delete(wc.appWait, env.ID)
				wc.appMu.Unlock()
				if ch != nil {
					ch <- resp
				}
			}
		case msgTypeBypassSync:
			var p bypassSyncPayload
			if err := json.Unmarshal(env.Payload, &p); err == nil {
				wc.applyThreadBypass(p.ThreadID, p.Bypass, p.Seq)
			}
		case msgTypeReq:
			// Apply the run_turn bypass snapshot in read-loop order through
			// the same seq guard as bypass_sync: the hub samples IsBypass
			// before the frame is marshalled and written, so a !bypass
			// toggle can overtake this request on the wire. The snapshot's
			// seq is the generation it was taken at, so a stale one loses
			// to the newer sync instead of resurrecting old state for the
			// whole turn.
			if env.Method == methodRuntimeRunTurn {
				var probe struct {
					ThreadID  string `json:"thread_id"`
					Bypass    bool   `json:"bypass"`
					BypassSeq uint64 `json:"bypass_seq"`
				}
				if err := json.Unmarshal(env.Payload, &probe); err == nil {
					wc.applyThreadBypass(probe.ThreadID, probe.Bypass, probe.BypassSeq)
				}
			}
			go wc.handleReq(env)
		}
	}
}

// applyThreadBypass records the newest known bypass state for a thread.
// An incoming state wins only when its seq is not older than the stored
// one — seq ties carry identical values by construction (the flag and its
// generation are sampled under the same scheduler lock). Old hubs never
// send seq (always 0), so every run_turn snapshot applies in arrival order
// and the map tracks the latest per-turn value.
func (wc *workerConn) applyThreadBypass(threadID string, on bool, seq uint64) {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return
	}
	wc.bypassMu.Lock()
	defer wc.bypassMu.Unlock()
	if wc.bypass == nil {
		wc.bypass = make(map[string]bypassState)
	}
	if cur, seen := wc.bypass[threadID]; !seen || seq >= cur.seq {
		wc.bypass[threadID] = bypassState{on: on, seq: seq}
	}
}

func (wc *workerConn) threadBypass(threadID string) bool {
	wc.bypassMu.RLock()
	defer wc.bypassMu.RUnlock()
	return wc.bypass[threadID].on
}

func (wc *workerConn) cancelAllApprovals() {
	wc.appMu.Lock()
	for id, ch := range wc.appWait {
		select {
		case ch <- approvalRespPayload{Approved: false, Status: "cancelled", Error: "disconnected from hub"}:
		default:
		}
		delete(wc.appWait, id)
	}
	wc.appMu.Unlock()
}

func (wc *workerConn) cancelAllTurns() {
	wc.turnMu.Lock()
	cancels := make([]context.CancelFunc, 0, len(wc.turns))
	for id, fn := range wc.turns {
		cancels = append(cancels, fn)
		delete(wc.turns, id)
	}
	for sid := range wc.sessTurn {
		delete(wc.sessTurn, sid)
	}
	wc.turnMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}

func (w *Worker) requestApproval(ctx context.Context, runID, threadID, actionDesc string, timeout time.Duration) (bool, string, error) {
	wc := workerConnFromContext(ctx)
	if wc == nil {
		return false, "cancelled", ErrNodeOffline
	}
	return wc.requestApproval(ctx, runID, threadID, actionDesc, timeout)
}

func (wc *workerConn) requestApproval(ctx context.Context, runID, threadID, actionDesc string, timeout time.Duration) (bool, string, error) {
	id := fmt.Sprintf("wapp-%d", wc.w.seq.Add(1))
	ch := make(chan approvalRespPayload, 1)
	wc.appMu.Lock()
	wc.appWait[id] = ch
	wc.appMu.Unlock()

	if err := wc.writeEnvelope(Envelope{
		Type:  msgTypeApprovalReq,
		ID:    id,
		RunID: runID,
		Payload: mustMarshal(approvalReqPayload{
			RunID:      runID,
			ThreadID:   threadID,
			ActionDesc: actionDesc,
			TimeoutMs:  timeout.Milliseconds(),
		}),
	}); err != nil {
		wc.appMu.Lock()
		delete(wc.appWait, id)
		wc.appMu.Unlock()
		return false, "cancelled", err
	}

	select {
	case resp := <-ch:
		var err error
		if resp.Error != "" {
			err = errors.New(resp.Error)
		}
		return resp.Approved, resp.Status, err
	case <-ctx.Done():
		wc.appMu.Lock()
		delete(wc.appWait, id)
		wc.appMu.Unlock()
		return false, "cancelled", ctx.Err()
	}
}

// registerExec records the cancel func for a running workspace.exec and
// reports whether a cancel envelope for this execID arrived before
// registration (tombstoned) — in that case the caller must cancel the
// fresh execCtx immediately.
func (wc *workerConn) registerExec(execID string, cancel context.CancelFunc) bool {
	wc.execMu.Lock()
	defer wc.execMu.Unlock()
	wc.execs[execID] = cancel
	_, dead := wc.execDead[execID]
	delete(wc.execDead, execID)
	return dead
}

// cancelExec cancels a running exec, or tombstones the cancel so a
// not-yet-registered exec dies on arrival. Tombstones are capped so
// stray cancels for long-finished execs cannot grow the map unboundedly.
func (wc *workerConn) cancelExec(execID string) {
	wc.execMu.Lock()
	cancel := wc.execs[execID]
	if cancel == nil && len(wc.execDead) < 1024 {
		wc.execDead[execID] = struct{}{}
	}
	wc.execMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (wc *workerConn) handleReq(env Envelope) {
	w := wc.w
	ctx := wc.ctx
	replyOK := func(payload any) {
		_ = wc.writeEnvelope(Envelope{
			Type:    msgTypeResp,
			ID:      env.ID,
			Payload: mustMarshal(payload),
		})
	}
	replyErr := func(err error) {
		code := ""
		if errors.Is(err, runtime.ErrAuthRequired) {
			code = errCodeAuthRequired
		} else if errors.Is(err, runtime.ErrOutcomeUnknown) {
			code = errCodeOutcomeUnknown
		} else if errors.Is(err, workspace.ErrTaskWorktreeUnsupported) {
			code = errCodeTaskWorktree
		}
		_ = wc.writeEnvelope(Envelope{
			Type:      msgTypeResp,
			ID:        env.ID,
			Error:     err.Error(),
			ErrorCode: code,
		})
	}

	switch env.Method {
	case methodWorkspaceInspect:
		var req inspectReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		replyOK(workspace.InspectLocalPath(ctx, req.RepoPath))

	case methodWorkspacePrepare:
		var req prepareReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		res, err := w.wsMgr.Prepare(ctx, req.ThreadID, req.Channel)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

	case methodWorkspaceDiff:
		var req diffReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		var diff workspace.DiffSummary
		var err error
		if req.SummaryOnly {
			diff, err = workspace.CollectDiffSummary(ctx, req.WSPath, req.BaseRef)
		} else {
			diff, err = workspace.CollectDiff(ctx, req.WSPath, req.BaseRef, req.MaxBytes)
		}
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(diff)

	case methodWorkspacePush:
		var req pushReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		if err := workspace.PushBranch(ctx, req.WSPath, req.BranchName); err != nil {
			replyErr(err)
			return
		}
		replyOK(nil)

	case methodWorkspaceCleanup:
		var req cleanupReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		if err := w.wsMgr.Cleanup(ctx, req.WSPath, req.WSType); err != nil {
			replyErr(err)
			return
		}
		replyOK(nil)

	case methodWorkspaceWriteInbox:
		var req writeInboxReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		data, err := base64.StdEncoding.DecodeString(req.DataB64)
		if err != nil {
			replyErr(err)
			return
		}
		absPath, relPath, err := workspace.InboxPath(req.WSPath, req.MsgID, req.Filename)
		if err != nil {
			replyErr(err)
			return
		}
		if err := os.WriteFile(absPath, data, 0o644); err != nil {
			replyErr(err)
			return
		}
		replyOK(writeInboxResp{RelPath: relPath})

	case methodWorkspaceVersion:
		var req versionReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		version, err := workspace.WorkspaceVersion(ctx, req.WSPath)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(versionResp{Version: version})

	case methodWorkspaceTaskPrep:
		var req workspace.TaskWorktreeRequest
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		tw, err := w.wsMgr.PrepareTaskWorktree(ctx, req)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(*tw)

	case methodWorkspaceTaskCommit:
		var req taskCommitReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		sha, err := w.wsMgr.CommitTaskWorktree(ctx, req.TW, req.Message)
		if err != nil {
			replyErr(err)
			return
		}
		summary, err := w.wsMgr.TaskChangeSummary(ctx, req.TW)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(workspace.TaskCommitResult{SHA: sha, Summary: summary})

	case methodWorkspaceTaskRel:
		var tw workspace.TaskWorktree
		if err := json.Unmarshal(env.Payload, &tw); err != nil {
			replyErr(err)
			return
		}
		rel, err := w.wsMgr.ReleaseTaskWorktree(ctx, tw)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(rel)

	case methodWorkspaceIntegrate:
		var req workspace.IntegrationRequest
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		res, err := w.wsMgr.IntegrateTaskGraph(ctx, req)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(*res)

	case methodWorkspaceParentUpd:
		var req parentUpdateReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		if err := w.wsMgr.UpdateParentWorkspace(ctx, req.ParentWS, req.ExpectedHEAD, req.TargetSHA); err != nil {
			replyErr(err)
			return
		}
		replyOK(nil)

	case methodWorkspaceIntRelease:
		var res workspace.IntegrationResult
		if err := json.Unmarshal(env.Payload, &res); err != nil {
			replyErr(err)
			return
		}
		if err := w.wsMgr.ReleaseIntegrationWorktree(ctx, &res); err != nil {
			replyErr(err)
			return
		}
		replyOK(nil)

	case methodWorkspaceExec:
		var req execReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		// execCtx derives from the connection ctx, so a worker disconnect
		// still kills the process group; an explicit exec_id additionally
		// lets the hub cancel a single command while the conn stays up.
		execCtx := ctx
		if req.ExecID != "" {
			var execCancel context.CancelFunc
			execCtx, execCancel = context.WithCancel(ctx)
			// A cancel envelope can overtake this exec on the wire; honour
			// tombstoned cancels so the command still dies immediately.
			if wc.registerExec(req.ExecID, execCancel) {
				execCancel()
			}
			defer func() {
				wc.execMu.Lock()
				delete(wc.execs, req.ExecID)
				wc.execMu.Unlock()
				execCancel()
			}()
		}
		res, err := workspace.RunCommand(execCtx, req.WSPath, req.Command, req.TimeoutSec)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(execResp{
			ExitCode:   res.ExitCode,
			TimedOut:   res.TimedOut,
			DurationMs: res.DurationMs,
			OutputTail: res.OutputTail,
		})

	case methodWorkspaceExecCancel:
		var req execCancelReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		wc.cancelExec(req.ExecID)
		replyOK(nil)

	case methodRuntimeEnsureSession:
		var req ensureSessionReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		rt, ok := w.runtimes[req.Runtime]
		if !ok {
			replyErr(fmt.Errorf("runtime %q not available on node %s", req.Runtime, w.cfg.NodeID))
			return
		}
		sid, err := rt.EnsureSession(ctx, req.Agent, req.Thread, req.InitPrompt)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(sessionResp{SessionID: sid})

	case methodRuntimeResumeSession:
		var req resumeSessionReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		rt, ok := w.runtimes[req.Runtime]
		if !ok {
			replyErr(fmt.Errorf("runtime %q not available on node %s", req.Runtime, w.cfg.NodeID))
			return
		}
		if resumer, ok := rt.(runtime.SessionResumer); ok {
			sid, err := resumer.ResumeSession(ctx, req.SessionID, req.Agent, req.Thread, req.InitPrompt)
			if err != nil {
				replyErr(err)
				return
			}
			replyOK(sessionResp{SessionID: sid})
			return
		}
		sid, err := rt.EnsureSession(ctx, req.Agent, req.Thread, req.InitPrompt)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(sessionResp{SessionID: sid})

	case methodRuntimeRunTurn:
		var req runTurnReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		rt, ok := w.runtimes[req.Runtime]
		if !ok {
			replyErr(fmt.Errorf("runtime %q not available on node %s", req.Runtime, w.cfg.NodeID))
			return
		}
		turnCtx, cancel := context.WithCancel(ctx)
		turnCtx = withWorkerConn(turnCtx, wc)
		turnCtx = runtime.WithTurnMeta(turnCtx, runtime.TurnMeta{
			RunID:    req.RunID,
			ThreadID: req.ThreadID,
			IsBypass: func() bool {
				// Live lookup: bypass_sync frames and later run_turn
				// seeds keep this current for the whole turn. Older hubs
				// omit thread_id — fall back to the per-turn snapshot.
				if req.ThreadID != "" {
					return wc.threadBypass(req.ThreadID)
				}
				return req.Bypass
			},
		})

		wc.turnMu.Lock()
		if req.RunID != "" {
			wc.turns[req.RunID] = cancel
		}
		if req.SessionID != "" {
			wc.sessTurn[req.SessionID] = cancel
		}
		wc.turnMu.Unlock()
		defer func() {
			cancel()
			wc.turnMu.Lock()
			if req.RunID != "" {
				delete(wc.turns, req.RunID)
			}
			if req.SessionID != "" {
				delete(wc.sessTurn, req.SessionID)
			}
			wc.turnMu.Unlock()
		}()

		reply, err := rt.RunTurn(turnCtx, req.SessionID, req.Prompt, func(ev runtime.Event) {
			_ = wc.writeEnvelope(Envelope{
				Type:    msgTypeEvent,
				RunID:   req.RunID,
				Payload: mustMarshal(eventPayload{Kind: ev.Kind, Text: ev.Text}),
			})
		})
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(runTurnResp{Reply: reply})

	case methodRuntimeCancel:
		var req cancelReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		wc.turnMu.Lock()
		if req.RunID != "" {
			if fn := wc.turns[req.RunID]; fn != nil {
				fn()
			}
		}
		if req.SessionID != "" {
			if fn := wc.sessTurn[req.SessionID]; fn != nil {
				fn()
			}
		}
		wc.turnMu.Unlock()
		if rt, ok := w.runtimes[req.Runtime]; ok && req.SessionID != "" {
			_ = rt.Cancel(req.SessionID)
		}
		replyOK(nil)

	case methodRuntimeModels:
		var req runtimeModelsReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		res, err := w.modelDisc.Discover(ctx, req.Runtime, req.Refresh)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

	default:
		replyErr(fmt.Errorf("unknown method %q", env.Method))
	}
}
