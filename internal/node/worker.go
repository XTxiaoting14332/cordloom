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
	"strconv"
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
	// Version is the worker binary's cordloom version, reported to the
	// Hub in hello so rolling upgrades can verify the post-restart
	// handshake. Empty means "unknown" — Hubs treat the node as
	// not safely upgradable.
	Version string
	// Shared optionally links every node.Worker in this process so
	// update coordination sees process-wide in-flight work: a version
	// switch restarts the whole process and kills ALL hub connections,
	// so idle must be confirmed across every sibling connection.
	Shared *WorkerSharedState
	// Updater, when set, gives the worker update capability: hello
	// reports NodeInfo.Update and update_coord "check" frames trigger a
	// verified download through the host's own trusted release source.
	// hold/release frames are handled by the connection itself.
	Updater WorkerUpdater
}

// WorkerUpdater is the host-process hook that gives a worker node
// auto-update capability. Implementations live in cmd/cordloom and own
// the update.Manager; the node package only relays coordination frames
// and reports status. A worker NEVER accepts URLs, binaries or commands
// from the Hub — "check" only asks the local manager to re-run its own
// configured, signature-verified release pipeline.
type WorkerUpdater interface {
	// Status returns the snapshot advertised in hello / update events.
	Status() NodeUpdateInfo
	// OnCoord handles coordination actions that need the host process
	// ("check"). report emits worker -> hub update_event frames on the
	// originating connection; it is safe to call asynchronously.
	OnCoord(ctx context.Context, coord UpdateCoordPayload, report func(phase, detail string))
}

// WorkerCoordReleaser is optionally implemented by a WorkerUpdater to
// learn that the Hub released a coordination attempt — the worker must
// drop any install authorization it granted for that attemptID.
type WorkerCoordReleaser interface {
	CoordReleased(attemptID string)
}

// WorkerSharedState links every node.Worker of one OS process so the
// update path can compute process-wide in-flight work. A worker process
// may serve several Hubs; upgrading it drops every connection at once.
type WorkerSharedState struct {
	mu      sync.Mutex
	workers []*Worker
	// hold is the admission gate: while set, every connection — present
	// and future — rejects new work. Unlike per-worker updateHold it
	// also covers Worker objects registered after the gate engaged.
	hold atomic.Bool
	// health is the post-upgrade health-window gate: set while the
	// upgrade journal is uncommitted. It rejects business RPCs exactly
	// like hold, but reports separately so the fleet can tell
	// "coordinated upgrade hold" from "still proving the new version".
	health atomic.Bool
}

// NewWorkerSharedState creates the shared registry for a worker process.
func NewWorkerSharedState() *WorkerSharedState {
	return &WorkerSharedState{}
}

func (s *WorkerSharedState) add(w *Worker) {
	s.mu.Lock()
	s.workers = append(s.workers, w)
	s.mu.Unlock()
}

// hold is the PROCESS-wide admission gate: while set, every connection —
// present and future — rejects new work. Unlike per-worker updateHold it
// also covers Worker objects registered after the gate engaged (e.g. a
// boot-time health window that started before any hub connected).
func (s *WorkerSharedState) SetHold(on bool) { s.hold.Store(on) }

// SetHealthHold engages the post-upgrade health-window gate: business
// RPCs are rejected until the journal commits, exactly like SetHold, but
// tracked separately so a coordinated-upgrade release can never clear
// the health window early (and vice versa).
func (s *WorkerSharedState) SetHealthHold(on bool) { s.health.Store(on) }

// Held reports whether EITHER process-wide gate is engaged.
func (s *WorkerSharedState) Held() bool {
	return s.hold.Load() || s.health.Load()
}

// HealthHeld reports only the health-window gate.
func (s *WorkerSharedState) HealthHeld() bool { return s.health.Load() }

// busy sums in-flight work across every registered worker's live
// connections. Counts are (turns, execs, approvals, requests).
func (s *WorkerSharedState) Busy() (turns, execs, approvals, reqs int) {
	s.mu.Lock()
	workers := append([]*Worker(nil), s.workers...)
	s.mu.Unlock()
	for _, w := range workers {
		t, e, a, r := w.connBusy()
		turns += t
		execs += e
		approvals += a
		reqs += r
	}
	return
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

	// conns tracks live hub connections for process-wide busy counts.
	connsMu sync.Mutex
	conns   map[*workerConn]struct{}
	// updateHold is the process-wide "switching" gate set by the host
	// updater while a version switch is in flight: every connection —
	// present and future — rejects new work until the process exits.
	updateHold atomic.Bool
	// summaryBusy enforces the per-node single summarization slot across
	// ALL hub connections this worker serves: at most one compaction task
	// runs at a time and additional requests fail immediately instead of
	// queueing or borrowing main-agent execution slots.
	summaryBusy atomic.Bool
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
	// hold rejects NEW work requests on this connection while a Hub
	// coordinates an upgrade drain. In-flight work and cancel/status
	// methods are always admitted. Atomic because the idle_status
	// handler reads it from a handler goroutine while the read loop
	// writes it.
	hold atomic.Bool
	// reqs counts in-flight request handlers (workspace.*/runtime.*
	// RPCs) for the idle_status report.
	reqs     atomic.Int64
	turnMu   sync.Mutex
	turns    map[string]*workerTurn              // runID -> state
	active   map[*workerTurn]struct{}            // every registered turn, including runID-less ones
	sessTurn map[string]map[*workerTurn]struct{} // sessionID -> active turns
	// turnDead tombstones runtime.cancel run ids whose run_turn the read
	// loop already received (turnPending) but whose handler has not
	// registered — request handlers run on separate goroutines, so a
	// cancel can overtake registration even though the frames are ordered
	// on the wire. run_turn consumes the tombstone and aborts before any
	// runtime work starts. Cancels for run ids with no pending
	// registration are never tombstoned: a missing record is not proof
	// the turn never started.
	turnDead map[string]struct{}
	// turnPending records run ids whose runtime.run_turn frame the read
	// loop already received but whose handler has not registered yet —
	// marked in wire order before the handler goroutine is spawned, so a
	// runtime.cancel can distinguish "received, not yet started"
	// (tombstone → guaranteed abort → confirmed) from finished or
	// never-seen (unconfirmed). Entries are consumed by registerTurn or
	// cleared when the handler rejects the request before registering.
	turnPending map[string]struct{}
	// turnDone records run ids whose run_turn already finished. A late
	// cancel must NOT claim it stopped the turn — the turn ran to
	// completion and its outcome was delivered (or lost), so the honest
	// answer is "unconfirmed". Bounded FIFO like pushDead.
	turnDone      map[string]struct{}
	turnDoneOrder []string
	execMu        sync.Mutex
	execs         map[string]context.CancelFunc // execID -> cancel (workspace.exec)
	execDead      map[string]struct{}           // cancel seen before exec registered
	sumMu         sync.Mutex
	summaries     map[string]context.CancelFunc // summarizeID -> cancel (runtime.summarize)
	sumDead       map[string]struct{}           // cancel seen before summarize registered
	pushMu        sync.Mutex
	pushes        map[string]context.CancelFunc // opID -> cancel (push_checked / remote_ref)
	pushDead      map[string]struct{}           // cancel seen before push op registered
	pushDeadOrder []string                      // FIFO order for bounding pushDead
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

// workerTurn is the worker-side execution state for one runtime.run_turn.
// done closes only after rt.RunTurn has returned and the terminal state has
// been recorded — before the run_turn response is written — so a cancel that
// lands while the reply is still blocked sees the real outcome instead of a
// stale "still running" registration. finished/cancelRequested/
// stoppedByCancel are guarded by workerConn.turnMu; readers after <-done may
// inspect them without the lock because close happens after the writes.
type workerTurn struct {
	runID     string
	sessionID string
	cancel    context.CancelFunc
	done      chan struct{}

	finished        bool
	cancelRequested bool
	stoppedByCancel bool
}

func newWorkerConn(w *Worker, conn *websocket.Conn, ctx context.Context, cancel context.CancelFunc) *workerConn {
	return &workerConn{
		w:           w,
		conn:        conn,
		ctx:         ctx,
		cancel:      cancel,
		appWait:     make(map[string]chan approvalRespPayload),
		turns:       make(map[string]*workerTurn),
		active:      make(map[*workerTurn]struct{}),
		sessTurn:    make(map[string]map[*workerTurn]struct{}),
		turnDead:    make(map[string]struct{}),
		turnPending: make(map[string]struct{}),
		turnDone:    make(map[string]struct{}),
		execs:       make(map[string]context.CancelFunc),
		execDead:    make(map[string]struct{}),
		summaries:   make(map[string]context.CancelFunc),
		sumDead:     make(map[string]struct{}),
		pushes:      make(map[string]context.CancelFunc),
		pushDead:    make(map[string]struct{}),
		bypass:      make(map[string]bypassState),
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
		conns:     make(map[*workerConn]struct{}),
	}
	if cfg.Shared != nil {
		cfg.Shared.add(w)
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
		codexRT := runtime.NewCodexRuntime("codex")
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
			"codex":    codexRT,
			"claude":   claudeRT,
			"mock":     runtime.NewMockRuntime(nil),
		}
		w.shutdown = []func(){acpRT.Shutdown, devinRT.Shutdown, opencodeRT.Shutdown, kimiRT.Shutdown, piRT.Shutdown, codexRT.Shutdown, claudeRT.Shutdown}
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
	info := NodeInfo{
		ID:              w.cfg.NodeID,
		Name:            w.cfg.NodeName,
		Hostname:        host,
		OS:              goruntime.GOOS,
		Arch:            goruntime.GOARCH,
		Runtimes:        rts,
		SummaryRuntimes: detectSummaryRuntimes(w.runtimes),
		Online:          true,
		ProtocolVersion: NodeProtocolVersion,
		Version:         w.cfg.Version,
		Capabilities: NodeCapabilities{
			WorkspaceTaskRPC: true, // worker always runs a workspace.Manager
			VerifyExec:       true,
			LocalWorktree:    w.wsMgr != nil,
			StorageRPC:       w.wsMgr != nil,
			PushTransport:    true,
			MaxConcurrent:    max(0, w.cfg.MaxConcurrent),
		},
	}
	if w.cfg.Updater != nil {
		info.Update = w.cfg.Updater.Status()
		info.Update.Capable = true
	}
	return info
}

// registerConn/unregisterConn track live connections for process-wide
// busy accounting (see WorkerSharedState).
func (w *Worker) registerConn(wc *workerConn) {
	w.connsMu.Lock()
	w.conns[wc] = struct{}{}
	w.connsMu.Unlock()
}

func (w *Worker) unregisterConn(wc *workerConn) {
	w.connsMu.Lock()
	delete(w.conns, wc)
	w.connsMu.Unlock()
}

// connBusy sums in-flight work on this worker's live connections:
// running turns, workspace.exec processes, pending approvals and
// in-flight request handlers.
func (w *Worker) connBusy() (turns, execs, approvals, reqs int) {
	w.connsMu.Lock()
	conns := make([]*workerConn, 0, len(w.conns))
	for wc := range w.conns {
		conns = append(conns, wc)
	}
	w.connsMu.Unlock()
	for _, wc := range conns {
		turns += wc.turnCount()
		execs += wc.execCount()
		approvals += wc.approvalCount()
		reqs += int(wc.reqs.Load())
	}
	return
}

// InFlightWork reports this worker's own in-flight work (single-hub
// view). Multi-hub processes should use the shared registry instead.
func (w *Worker) InFlightWork() int {
	t, e, a, r := w.connBusy()
	return t + e + a + r
}

// WorkerConnectListener is optionally implemented by a WorkerUpdater to
// learn when the worker completes a hub handshake — the upgrade commit
// timer arms only after real connectivity is proven, mirroring the
// Hub's Listen-then-commit ordering.
type WorkerConnectListener interface {
	OnWorkerConnected()
}

// BroadcastUpdateEvent pushes an update_event frame on EVERY live hub
// connection so all coordinating Hubs observe the same upgrade phase.
func (w *Worker) BroadcastUpdateEvent(ev UpdateEventPayload) {
	w.connsMu.Lock()
	conns := make([]*workerConn, 0, len(w.conns))
	for wc := range w.conns {
		conns = append(conns, wc)
	}
	w.connsMu.Unlock()
	for _, wc := range conns {
		wc.emitUpdateEvent(ev)
	}
}

// SetUpdateHold engages/releases the process-wide switch gate: while
// held, every connection rejects new work requests. The host updater
// calls this around the verified version switch.
func (w *Worker) SetUpdateHold(on bool) {
	w.updateHold.Store(on)
}

func (wc *workerConn) writeEnvelope(env Envelope) error {
	// A dead connection context means teardown is already underway:
	// connCancel fires before wc.close() marks the conn closed, so
	// frames written in that window can still reach the hub ahead of
	// the close. A turn's "context canceled" error response delivered
	// that way is teardown noise, not a business answer — the hub
	// would classify it as a definitive failure instead of the
	// in-flight disconnect (outcome_unknown) it really is. Suppress
	// every frame once the conn context is done.
	if wc.ctx != nil {
		if err := wc.ctx.Err(); err != nil {
			return err
		}
	}
	wc.writeMu.Lock()
	defer wc.writeMu.Unlock()
	if wc.ctx != nil {
		if err := wc.ctx.Err(); err != nil {
			return err
		}
	}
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
	wc.cancelAllSummaries()
	wc.cancelAllPushes()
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
	w.registerConn(wc)
	defer func() {
		w.unregisterConn(wc)
		wc.close()
	}()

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
	if l, ok := w.cfg.Updater.(WorkerConnectListener); ok {
		l.OnWorkerConnected()
	}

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
		case msgTypeUpdateCoord:
			var p UpdateCoordPayload
			if err := json.Unmarshal(env.Payload, &p); err == nil {
				wc.handleUpdateCoord(p)
			}
		case msgTypeReq:
			// Update drain: while this connection is held (or the whole
			// process is switching), NEW work requests are rejected so
			// the Hub's idle check converges. Cancels and the idle_status
			// probe itself always pass — the drain must remain observable
			// and cancellable.
			if wc.held() && !updateCoordAllowedMethod(env.Method) {
				_ = wc.writeEnvelope(Envelope{
					Type:      msgTypeResp,
					ID:        env.ID,
					Error:     "node is held for a coordinated upgrade",
					ErrorCode: "node_held",
				})
				continue
			}
			// A received runtime.run_turn is booked in read-loop order:
			// the bypass snapshot is applied through the same seq guard
			// as bypass_sync (the hub samples IsBypass before the frame is
			// marshalled and written, so a !bypass toggle can overtake
			// this request on the wire — the snapshot's seq is the
			// generation it was taken at, so a stale one loses to the
			// newer sync instead of resurrecting old state for the whole
			// turn), and the run id is marked pending until the request
			// handler registers or rejects the turn.
			if env.Method == methodRuntimeRunTurn {
				wc.noteRunTurnRequest(env.Payload)
			}
			// The idle_status probe must not count itself as in-flight
			// work — otherwise the Hub's drain check can never converge.
			countsReq := env.Method != methodNodeIdleStatus
			if countsReq {
				wc.reqs.Add(1)
			}
			go func() {
				if countsReq {
					defer wc.reqs.Add(-1)
				}
				wc.handleReq(env)
			}()
		}
	}
}

// noteRunTurnRequest performs the read loop's ordered bookkeeping for a
// received runtime.run_turn frame: it applies the bypass snapshot and
// marks the run id pending until the request handler registers (or
// rejects) the turn. Running on the single read goroutine, it observes
// frames in wire order — a runtime.cancel processed later can then tell
// "received but not yet started" apart from finished or never-seen.
func (wc *workerConn) noteRunTurnRequest(payload json.RawMessage) {
	var probe struct {
		RunID     string `json:"run_id"`
		ThreadID  string `json:"thread_id"`
		Bypass    bool   `json:"bypass"`
		BypassSeq uint64 `json:"bypass_seq"`
	}
	if err := json.Unmarshal(payload, &probe); err != nil {
		return
	}
	wc.applyThreadBypass(probe.ThreadID, probe.Bypass, probe.BypassSeq)
	if probe.RunID == "" {
		return
	}
	wc.turnMu.Lock()
	if wc.turnPending == nil {
		wc.turnPending = make(map[string]struct{})
	}
	wc.turnPending[probe.RunID] = struct{}{}
	wc.turnMu.Unlock()
}

// clearTurnPending drops the read loop's pending mark for a run id whose
// run_turn handler is giving up before registration — the turn will never
// start, so it must not linger as "received but pending" for a later
// cancel to misread.
func (wc *workerConn) clearTurnPending(runID string) {
	if runID == "" {
		return
	}
	wc.turnMu.Lock()
	delete(wc.turnPending, runID)
	wc.turnMu.Unlock()
}

// runTurnIDFromPayload extracts just the run id, for cleaning up a
// pending mark when the full run_turn payload fails to decode.
func runTurnIDFromPayload(payload json.RawMessage) string {
	var probe struct {
		RunID string `json:"run_id"`
	}
	if err := json.Unmarshal(payload, &probe); err != nil {
		return ""
	}
	return probe.RunID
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

// held reports whether this connection currently rejects new work —
// either an explicit Hub "hold" or the process-wide switch gate.
func (wc *workerConn) held() bool {
	if wc.hold.Load() || wc.w.updateHold.Load() {
		return true
	}
	return wc.w.cfg.Shared != nil && wc.w.cfg.Shared.Held()
}

// updateCoordAllowedMethod lists request methods admitted while held:
// cancels (in-flight work must stay stoppable) and the idle probe the
// Hub uses to confirm the drain.
func updateCoordAllowedMethod(method string) bool {
	switch method {
	case methodRuntimeCancel, methodWorkspaceExecCancel, methodWorkspacePushCancel, methodNodeIdleStatus:
		return true
	}
	return false
}

// emitUpdateEvent pushes a worker -> hub update progress frame. Safe to
// call from any goroutine; write failures just drop the report (the Hub
// also observes state via hello/version on reconnect).
func (wc *workerConn) emitUpdateEvent(ev UpdateEventPayload) {
	if ev.AttemptID == "" {
		// attempt id is coordination-scoped; events without one are
		// still useful as live status.
	}
	_ = wc.writeEnvelope(Envelope{Type: msgTypeUpdateEvent, Payload: mustMarshal(ev)})
}

// handleUpdateCoord processes Hub -> Worker update coordination frames.
// hold/release are connection-local and immediate; "check" is delegated
// to the host updater which runs the worker's own verified pipeline.
func (wc *workerConn) handleUpdateCoord(p UpdateCoordPayload) {
	switch p.Action {
	case UpdateCoordHold:
		wc.hold.Store(true)
		wc.emitUpdateEvent(UpdateEventPayload{
			AttemptID: p.AttemptID, Phase: UpdatePhaseHeld, Version: p.Version,
			Detail: "new work paused for coordinated upgrade",
		})
	case UpdateCoordRelease:
		wc.hold.Store(false)
		wc.emitUpdateEvent(UpdateEventPayload{
			AttemptID: p.AttemptID, Phase: UpdatePhaseReleased, Version: p.Version,
		})
		// A release also cancels any install authorization the "check"
		// frame granted — the Hub aborted the roll.
		if l, ok := wc.w.cfg.Updater.(WorkerCoordReleaser); ok {
			l.CoordReleased(p.AttemptID)
		}
	case UpdateCoordCheck:
		if wc.w.cfg.Updater == nil {
			wc.emitUpdateEvent(UpdateEventPayload{
				AttemptID: p.AttemptID, Phase: UpdatePhaseDeferred, Version: p.Version,
				Detail: "worker has no update capability",
			})
			return
		}
		wc.emitUpdateEvent(UpdateEventPayload{
			AttemptID: p.AttemptID, Phase: UpdatePhaseChecking, Version: p.Version,
		})
		go wc.w.cfg.Updater.OnCoord(wc.ctx, p, func(phase, detail string) {
			wc.emitUpdateEvent(UpdateEventPayload{
				AttemptID: p.AttemptID, Phase: phase, Version: p.Version, Detail: detail,
			})
		})
	default:
		wc.emitUpdateEvent(UpdateEventPayload{
			AttemptID: p.AttemptID, Phase: UpdatePhaseDeferred, Version: p.Version,
			Detail: "unknown update_coord action " + strconv.Quote(p.Action),
		})
	}
}

// turnCount returns the number of registered in-flight turns.
func (wc *workerConn) turnCount() int {
	wc.turnMu.Lock()
	defer wc.turnMu.Unlock()
	return len(wc.active)
}

func (wc *workerConn) execCount() int {
	wc.execMu.Lock()
	defer wc.execMu.Unlock()
	return len(wc.execs)
}

func (wc *workerConn) approvalCount() int {
	wc.appMu.Lock()
	defer wc.appMu.Unlock()
	return len(wc.appWait)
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
	states := make([]*workerTurn, 0, len(wc.active))
	for st := range wc.active {
		st.cancelRequested = true
		states = append(states, st)
	}
	wc.turnMu.Unlock()
	for _, st := range states {
		st.cancel()
	}
}

const (
	// maxTurnDeadTombstones bounds pre-registration cancel marks; like
	// execDead/sumDead the table simply stops growing when full, and a
	// cancel that cannot be recorded reports unconfirmed instead of
	// claiming a stop it cannot guarantee.
	maxTurnDeadTombstones = 1024
	// maxTurnDoneMarks bounds finished-run bookkeeping with FIFO
	// eviction (same pattern as pushDead).
	maxTurnDoneMarks = 1024
)

// errTurnPreCancelled rejects a run_turn whose runtime.cancel tombstone
// was already recorded: the hub asked for this turn to stop before it
// registered, so the worker must not start any runtime work for it.
var errTurnPreCancelled = errors.New("turn cancelled before it registered")

// markTurnDoneLocked records that a run_turn finished so a later cancel
// for the same run id reports "unconfirmed" rather than claiming it
// stopped a turn that already ran to completion. Caller holds turnMu.
func (wc *workerConn) markTurnDoneLocked(runID string) {
	if runID == "" {
		return
	}
	if wc.turnDone == nil {
		wc.turnDone = make(map[string]struct{})
	}
	if _, exists := wc.turnDone[runID]; exists {
		return
	}
	for len(wc.turnDone) >= maxTurnDoneMarks && len(wc.turnDoneOrder) > 0 {
		oldest := wc.turnDoneOrder[0]
		wc.turnDoneOrder = wc.turnDoneOrder[1:]
		delete(wc.turnDone, oldest)
	}
	wc.turnDone[runID] = struct{}{}
	wc.turnDoneOrder = append(wc.turnDoneOrder, runID)
}

// registerTurn installs the execution state for a run_turn and reports
// whether a pre-registration cancel tombstone must abort it. The tombstone
// check and registration are one critical section: a cancel either lands
// before registration (and is consumed here) or after it (and finds the live
// state). A consumed tombstone is immediately marked done so a repeated
// cancel reports unconfirmed instead of claiming another stop.
func (wc *workerConn) registerTurn(req runTurnReq, cancel context.CancelFunc) (*workerTurn, bool) {
	wc.turnMu.Lock()
	defer wc.turnMu.Unlock()
	if req.RunID != "" {
		// The handler claimed the read loop's pending mark (or there
		// was none — a run_turn whose probe failed to decode).
		delete(wc.turnPending, req.RunID)
		if _, dead := wc.turnDead[req.RunID]; dead {
			delete(wc.turnDead, req.RunID)
			wc.markTurnDoneLocked(req.RunID)
			return nil, true
		}
	}
	st := &workerTurn{
		runID:     req.RunID,
		sessionID: req.SessionID,
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	wc.active[st] = struct{}{}
	if st.runID != "" {
		wc.turns[st.runID] = st
	}
	if st.sessionID != "" {
		set := wc.sessTurn[st.sessionID]
		if set == nil {
			set = make(map[*workerTurn]struct{})
			wc.sessTurn[st.sessionID] = set
		}
		set[st] = struct{}{}
	}
	return st, false
}

// finishTurn records the terminal state before the run_turn response is
// written. A turn only counts as stopped-by-cancel when a cancel was actually
// requested AND the runtime returned the explicit cancellation proof
// (runtime.ErrTurnStoppedByCancel): a successful reply, an unrelated runtime
// error, a bare context error whose stop cannot be proven, or a runtime that
// finishes before the cancel takes effect all stay unconfirmed.
func (wc *workerConn) finishTurn(st *workerTurn, turnCtx context.Context, runErr error) {
	wc.turnMu.Lock()
	defer wc.turnMu.Unlock()
	if st.finished {
		return
	}
	st.finished = true
	st.stoppedByCancel = st.cancelRequested && turnCtx.Err() != nil && runErr != nil &&
		errors.Is(runErr, runtime.ErrTurnStoppedByCancel)
	delete(wc.active, st)
	if st.sessionID != "" {
		if set := wc.sessTurn[st.sessionID]; set != nil {
			delete(set, st)
			if len(set) == 0 {
				delete(wc.sessTurn, st.sessionID)
			}
		}
	}
	if st.runID != "" {
		if wc.turns[st.runID] == st {
			delete(wc.turns, st.runID)
		}
		wc.markTurnDoneLocked(st.runID)
	}
	close(st.done)
}

// waitTurnStopped blocks until the run_turn handler records the runtime's
// terminal state. Connection loss releases the waiter with an unconfirmed
// answer; a runtime that ignores cancellation simply never confirms.
func (wc *workerConn) waitTurnStopped(st *workerTurn) bool {
	select {
	case <-st.done:
		return st.stoppedByCancel
	default:
	}
	select {
	case <-st.done:
		return st.stoppedByCancel
	case <-wc.ctx.Done():
		return false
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

// registerSummary records the cancel func for a running runtime.summarize
// and reports whether a cancel envelope for this summarizeID arrived before
// registration (tombstoned) — in that case the caller must cancel the fresh
// task context immediately.
func (wc *workerConn) registerSummary(summarizeID string, cancel context.CancelFunc) bool {
	wc.sumMu.Lock()
	defer wc.sumMu.Unlock()
	wc.summaries[summarizeID] = cancel
	_, dead := wc.sumDead[summarizeID]
	delete(wc.sumDead, summarizeID)
	return dead
}

// unregisterSummary removes a finished summarize task from the active map.
func (wc *workerConn) unregisterSummary(summarizeID string) {
	wc.sumMu.Lock()
	delete(wc.summaries, summarizeID)
	wc.sumMu.Unlock()
}

// cancelSummary cancels a running summarize task, or tombstones the id so a
// cancel overtaking registration still fires immediately. Tombstones are
// capped so stray cancels cannot grow the map unboundedly.
func (wc *workerConn) cancelSummary(summarizeID string) {
	if summarizeID == "" {
		return
	}
	wc.sumMu.Lock()
	cancel := wc.summaries[summarizeID]
	if cancel == nil && len(wc.sumDead) < 1024 {
		wc.sumDead[summarizeID] = struct{}{}
	}
	wc.sumMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (wc *workerConn) cancelAllSummaries() {
	wc.sumMu.Lock()
	cancels := make([]context.CancelFunc, 0, len(wc.summaries))
	for id, fn := range wc.summaries {
		cancels = append(cancels, fn)
		delete(wc.summaries, id)
	}
	wc.sumMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}

const maxPushCancelTombstones = 1024

// registerPush records the cancel func for a running workspace.push_checked or
// workspace.remote_ref and reports whether a cancel envelope for this opID
// arrived before registration (tombstoned).
func (wc *workerConn) registerPush(opID string, cancel context.CancelFunc) bool {
	wc.pushMu.Lock()
	defer wc.pushMu.Unlock()
	if wc.pushes == nil {
		wc.pushes = make(map[string]context.CancelFunc)
	}
	if wc.pushDead == nil {
		wc.pushDead = make(map[string]struct{})
	}
	wc.pushes[opID] = cancel
	_, dead := wc.pushDead[opID]
	delete(wc.pushDead, opID)
	if len(wc.pushDead) == 0 {
		wc.pushDeadOrder = nil
	}
	return dead
}

// unregisterPush removes a finished push/remote_ref op from the active map.
func (wc *workerConn) unregisterPush(opID string) {
	wc.pushMu.Lock()
	delete(wc.pushes, opID)
	wc.pushMu.Unlock()
}

// cancelPush cancels a running push/remote_ref op, or tombstones the opID with
// FIFO eviction so a cancel overtaking registration still fires immediately.
func (wc *workerConn) cancelPush(opID string) {
	if opID == "" {
		return
	}
	wc.pushMu.Lock()
	cancel := wc.pushes[opID]
	if cancel == nil {
		if wc.pushDead == nil {
			wc.pushDead = make(map[string]struct{})
		}
		if _, exists := wc.pushDead[opID]; !exists {
			for len(wc.pushDead) >= maxPushCancelTombstones && len(wc.pushDeadOrder) > 0 {
				oldest := wc.pushDeadOrder[0]
				wc.pushDeadOrder = wc.pushDeadOrder[1:]
				delete(wc.pushDead, oldest)
			}
			wc.pushDead[opID] = struct{}{}
			wc.pushDeadOrder = append(wc.pushDeadOrder, opID)
		}
	}
	wc.pushMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (wc *workerConn) cancelAllPushes() {
	wc.pushMu.Lock()
	cancels := make([]context.CancelFunc, 0, len(wc.pushes))
	for id, fn := range wc.pushes {
		cancels = append(cancels, fn)
		delete(wc.pushes, id)
	}
	wc.pushMu.Unlock()
	for _, fn := range cancels {
		fn()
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
		} else if errors.Is(err, workspace.ErrApplyConfirmRequired) {
			code = errCodeApplyConfirm
		} else if errors.Is(err, workspace.ErrNotLocalSnapshotWorkspace) {
			code = errCodeNotLocalSnapshot
		} else if errors.Is(err, ErrLocalWorktreeUnsupported) {
			code = errCodeLocalWorktreeUnsupported
		} else if errors.Is(err, ErrStorageRPCUnsupported) {
			code = errCodeStorageUnsupported
		} else if errors.Is(err, workspace.ErrLocalSnapshotPushDisabled) {
			code = errCodeLocalSnapshotPush
		} else if errors.Is(err, workspace.ErrInvalidPushBranch) {
			code = errCodePushInvalidBranch
		} else if errors.Is(err, workspace.ErrPushCommitMismatch) {
			code = errCodePushCommitMismatch
		} else if errors.Is(err, workspace.ErrRemoteQueryFailed) {
			code = errCodeRemoteQueryFailed
		} else if errors.Is(err, workspace.ErrPushOutcomeUnknown) {
			code = errCodePushOutcomeUnknown
		} else if errors.Is(err, ErrPushTransportUnsupported) {
			code = errCodePushUnsupported
		} else if errors.Is(err, errSummaryUnavailable) {
			code = errCodeSummaryUnavailable
		} else if errors.Is(err, errSummaryBusy) {
			code = errCodeSummaryBusy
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
		replyOK(workspace.InspectLocalPathWithOptions(ctx, req.RepoPath, req.LocalWorktreeEnabled))

	case methodWorkspaceLocalPreview:
		var req workspace.ApplyLocalChangesRequest
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		res, err := w.wsMgr.PreviewApplyLocalChanges(ctx, req)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

	case methodWorkspaceLocalApply:
		var req workspace.ApplyLocalChangesRequest
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		res, err := w.wsMgr.ApplyLocalChanges(ctx, req)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

	case methodWorkspaceStorageInspect:
		var req workspace.StorageStatsRequest
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		res, err := w.wsMgr.InspectStorage(ctx, req)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

	case methodWorkspaceStoragePreview:
		var req workspace.DepCleanupPreviewRequest
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		res, err := w.wsMgr.PreviewDepCleanup(ctx, req)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

	case methodWorkspaceStorageClean:
		var req workspace.DepCleanupRequest
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		res, err := w.wsMgr.CleanDeps(ctx, req)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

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

	case methodWorkspaceRemoteRef:
		var req remoteRefReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		opCtx := ctx
		if req.OpID != "" {
			var opCancel context.CancelFunc
			opCtx, opCancel = context.WithCancel(ctx)
			dead := wc.registerPush(req.OpID, opCancel)
			defer func() {
				wc.unregisterPush(req.OpID)
				opCancel()
			}()
			if dead {
				opCancel()
				replyErr(fmt.Errorf("%w: %w", workspace.ErrRemoteQueryFailed, context.Canceled))
				return
			}
		}
		res, err := workspace.QueryRemoteBranch(opCtx, workspace.RemoteBranchRequest{
			WorkspacePath: req.WSPath,
			BranchName:    req.BranchName,
			TimeoutSec:    req.TimeoutSec,
		})
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

	case methodWorkspacePushChecked:
		var req pushCheckedReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		opCtx := ctx
		if req.OpID != "" {
			var opCancel context.CancelFunc
			opCtx, opCancel = context.WithCancel(ctx)
			dead := wc.registerPush(req.OpID, opCancel)
			defer func() {
				wc.unregisterPush(req.OpID)
				opCancel()
			}()
			if dead {
				opCancel()
				replyErr(context.Canceled)
				return
			}
		}
		res, err := workspace.PushBranchChecked(opCtx, workspace.PushBranchRequest{
			WorkspacePath: req.WSPath,
			BranchName:    req.BranchName,
			ExpectedSHA:   req.ExpectedSHA,
			TimeoutSec:    req.TimeoutSec,
		})
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(res)

	case methodWorkspacePushCancel:
		var req pushCancelReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		wc.cancelPush(req.OpID)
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
		callCtx := ctx
		if req.GitCoAuthorEnabled != nil {
			callCtx = runtime.WithGitCoAuthorEnabled(callCtx, *req.GitCoAuthorEnabled)
		}
		sid, err := rt.EnsureSession(callCtx, req.Agent, req.Thread, req.InitPrompt)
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
		callCtx := ctx
		if req.GitCoAuthorEnabled != nil {
			callCtx = runtime.WithGitCoAuthorEnabled(callCtx, *req.GitCoAuthorEnabled)
		}
		if resumer, ok := rt.(runtime.SessionResumer); ok {
			sid, err := resumer.ResumeSession(callCtx, req.SessionID, req.Agent, req.Thread, req.InitPrompt)
			if err != nil {
				replyErr(err)
				return
			}
			replyOK(sessionResp{SessionID: sid})
			return
		}
		sid, err := rt.EnsureSession(callCtx, req.Agent, req.Thread, req.InitPrompt)
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(sessionResp{SessionID: sid})

	case methodRuntimeRunTurn:
		var req runTurnReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			// The read loop may already have marked this run id pending;
			// the turn is being rejected before registration, so drop the
			// mark — a later cancel must not confirm a turn that errored.
			wc.clearTurnPending(runTurnIDFromPayload(env.Payload))
			replyErr(err)
			return
		}
		rt, ok := w.runtimes[req.Runtime]
		if !ok {
			wc.clearTurnPending(req.RunID)
			replyErr(fmt.Errorf("runtime %q not available on node %s", req.Runtime, w.cfg.NodeID))
			return
		}
		turnCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		turnCtx = withWorkerConn(turnCtx, wc)
		turnCtx = runtime.WithTurnMeta(turnCtx, runtime.TurnMeta{
			RunID:              req.RunID,
			ThreadID:           req.ThreadID,
			GitCoAuthorEnabled: req.GitCoAuthorEnabled,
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

		// Registration and the pre-registration tombstone check are one
		// critical section; the terminal state is recorded by finishTurn
		// before the response below is written.
		st, preCancelled := wc.registerTurn(req, cancel)
		if preCancelled {
			// The hub already abandoned this turn's response and asked
			// for it to stop: refuse to start any runtime work for it.
			replyErr(errTurnPreCancelled)
			return
		}

		reply, err := rt.RunTurn(turnCtx, req.SessionID, req.Prompt, func(ev runtime.Event) {
			_ = wc.writeEnvelope(Envelope{
				Type:    msgTypeEvent,
				RunID:   req.RunID,
				Payload: mustMarshal(eventPayload{Kind: ev.Kind, Text: ev.Text}),
			})
		})
		wc.finishTurn(st, turnCtx, err)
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
		// RunID-precise matching: when the hub names a run, only that
		// run's cancel func may fire — the session slot can hold a
		// DIFFERENT turn of the same session and cancelling it would kill
		// work the hub never asked to stop. A live match is confirmed only
		// after the run_turn handler records that the runtime returned the
		// explicit stop proof (runtime.ErrTurnStoppedByCancel) for the
		// cancelled turn; merely invoking cancel — or a bare context
		// error whose outcome stays ambiguous — is not proof. A run id
		// the read loop already saw but whose handler has
		// not registered is tombstoned so the turn aborts before any
		// runtime work — non-execution is guaranteed, so that confirms.
		// Anything else — an already-finished run (even one whose done
		// mark was evicted) or a run id never received on this connection
		// — cannot prove the cancel stopped anything: report unconfirmed
		// and write NO tombstone, since a missing record must not be
		// allowed to kill a later turn reusing the id. RunID-less
		// (legacy) cancels keep the session-scoped fallback and remain
		// best-effort.
		var cancelled bool
		if req.RunID != "" {
			var st *workerTurn
			abortGuaranteed := false
			wc.turnMu.Lock()
			if cur := wc.turns[req.RunID]; cur != nil {
				st = cur
				st.cancelRequested = true
				st.cancel()
			} else if _, pending := wc.turnPending[req.RunID]; pending {
				// The cancel overtook run_turn's handler goroutine:
				// tombstone the run id so the turn aborts the moment it
				// registers instead of executing after its cancel landed.
				if wc.turnDead == nil {
					wc.turnDead = make(map[string]struct{})
				}
				if _, seen := wc.turnDead[req.RunID]; seen {
					abortGuaranteed = true
				} else if len(wc.turnDead) < maxTurnDeadTombstones {
					wc.turnDead[req.RunID] = struct{}{}
					abortGuaranteed = true
				}
				// Table full: the pending turn could still execute, so
				// the stop cannot be guaranteed — report unconfirmed.
			}
			wc.turnMu.Unlock()
			if st != nil {
				// A RunID-precise cancel never reaches rt.Cancel: that is
				// session-scoped cleanup which could kill sibling turns
				// sharing the session. The turn's own context is the only
				// stop signal; confirmation waits for the runtime to
				// actually exit on it.
				cancelled = wc.waitTurnStopped(st)
			} else {
				cancelled = abortGuaranteed
			}
		} else if req.SessionID != "" {
			var states []*workerTurn
			wc.turnMu.Lock()
			if set := wc.sessTurn[req.SessionID]; set != nil {
				for st := range set {
					st.cancelRequested = true
					st.cancel()
					states = append(states, st)
				}
			}
			wc.turnMu.Unlock()
			// Session-scoped cleanup is the legacy contract: it may kill
			// the session's runtime state, so it is never used to confirm a
			// RunID-precise cancel (that path above never reaches rt.Cancel).
			if rt, ok := w.runtimes[req.Runtime]; ok {
				if err := rt.Cancel(req.SessionID); err != nil {
					replyErr(fmt.Errorf("runtime cancel %s: %w", req.SessionID, err))
					return
				}
			}
			// With exactly one active turn the session target is unambiguous
			// and can be verified the same way as a RunID cancel. Multiple
			// turns share the session, so a session-level answer stays
			// unconfirmed rather than guessing which run stopped.
			if len(states) == 1 {
				cancelled = wc.waitTurnStopped(states[0])
			}
		}
		replyOK(cancelResp{Cancelled: cancelled})

	case methodRuntimeSummarize:
		var req summarizeReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		rt, ok := w.runtimes[req.Runtime]
		if !ok {
			replyErr(fmt.Errorf("runtime %q not available on node %s", req.Runtime, w.cfg.NodeID))
			return
		}
		// Re-validate capability and input budget on every request: the
		// advertised SummaryRuntimes map is only a hint and runtimes may
		// have changed since hello.
		s, budget, ok := summaryRuntimeCapable(req.Runtime, rt)
		if !ok {
			replyErr(fmt.Errorf("%w: %s", errSummaryUnavailable, req.Runtime))
			return
		}
		if _, err := validateSummaryInput(req.Input, budget); err != nil {
			replyErr(err)
			return
		}
		// Per-node single summarization slot, independent of the main
		// agent execution slots: busy fails immediately, never queues.
		if !w.summaryBusy.CompareAndSwap(false, true) {
			replyErr(errSummaryBusy)
			return
		}
		defer w.summaryBusy.Store(false)

		// The task context derives from the connection context, so a
		// worker disconnect terminates the actual summarization; the
		// timeout bounds execution even if the runtime ignores ctx.
		sumCtx, sumCancel := context.WithTimeout(ctx, summaryExecTimeout)
		defer sumCancel()
		if req.SummarizeID != "" {
			dead := wc.registerSummary(req.SummarizeID, sumCancel)
			defer func() {
				wc.unregisterSummary(req.SummarizeID)
				sumCancel()
			}()
			if dead {
				sumCancel()
				replyErr(context.Canceled)
				return
			}
		}
		out, err := s.Summarize(sumCtx, req.Model, req.Input, normalizeSummaryMaxRunes(req.MaxRunes))
		if err != nil {
			replyErr(err)
			return
		}
		replyOK(summarizeResp{Summary: boundSummaryOutput(out)})

	case methodRuntimeSummarizeCancel:
		var req summarizeCancelReq
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			replyErr(err)
			return
		}
		wc.cancelSummary(req.SummarizeID)
		replyOK(nil)

	case methodNodeIdleStatus:
		// Process-wide truth: a version switch restarts EVERY hub
		// connection this worker serves, so busy must aggregate the
		// shared registry, not just this socket.
		var turns, execs, approvals, reqs int
		if w.cfg.Shared != nil {
			turns, execs, approvals, reqs = w.cfg.Shared.Busy()
		} else {
			turns, execs, approvals, reqs = w.connBusy()
		}
		replyOK(IdleStatusResp{
			Busy:       turns+execs+approvals+reqs > 0,
			Turns:      turns,
			Execs:      execs,
			Approvals:  approvals,
			Requests:   reqs,
			Held:       wc.held(),
			UpdateHold: w.updateHold.Load() || (w.cfg.Shared != nil && w.cfg.Shared.Held()),
		})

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
