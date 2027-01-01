package node

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/activity"
	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
	"github.com/gorilla/websocket"
)

const (
	wsPingInterval   = 20 * time.Second
	wsReadTimeout    = 65 * time.Second
	wsWriteTimeout   = 15 * time.Second
	wsMaxMessageSize = 32 * 1024 * 1024 // 32MB to accommodate attachment transfer
)

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  8192,
	WriteBufferSize: 8192,
	CheckOrigin:     func(_ *http.Request) bool { return true },
}

// Manager is the Hub-side registry of local and remote execution nodes.
type Manager struct {
	local        *LocalNode
	coord        *approval.Coordinator
	workerToken  string
	workerTokens map[string]string // node_id -> dedicated token
	logger       *slog.Logger

	connSeq atomic.Int64
	reqSeq  atomic.Int64

	mu            sync.RWMutex
	remote        map[string]*RemoteNode
	known         map[string]NodeInfo
	onNodeOnline  []func(nodeID string)
	onNodeOffline []func(nodeID, connID string)
	onUpdateEvent []func(nodeID string)
}

// NewManager creates a Hub node manager with the local node pre-registered and a shared worker token.
func NewManager(local *LocalNode, coord *approval.Coordinator, workerToken string, logger *slog.Logger) *Manager {
	return NewManagerWithAuth(local, coord, workerToken, nil, logger)
}

// NewManagerWithAuth creates a Hub node manager with optional per-node worker_tokens and a fallback shared token.
func NewManagerWithAuth(local *LocalNode, coord *approval.Coordinator, workerToken string, workerTokens map[string]string, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	tokens := make(map[string]string, len(workerTokens))
	for nid, tok := range workerTokens {
		nid = strings.TrimSpace(nid)
		tok = strings.TrimSpace(tok)
		if nid != "" && tok != "" {
			tokens[nid] = tok
		}
	}
	return &Manager{
		local:        local,
		coord:        coord,
		workerToken:  strings.TrimSpace(workerToken),
		workerTokens: tokens,
		logger:       logger,
		remote:       make(map[string]*RemoteNode),
		known:        make(map[string]NodeInfo),
	}
}

// AddOnNodeOnline registers a callback invoked asynchronously when a remote worker completes registration.
// Multiple subscribers are supported; each fires on every (re)connect.
func (m *Manager) AddOnNodeOnline(fn func(nodeID string)) {
	m.mu.Lock()
	m.onNodeOnline = append(m.onNodeOnline, fn)
	m.mu.Unlock()
}

// AddOnNodeOffline registers a callback invoked asynchronously when a
// remote worker's connection is fully torn down (not on reconnect
// replacement). connID identifies the dead connection generation so the
// scheduler can prove which claims belonged to it — a late callback must
// never freeze tasks claimed on a newer connection. The scheduler uses
// it to freeze tasks that may have in-flight side effects on the lost node.
func (m *Manager) AddOnNodeOffline(fn func(nodeID, connID string)) {
	m.mu.Lock()
	m.onNodeOffline = append(m.onNodeOffline, fn)
	m.mu.Unlock()
}

// AddOnUpdateEvent registers a callback invoked when a worker reports an
// update_coord/update_event phase change. The scheduler uses it to wake
// slot waiters and DAG assignment the moment a node enters or leaves an
// upgrade-in-progress state.
func (m *Manager) AddOnUpdateEvent(fn func(nodeID string)) {
	m.mu.Lock()
	m.onUpdateEvent = append(m.onUpdateEvent, fn)
	m.mu.Unlock()
}

// FlushPendingCleanups replays deferred workspace cleanups queued while nodeID was offline.
func (m *Manager) FlushPendingCleanups(ctx context.Context, st *store.Store, nodeID string) {
	if m == nil || st == nil {
		return
	}
	nid := strings.TrimSpace(nodeID)
	if nid == "" {
		return
	}
	items, err := st.ListPendingCleanupsByNode(ctx, nid)
	if err != nil {
		m.logger.Warn("list pending cleanups failed", "component", "node", "node_id", nid, "err", err)
		return
	}
	for _, c := range items {
		exec, err := m.Get(nid)
		if err != nil {
			m.logger.Debug("stopping cleanup flush; node offline", "component", "node", "node_id", nid, "err", err)
			return
		}
		if err := exec.CleanupWorkspace(ctx, c.WorkspacePath, c.WorkspaceType); err != nil {
			m.logger.Warn("deferred workspace cleanup failed",
				"component", "node",
				"cleanup_id", c.ID,
				"thread_id", c.ThreadID,
				"node_id", nid,
				"path", c.WorkspacePath,
				"err", err,
			)
			_ = st.MarkPendingCleanupError(ctx, c.ID, err.Error())
			continue
		}
		_ = st.DeletePendingCleanup(ctx, c.ID)
		m.logger.Info("deferred workspace cleanup completed",
			"component", "node",
			"cleanup_id", c.ID,
			"thread_id", c.ThreadID,
			"node_id", nid,
			"path", c.WorkspacePath,
		)
	}
}

// Local returns the local Hub executor.
func (m *Manager) Local() *LocalNode {
	return m.local
}

// Get resolves an Executor by nodeID (empty or "local" returns the local Hub node).
func (m *Manager) Get(nodeID string) (Executor, error) {
	id := NormalizeNodeID(nodeID)
	if id == LocalNodeID {
		if m.local == nil {
			return nil, fmt.Errorf("%w: %s", ErrNodeOffline, id)
		}
		return m.local, nil
	}
	m.mu.RLock()
	rn := m.remote[id]
	m.mu.RUnlock()
	if rn == nil {
		return nil, fmt.Errorf("%w: %s", ErrNodeOffline, id)
	}
	return rn, nil
}

// ListNodes returns NodeInfo for the local Hub followed by all known remote nodes sorted by ID.
func (m *Manager) ListNodes() []NodeInfo {
	m.mu.RLock()
	out := make([]NodeInfo, 0, 1+len(m.known))
	if m.local != nil {
		out = append(out, m.local.Info())
	}
	ids := make([]string, 0, len(m.known))
	for id := range m.known {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if rn := m.remote[id]; rn != nil {
			out = append(out, rn.Info())
		} else {
			info := m.known[id]
			info.Online = false
			out = append(out, info)
		}
	}
	m.mu.RUnlock()
	return out
}

// FindNodesWithRuntime returns every online remote worker (sorted by node ID)
// whose reported runtimes include rtID.
func (m *Manager) FindNodesWithRuntime(rtID string) []Executor {
	rtID = strings.TrimSpace(rtID)
	if rtID == "" {
		return nil
	}
	m.mu.RLock()
	ids := make([]string, 0, len(m.remote))
	for id := range m.remote {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]Executor, 0, len(ids))
	for _, id := range ids {
		rn := m.remote[id]
		if rn == nil {
			continue
		}
		for _, r := range rn.Info().Runtimes {
			if r == rtID {
				out = append(out, rn)
				break
			}
		}
	}
	m.mu.RUnlock()
	return out
}

// FindNodeWithRuntime finds the first online remote worker (sorted by node ID)
// whose reported runtimes include rtID.
func (m *Manager) FindNodeWithRuntime(rtID string) (Executor, string) {
	nodes := m.FindNodesWithRuntime(rtID)
	if len(nodes) == 0 {
		return nil, ""
	}
	return nodes[0], nodes[0].Info().ID
}

// SyncThreadBypass broadcasts a thread's bypass-approval state to every
// connected remote worker. DAG tasks may be assigned to any capable node,
// so the update cannot be targeted at the thread's bound node alone.
// Workers that miss the frame (offline, reconnecting, or running an old
// protocol that ignores it) re-seed the same value from the next
// runtime.run_turn request, so delivery is best-effort by design.
// seq is the scheduler-side per-thread generation of this state: workers
// reject frames older than what they already applied, so toggles whose
// broadcasts overtake each other still converge on the newest value.
func (m *Manager) SyncThreadBypass(threadID string, on bool, seq uint64) {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return
	}
	payload := mustMarshal(bypassSyncPayload{ThreadID: threadID, Bypass: on, Seq: seq})
	m.mu.RLock()
	nodes := make([]*RemoteNode, 0, len(m.remote))
	for _, rn := range m.remote {
		nodes = append(nodes, rn)
	}
	m.mu.RUnlock()
	for _, rn := range nodes {
		if err := rn.writeEnvelope(Envelope{Type: msgTypeBypassSync, Payload: payload}); err != nil {
			m.logger.Debug("bypass sync write failed",
				"component", "node",
				"node_id", rn.Info().ID,
				"thread_id", threadID,
				"err", err,
			)
		}
	}
}

// InFlightWork reports in-flight remote RPC envelopes plus active remote
// turns across all connected workers. Non-zero means remote work is still
// draining — the update idle probe treats it as busy. Idle worker
// connections and pooled sessions hold no work and are not counted.
func (m *Manager) InFlightWork() int {
	m.mu.RLock()
	nodes := make([]*RemoteNode, 0, len(m.remote))
	for _, rn := range m.remote {
		nodes = append(nodes, rn)
	}
	m.mu.RUnlock()
	n := 0
	for _, rn := range nodes {
		n += rn.inFlight()
	}
	return n
}

// inFlight counts this connection's pending RPC envelopes and active
// remote turns — the hub-observable share of a node's busy state.
func (rn *RemoteNode) inFlight() int {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return len(rn.pending) + len(rn.turns)
}

// RemoteInFlight reports one node's hub-side in-flight count. Combined
// with the worker's own node.idle_status reply and scheduler slot/DAG
// counts it forms the complete drain picture for a coordinated upgrade.
func (m *Manager) RemoteInFlight(nodeID string) (int, bool) {
	m.mu.RLock()
	rn := m.remote[nodeID]
	m.mu.RUnlock()
	if rn == nil {
		return 0, false
	}
	return rn.inFlight(), true
}

// SendUpdateCoord delivers a Hub -> Worker update coordination frame
// (hold/release/check). It never carries a URL, binary or command — the
// worker only re-runs its own trusted, signature-verified pipeline.
func (m *Manager) SendUpdateCoord(nodeID string, p UpdateCoordPayload) error {
	m.mu.RLock()
	rn := m.remote[nodeID]
	m.mu.RUnlock()
	if rn == nil {
		return fmt.Errorf("%w: %s", ErrNodeOffline, nodeID)
	}
	return rn.writeEnvelope(Envelope{
		Type:    msgTypeUpdateCoord,
		Payload: mustMarshal(p),
	})
}

// NodeIdleStatus queries a worker's authoritative in-flight counts via
// the node.idle_status RPC. ok=false means the worker could not answer
// (offline, old protocol, timeout) — callers must treat that as
// "cannot confirm idle" and defer the upgrade, never assume drained.
func (m *Manager) NodeIdleStatus(ctx context.Context, nodeID string) (IdleStatusResp, bool) {
	exec, err := m.Get(nodeID)
	if err != nil {
		return IdleStatusResp{}, false
	}
	rn, ok := exec.(*RemoteNode)
	if !ok {
		return IdleStatusResp{}, false
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var out IdleStatusResp
	if err := rn.call(cctx, methodNodeIdleStatus, struct{}{}, &out); err != nil {
		return IdleStatusResp{}, false
	}
	return out, true
}

// Shutdown closes all active remote worker WebSocket connections.
func (m *Manager) Shutdown() {
	m.mu.Lock()
	conns := make([]*RemoteNode, 0, len(m.remote))
	for _, rn := range m.remote {
		conns = append(conns, rn)
	}
	m.remote = make(map[string]*RemoteNode)
	m.mu.Unlock()
	for _, rn := range conns {
		rn.close()
	}
}

func (m *Manager) authorizeWorker(r *http.Request) (ok bool, boundNodeID string) {
	got := ""
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		got = strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
	}
	if got == "" {
		got = strings.TrimSpace(r.URL.Query().Get("token"))
	}
	if got == "" {
		return false, ""
	}
	var matchedNode string
	for nid, tok := range m.workerTokens {
		if subtle.ConstantTimeCompare([]byte(got), []byte(tok)) == 1 {
			matchedNode = nid
		}
	}
	if matchedNode != "" {
		return true, matchedNode
	}
	if m.workerToken != "" && subtle.ConstantTimeCompare([]byte(got), []byte(m.workerToken)) == 1 {
		return true, ""
	}
	return false, ""
}

// AuthorizeWorkerRequest reports whether r carries a valid worker token.
func (m *Manager) AuthorizeWorkerRequest(r *http.Request) bool {
	ok, _ := m.authorizeWorker(r)
	return ok
}

// HandleWorkerWS upgrades and serves an inbound Worker node WebSocket connection.
func (m *Manager) HandleWorkerWS(w http.ResponseWriter, r *http.Request) {
	ok, boundNodeID := m.authorizeWorker(r)
	if !ok {
		http.Error(w, `{"error":"unauthorized worker token"}`, http.StatusUnauthorized)
		return
	}
	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		m.logger.Warn("worker websocket upgrade failed", "component", "node", "err", err)
		return
	}
	conn.SetReadLimit(wsMaxMessageSize)

	// Wait for initial hello frame.
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	var helloEnv Envelope
	if err := conn.ReadJSON(&helloEnv); err != nil || helloEnv.Type != msgTypeHello {
		m.logger.Warn("worker handshake failed", "component", "node", "err", err)
		_ = conn.Close()
		return
	}
	var info NodeInfo
	if err := json.Unmarshal(helloEnv.Payload, &info); err != nil {
		m.logger.Warn("worker hello payload invalid", "component", "node", "err", err)
		_ = conn.Close()
		return
	}
	info.ID = strings.TrimSpace(info.ID)
	if info.ID == "" || info.ID == LocalNodeID {
		_ = conn.WriteJSON(Envelope{Type: msgTypeHelloAck, Error: "invalid node_id (cannot be empty or 'local')"})
		_ = conn.Close()
		return
	}
	if boundNodeID != "" && info.ID != boundNodeID {
		m.logger.Warn("worker node_id does not match token binding",
			"component", "node", "claimed_node_id", info.ID, "bound_node_id", boundNodeID)
		_ = conn.WriteJSON(Envelope{
			Type:  msgTypeHelloAck,
			Error: fmt.Sprintf("worker token is bound to node %q, cannot register as %q", boundNodeID, info.ID),
		})
		_ = conn.Close()
		return
	}
	if boundNodeID == "" {
		if _, dedicated := m.workerTokens[info.ID]; dedicated {
			m.logger.Warn("worker attempted shared token for node with dedicated token",
				"component", "node", "node_id", info.ID)
			_ = conn.WriteJSON(Envelope{
				Type:  msgTypeHelloAck,
				Error: fmt.Sprintf("node %q requires its dedicated worker token", info.ID),
			})
			_ = conn.Close()
			return
		}
	}
	if strings.TrimSpace(info.Name) == "" {
		info.Name = info.ID
	}
	now := time.Now().Unix()
	info.Online = true
	info.IsLocal = false
	info.ConnectedAt = now
	info.LastSeen = now

	connID := fmt.Sprintf("conn-%d", m.connSeq.Add(1))
	rn := newRemoteNode(m, conn, connID, info)
	rn.info.ConnID = connID
	info.ConnID = connID
	if err := rn.writeEnvelope(Envelope{Type: msgTypeHelloAck, ConnID: connID}); err != nil {
		_ = conn.Close()
		return
	}

	m.mu.Lock()
	prev := m.remote[info.ID]
	m.remote[info.ID] = rn
	m.known[info.ID] = info
	onOnline := m.onNodeOnline
	m.mu.Unlock()
	if prev != nil {
		m.logger.Info("replacing existing worker connection", "component", "node", "node_id", info.ID, "old_conn_id", prev.connID, "new_conn_id", connID)
		prev.close()
	}

	m.logger.Info("worker connected",
		"component", "node",
		"node_id", info.ID,
		"conn_id", connID,
		"hostname", info.Hostname,
		"os", info.OS,
		"arch", info.Arch,
		"runtimes", strings.Join(info.Runtimes, ","),
	)

	for _, fn := range onOnline {
		go fn(info.ID)
	}

	rn.run()

	m.mu.Lock()
	if m.remote[info.ID] == rn {
		delete(m.remote, info.ID)
		k := rn.Info()
		k.Online = false
		m.known[info.ID] = k
		offline := m.onNodeOffline
		m.mu.Unlock()
		m.logger.Info("worker disconnected", "component", "node", "node_id", info.ID, "conn_id", connID)
		for _, fn := range offline {
			go fn(info.ID, connID)
		}
		return
	}
	m.mu.Unlock()
	m.logger.Info("worker disconnected", "component", "node", "node_id", info.ID, "conn_id", connID)
}

// RemoteNode proxies Executor calls over a live WebSocket to a remote Worker.
type RemoteNode struct {
	mgr    *Manager
	conn   *websocket.Conn
	connID string

	writeMu sync.Mutex
	mu      sync.Mutex
	info    NodeInfo
	pending map[string]chan Envelope
	// respHooks binds optional per-request callbacks to an in-flight
	// request id (currently only runtime.run_turn via WithRunTurnResponse
	// and WithRunTurnVerdict). They fire on the read loop when the
	// matching response envelope arrives — before the response is
	// delivered — so receipt is proven even for error replies that carry
	// no events. An entry lives only as long as its call: it is removed
	// when the response is read, when the send fails, when the caller's
	// context ends, and on connection close, so a reply landing after
	// the call finished can never fire a stale callback.
	respHooks map[string]responseHooks
	// delivering marks request ids whose response envelope the read
	// loop has already dequeued but not yet handed to the caller: the
	// receipt/verdict hooks run before the channel send, so the reply
	// is mid-delivery for that whole window. A concurrent close() or
	// caller-context end must let the waiter collect that matched
	// reply instead of reporting a no-response disconnect or a plain
	// deadline/cancel error, so both the done and ctx.Done branches of
	// callWithResponseHook consult this set. Entries are removed by
	// the read loop immediately after the send; close() deliberately
	// does not clear them — an entry only exists while its delivery
	// is still in progress on the read loop.
	delivering map[string]struct{}
	turns      map[string]*activeRemoteTurn
	closed     bool
	done       chan struct{}
}

type activeRemoteTurn struct {
	onEvent        func(runtime.Event)
	onApprovalWait func(waiting bool)
	ctx            context.Context
}

// responseHooks bundles the optional callbacks bound to one in-flight
// request id. Both fire at most once, synchronously on the connection
// read loop, when the response envelope matching the request id is read
// — before the response is handed to the waiting caller — and both are
// invoked without holding rn.mu so a callback may take its own locks.
// Because they run on the read loop they must return quickly and must
// not block: a stalled callback stalls every later frame on the
// connection, including the pongs that keep it alive.
type responseHooks struct {
	// receipt is the legacy WithRunTurnResponse notification: it fires
	// for ANY genuine worker reply to the request and carries no
	// payload, so it proves receipt but not what the worker answered.
	receipt func()
	// verdict delivers the structured WithRunTurnVerdict observation:
	// the same receipt moment plus the response's error_code/error
	// fields, so the caller can classify the reply (e.g. a worker's
	// explicit outcome_unknown attestation vs a plain error whose text
	// merely looks similar) before RunTurn returns.
	verdict func(RunTurnVerdict)
}

func newRemoteNode(mgr *Manager, conn *websocket.Conn, connID string, info NodeInfo) *RemoteNode {
	return &RemoteNode{
		mgr:        mgr,
		conn:       conn,
		connID:     connID,
		info:       info,
		pending:    make(map[string]chan Envelope),
		respHooks:  make(map[string]responseHooks),
		delivering: make(map[string]struct{}),
		turns:      make(map[string]*activeRemoteTurn),
		done:       make(chan struct{}),
	}
}

func (rn *RemoteNode) Info() NodeInfo {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.info
}

// applyUpdateEvent folds a worker -> hub update progress report into the
// live NodeInfo so ListNodes (and through it the scheduler coordinator
// and WebUI) observes upgrade phase without a side channel. Terminal
// phases clear the transient target so a later roll starts clean.
func (rn *RemoteNode) applyUpdateEvent(ep UpdateEventPayload) {
	rn.mu.Lock()
	rn.info.Update.State = ep.Phase
	rn.info.Update.Detail = ep.Detail
	if ep.Version != "" {
		rn.info.Update.Target = ep.Version
	}
	nodeID := rn.info.ID
	rn.mu.Unlock()
	for _, fn := range rn.mgr.onUpdateEventSnapshot() {
		go fn(nodeID)
	}
}

// onUpdateEventSnapshot returns the registered listeners.
func (m *Manager) onUpdateEventSnapshot() []func(string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]func(string){}, m.onUpdateEvent...)
}

func (rn *RemoteNode) touch() {
	rn.mu.Lock()
	rn.info.LastSeen = time.Now().Unix()
	rn.mu.Unlock()
}

func (rn *RemoteNode) writeEnvelope(env Envelope) error {
	return rn.writeEnvelopeCtx(context.Background(), env)
}

// writeEnvelopeCtx writes one envelope on behalf of a caller-held context.
// The context is checked before queueing for the write lock and again
// after acquiring it, immediately before WriteJSON — a request whose
// context was cancelled while it waited behind another write must never
// reach the wire. Non-request frames keep using writeEnvelope so pings,
// syncs and responses are never suppressed by a dead caller context.
func (rn *RemoteNode) writeEnvelopeCtx(ctx context.Context, env Envelope) error {
	env.ConnID = rn.connID
	if err := ctx.Err(); err != nil {
		return err
	}
	rn.writeMu.Lock()
	defer rn.writeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return rn.writeFrame(env)
}

// writeFrame performs the deadline-armed frame write; callers must hold
// writeMu so frames never interleave on the wire.
func (rn *RemoteNode) writeFrame(env Envelope) error {
	_ = rn.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	return rn.conn.WriteJSON(env)
}

// writeRequest commits one request envelope under writeMu and reports
// whether WriteJSON was actually attempted. The send decision runs
// inside one rn.mu critical section that checks rn.closed BEFORE
// ctx.Err() — the same order callWithDelivery's admission check uses —
// so a connection that closed while this request queued on writeMu or
// on rn.mu keeps the connection verdict (ErrNodeOffline, no context
// cause in the wrap chain) even when the caller deadline expired in
// the same window: the send was doomed by the dropped connection, not
// by the turn's own timeout, and the scheduler's conn-caused requeue
// check must not see a context cause it would misread as a deadline
// kill. A caller context that dies while the connection stays live
// still aborts before any bytes are written and returns the ctx error
// with attempted=false — including one that expired while this request
// waited on rn.mu, since the ctx is rechecked inside that same
// critical section. The closed recheck and the delivery marker run
// inside one rn.mu critical section, serialized against close()'s
// state change, so a request queued on a dead connection is never
// marked sent and never written. The delivery marker is set only
// after both checks pass — "sent" means the frame was genuinely
// attempted on a live connection, never merely queued for the wire.
// Lock order is writeMu -> rn.mu; no path holds rn.mu while acquiring
// writeMu, and rn.mu is never held across the blocking writeFrame.
func (rn *RemoteNode) writeRequest(ctx context.Context, env Envelope, delivery *runtime.TurnDelivery) (attempted bool, err error) {
	env.ConnID = rn.connID
	rn.writeMu.Lock()
	defer rn.writeMu.Unlock()
	rn.mu.Lock()
	if rn.closed {
		rn.mu.Unlock()
		return false, ErrNodeOffline
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		rn.mu.Unlock()
		return false, ctxErr
	}
	delivery.MarkSent()
	rn.mu.Unlock()
	return true, rn.writeFrame(env)
}

func (rn *RemoteNode) close() {
	rn.mu.Lock()
	if rn.closed {
		rn.mu.Unlock()
		return
	}
	rn.closed = true
	close(rn.done)
	clear(rn.pending)
	clear(rn.respHooks)
	rn.mu.Unlock()
	_ = rn.conn.Close()
}

func (rn *RemoteNode) run() {
	defer rn.close()

	rn.conn.SetPongHandler(func(string) error {
		rn.touch()
		_ = rn.conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
		return nil
	})

	go func() {
		tk := time.NewTicker(wsPingInterval)
		defer tk.Stop()
		for {
			select {
			case <-rn.done:
				return
			case <-tk.C:
				if err := rn.writeEnvelope(Envelope{Type: msgTypePing}); err != nil {
					rn.close()
					return
				}
			}
		}
	}()

	for {
		_ = rn.conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
		var env Envelope
		if err := rn.conn.ReadJSON(&env); err != nil {
			return
		}
		rn.touch()

		switch env.Type {
		case msgTypePing:
			_ = rn.writeEnvelope(Envelope{Type: msgTypePong})
		case msgTypePong:
			// keepalive acknowledged
		case msgTypeResp:
			if env.ConnID != rn.connID {
				rn.mgr.logger.Warn("dropping response with mismatched conn_id",
					"component", "node", "node_id", rn.info.ID, "expected_conn_id", rn.connID, "got_conn_id", env.ConnID, "req_id", env.ID)
				continue
			}
			rn.mu.Lock()
			ch := rn.pending[env.ID]
			delete(rn.pending, env.ID)
			hooks := rn.respHooks[env.ID]
			delete(rn.respHooks, env.ID)
			if ch != nil {
				// The reply is matched and owed to a live caller:
				// until the channel send below completes, a
				// concurrent close() must not let that caller
				// mistake the in-flight delivery for a
				// no-response disconnect.
				rn.delivering[env.ID] = struct{}{}
			}
			rn.mu.Unlock()
			// The verdict fires before the receipt notice and before
			// delivery: persisting the worker's structured attestation
			// (e.g. an online outcome_unknown) is what the recovery
			// notice and the caller's finalize rely on, so it must
			// complete first. Both still precede the channel send, so
			// a caller that observes this response (RunTurn returning)
			// can rely on the hooks having already run. They are per
			// request id, so other RPCs' replies and runtime.cancel
			// acks never match; a ctx-cancelled call has already
			// removed its hooks, so only a response dequeued before
			// the cancel cleanup can still fire here. The verdict is
			// captured from the same dequeued envelope, so it inherits
			// the identical matching guarantees: conn_id was verified
			// above and env.ID is the request id the hooks were
			// registered under.
			if hooks.verdict != nil {
				hooks.verdict(RunTurnVerdict{
					ConnID:     rn.connID,
					RequestID:  env.ID,
					ErrorCode:  env.ErrorCode,
					Error:      env.Error,
					HasPayload: len(env.Payload) > 0,
					AtUnix:     time.Now().Unix(),
				})
			}
			if hooks.receipt != nil {
				hooks.receipt()
			}
			if ch != nil {
				ch <- env
				rn.mu.Lock()
				delete(rn.delivering, env.ID)
				rn.mu.Unlock()
			}
		case msgTypeEvent:
			if env.ConnID != rn.connID {
				rn.mgr.logger.Warn("dropping event with mismatched conn_id",
					"component", "node", "node_id", rn.info.ID, "expected_conn_id", rn.connID, "got_conn_id", env.ConnID, "run_id", env.RunID)
				continue
			}
			var ep eventPayload
			if err := json.Unmarshal(env.Payload, &ep); err == nil {
				rn.mu.Lock()
				turn := rn.turns[env.RunID]
				rn.mu.Unlock()
				if turn != nil && turn.onEvent != nil {
					turn.onEvent(runtime.Event{Kind: ep.Kind, Text: ep.Text})
				}
			}
		case msgTypeApprovalReq:
			if env.ConnID != rn.connID {
				rn.mgr.logger.Warn("dropping approval_req with mismatched conn_id",
					"component", "node", "node_id", rn.info.ID, "expected_conn_id", rn.connID, "got_conn_id", env.ConnID, "req_id", env.ID)
				continue
			}
			go rn.handleApprovalReq(env)
		case msgTypeUpdateEvent:
			if env.ConnID != rn.connID {
				continue
			}
			var ep UpdateEventPayload
			if err := json.Unmarshal(env.Payload, &ep); err != nil {
				continue
			}
			rn.applyUpdateEvent(ep)
		}
	}
}

func (rn *RemoteNode) handleApprovalReq(env Envelope) {
	var req approvalReqPayload
	if err := json.Unmarshal(env.Payload, &req); err != nil {
		_ = rn.writeEnvelope(Envelope{
			Type:    msgTypeApprovalResp,
			ID:      env.ID,
			Payload: mustMarshal(approvalRespPayload{Approved: false, Status: "error", Error: err.Error()}),
		})
		return
	}
	if rn.mgr.coord == nil {
		_ = rn.writeEnvelope(Envelope{
			Type:    msgTypeApprovalResp,
			ID:      env.ID,
			Payload: mustMarshal(approvalRespPayload{Approved: false, Status: "cancelled", Error: "approval coordinator unavailable"}),
		})
		return
	}

	rn.mu.Lock()
	turn := rn.turns[req.RunID]
	rn.mu.Unlock()

	baseCtx := context.Background()
	var onWait func(bool)
	if turn != nil {
		if turn.ctx != nil {
			baseCtx = turn.ctx
		}
		onWait = turn.onApprovalWait
	}
	callCtx, cancel := context.WithCancel(baseCtx)
	defer cancel()
	go func() {
		select {
		case <-rn.done:
			cancel()
		case <-callCtx.Done():
		}
	}()
	waitEnded := false
	endWait := func() {
		if onWait != nil && !waitEnded {
			waitEnded = true
			onWait(false)
		}
	}
	if onWait != nil {
		onWait(true)
		defer endWait()
	}

	timeout := time.Duration(req.TimeoutMs) * time.Millisecond
	approved, status, err := rn.mgr.coord.Request(callCtx, req.RunID, req.ThreadID, req.ActionDesc, timeout)
	// Signal approval wait end BEFORE writing the response back to the worker,
	// so callers awaiting RunTurn observe onApprovalWait(false) reliably.
	endWait()
	resp := approvalRespPayload{
		Approved: approved,
		Status:   status,
	}
	if err != nil {
		resp.Error = err.Error()
	}
	_ = rn.writeEnvelope(Envelope{
		Type:    msgTypeApprovalResp,
		ID:      env.ID,
		Payload: mustMarshal(resp),
	})
}

func (rn *RemoteNode) call(ctx context.Context, method string, payload any, out any) error {
	return rn.callRequest(ctx, method, payload, out, nil, responseHooks{})
}

// callWithResponseHook is call plus optional per-request callbacks bound
// to this request's id: hooks.receipt is the legacy WithRunTurnResponse
// notification and hooks.verdict carries the structured WithRunTurnVerdict
// observation. Both run once, synchronously on the connection read loop,
// when the response envelope matching this request arrives — before the
// response is handed to the caller. They fire for ANY genuine worker
// reply, including error responses (plain errors, auth_required,
// outcome_unknown) that carry no payload; they never fire for a request
// that was only written, a failed send, a local context cancellation that
// won the dequeue race, a disconnect without a response, or another
// request's reply.
//
// The hooks are bound to the call's lifetime and the read loop's map
// dequeue under rn.mu is the linearization point against cancellation:
// whichever side removes the pending/hook entries first decides the
// outcome. The ctx.Done branch performs its delivering check and that
// removal in a single critical section, so a dequeue can never slip
// between them — a reply is either observed mid-delivery or finds the
// entries already gone. If the ctx.Done branch wins, the entries are
// deleted and a response arriving afterwards finds nothing registered
// and cannot fire the callbacks. If the read loop dequeued first, the
// response is owed to the caller: both the rn.done and ctx.Done
// branches then wait —
// bounded by matchedDeliveryTimeout — for the in-flight delivery and
// return the decoded response, so a matched reply is never replaced by
// a plain deadline/cancel error and the verdict the hooks persisted
// always describes the same genuine response RunTurn surfaces. The hooks
// are also dropped with the request when the write fails and with the
// connection on close. Because they run on the read loop they must
// return quickly and must not block; rn.mu is never held while they (or
// the delivery wait) run, so other RPCs' cancellation is unaffected.
func (rn *RemoteNode) callWithResponseHook(ctx context.Context, method string, payload any, out any, hooks responseHooks) error {
	return rn.callRequest(ctx, method, payload, out, nil, hooks)
}

// callWithDelivery is call plus an optional per-turn delivery marker.
// A caller context already cancelled — either before the pending entry
// is registered or while the request queues on the write lock — aborts
// before WriteJSON runs and reports errNotSent with the cancel cause
// preserved, even while the connection stays live: the frame provably
// never reached the peer. A connection that closes while the request
// queues on the write lock gets the same provably-unsent verdict —
// errNotSent wrapping ErrNodeOffline — because writeRequest checks
// rn.closed before ctx.Err() under rn.mu (the mutex close() uses to
// flip state) in the same critical section that sets the delivery
// marker, matching this admission check's ordering. Once the write
// is attempted the outcome stays conservative (a failed or interrupted
// write may have partially reached the worker). The delivery marker is
// set inside that critical section, immediately before WriteJSON, so a
// concurrent observer can distinguish "provably never sent" from
// "delivery attempted" without racing the connection-close decision and
// without the transport calling back into the scheduler (which could
// deadlock on lock ordering).
func (rn *RemoteNode) callWithDelivery(ctx context.Context, method string, payload any, out any, delivery *runtime.TurnDelivery) error {
	return rn.callRequest(ctx, method, payload, out, delivery, responseHooks{})
}

// matchedDeliveryTimeout bounds how long callRequest waits for
// a response the connection read loop already matched — dequeued under
// rn.mu and mid-delivery through the response hooks — after the caller's
// context has ended or the connection has closed. Once a reply is
// matched it is owed to its caller: a local timeout/cancel or a dropped
// connection must not replace the structured response (e.g. the worker's
// outcome_unknown attestation) with a plain deadline/cancel/disconnect
// error. The hooks are contractually non-blocking, so this bound is only
// a safety net — it must comfortably exceed the slowest legitimate hook
// (the scheduler's verdict persistence is a detached store write bounded
// by SQLite's busy timeout) while guaranteeing a stuck hook cannot park
// the caller forever. It is a var so tests can shrink it.
var matchedDeliveryTimeout = 30 * time.Second

// SetMatchedDeliveryTimeoutForTest overrides matchedDeliveryTimeout and
// returns a restore function. Cross-package scheduler tests use it to
// exercise the bounded matched-delivery expiry deterministically.
// Tests only.
func SetMatchedDeliveryTimeoutForTest(d time.Duration) func() {
	old := matchedDeliveryTimeout
	matchedDeliveryTimeout = d
	return func() { matchedDeliveryTimeout = old }
}

// callRequest is the shared request transport behind call,
// callWithResponseHook and callWithDelivery: it carries an optional
// per-turn delivery marker (marked inside writeRequest's send-boundary
// critical section) and optional per-request response hooks (fired by
// the read loop on a matched reply), combining both proofs on one call —
// a run_turn can be simultaneously delivery-tracked for the scheduler's
// not-sent requeue check and hook-observed for its structured verdict.
func (rn *RemoteNode) callRequest(ctx context.Context, method string, payload any, out any, delivery *runtime.TurnDelivery, hooks responseHooks) error {
	id := fmt.Sprintf("%s-req-%d", rn.connID, rn.mgr.reqSeq.Add(1))
	ch := make(chan Envelope, 1)

	rn.mu.Lock()
	nodeID := rn.info.ID
	if rn.closed {
		rn.mu.Unlock()
		return fmt.Errorf("%w: %w: %s", ErrNodeOffline, errNotSent, nodeID)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		// Cancelled before the send boundary on a still-live
		// connection: nothing is registered and nothing is written.
		rn.mu.Unlock()
		return fmt.Errorf("%w: %s to node %s: %w", errNotSent, method, nodeID, ctxErr)
	}
	rn.pending[id] = ch
	if hooks.receipt != nil || hooks.verdict != nil {
		rn.respHooks[id] = hooks
	}
	rn.mu.Unlock()

	attempted, werr := rn.writeRequest(ctx, Envelope{
		Type:    msgTypeReq,
		ID:      id,
		Method:  method,
		Payload: mustMarshal(payload),
	}, delivery)
	if werr != nil {
		rn.mu.Lock()
		delete(rn.pending, id)
		delete(rn.respHooks, id)
		rn.mu.Unlock()
		if !attempted {
			// The send boundary was never crossed — the ctx died while
			// queued on the write lock, or the connection closed while
			// queued — so the frame provably never reached the peer:
			// the same not-sent verdict as the closed-before-send path,
			// with the original cause (cancel/deadline or offline)
			// preserved for callers.
			return fmt.Errorf("%w: %s to node %s: %w", errNotSent, method, nodeID, werr)
		}
		return fmt.Errorf("%w: send %s to node %s: %v", ErrNodeOffline, method, rn.info.ID, werr)
	}

	decodeResp := func(resp Envelope) error {
		if resp.Error != "" {
			if resp.ErrorCode == errCodeAuthRequired {
				return fmt.Errorf("%w: %s", runtime.ErrAuthRequired, resp.Error)
			}
			if resp.ErrorCode == errCodeOutcomeUnknown {
				return fmt.Errorf("%w: %s", ErrTurnOutcomeUnknown, resp.Error)
			}
			if resp.ErrorCode == errCodeTaskWorktree {
				return fmt.Errorf("%w: %s", workspace.ErrTaskWorktreeUnsupported, resp.Error)
			}
			if resp.ErrorCode == errCodeApplyConfirm {
				return fmt.Errorf("%w: %s", workspace.ErrApplyConfirmRequired, resp.Error)
			}
			if resp.ErrorCode == errCodeNotLocalSnapshot {
				return fmt.Errorf("%w: %s", workspace.ErrNotLocalSnapshotWorkspace, resp.Error)
			}
			if resp.ErrorCode == errCodeLocalWorktreeUnsupported {
				return fmt.Errorf("%w: %s", ErrLocalWorktreeUnsupported, resp.Error)
			}
			if resp.ErrorCode == errCodeStorageUnsupported {
				return fmt.Errorf("%w: %s", ErrStorageRPCUnsupported, resp.Error)
			}
			if resp.ErrorCode == errCodeLocalSnapshotPush {
				return fmt.Errorf("%w: %s", workspace.ErrLocalSnapshotPushDisabled, resp.Error)
			}
			if resp.ErrorCode == errCodePushInvalidBranch {
				return fmt.Errorf("%w: %s", workspace.ErrInvalidPushBranch, resp.Error)
			}
			if resp.ErrorCode == errCodePushCommitMismatch {
				return fmt.Errorf("%w: %s", workspace.ErrPushCommitMismatch, resp.Error)
			}
			if resp.ErrorCode == errCodeRemoteQueryFailed {
				return fmt.Errorf("%w: %s", workspace.ErrRemoteQueryFailed, resp.Error)
			}
			if resp.ErrorCode == errCodePushOutcomeUnknown {
				return fmt.Errorf("%w: %s", workspace.ErrPushOutcomeUnknown, resp.Error)
			}
			if resp.ErrorCode == errCodePushUnsupported {
				return fmt.Errorf("%w: %s", ErrPushTransportUnsupported, resp.Error)
			}
			if resp.ErrorCode == errCodeSummaryUnavailable {
				return fmt.Errorf("%w: %s", ErrSummaryUnsupported, resp.Error)
			}
			if resp.ErrorCode == errCodeSummaryBusy {
				return fmt.Errorf("%w: %s", ErrSummaryBusy, resp.Error)
			}
			return errors.New(resp.Error)
		}
		if out != nil && len(resp.Payload) > 0 {
			if err := json.Unmarshal(resp.Payload, out); err != nil {
				return fmt.Errorf("decode %s response: %w", method, err)
			}
		}
		return nil
	}

	// awaitDelivery waits for the read loop to finish handing a matched
	// response to ch. It is bounded by matchedDeliveryTimeout: the hooks
	// are contractually non-blocking, so the bound is only a safety net
	// against a stuck callback parking this caller forever.
	awaitDelivery := func() (Envelope, bool) {
		select {
		case resp := <-ch:
			return resp, true
		case <-time.After(matchedDeliveryTimeout):
			return Envelope{}, false
		}
	}
	// matched reports whether the read loop already dequeued this
	// request's response and its delivery is still in progress (hooks
	// running or the channel send in flight). delivering is set under
	// rn.mu before the hooks run and cleared after the send, so a true
	// result means the reply is owed to this call.
	matched := func() bool {
		rn.mu.Lock()
		defer rn.mu.Unlock()
		_, ok := rn.delivering[id]
		return ok
	}

	select {
	case resp := <-ch:
		return decodeResp(resp)
	case <-rn.done:
		// A response the read loop already dequeued is still owed to
		// this call: its receipt/verdict hooks run before the channel
		// send, so the reply can be mid-delivery when the connection
		// closes. close() must not turn that matched reply into a
		// "no response" disconnect — the hooks may still be persisting
		// the reply's verdict — so wait for the delivery, bounded by
		// matchedDeliveryTimeout. ctx does not compete here: once the
		// reply is matched it outranks a local timeout or cancel, so a
		// turn deadline firing mid-delivery cannot replace the worker's
		// structured answer (e.g. outcome_unknown) with ctx.Err().
		if matched() {
			if resp, ok := awaitDelivery(); ok {
				return decodeResp(resp)
			}
		}
		// If a valid response raced with close(), prefer the delivered response.
		select {
		case resp := <-ch:
			return decodeResp(resp)
		default:
		}
		return &InFlightDisconnectError{
			NodeID: rn.info.ID,
			Method: method,
			Cause:  ErrNodeOffline,
			ConnID: rn.info.ConnID,
		}
	case <-ctx.Done():
		// A response already handed to ch wins outright — select picks
		// randomly when several cases are ready.
		select {
		case resp := <-ch:
			return decodeResp(resp)
		default:
		}
		// The delivery check and the cancellation cleanup must share
		// ONE critical section: the read loop dequeues under the same
		// lock, so a reply dequeued before this point is always seen
		// through delivering and a reply arriving after finds nothing
		// registered. Checking first and deleting under a second lock
		// would let a dequeue slip into the gap — the reply would be
		// genuinely matched (hooks firing, verdict persisting) yet this
		// call would still report ctx.Err(), silently downgrading a
		// structured response to a plain cancel.
		rn.mu.Lock()
		_, inDelivery := rn.delivering[id]
		if !inDelivery {
			delete(rn.pending, id)
			delete(rn.respHooks, id)
		}
		rn.mu.Unlock()
		if inDelivery {
			// The read loop dequeued this request's response before the
			// cancel cleanup ran: the reply was genuinely received, so
			// it is owed to the caller even though ctx is done. Wait —
			// bounded, outside the lock — for the in-flight delivery so
			// the structured response (and the verdict the hooks are
			// persisting for it) is not replaced by a plain
			// deadline/cancel error.
			if resp, ok := awaitDelivery(); ok {
				return decodeResp(resp)
			}
			return ctx.Err()
		}
		// No response is matched or in delivery: this call won the
		// linearization against the read loop's dequeue, so the request
		// id is already unregistered and a late reply stays silent. The
		// response may still have completed delivery in the window
		// before the lock (dequeue, hooks and send can all fit there):
		// prefer the delivered reply over ctx.Err().
		select {
		case resp := <-ch:
			return decodeResp(resp)
		default:
		}
		return ctx.Err()
	}
}

func (rn *RemoteNode) InspectLocalPath(ctx context.Context, repoPath string) (workspace.LocalPathInfo, error) {
	var out workspace.LocalPathInfo
	err := rn.call(ctx, methodWorkspaceInspect, inspectReq{RepoPath: repoPath}, &out)
	return out, err
}

func (rn *RemoteNode) InspectLocalPathWithOptions(ctx context.Context, repoPath string, localWorktreeEnabled bool) (workspace.LocalPathInfo, error) {
	if localWorktreeEnabled && !rn.info.Capabilities.LocalWorktree {
		return workspace.LocalPathInfo{
			Path:                 strings.TrimSpace(repoPath),
			Mode:                 "unsupported",
			Reason:               fmt.Sprintf("执行节点 %s 版本较旧，不支持托管本地工作树隔离，请升级 Worker 后再启用（禁止静默降级为直连）", rn.info.ID),
			LocalWorktreeEnabled: true,
		}, fmt.Errorf("%w: node %s", ErrLocalWorktreeUnsupported, rn.info.ID)
	}
	var out workspace.LocalPathInfo
	err := rn.call(ctx, methodWorkspaceInspect, inspectReq{RepoPath: repoPath, LocalWorktreeEnabled: localWorktreeEnabled}, &out)
	return out, err
}

func (rn *RemoteNode) PreviewApplyLocalChanges(ctx context.Context, req workspace.ApplyLocalChangesRequest) (workspace.ApplyLocalChangesResult, error) {
	if !rn.info.Capabilities.LocalWorktree {
		return workspace.ApplyLocalChangesResult{}, fmt.Errorf("%w: node %s", ErrLocalWorktreeUnsupported, rn.info.ID)
	}
	var out workspace.ApplyLocalChangesResult
	err := rn.call(ctx, methodWorkspaceLocalPreview, req, &out)
	if err != nil && strings.Contains(err.Error(), "unknown method") {
		return out, fmt.Errorf("%w: %v", ErrLocalWorktreeUnsupported, err)
	}
	return out, err
}

func (rn *RemoteNode) ApplyLocalChanges(ctx context.Context, req workspace.ApplyLocalChangesRequest) (workspace.ApplyLocalChangesResult, error) {
	if !rn.info.Capabilities.LocalWorktree {
		return workspace.ApplyLocalChangesResult{}, fmt.Errorf("%w: node %s", ErrLocalWorktreeUnsupported, rn.info.ID)
	}
	var out workspace.ApplyLocalChangesResult
	err := rn.call(ctx, methodWorkspaceLocalApply, req, &out)
	if err != nil && strings.Contains(err.Error(), "unknown method") {
		return out, fmt.Errorf("%w: %v", ErrLocalWorktreeUnsupported, err)
	}
	return out, err
}

func (rn *RemoteNode) InspectStorage(ctx context.Context, req workspace.StorageStatsRequest) (*workspace.StorageReport, error) {
	if !rn.info.Capabilities.StorageRPC {
		return nil, fmt.Errorf("%w: node %s", ErrStorageRPCUnsupported, rn.info.ID)
	}
	var out workspace.StorageReport
	err := rn.call(ctx, methodWorkspaceStorageInspect, req, &out)
	if err != nil && strings.Contains(err.Error(), "unknown method") {
		return nil, fmt.Errorf("%w: %v", ErrStorageRPCUnsupported, err)
	}
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (rn *RemoteNode) PreviewDepCleanup(ctx context.Context, req workspace.DepCleanupPreviewRequest) (*workspace.CleanupPreview, error) {
	if !rn.info.Capabilities.StorageRPC {
		return nil, fmt.Errorf("%w: node %s", ErrStorageRPCUnsupported, rn.info.ID)
	}
	var out workspace.CleanupPreview
	err := rn.call(ctx, methodWorkspaceStoragePreview, req, &out)
	if err != nil && strings.Contains(err.Error(), "unknown method") {
		return nil, fmt.Errorf("%w: %v", ErrStorageRPCUnsupported, err)
	}
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (rn *RemoteNode) CleanDeps(ctx context.Context, req workspace.DepCleanupRequest) (*workspace.CleanupResult, error) {
	if !rn.info.Capabilities.StorageRPC {
		return nil, fmt.Errorf("%w: node %s", ErrStorageRPCUnsupported, rn.info.ID)
	}
	var out workspace.CleanupResult
	err := rn.call(ctx, methodWorkspaceStorageClean, req, &out)
	if err != nil && strings.Contains(err.Error(), "unknown method") {
		return nil, fmt.Errorf("%w: %v", ErrStorageRPCUnsupported, err)
	}
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (rn *RemoteNode) PrepareWorkspace(ctx context.Context, threadID string, ch store.Channel) (workspace.PrepareResult, error) {
	if ch.LocalWorktreeEnabled && !rn.info.Capabilities.LocalWorktree {
		return workspace.PrepareResult{}, fmt.Errorf("%w: node %s", ErrLocalWorktreeUnsupported, rn.info.ID)
	}
	var out workspace.PrepareResult
	err := rn.call(ctx, methodWorkspacePrepare, prepareReq{ThreadID: threadID, Channel: ch}, &out)
	return out, err
}

func (rn *RemoteNode) CollectDiff(ctx context.Context, wsPath, baseRef string, maxBytes int) (workspace.DiffSummary, error) {
	var out workspace.DiffSummary
	err := rn.call(ctx, methodWorkspaceDiff, diffReq{WSPath: wsPath, BaseRef: baseRef, MaxBytes: maxBytes}, &out)
	return out, err
}

func (rn *RemoteNode) CollectDiffSummary(ctx context.Context, wsPath, baseRef string) (workspace.DiffSummary, error) {
	var out workspace.DiffSummary
	err := rn.call(ctx, methodWorkspaceDiff, diffReq{WSPath: wsPath, BaseRef: baseRef, SummaryOnly: true}, &out)
	return out, err
}

func (rn *RemoteNode) PushBranch(ctx context.Context, wsPath, branchName string) error {
	return rn.call(ctx, methodWorkspacePush, pushReq{WSPath: wsPath, BranchName: branchName}, nil)
}

func (rn *RemoteNode) relayPushCancel(opID string) {
	cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	cerr := rn.call(cctx, methodWorkspacePushCancel, pushCancelReq{OpID: opID}, nil)
	cancel()
	if cerr != nil && rn.mgr != nil && rn.mgr.logger != nil {
		rn.mgr.logger.Warn("remote push cancel failed",
			"component", "node",
			"node_id", rn.info.ID,
			"op_id", opID,
			"err", cerr,
		)
	}
}

func (rn *RemoteNode) QueryRemoteBranch(ctx context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
	if !rn.info.Capabilities.PushTransport {
		return workspace.RemoteBranchStatus{}, fmt.Errorf("%w: node %s", ErrPushTransportUnsupported, rn.info.ID)
	}
	if err := ctx.Err(); err != nil {
		return workspace.RemoteBranchStatus{}, err
	}
	opID := fmt.Sprintf("wref-%s-%d", rn.connID, rn.mgr.reqSeq.Add(1))
	var out workspace.RemoteBranchStatus
	err := rn.call(ctx, methodWorkspaceRemoteRef, remoteRefReq{
		WSPath:     req.WorkspacePath,
		BranchName: req.BranchName,
		TimeoutSec: req.TimeoutSec,
		OpID:       opID,
	}, &out)
	if err != nil {
		definitiveReject := errors.Is(err, workspace.ErrLocalSnapshotPushDisabled) ||
			errors.Is(err, workspace.ErrInvalidPushBranch) ||
			strings.Contains(err.Error(), "unknown method")
		if ctx.Err() != nil && !definitiveReject {
			rn.relayPushCancel(opID)
		}
		if strings.Contains(err.Error(), "unknown method") {
			return workspace.RemoteBranchStatus{}, fmt.Errorf("%w: %v", ErrPushTransportUnsupported, err)
		}
		if errors.Is(err, workspace.ErrRemoteQueryFailed) ||
			errors.Is(err, workspace.ErrLocalSnapshotPushDisabled) ||
			errors.Is(err, workspace.ErrInvalidPushBranch) ||
			errors.Is(err, ErrPushTransportUnsupported) {
			return workspace.RemoteBranchStatus{}, err
		}
		return workspace.RemoteBranchStatus{}, fmt.Errorf("%w: %w", workspace.ErrRemoteQueryFailed, err)
	}
	return out, nil
}

func (rn *RemoteNode) PushBranchChecked(ctx context.Context, req workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
	if !rn.info.Capabilities.PushTransport {
		return workspace.PushBranchResult{}, fmt.Errorf("%w: node %s", ErrPushTransportUnsupported, rn.info.ID)
	}
	if err := ctx.Err(); err != nil {
		return workspace.PushBranchResult{}, err
	}
	opID := fmt.Sprintf("wpush-%s-%d", rn.connID, rn.mgr.reqSeq.Add(1))
	var out workspace.PushBranchResult
	err := rn.call(ctx, methodWorkspacePushChecked, pushCheckedReq{
		WSPath:      req.WorkspacePath,
		BranchName:  req.BranchName,
		ExpectedSHA: req.ExpectedSHA,
		TimeoutSec:  req.TimeoutSec,
		OpID:        opID,
	}, &out)
	if err != nil {
		definitiveReject := errors.Is(err, workspace.ErrPushCommitMismatch) ||
			errors.Is(err, workspace.ErrLocalSnapshotPushDisabled) ||
			errors.Is(err, workspace.ErrInvalidPushBranch) ||
			strings.Contains(err.Error(), "unknown method")
		if ctx.Err() != nil && !definitiveReject {
			rn.relayPushCancel(opID)
		}
		if strings.Contains(err.Error(), "unknown method") {
			return workspace.PushBranchResult{}, fmt.Errorf("%w: %v", ErrPushTransportUnsupported, err)
		}
		if errors.Is(err, workspace.ErrPushOutcomeUnknown) {
			return workspace.PushBranchResult{}, err
		}
		var inFlight *InFlightDisconnectError
		if !definitiveReject && (ctx.Err() != nil || errors.As(err, &inFlight)) {
			return workspace.PushBranchResult{}, fmt.Errorf("%w: %w", workspace.ErrPushOutcomeUnknown, err)
		}
		return workspace.PushBranchResult{}, err
	}
	return out, nil
}

func (rn *RemoteNode) CleanupWorkspace(ctx context.Context, wsPath, wsType string) error {
	return rn.call(ctx, methodWorkspaceCleanup, cleanupReq{WSPath: wsPath, WSType: wsType}, nil)
}

func (rn *RemoteNode) PrepareTaskWorktree(ctx context.Context, req workspace.TaskWorktreeRequest) (workspace.TaskWorktree, error) {
	var out workspace.TaskWorktree
	// Older workers do not implement workspace.task_prepare; the call
	// fails with an unknown-method error which callers treat as
	// "unsupported" and degrade explicitly.
	err := rn.call(ctx, methodWorkspaceTaskPrep, req, &out)
	if err != nil && strings.Contains(err.Error(), "unknown method") {
		return out, fmt.Errorf("%w: %v", workspace.ErrTaskWorktreeUnsupported, err)
	}
	return out, err
}

func (rn *RemoteNode) CommitTaskWorktree(ctx context.Context, tw workspace.TaskWorktree, message string) (workspace.TaskCommitResult, error) {
	var out workspace.TaskCommitResult
	err := rn.call(ctx, methodWorkspaceTaskCommit, taskCommitReq{TW: tw, Message: message}, &out)
	return out, err
}

func (rn *RemoteNode) ReleaseTaskWorktree(ctx context.Context, tw workspace.TaskWorktree) (workspace.TaskWorktreeRelease, error) {
	var out workspace.TaskWorktreeRelease
	err := rn.call(ctx, methodWorkspaceTaskRel, tw, &out)
	return out, err
}

func (rn *RemoteNode) IntegrateTaskGraph(ctx context.Context, req workspace.IntegrationRequest) (workspace.IntegrationResult, error) {
	var out workspace.IntegrationResult
	err := rn.call(ctx, methodWorkspaceIntegrate, req, &out)
	if err != nil && strings.Contains(err.Error(), "unknown method") {
		return out, fmt.Errorf("%w: %v", workspace.ErrTaskWorktreeUnsupported, err)
	}
	return out, err
}

func (rn *RemoteNode) UpdateParentWorkspace(ctx context.Context, parentWS, expectedHEAD, targetSHA string) error {
	return rn.call(ctx, methodWorkspaceParentUpd, parentUpdateReq{
		ParentWS: parentWS, ExpectedHEAD: expectedHEAD, TargetSHA: targetSHA,
	}, nil)
}

func (rn *RemoteNode) ReleaseIntegrationWorktree(ctx context.Context, res workspace.IntegrationResult) error {
	return rn.call(ctx, methodWorkspaceIntRelease, res, nil)
}

func (rn *RemoteNode) DiscoverModels(ctx context.Context, rtID string, refresh bool) (runtime.ModelListResult, error) {
	var out runtime.ModelListResult
	err := rn.call(ctx, methodRuntimeModels, runtimeModelsReq{Runtime: rtID, Refresh: refresh}, &out)
	return out, err
}

// Summarize proxies a stateless summarization call to the remote worker.
// The node must advertise rtID in SummaryRuntimes — old workers omit the
// field and fail fast here without touching the wire. The hub re-checks
// the advertised input budget before sending so oversized payloads never
// leave the process; the worker re-validates capability and budget again
// on arrival. A caller-side cancel or deadline relays runtime.summarize_cancel
// on an independent bounded context so the remote task actually stops; a
// full disconnect kills it via the worker's connection context.
func (rn *RemoteNode) Summarize(ctx context.Context, rtID, model, input string, maxRunes int) (string, error) {
	info := rn.Info()
	budget, ok := info.SummaryRuntimes[rtID]
	if !ok || budget <= 0 {
		return "", fmt.Errorf("%w: %s", ErrSummaryUnsupported, rtID)
	}
	if _, err := validateSummaryInput(input, budget); err != nil {
		return "", err
	}
	maxRunes = normalizeSummaryMaxRunes(maxRunes)

	callCtx, cancel := context.WithTimeout(ctx, summaryExecTimeout+30*time.Second)
	defer cancel()

	sumID := fmt.Sprintf("wsum-%s-%d", rn.connID, rn.mgr.reqSeq.Add(1))
	var out summarizeResp
	err := rn.call(callCtx, methodRuntimeSummarize, summarizeReq{
		Runtime:     rtID,
		Model:       model,
		Input:       input,
		MaxRunes:    maxRunes,
		SummarizeID: sumID,
	}, &out)
	if err != nil {
		if callCtx.Err() != nil || ctx.Err() != nil {
			// The request may already be executing remotely; relay the
			// cancel on a fresh bounded context (the call context is
			// dead). A vanished connection needs no relay — the worker's
			// connection context already terminated the task.
			cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
			cerr := rn.call(cctx, methodRuntimeSummarizeCancel, summarizeCancelReq{SummarizeID: sumID}, nil)
			ccancel()
			if cerr != nil {
				rn.mgr.logger.Warn("remote summarize cancel failed",
					"component", "node",
					"node_id", rn.info.ID,
					"summarize_id", sumID,
					"err", cerr,
				)
			}
		}
		if strings.Contains(err.Error(), "unknown method") {
			return "", fmt.Errorf("%w: %v", ErrSummaryUnsupported, err)
		}
		return "", err
	}
	return boundSummaryOutput(out.Summary), nil
}

func (rn *RemoteNode) WriteInboxFile(ctx context.Context, wsPath, msgID, filename string, data []byte) (string, error) {
	var out writeInboxResp
	err := rn.call(ctx, methodWorkspaceWriteInbox, writeInboxReq{
		WSPath:   wsPath,
		MsgID:    msgID,
		Filename: filename,
		DataB64:  base64.StdEncoding.EncodeToString(data),
	}, &out)
	return out.RelPath, err
}

func (rn *RemoteNode) WorkspaceVersion(ctx context.Context, wsPath string) (string, error) {
	var out versionResp
	err := rn.call(ctx, methodWorkspaceVersion, versionReq{WSPath: wsPath}, &out)
	return out.Version, err
}

func (rn *RemoteNode) RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, error) {
	if err := ctx.Err(); err != nil {
		return workspace.CommandResult{}, err
	}
	// Assign an exec id so a hub-side cancellation can be relayed to the
	// worker, which kills the remote process group instead of letting the
	// command run to its own timeout while still writing the workspace.
	execID := fmt.Sprintf("wexec-%s-%d", rn.connID, rn.mgr.reqSeq.Add(1))

	var out execResp
	err := rn.call(ctx, methodWorkspaceExec, execReq{WSPath: wsPath, Command: command, TimeoutSec: timeoutSec, ExecID: execID}, &out)
	if err != nil && ctx.Err() != nil {
		// ctx fired while the exec request was in flight, so it may
		// already have been delivered and the remote process may still be
		// running. Relay the cancel synchronously on an independent
		// bounded context: a context.AfterFunc racing stopWatch could be
		// suppressed the moment call returns, silently leaving the
		// command alive. The worker's execDead tombstone covers a cancel
		// that overtakes the exec envelope, and a finished exec simply
		// ignores the stray cancel.
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		cerr := rn.call(cctx, methodWorkspaceExecCancel, execCancelReq{ExecID: execID}, nil)
		cancel()
		if cerr != nil {
			rn.mgr.logger.Warn("remote exec cancel failed",
				"component", "node",
				"node_id", rn.info.ID,
				"exec_id", execID,
				"err", cerr,
			)
		}
	}
	return workspace.CommandResult{
		ExitCode:   out.ExitCode,
		TimedOut:   out.TimedOut,
		DurationMs: out.DurationMs,
		OutputTail: out.OutputTail,
	}, err
}

func (rn *RemoteNode) Runtime(name string) (runtime.Runtime, bool) {
	rn.mu.Lock()
	rts := rn.info.Runtimes
	rn.mu.Unlock()
	for _, r := range rts {
		if r == name {
			return &remoteRuntime{node: rn, name: name}, true
		}
	}
	return nil, false
}

// runTurnResponseHookKey is the context key carrying the optional
// run_turn receipt callback installed by WithRunTurnResponse.
type runTurnResponseHookKey struct{}

// WithRunTurnResponse returns a context that makes a REMOTE runtime's
// RunTurn invoke fn — at most once — at the moment the worker's response
// envelope for that exact runtime.run_turn request is read off the
// connection, before the response is delivered to RunTurn's caller.
//
// fn is receipt evidence only: it fires for any genuine worker reply to
// the request — a clean result, a plain error, an auth_required or
// outcome_unknown reply — including replies that carry no runtime events.
// It never fires for a merely-written request, a failed send, a local
// context cancellation, a disconnect without a response, another RPC's
// reply, or a runtime.cancel acknowledgement: those outcomes leave the
// turn's remote result unproven. Local (non-remote) runtimes ignore the
// value entirely. The hook is bound to the call's lifetime: once RunTurn
// has returned — including via local cancellation — any hook still
// registered is dropped, so a reply arriving afterwards finds nothing and
// cannot fire. A reply the connection's read loop already dequeued still
// fires once, because it proves the worker answered before the call
// ended.
//
// fn runs synchronously on the worker connection's read loop, so it must
// be fast and must not block. A later WithRunTurnResponse call on the
// same context replaces an earlier callback.
func WithRunTurnResponse(ctx context.Context, fn func()) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, runTurnResponseHookKey{}, fn)
}

func runTurnResponseHook(ctx context.Context) func() {
	fn, _ := ctx.Value(runTurnResponseHookKey{}).(func())
	return fn
}

// runTurnVerdictHookKey is the context key carrying the optional
// run_turn structured-verdict callback installed by WithRunTurnVerdict.
type runTurnVerdictHookKey struct{}

// RunTurnVerdict is the structured verdict of the worker's response to
// one runtime.run_turn request. It is delivered to a WithRunTurnVerdict
// callback at the exact moment the matching response envelope is read
// off the connection — before the response is handed to RunTurn — so a
// caller can persist audit evidence (for example a worker-attested
// outcome_unknown that freezes a turn for manual confirmation) before
// RunTurn returns and before any follow-up cancel cleanup runs.
//
// Matching is by connection generation and request id: ConnID is the
// hub-assigned id of the connection the reply arrived on (verified
// against the live conn before dispatch) and RequestID is the req/resp
// envelope id the call registered under. Responses stamped with a
// foreign conn_id, carrying an unrelated request id, answering a
// different RPC (including runtime.cancel), or arriving after the call
// ended (local cancel, send failure, disconnect, connection close)
// never produce a verdict.
//
// A verdict proves only that SOME genuine reply was received; classify
// it via ErrorCode/Error. In particular OutcomeUnknown reports the
// worker's explicit error_code=outcome_unknown attestation — proof the
// remote runtime executed the turn and could not confirm its outcome.
// A plain business error whose text merely mentions outcome_unknown
// carries a different (usually empty) ErrorCode and does NOT satisfy
// OutcomeUnknown, and a disconnect with no reply at all produces no
// verdict whatsoever.
type RunTurnVerdict struct {
	// ConnID is the connection generation that carried the reply.
	ConnID string
	// RequestID is the req/resp envelope id of the run_turn call.
	RequestID string
	// RunID is the turn's run id from the run_turn request payload —
	// the caller-side correlation key for persisted evidence. It is
	// empty when the request carried no run id.
	RunID string
	// ErrorCode is the reply's structured error_code as sent by the
	// worker ("", "auth_required", "outcome_unknown", ...). Empty on a
	// clean reply.
	ErrorCode string
	// Error is the reply's error text, empty on a clean reply.
	Error string
	// HasPayload reports whether the reply carried a payload body (a
	// clean runTurnResp). Error replies normally have none.
	HasPayload bool
	// AtUnix is the hub-side unix time the reply was read off the
	// connection — the receipt timestamp for audit ordering.
	AtUnix int64
}

// OutcomeUnknown reports whether this verdict carries the worker's
// explicit structured outcome_unknown attestation (error_code
// "outcome_unknown"). Only that reply proves the remote runtime ran the
// turn and lost the ability to confirm its result; it is the evidence
// the scheduler persists for manual confirmation. Error-text matching
// is deliberately NOT used: a plain error can quote the same words.
func (v RunTurnVerdict) OutcomeUnknown() bool {
	return v.ErrorCode == errCodeOutcomeUnknown
}

// WithRunTurnVerdict returns a context that makes a REMOTE runtime's
// RunTurn invoke fn — at most once — with the RunTurnVerdict of the
// worker's response to that exact runtime.run_turn request. fn fires at
// the same moment as the WithRunTurnResponse receipt hook: on the
// worker connection's read loop, after the response envelope is matched
// by conn_id and request id but before it is delivered to RunTurn's
// caller. Persisting evidence inside fn therefore completes before
// RunTurn can return and before RunTurn's own cancel cleanup runs.
//
// fn observes receipt only: it never fires for a merely-written
// request, a failed send, a local context cancellation, a disconnect
// without a response, another RPC's reply, or a reply landing after the
// call ended — those outcomes leave the turn's remote result unproven
// and produce no verdict. A reply the read loop already dequeued still
// fires once even if the caller has since cancelled or the connection
// is closing, because the worker genuinely answered first. Local
// (non-remote) runtimes ignore the value entirely. A later
// WithRunTurnVerdict call on the same context replaces an earlier
// callback; it composes freely with WithRunTurnResponse.
//
// fn runs synchronously on the worker connection's read loop and outside
// the node lock, so it must return quickly and must not block: a stalled
// fn stalls every later frame on that connection. It must also avoid
// acquiring locks that can be held across a RunTurn call, or the read
// loop, the caller and fn can deadlock. A matched reply is always
// delivered to RunTurn even when a concurrent close() lands while fn is
// still running — the caller waits for the hooks to finish rather than
// seeing a no-response disconnect — so the verdict and the decoded reply
// describe the same genuine response.
func WithRunTurnVerdict(ctx context.Context, fn func(RunTurnVerdict)) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, runTurnVerdictHookKey{}, fn)
}

func runTurnVerdictHook(ctx context.Context) func(RunTurnVerdict) {
	fn, _ := ctx.Value(runTurnVerdictHookKey{}).(func(RunTurnVerdict))
	return fn
}

// remoteRuntime implements runtime.Runtime and runtime.SessionResumer over a RemoteNode.
type remoteRuntime struct {
	node *RemoteNode
	name string
}

func (r *remoteRuntime) EnsureSession(ctx context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	var resp sessionResp
	var coAuthor *bool
	if v, ok := runtime.GitCoAuthorEnabledFromContext(ctx); ok {
		coAuthor = &v
	}
	err := r.node.call(ctx, methodRuntimeEnsureSession, ensureSessionReq{
		Runtime:            r.name,
		Agent:              agent,
		Thread:             thread,
		InitPrompt:         initPrompt,
		GitCoAuthorEnabled: coAuthor,
	}, &resp)
	return resp.SessionID, err
}

func (r *remoteRuntime) ResumeSession(ctx context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	var resp sessionResp
	var coAuthor *bool
	if v, ok := runtime.GitCoAuthorEnabledFromContext(ctx); ok {
		coAuthor = &v
	}
	err := r.node.call(ctx, methodRuntimeResumeSession, resumeSessionReq{
		Runtime:            r.name,
		SessionID:          sessionID,
		Agent:              agent,
		Thread:             thread,
		InitPrompt:         initPrompt,
		GitCoAuthorEnabled: coAuthor,
	}, &resp)
	return resp.SessionID, err
}

func (r *remoteRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(runtime.Event)) (string, error) {
	meta := runtime.TurnMetaFromContext(ctx)
	runID := meta.RunID
	if runID == "" {
		runID = fmt.Sprintf("rturn-%d", r.node.mgr.reqSeq.Add(1))
	}
	// Sample the bypass flag and its generation atomically: the pair must
	// describe one scheduler state, or a worker could store a value under
	// a newer seq than the toggle that produced it.
	bypass, bypassSeq := false, uint64(0)
	if meta.BypassState != nil {
		bypass, bypassSeq = meta.BypassState()
	} else if meta.IsBypass != nil {
		bypass = meta.IsBypass()
	}

	r.node.mu.Lock()
	r.node.turns[runID] = &activeRemoteTurn{
		onEvent:        onEvent,
		onApprovalWait: meta.OnApprovalWait,
		ctx:            ctx,
	}
	r.node.mu.Unlock()
	activity.Touch()
	defer func() {
		r.node.mu.Lock()
		delete(r.node.turns, runID)
		r.node.mu.Unlock()
		activity.Touch()
	}()

	var coAuthor *bool
	if v, ok := runtime.GitCoAuthorEnabledFromContext(ctx); ok {
		coAuthor = &v
	}
	// Both optional context hooks bind to THIS call's request id: the
	// receipt notification stays payload-free while the verdict carries
	// the response's structured fields. The verdict wrapper stamps the
	// turn's run id — the read loop only sees the envelope — so callers
	// can correlate the verdict with their persisted run record.
	hooks := responseHooks{receipt: runTurnResponseHook(ctx)}
	if fn := runTurnVerdictHook(ctx); fn != nil {
		hooks.verdict = func(v RunTurnVerdict) {
			v.RunID = runID
			fn(v)
		}
	}
	// The pre-dispatch hook (tests only) runs after the turn is
	// registered but before the request reaches the transport's closed
	// check — the exact window where a same-generation disconnect can
	// complete its offline bookkeeping while delivery is still
	// unproven.
	if meta.PreDispatch != nil {
		meta.PreDispatch()
	}
	var resp runTurnResp
	err := r.node.callRequest(ctx, methodRuntimeRunTurn, runTurnReq{
		Runtime:            r.name,
		SessionID:          sessionID,
		Prompt:             prompt,
		RunID:              runID,
		Bypass:             bypass,
		BypassSeq:          bypassSeq,
		ThreadID:           meta.ThreadID,
		GitCoAuthorEnabled: coAuthor,
	}, &resp, meta.TurnDelivery, hooks)
	if err != nil {
		var inFlight *InFlightDisconnectError
		lostContact := errors.As(err, &inFlight)
		if errors.Is(err, errNotSent) {
			// The request provably never reached the wire — the connection
			// was already closed before the write was attempted — so the
			// turn produced no remote side effects and is safe to requeue.
			return "", fmt.Errorf("%w: %w", ErrTurnNotSent, err)
		}
		// Every error past the errNotSent check means the send boundary
		// was crossed — the run_turn frame was genuinely attempted — so
		// the turn may have been delivered and executed remotely.
		uncertain := lostContact || errors.Is(err, ErrNodeOffline)
		if ctxErr := ctx.Err(); ctxErr != nil {
			// Propagate cancellation to the remote worker so it stops its child process.
			cancelCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			var cresp cancelResp
			cancelErr := r.node.call(cancelCtx, methodRuntimeCancel, cancelReq{
				Runtime:   r.name,
				SessionID: sessionID,
				RunID:     runID,
			}, &cresp)
			cancel()
			// errors.Is(err, ctxErr) means the call was still awaiting the
			// run_turn response when the context died — the only outcome the
			// cancel can still settle. A definitive response error keeps its
			// own verdict regardless of what the cancel does.
			unresolved := errors.Is(err, ctxErr)
			// Only an explicit worker confirmation proves the remote turn
			// was stopped: the cancelResp.cancelled flag reported by a
			// worker new enough to send it. Old workers answer
			// runtime.cancel with an empty payload, and new workers report
			// cancelled:false on a miss, an already-finished turn, or a
			// runtime-level cancel failure — a bare successful round-trip
			// proves nothing. A cancel that itself stayed unsent (dead
			// cancel context while queued on the write lock), lost its
			// connection, timed out, or went unanswered is likewise
			// unconfirmed: the original turn was already attempted, so
			// possibly delivered plus unconfirmed cancel must stay
			// outcome_unknown rather than degrade to a plain timeout that
			// invites an unsafe requeue.
			cancelConfirmed := cancelErr == nil && cresp.Cancelled
			if uncertain || (unresolved && !cancelConfirmed) {
				return "", fmt.Errorf("%w: %w", ErrTurnOutcomeUnknown, err)
			}
		} else if uncertain {
			return "", fmt.Errorf("%w: %w", ErrTurnOutcomeUnknown, err)
		}
	}
	return resp.Reply, err
}

func (r *remoteRuntime) Cancel(sessionID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return r.node.call(ctx, methodRuntimeCancel, cancelReq{
		Runtime:   r.name,
		SessionID: sessionID,
	}, nil)
}
