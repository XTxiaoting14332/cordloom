package runtime

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// acpCancelDoneTimeout bounds the post-cancel wait for cmd.Wait to
// report process exit before a cancelled turn may claim the explicit
// stop proof. The session cancel's process-group kill already spends
// its own grace period, so this only covers the SIGKILL-in-flight
// window.
const acpCancelDoneTimeout = time.Second

// acpReadLoopFlushTimeout bounds how long process-exit handling waits for
// the stdout read loop to deliver the final buffered bytes to pending
// calls before failing them with the exit error. It only engages when a
// stray descendant keeps the pipe open past process death.
const acpReadLoopFlushTimeout = 500 * time.Millisecond

// acpPromptDrainTimeout bounds the post-exit drain for a session/prompt
// response the agent managed to write before dying. It is a var so tests
// can widen the window deterministically.
var acpPromptDrainTimeout = 500 * time.Millisecond

type ACPOptions struct {
	Command string // defaults to "agy"
	Args    []string
	ModeMap map[string]string // optional logical mode ("plan"|"accept-edits"|"auto") -> ACP mode/config value
	// ThinkingConfigID is the ACP configOptions id used for effort ("thought_level" for agy/devin/opencode, "thinking" for kimi).
	ThinkingConfigID string
	// PrefixInitPrompt delivers initPrompt by prepending it to the first
	// session/prompt of each session, for ACP servers that ignore
	// session/new _meta.systemPrompt.append (e.g. kimi acp).
	PrefixInitPrompt bool
	Coordinator      *approval.Coordinator
	MaxIdleProcs     func() int
	IdleTimeout      func() time.Duration
	ApprovalTimeout  func() time.Duration
	// MaxWarmProcs bounds pre-spawned warm processes — a total cap across all
	// workspaces for this runtime — so the next session creation skips
	// exec+initialize. Warm procs run no model inference and no tools; they
	// are reaped after IdleTimeout and on Shutdown. Nil or negative disables
	// warm-up (0 warm procs).
	MaxWarmProcs func() int
}

type ACPRuntime struct {
	opts ACPOptions

	mu       sync.Mutex
	sessions map[string]*acpSession

	// warm holds pre-spawned, session-less processes keyed by workspace path.
	// ACP procs are workspace-scoped only (session identity travels in
	// session/new|resume params), so one warm proc serves any later session
	// on the same workspace.
	warm       map[string][]*acpWarmProc
	warmCount  int
	shutdown   bool
	lifeCtx    context.Context
	lifeCancel context.CancelFunc

	coAuthor coAuthorHookManager
}

// acpWarmProc is a fully initialized ACP process awaiting its first session.
type acpWarmProc struct {
	proc *acpProc
	stop *time.Timer
}

type acpSession struct {
	sessionID  string
	agent      store.Agent
	thread     store.Thread
	initPrompt string
	model      string // last model confirmed by the ACP server for this session

	proc     *acpProc
	idle     bool
	lastUsed time.Time
	idleStop *time.Timer

	initPromptPending bool
}

type acpProc struct {
	cmd   *exec.Cmd
	pgid  int
	stdin io.WriteCloser
	done  chan struct{}
	// readDone closes when the stdout read loop exits; process-exit
	// handling waits on it (bounded) so a response written just before
	// death reaches its pending call before failAllPending fires.
	readDone chan struct{}
	// readErr records the read loop's scanner result: nil on a clean EOF,
	// non-nil when the stream ended on a read error or oversized token.
	// It is written before readDone closes and must only be read after
	// observing readDone closed.
	readErr error
	nextID   atomic.Int64

	writeMu sync.Mutex
	pendMu  sync.Mutex
	pending map[string]chan rpcEnvelope
	// preempted records pending keys whose response channel was failed
	// synthetically while the read loop was still draining: a real
	// response may already be written yet can no longer be delivered, so
	// "no answer observed" stops proving the agent stayed silent.
	preempted map[string]struct{}

	turnMu            sync.Mutex
	activeTurnCtx     context.Context
	activeOnEvent     func(Event)
	activeTurnText    strings.Builder
	needTextSeparator bool
	activeUsage       string
	activeAgent       store.Agent
	activeWS          string
	toolCalls         map[string]acpToolCallInfo

	// summarizeGuard is set on throwaway summarization processes: every
	// client→agent reverse request (fs/*, session/request_permission,
	// terminal/*, anything else) is denied outright because the summarizer
	// must never touch files, terminals, MCP, or approvals.
	summarizeGuard bool
	// summarizeDenied records that a summarization process attempted any
	// tool call or reverse request; Summarize treats it as an isolation
	// failure even though the request itself was denied.
	summarizeDenied atomic.Bool

	// stderr is the rolling cmd.Stderr tail; waitErr is the cmd.Wait
	// result written before done closes.
	stderr  *tailBuffer
	waitErr error
}

type acpToolCallInfo struct {
	Kind      string
	Title     string
	Name      string
	RawInput  json.RawMessage
	Locations []string
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
	// synthetic marks client-internal envelopes — currently only
	// failAllPending's process-exit notice — that never arrived on the
	// wire, so callers can tell "the agent answered" from "the transport
	// gave up".
	synthetic bool
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func NewACPRuntime(opts ACPOptions) *ACPRuntime {
	if opts.Command == "" {
		opts.Command = "agy"
	}
	if len(opts.Args) == 0 && opts.Command == "agy" {
		opts.Args = []string{"acp"}
	}
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	return &ACPRuntime{
		opts:       opts,
		sessions:   make(map[string]*acpSession),
		warm:       make(map[string][]*acpWarmProc),
		lifeCtx:    lifeCtx,
		lifeCancel: lifeCancel,
	}
}

func (a *ACPRuntime) maxIdle() int {
	if a.opts.MaxIdleProcs != nil {
		if n := a.opts.MaxIdleProcs(); n >= 0 {
			return n
		}
	}
	return 1
}

func (a *ACPRuntime) idleTimeout() time.Duration {
	if a.opts.IdleTimeout != nil {
		if d := a.opts.IdleTimeout(); d > 0 {
			return d
		}
	}
	return 10 * time.Minute
}

func (a *ACPRuntime) maxWarm() int {
	if a.opts.MaxWarmProcs != nil {
		if n := a.opts.MaxWarmProcs(); n >= 0 {
			return n
		}
	}
	return 0
}

// takeWarmProc pops a live warm process for wsPath, or nil. Dead entries are
// discarded. Caller must check isDead-sensitive state before use; the proc is
// fully initialized and ready for session/new|resume.
func (a *ACPRuntime) takeWarmProc(wsPath string) *acpProc {
	a.mu.Lock()
	defer a.mu.Unlock()
	for {
		q := a.warm[wsPath]
		if len(q) == 0 {
			return nil
		}
		w := q[0]
		a.warm[wsPath] = q[1:]
		a.warmCount--
		if len(a.warm[wsPath]) == 0 {
			delete(a.warm, wsPath)
		}
		if w.stop != nil {
			w.stop.Stop()
		}
		if w.proc.isDead() {
			continue // closeProc is a no-op on dead procs
		}
		return w.proc
	}
}

// topUpWarm asynchronously keeps one warm process ready per workspace after a
// session (re)creates its process, so the next EnsureSession/ResumeSession
// respawn skips exec+initialize. Bounded by MaxWarmProcs; procs idle longer
// than IdleTimeout are reaped, and Shutdown cancels in-flight spawns.
func (a *ACPRuntime) topUpWarm(wsPath string) {
	if wsPath == "" {
		return
	}
	a.mu.Lock()
	if a.shutdown || a.warmCount >= a.maxWarm() {
		a.mu.Unlock()
		return
	}
	a.warmCount++ // reserve the slot before the (slow) spawn
	a.mu.Unlock()

	proc, err := a.startProc(a.lifeCtx, wsPath)
	if err != nil {
		a.mu.Lock()
		a.warmCount--
		a.mu.Unlock()
		return
	}

	a.mu.Lock()
	if a.shutdown {
		a.mu.Unlock()
		a.closeProc(proc)
		return
	}
	w := &acpWarmProc{proc: proc}
	w.stop = time.AfterFunc(a.idleTimeout(), func() { a.expireWarmProc(wsPath, w) })
	a.warm[wsPath] = append(a.warm[wsPath], w)
	a.mu.Unlock()
}

func (a *ACPRuntime) expireWarmProc(wsPath string, w *acpWarmProc) {
	a.mu.Lock()
	q := a.warm[wsPath]
	found := false
	for i, x := range q {
		if x == w {
			a.warm[wsPath] = append(q[:i], q[i+1:]...)
			a.warmCount--
			found = true
			break
		}
	}
	if len(a.warm[wsPath]) == 0 {
		delete(a.warm, wsPath)
	}
	a.mu.Unlock()
	// Only close when this callback actually reclaimed the entry. If
	// takeWarmProc already consumed it into a session, the proc is live
	// session state and must not be killed by a late timer.
	if found {
		a.closeProc(w.proc)
	}
}

func (a *ACPRuntime) approvalTimeout() time.Duration {
	if a.opts.ApprovalTimeout != nil {
		if d := a.opts.ApprovalTimeout(); d > 0 {
			return d
		}
	}
	return 5 * time.Minute
}

func acpSystemPromptMeta(initPrompt string) map[string]any {
	if strings.TrimSpace(initPrompt) == "" {
		return nil
	}
	return map[string]any{
		"systemPrompt": map[string]any{
			"append": initPrompt,
		},
	}
}

func (a *ACPRuntime) EnsureSession(ctx context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	a.coAuthor.sync(ctx)
	proc := a.takeWarmProc(thread.WorkspacePath)
	if proc == nil {
		var err error
		proc, err = a.spawnProc(ctx, thread.WorkspacePath)
		if err != nil {
			return "", err
		}
	} else {
		// A warm proc becoming a session proc counts against the idle
		// budget just like a fresh spawn would.
		a.evictIdleProcs()
	}

	params := map[string]any{
		"cwd":        thread.WorkspacePath,
		"mcpServers": []any{},
	}
	if meta := acpSystemPromptMeta(initPrompt); meta != nil {
		params["_meta"] = meta
	}
	resp, err := proc.call(ctx, "session/new", params)
	if err != nil {
		a.closeProc(proc)
		return "", err
	}
	var res struct {
		SessionID string `json:"sessionId"`
	}
	if err := json.Unmarshal(resp, &res); err != nil || res.SessionID == "" {
		a.closeProc(proc)
		return "", fmt.Errorf("invalid session/new response: %w", err)
	}

	confirmedModel := a.applyModeAndModel(ctx, proc, res.SessionID, agent, acpModelFromResult(resp))

	sess := &acpSession{
		sessionID:         res.SessionID,
		agent:             agent,
		thread:            thread,
		initPrompt:        initPrompt,
		model:             confirmedModel,
		proc:              proc,
		idle:              true,
		lastUsed:          time.Now(),
		initPromptPending: a.opts.PrefixInitPrompt && strings.TrimSpace(initPrompt) != "",
	}
	a.mu.Lock()
	a.sessions[res.SessionID] = sess
	a.scheduleIdleLocked(sess)
	a.mu.Unlock()
	go a.topUpWarm(thread.WorkspacePath)

	return res.SessionID, nil
}

func (a *ACPRuntime) ResumeSession(ctx context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	a.coAuthor.sync(ctx)
	a.mu.Lock()
	sess, ok := a.sessions[sessionID]
	if ok && sess.proc != nil && !sess.proc.isDead() {
		if sess.idleStop != nil {
			sess.idleStop.Stop()
		}
		sess.agent = agent
		sess.thread = thread
		sess.idle = false
		priorModel := sess.model
		proc := sess.proc
		a.mu.Unlock()
		confirmed := a.applyModeAndModel(ctx, proc, sessionID, agent, priorModel)
		a.mu.Lock()
		if cur, exists := a.sessions[sessionID]; exists {
			cur.model = confirmed
		}
		a.mu.Unlock()
		return sessionID, nil
	}
	a.mu.Unlock()

	// Process was evicted or daemon restarted: spawn a fresh proc and call session/resume.
	proc := a.takeWarmProc(thread.WorkspacePath)
	if proc == nil {
		var perr error
		proc, perr = a.spawnProc(ctx, thread.WorkspacePath)
		if perr != nil {
			return "", perr
		}
	} else {
		a.evictIdleProcs()
	}
	params := map[string]any{
		"sessionId":  sessionID,
		"cwd":        thread.WorkspacePath,
		"mcpServers": []any{},
	}
	if meta := acpSystemPromptMeta(initPrompt); meta != nil {
		params["_meta"] = meta
	}
	resp, rerr := proc.call(ctx, "session/resume", params)
	if rerr != nil {
		if errors.Is(rerr, ErrAuthRequired) || ctx.Err() != nil {
			a.closeProc(proc)
			return "", rerr
		}
		// Some ACP servers (e.g. Devin ACP) expose loadSession via session/load rather than session/resume.
		var lerr error
		resp, lerr = proc.call(ctx, "session/load", params)
		if lerr != nil {
			a.closeProc(proc)
			return "", rerr
		}
	}
	confirmedModel := a.applyModeAndModel(ctx, proc, sessionID, agent, acpModelFromResult(resp))

	a.mu.Lock()
	pendingInit := false
	if old, exists := a.sessions[sessionID]; exists {
		pendingInit = old.initPromptPending
	}
	a.mu.Unlock()

	newSess := &acpSession{
		sessionID:         sessionID,
		agent:             agent,
		thread:            thread,
		initPrompt:        initPrompt,
		model:             confirmedModel,
		proc:              proc,
		idle:              true,
		lastUsed:          time.Now(),
		initPromptPending: pendingInit,
	}
	a.mu.Lock()
	a.sessions[sessionID] = newSess
	a.scheduleIdleLocked(newSess)
	a.mu.Unlock()
	go a.topUpWarm(thread.WorkspacePath)
	return sessionID, nil
}

func (a *ACPRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event)) (string, error) {
	a.coAuthor.sync(ctx)
	a.mu.Lock()
	sess, ok := a.sessions[sessionID]
	if !ok {
		a.mu.Unlock()
		return "", fmt.Errorf("acp session %s not found", sessionID)
	}
	if sess.idleStop != nil {
		sess.idleStop.Stop()
		sess.idleStop = nil
	}
	sess.idle = false
	proc := sess.proc
	agent := sess.agent
	wsPath := sess.thread.WorkspacePath
	a.mu.Unlock()

	if proc == nil || proc.isDead() {
		// Reattach via session/resume transparently if idle reaper closed it.
		if _, err := a.ResumeSession(ctx, sessionID, agent, sess.thread, sess.initPrompt); err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				// The context died during session reattach, before
				// session/prompt was ever sent: the turn provably
				// never started.
				return "", turnCancelProofErr(ctx)
			}
			return "", err
		}
		a.mu.Lock()
		sess = a.sessions[sessionID]
		if sess.idleStop != nil {
			sess.idleStop.Stop()
			sess.idleStop = nil
		}
		sess.idle = false
		proc = sess.proc
		a.mu.Unlock()
	}

	proc.turnMu.Lock()
	proc.activeTurnCtx = ctx
	proc.activeOnEvent = onEvent
	proc.activeTurnText.Reset()
	proc.needTextSeparator = false
	proc.activeUsage = ""
	proc.toolCalls = make(map[string]acpToolCallInfo)
	proc.activeAgent = agent
	proc.activeWS = wsPath
	proc.turnMu.Unlock()

	defer func() {
		proc.turnMu.Lock()
		proc.activeTurnCtx = nil
		proc.activeOnEvent = nil
		proc.turnMu.Unlock()

		a.mu.Lock()
		if cur, exists := a.sessions[sessionID]; exists && cur.proc == proc && !proc.isDead() {
			cur.idle = true
			cur.lastUsed = time.Now()
			a.scheduleIdleLocked(cur)
		}
		a.mu.Unlock()
	}()

	promptText := prompt
	a.mu.Lock()
	if sess.initPromptPending && strings.TrimSpace(sess.initPrompt) != "" {
		promptText = sess.initPrompt + "\n\n" + prompt
		sess.initPromptPending = false
	}
	a.mu.Unlock()

	if ctx.Err() != nil {
		// The context died before session/prompt was sent: the turn
		// provably never started.
		return "", turnCancelProofErr(ctx)
	}

	idKey, respCh, err := proc.beginCall("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt": []map[string]any{
			{"type": "text", "text": promptText},
		},
	})
	if err != nil {
		return "", err
	}

	var resp json.RawMessage
	select {
	case env := <-respCh:
		if env.synthetic {
			// The agent process died before answering session/prompt:
			// the prompt may have run, so the outcome stays unknown.
			msg := "acp process exited"
			if env.Error != nil {
				msg = env.Error.Message
			}
			return "", fmt.Errorf("%w: %s", ErrOutcomeUnknown, msg)
		}
		resp, err = acpCallResult(env)
		if err != nil {
			return "", err
		}
	case <-ctx.Done():
		resp, err = a.finishPromptCancel(ctx, proc, sessionID, idKey, respCh)
		if err != nil {
			return "", err
		}
	}

	var pRes struct {
		StopReason string          `json:"stopReason"`
		Usage      json.RawMessage `json:"usage"`
	}
	_ = json.Unmarshal(resp, &pRes)

	proc.turnMu.Lock()
	finalText := proc.activeTurnText.String()
	usageJSON := proc.activeUsage
	if usageJSON == "" && len(pRes.Usage) > 0 && string(pRes.Usage) != "null" {
		usageJSON = string(pRes.Usage)
	}
	proc.turnMu.Unlock()

	if usageJSON != "" && onEvent != nil {
		onEvent(Event{Kind: "usage", Text: usageJSON})
	}
	return strings.TrimSpace(finalText), nil
}

// takeCallAnswer returns the agent's answer already queued on ch. The
// synthetic process-exit notice counts as no answer: it only says the
// transport gave up, not what the turn did.
func takeCallAnswer(ch <-chan rpcEnvelope) (rpcEnvelope, bool) {
	select {
	case env := <-ch:
		if env.synthetic {
			return rpcEnvelope{}, false
		}
		return env, true
	default:
		return rpcEnvelope{}, false
	}
}

// finishPromptCancel resolves a session/prompt exchange whose turn
// context died while the request was in flight. The prompt bytes were
// already written, so the agent may still complete the turn and write
// its response — even while the session cancel kills the process. The
// response channel stays registered through the whole sequence and is
// drained only after the read loop has flushed the final stdout bytes,
// so a completed turn keeps its normal result instead of being
// misreported as cancelled (which would let recovery re-execute work
// that already ran).
//
// The explicit stop proof requires all of: the process was alive when
// the cancel path started, its exit was observed, the exit came from a
// fatal SIGTERM/SIGKILL (a natural exit or crash leaves the outcome
// unknown), the stdout read loop drained to a clean EOF inside the drain
// window — a reader still blocked in event forwarding, or one that died
// on a scanner error, may be hiding a response that was already written —
// the request was not preempted by an early failAllPending, and no
// prompt response ever arrived.
func (a *ACPRuntime) finishPromptCancel(ctx context.Context, proc *acpProc, sessionID, idKey string, ch <-chan rpcEnvelope) (json.RawMessage, error) {
	// A response already delivered wins over the cancel: the turn
	// finished before the stop signal landed.
	if env, ok := takeCallAnswer(ch); ok {
		return acpCallResult(env)
	}

	wasAlive := !proc.isDead()
	_ = a.Cancel(sessionID)
	exited := proc.awaitDone(acpCancelDoneTimeout)
	// Wait for the read loop to flush the final stdout bytes — a
	// response written just before the process died still lands on ch.
	// Only a clean EOF inside the window counts as a complete drain:
	// after exit plus this flush the channel content is final, but a
	// timed-out or failed read means "no answer" proves nothing.
	drained := false
	select {
	case <-proc.readDone:
		drained = true
	case <-time.After(acpPromptDrainTimeout):
	}
	if env, ok := takeCallAnswer(ch); ok {
		return acpCallResult(env)
	}
	preempted := proc.wasPreempted(idKey)
	proc.dropPending(idKey)

	if drained && proc.readErr == nil && !preempted && wasAlive && exited && proc.exitBySignal() {
		return nil, turnCancelProofErr(ctx)
	}
	return nil, fmt.Errorf("%w: %w", ErrOutcomeUnknown, ctx.Err())
}

func (a *ACPRuntime) Cancel(sessionID string) error {
	a.mu.Lock()
	sess, ok := a.sessions[sessionID]
	if !ok {
		a.mu.Unlock()
		return nil
	}
	if sess.idleStop != nil {
		sess.idleStop.Stop()
		sess.idleStop = nil
	}
	proc := sess.proc
	sess.proc = nil
	sess.idle = false
	a.mu.Unlock()

	if proc != nil {
		killProcessGroup(proc.pgid, proc.done)
		_ = proc.stdin.Close()
	}
	return nil
}

// Shutdown closes all running, idle, and warm ACP processes cleanly.
func (a *ACPRuntime) Shutdown() {
	a.mu.Lock()
	a.shutdown = true
	var procs []*acpProc
	for _, s := range a.sessions {
		if s.idleStop != nil {
			s.idleStop.Stop()
			s.idleStop = nil
		}
		if s.proc != nil {
			procs = append(procs, s.proc)
			s.proc = nil
		}
	}
	for _, q := range a.warm {
		for _, w := range q {
			if w.stop != nil {
				w.stop.Stop()
			}
			procs = append(procs, w.proc)
		}
	}
	a.warm = make(map[string][]*acpWarmProc)
	a.warmCount = 0
	a.mu.Unlock()
	a.lifeCancel()

	for _, p := range procs {
		a.closeProc(p)
	}
	a.coAuthor.close()
}

func (a *ACPRuntime) scheduleIdleLocked(sess *acpSession) {
	if sess.idleStop != nil {
		sess.idleStop.Stop()
	}
	timeout := a.idleTimeout()
	sess.idleStop = time.AfterFunc(timeout, func() {
		a.mu.Lock()
		cur, ok := a.sessions[sess.sessionID]
		if !ok || !cur.idle || cur.proc == nil {
			a.mu.Unlock()
			return
		}
		proc := cur.proc
		cur.proc = nil
		cur.idle = false
		a.mu.Unlock()
		a.closeProc(proc)
	})
}

func (a *ACPRuntime) evictIdleIfNeededLocked() []*acpProc {
	maxIdle := a.maxIdle()
	var idleList []*acpSession
	for _, s := range a.sessions {
		if s.idle && s.proc != nil && !s.proc.isDead() {
			idleList = append(idleList, s)
		}
	}
	var toClose []*acpProc
	// Before spawning a new proc, keep at most maxIdle-1 idle procs (or 0 if maxIdle==0).
	target := maxIdle - 1
	if target < 0 {
		target = 0
	}
	for len(idleList) > target {
		oldestIdx := 0
		for i := 1; i < len(idleList); i++ {
			if idleList[i].lastUsed.Before(idleList[oldestIdx].lastUsed) {
				oldestIdx = i
			}
		}
		victim := idleList[oldestIdx]
		if victim.idleStop != nil {
			victim.idleStop.Stop()
			victim.idleStop = nil
		}
		if victim.proc != nil {
			toClose = append(toClose, victim.proc)
			victim.proc = nil
		}
		victim.idle = false
		idleList = append(idleList[:oldestIdx], idleList[oldestIdx+1:]...)
	}
	return toClose
}

// evictIdleProcs closes enough idle session processes to keep the idle
// budget; called before any new session process materializes — whether
// freshly spawned or consumed from the warm pool.
func (a *ACPRuntime) evictIdleProcs() {
	a.mu.Lock()
	evict := a.evictIdleIfNeededLocked()
	a.mu.Unlock()
	for _, p := range evict {
		a.closeProc(p)
	}
}

func (a *ACPRuntime) spawnProc(ctx context.Context, wsPath string) (*acpProc, error) {
	a.evictIdleProcs()
	return a.startProc(ctx, wsPath)
}

// startProc execs and initializes an ACP process without touching session
// idle accounting; used both by spawnProc and by warm-process top-up.
func (a *ACPRuntime) startProc(ctx context.Context, wsPath string) (*acpProc, error) {
	proc, _, err := a.startProcEx(ctx, wsPath, acpSpawnSpec{})
	return proc, err
}

// acpSpawnSpec overrides the process launch parameters for callers that need
// an ACP process with different argv, environment, or advertised client
// capabilities than the session runtime's defaults (e.g. the isolated
// summarization process).
type acpSpawnSpec struct {
	// Args replaces opts.Args; nil keeps opts.Args.
	Args []string
	// Env replaces the resident env (os.Environ + co-author hooks); nil keeps
	// the default. Summarize passes a scrubbed env plus its own additions.
	Env []string
	// ClientCapabilities replaces the advertised initialize
	// clientCapabilities; nil keeps the default fs read/write advertisement.
	ClientCapabilities map[string]any
	// SummarizeGuard marks the proc so every client→agent reverse request is
	// denied outright instead of being routed through workspace/approval
	// handling.
	SummarizeGuard bool
}

// startProcEx execs and initializes an ACP process without touching session
// idle accounting; used both by spawnProc and by warm-process top-up.
// It returns the raw initialize result so callers can inspect agentInfo.
func (a *ACPRuntime) startProcEx(ctx context.Context, wsPath string, spec acpSpawnSpec) (*acpProc, json.RawMessage, error) {
	args := spec.Args
	if args == nil {
		args = a.opts.Args
	}
	env := spec.Env
	if env == nil {
		env = a.coAuthor.envForResident(ctx, os.Environ())
	}
	cmd := exec.Command(a.opts.Command, args...)
	if wsPath != "" {
		cmd.Dir = wsPath
	}
	cmd.Env = env
	setProcGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	// Explicit os.Pipe for stdout, same contract as claude: cmd.StdoutPipe
	// lets cmd.Wait close the read end when the process exits, which can
	// discard response bytes the agent wrote but the read loop has not
	// consumed yet — a completed turn would then look cancelled or
	// unknown. An inherited-fd pipe keeps EOF under our control: done
	// tracks real process exit independently of the reader draining
	// every buffered line.
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		return nil, nil, err
	}
	// Rolling stderr tail: cmd.Stderr as an io.Writer is drained by exec's
	// own copy goroutine, so cmd.Wait() returns only after the tail is
	// complete — no read/Wait race, and a crashed resident process keeps
	// its newest error output for failAllPending.
	stderrTail := newTailBuffer(procStderrTailBytes)
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrTail
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, nil, fmt.Errorf("start %s: %w", a.opts.Command, err)
	}
	// The child holds its own dup of the write end; closing ours lets the
	// reader observe EOF once the process (and any fd-inheriting
	// descendants) closes stdout.
	_ = stdoutW.Close()

	pgid := cmd.Process.Pid
	tuneChildOOMScore(cmd.Process.Pid, 500)

	proc := &acpProc{
		cmd:            cmd,
		pgid:           pgid,
		stdin:          stdin,
		done:           make(chan struct{}),
		readDone:       make(chan struct{}),
		pending:        make(map[string]chan rpcEnvelope),
		preempted:      make(map[string]struct{}),
		summarizeGuard: spec.SummarizeGuard,
		stderr:         stderrTail,
	}

	go func() {
		a.readLoop(proc, stdoutR)
		_ = stdoutR.Close()
	}()
	go func() {
		waitErr := cmd.Wait()
		proc.waitErr = waitErr
		close(proc.done)
		// Let the read loop flush the final stdout bytes into pending
		// calls first: a session/prompt response written just before the
		// process died must reach its waiter ahead of the exit error, or
		// a completed turn gets misreported. Bounded for the case where
		// a stray descendant keeps the pipe open.
		drained := false
		select {
		case <-proc.readDone:
			drained = true
		case <-time.After(acpReadLoopFlushTimeout):
		}
		// When the read loop had not finished draining at the deadline,
		// the synthetic notice preempts responses that may already sit in
		// the pipe: mark those requests so a later cancel cannot claim a
		// stop proof from silence it cannot verify.
		proc.failAllPending(exitError("acp process", waitErr, proc.stderrTail()), !drained)
	}()

	caps := spec.ClientCapabilities
	if caps == nil {
		caps = map[string]any{
			"fs": map[string]any{
				"readTextFile":  true,
				"writeTextFile": true,
			},
		}
	}
	initResp, err := proc.call(ctx, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": caps,
		"clientInfo": map[string]any{
			"name":    "agent-channel",
			"version": "0.1.0",
		},
	})
	if err != nil {
		a.closeProc(proc)
		return nil, nil, fmt.Errorf("acp initialize: %w", err)
	}
	return proc, initResp, nil
}

func (a *ACPRuntime) closeProc(p *acpProc) {
	if p == nil || p.isDead() {
		return
	}
	_ = p.stdin.Close()
	select {
	case <-p.done:
		return
	case <-time.After(1500 * time.Millisecond):
		killProcessGroup(p.pgid, p.done)
	}
}

func (a *ACPRuntime) mapMode(logical string) string {
	if a.opts.ModeMap != nil {
		if mapped, ok := a.opts.ModeMap[logical]; ok && mapped != "" {
			return mapped
		}
	}
	return logical
}

// acpModelFromResult extracts the session's current model from an ACP
// session/new|resume|load or set_config_option response. The configOptions
// model currentValue wins over models.currentModelId.
func acpModelFromResult(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var res struct {
		Models *struct {
			CurrentModelID string `json:"currentModelId"`
		} `json:"models"`
		ConfigOptions []struct {
			ID           string `json:"id"`
			Category     string `json:"category"`
			CurrentValue string `json:"currentValue"`
		} `json:"configOptions"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return ""
	}
	for _, opt := range res.ConfigOptions {
		if (opt.ID == "model" || opt.Category == "model") && strings.TrimSpace(opt.CurrentValue) != "" {
			return strings.TrimSpace(opt.CurrentValue)
		}
	}
	if res.Models != nil {
		return strings.TrimSpace(res.Models.CurrentModelID)
	}
	return ""
}

// applyModeAndModel pushes the agent's mode/model/effort onto the session and
// returns the model the server last confirmed (priorModel when nothing
// changed or the server never disclosed one).
func (a *ACPRuntime) applyModeAndModel(ctx context.Context, proc *acpProc, sid string, agent store.Agent, priorModel string) string {
	if agent.Mode != "" {
		modeVal := a.mapMode(agent.Mode)
		if _, err := proc.call(ctx, "session/set_mode", map[string]any{
			"sessionId": sid,
			"modeId":    modeVal,
		}); err != nil {
			_, _ = proc.call(ctx, "session/set_config_option", map[string]any{
				"sessionId": sid,
				"configId":  "mode",
				"value":     modeVal,
			})
		}
	}
	confirmed := priorModel
	if agent.Model != "" {
		var resp json.RawMessage
		var err error
		if agent.Effort != "" {
			resp, err = proc.call(ctx, "session/set_config_option", map[string]any{
				"sessionId": sid,
				"configId":  "model",
				"value":     agent.Model,
			})
			if err != nil {
				resp, err = proc.call(ctx, "session/set_model", map[string]any{
					"sessionId": sid,
					"modelId":   agent.Model,
				})
			}
		} else {
			resp, err = proc.call(ctx, "session/set_model", map[string]any{
				"sessionId": sid,
				"modelId":   agent.Model,
			})
			if err != nil {
				resp, err = proc.call(ctx, "session/set_config_option", map[string]any{
					"sessionId": sid,
					"configId":  "model",
					"value":     agent.Model,
				})
			}
		}
		if err == nil {
			if m := acpModelFromResult(resp); m != "" {
				confirmed = m
			} else {
				confirmed = agent.Model
			}
		}
	}
	if agent.Effort != "" {
		configID := a.opts.ThinkingConfigID
		if configID == "" {
			configID = "thought_level"
		}
		_, _ = proc.call(ctx, "session/set_config_option", map[string]any{
			"sessionId": sid,
			"configId":  configID,
			"value":     agent.Effort,
		})
	}
	return confirmed
}

// ConfirmedModel reports the model the ACP session is currently configured
// to use, or "" when the server never disclosed one.
func (a *ACPRuntime) ConfirmedModel(sessionID string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if sess, ok := a.sessions[sessionID]; ok {
		return sess.model
	}
	return ""
}

func (a *ACPRuntime) readLoop(p *acpProc, r io.Reader) {
	defer close(p.readDone)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var env rpcEnvelope
		if err := json.Unmarshal([]byte(line), &env); err != nil {
			continue
		}
		if env.Method != "" && len(env.ID) > 0 && string(env.ID) != "null" {
			// Reverse request from agent
			go a.handleReverseRequest(p, env)
			continue
		}
		if env.Method != "" {
			a.handleNotification(p, env)
			continue
		}
		if len(env.ID) > 0 && string(env.ID) != "null" {
			idKey := strings.TrimSpace(string(env.ID))
			p.pendMu.Lock()
			ch := p.pending[idKey]
			delete(p.pending, idKey)
			p.pendMu.Unlock()
			if ch != nil {
				ch <- env
			}
		}
	}
	p.readErr = sc.Err()
}

func (a *ACPRuntime) handleNotification(p *acpProc, env rpcEnvelope) {
	if env.Method != "session/update" {
		return
	}
	var payload struct {
		Update json.RawMessage `json:"update"`
	}
	if err := json.Unmarshal(env.Params, &payload); err != nil {
		return
	}
	var header struct {
		SessionUpdate string          `json:"sessionUpdate"`
		ToolCallID    string          `json:"toolCallId"`
		Title         string          `json:"title"`
		Kind          string          `json:"kind"`
		Name          string          `json:"name"`
		Status        string          `json:"status"`
		RawInput      json.RawMessage `json:"rawInput"`
		RawOutput     json.RawMessage `json:"rawOutput"`
		Locations     []struct {
			Path string `json:"path"`
		} `json:"locations"`
		Content json.RawMessage `json:"content"`
		Meta    struct {
			Antigravity struct {
				TurnUsage json.RawMessage `json:"turnUsage"`
			} `json:"antigravity"`
		} `json:"_meta"`
	}
	if err := json.Unmarshal(payload.Update, &header); err != nil {
		return
	}

	p.turnMu.Lock()
	onEvent := p.activeOnEvent
	wsPath := p.activeWS
	switch header.SessionUpdate {
	case "agent_message_chunk":
		var chunk struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if len(header.Content) > 0 && json.Unmarshal(header.Content, &chunk) == nil && chunk.Type == "text" && chunk.Text != "" {
			if p.needTextSeparator && p.activeTurnText.Len() > 0 && !strings.HasPrefix(chunk.Text, "\n") {
				p.activeTurnText.WriteString("\n\n")
			}
			p.needTextSeparator = false
			p.activeTurnText.WriteString(chunk.Text)
			if onEvent != nil {
				onEvent(Event{Kind: "text", Text: chunk.Text})
			}
		}
	case "tool_call", "tool_call_update":
		if p.summarizeGuard {
			p.summarizeDenied.Store(true)
		}
		if p.activeTurnText.Len() > 0 {
			p.needTextSeparator = true
		}
		if p.toolCalls == nil {
			p.toolCalls = make(map[string]acpToolCallInfo)
		}
		info := p.toolCalls[header.ToolCallID]
		if k := strings.TrimSpace(header.Kind); k != "" {
			info.Kind = k
		}
		if t := strings.TrimSpace(header.Title); t != "" && t != "[tool]" {
			info.Title = t
		}
		if n := strings.TrimSpace(header.Name); n != "" && n != "[tool]" {
			info.Name = n
		}
		if len(header.RawInput) > 0 && string(header.RawInput) != "null" && string(header.RawInput) != "{}" {
			info.RawInput = header.RawInput
		}
		if len(header.Locations) > 0 {
			var locs []string
			for _, l := range header.Locations {
				if strings.TrimSpace(l.Path) != "" {
					locs = append(locs, strings.TrimSpace(l.Path))
				}
			}
			if len(locs) > 0 {
				info.Locations = locs
			}
		}
		if header.ToolCallID != "" {
			p.toolCalls[header.ToolCallID] = info
		}
		if onEvent != nil {
			label := formatACPToolLabel(info, wsPath)
			if header.Status != "" {
				label = fmt.Sprintf("%s (%s)", label, header.Status)
			}
			onEvent(Event{Kind: "tool", Text: label})
			if outText := extractACPToolOutput(header.RawOutput, header.Content); outText != "" {
				onEvent(Event{Kind: "tool_output", Text: outText})
			}
		}
	case "plan":
		if onEvent != nil {
			onEvent(Event{Kind: "plan", Text: header.Title})
		}
	case "usage_update":
		if len(header.Meta.Antigravity.TurnUsage) > 0 && string(header.Meta.Antigravity.TurnUsage) != "null" {
			p.activeUsage = string(header.Meta.Antigravity.TurnUsage)
		}
	}
	p.turnMu.Unlock()
}

func (a *ACPRuntime) handleReverseRequest(p *acpProc, env rpcEnvelope) {
	if p.summarizeGuard {
		a.denySummarizeReverseRequest(p, env)
		return
	}
	p.turnMu.Lock()
	turnCtx := p.activeTurnCtx
	agent := p.activeAgent
	wsPath := p.activeWS
	p.turnMu.Unlock()
	if turnCtx == nil {
		turnCtx = context.Background()
	}

	switch env.Method {
	case "fs/read_text_file":
		var req struct {
			Path  string `json:"path"`
			Line  int    `json:"line"`
			Limit int    `json:"limit"`
		}
		_ = json.Unmarshal(env.Params, &req)
		resolved, err := workspace.ValidatePathInWorkspace(wsPath, req.Path)
		if err != nil {
			_ = p.replyError(env.ID, -32001, err.Error())
			return
		}
		data, err := os.ReadFile(resolved)
		if err != nil {
			_ = p.replyError(env.ID, -32002, err.Error())
			return
		}
		content := sliceTextLines(string(data), req.Line, req.Limit)
		_ = p.replyResult(env.ID, map[string]any{"content": content})

	case "fs/write_text_file":
		if agent.Mode == "plan" {
			p.turnMu.Lock()
			onEvent := p.activeOnEvent
			p.turnMu.Unlock()
			if onEvent != nil {
				onEvent(Event{Kind: "notice", Text: "⛔ 已拦截只读角色的文件写入操作"})
			}
			_ = p.replyError(env.ID, -32003, "read-only plan agent cannot write files; handoff implementation to an executable role")
			return
		}
		var req struct {
			Path    string `json:"path"`
			Content string `json:"content"`
		}
		_ = json.Unmarshal(env.Params, &req)
		resolved, err := workspace.ValidatePathInWorkspace(wsPath, req.Path)
		if err != nil {
			_ = p.replyError(env.ID, -32001, err.Error())
			return
		}
		if err := os.MkdirAll(dirOf(resolved), 0o755); err != nil {
			_ = p.replyError(env.ID, -32002, err.Error())
			return
		}
		if err := os.WriteFile(resolved, []byte(req.Content), 0o644); err != nil {
			_ = p.replyError(env.ID, -32002, err.Error())
			return
		}
		_ = p.replyResult(env.ID, map[string]any{})

	case "session/request_permission":
		var req struct {
			ToolCall struct {
				ToolCallID string          `json:"toolCallId"`
				Kind       string          `json:"kind"`
				Title      string          `json:"title"`
				Name       string          `json:"name"`
				RawInput   json.RawMessage `json:"rawInput"`
				Locations  []struct {
					Path string `json:"path"`
				} `json:"locations"`
			} `json:"toolCall"`
			Options []struct {
				OptionID string `json:"optionId"`
				Kind     string `json:"kind"`
				Name     string `json:"name"`
			} `json:"options"`
		}
		_ = json.Unmarshal(env.Params, &req)

		info := acpToolCallInfo{
			Kind:     strings.TrimSpace(req.ToolCall.Kind),
			Title:    strings.TrimSpace(req.ToolCall.Title),
			Name:     strings.TrimSpace(req.ToolCall.Name),
			RawInput: req.ToolCall.RawInput,
		}
		for _, l := range req.ToolCall.Locations {
			if strings.TrimSpace(l.Path) != "" {
				info.Locations = append(info.Locations, strings.TrimSpace(l.Path))
			}
		}
		if req.ToolCall.ToolCallID != "" {
			p.turnMu.Lock()
			if cached, ok := p.toolCalls[req.ToolCall.ToolCallID]; ok {
				if info.Kind == "" {
					info.Kind = cached.Kind
				}
				if info.Title == "" || info.Title == "[tool]" {
					info.Title = cached.Title
				}
				if info.Name == "" || info.Name == "[tool]" {
					info.Name = cached.Name
				}
				if len(info.RawInput) == 0 || string(info.RawInput) == "null" || string(info.RawInput) == "{}" {
					info.RawInput = cached.RawInput
				}
				if len(info.Locations) == 0 {
					info.Locations = cached.Locations
				}
			}
			p.turnMu.Unlock()
		}

		kind, target, isPath := inferACPClassifyInputs(info)
		inside := true
		if isPath && target != "" {
			if _, err := workspace.ValidatePathInWorkspace(wsPath, target); err != nil {
				inside = false
			}
		}

		dec, desc := approval.Classify(agent.Mode, kind, target, inside)
		meta := TurnMetaFromContext(turnCtx)
		isBypass := meta.IsBypass != nil && meta.IsBypass()

		// bypassHigh marks decisions auto-approved by the temporary thread
		// bypass. Such approvals must only ever select a single-use option:
		// allow_always would make the agent client keep auto-approving
		// after !bypass off, outliving the grant.
		bypassHigh := dec == approval.High && isBypass && agent.Mode != "plan"

		allowOpt := pickPermOption(req.Options, "allow_once")
		if dec == approval.Allow {
			if alwaysOpt := pickPermOption(req.Options, "allow_always"); alwaysOpt != "" {
				allowOpt = alwaysOpt
			}
		}
		if allowOpt == "" && !bypassHigh {
			allowOpt = pickPermOption(req.Options, "allow")
		}
		rejectOpt := pickPermOption(req.Options, "reject")

		approved := false
		switch dec {
		case approval.Allow:
			approved = true
		case approval.Deny:
			// Hard deny (e.g. read-only plan mode) is NEVER overridden by thread bypass.
			approved = false
			p.turnMu.Lock()
			onEvent := p.activeOnEvent
			p.turnMu.Unlock()
			if onEvent != nil {
				label := formatACPToolLabel(info, wsPath)
				onEvent(Event{Kind: "notice", Text: fmt.Sprintf("⛔ 已拦截只读角色越界操作：%s (%s)", desc, label)})
			}
		case approval.High:
			if bypassHigh {
				approved = true
			} else if a.opts.Coordinator != nil && meta.RunID != "" {
				if meta.OnApprovalWait != nil {
					meta.OnApprovalWait(true)
				}
				threadID := meta.ThreadID
				if threadID == "" {
					a.mu.Lock()
					for _, s := range a.sessions {
						if s.proc == p {
							threadID = s.thread.ID
							break
						}
					}
					a.mu.Unlock()
				}
				actionDesc := desc
				if label := formatACPToolLabel(info, wsPath); label != "" && label != "执行工具" && !strings.Contains(desc, label) {
					actionDesc = fmt.Sprintf("%s (%s)", desc, label)
				}
				ok, _, _ := a.opts.Coordinator.Request(turnCtx, meta.RunID, threadID, actionDesc, a.approvalTimeout())
				if meta.OnApprovalWait != nil {
					meta.OnApprovalWait(false)
				}
				approved = ok
			}
		}

		if approved && allowOpt != "" {
			_ = p.replyResult(env.ID, map[string]any{
				"outcome": map[string]any{"outcome": "selected", "optionId": allowOpt},
			})
		} else if rejectOpt != "" {
			_ = p.replyResult(env.ID, map[string]any{
				"outcome": map[string]any{"outcome": "selected", "optionId": rejectOpt},
			})
		} else {
			_ = p.replyResult(env.ID, map[string]any{
				"outcome": map[string]any{"outcome": "cancelled"},
			})
		}

	default:
		_ = p.replyError(env.ID, -32601, "unsupported method: "+env.Method)
	}
}

func pickPermOption(opts []struct {
	OptionID string `json:"optionId"`
	Kind     string `json:"kind"`
	Name     string `json:"name"`
}, want string) string {
	for _, o := range opts {
		if strings.Contains(strings.ToLower(o.Kind), want) || strings.Contains(strings.ToLower(o.OptionID), want) {
			return o.OptionID
		}
	}
	return ""
}

type acpExtractedInput struct {
	Command string
	Path    string
	Search  string
	URL     string
	Summary string
	IsWrite bool
}

func extractACPInputFields(raw json.RawMessage) acpExtractedInput {
	var out acpExtractedInput
	if len(raw) == 0 || string(raw) == "null" {
		return out
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		// Handle raw string inputs (some ACP servers send command directly as string)
		var s string
		if json.Unmarshal(raw, &s) == nil && strings.TrimSpace(s) != "" {
			out.Summary = strings.TrimSpace(s)
		}
		return out
	}
	pickStr := func(keys ...string) string {
		for _, k := range keys {
			if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
		return ""
	}
	out.Command = pickStr("command", "cmd", "CommandLine", "script", "bash_command", "shell_command", "exec")
	if out.Command == "" {
		if arr, ok := m["args"].([]any); ok && len(arr) > 0 {
			var parts []string
			for _, it := range arr {
				if s, ok := it.(string); ok && strings.TrimSpace(s) != "" {
					parts = append(parts, strings.TrimSpace(s))
				}
			}
			out.Command = strings.Join(parts, " ")
		}
	}
	out.Path = pickStr("file_path", "path", "target_file", "TargetFile", "AbsolutePath", "dir", "directory", "SearchPath")
	out.Search = pickStr("pattern", "query", "Query", "regex", "glob")
	out.URL = pickStr("url", "Url")
	if out.Command == "" && out.Path == "" && out.Search == "" && out.URL == "" {
		// Fallback for tools like Devin's "Read shell" that pass shell_id/id/input/etc.
		if s := pickStr("input", "text", "shell_id", "session_id", "terminal_id", "id", "name"); s != "" {
			out.Summary = s
		} else if len(m) > 0 {
			var keys []string
			for k := range m {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			var parts []string
			for _, k := range keys {
				v := m[k]
				switch tv := v.(type) {
				case string:
					if strings.TrimSpace(tv) != "" {
						parts = append(parts, fmt.Sprintf("%s=%s", k, strings.TrimSpace(tv)))
					}
				case float64:
					parts = append(parts, fmt.Sprintf("%s=%v", k, tv))
				case bool:
					parts = append(parts, fmt.Sprintf("%s=%v", k, tv))
				}
				if len(parts) >= 2 {
					break
				}
			}
			out.Summary = strings.Join(parts, ", ")
		}
	}
	for _, k := range []string{"content", "CodeContent", "old_string", "new_string", "replacement", "ReplacementContent", "patch", "edits"} {
		if _, ok := m[k]; ok {
			out.IsWrite = true
			break
		}
	}
	return out
}

func extractACPToolOutput(rawOutput, rawContent json.RawMessage) string {
	extractFromRaw := func(raw json.RawMessage) string {
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" || trimmed == "null" || trimmed == "{}" || trimmed == "[]" {
			return ""
		}
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return strings.TrimSpace(s)
		}
		var obj map[string]any
		if json.Unmarshal(raw, &obj) == nil {
			for _, k := range []string{"output", "stdout", "stderr", "text", "result", "message"} {
				if v, ok := obj[k].(string); ok && strings.TrimSpace(v) != "" {
					return strings.TrimSpace(v)
				}
			}
			if nested, ok := obj["content"].(map[string]any); ok {
				if v, ok := nested["text"].(string); ok && strings.TrimSpace(v) != "" {
					return strings.TrimSpace(v)
				}
			}
			return ""
		}
		var arr []map[string]any
		if json.Unmarshal(raw, &arr) == nil {
			var parts []string
			for _, item := range arr {
				if v, ok := item["text"].(string); ok && strings.TrimSpace(v) != "" {
					parts = append(parts, strings.TrimSpace(v))
					continue
				}
				if nested, ok := item["content"].(map[string]any); ok {
					if v, ok := nested["text"].(string); ok && strings.TrimSpace(v) != "" {
						parts = append(parts, strings.TrimSpace(v))
					}
				}
			}
			return strings.TrimSpace(strings.Join(parts, "\n"))
		}
		return ""
	}
	if s := extractFromRaw(rawOutput); s != "" {
		return s
	}
	return extractFromRaw(rawContent)
}

func inferACPClassifyInputs(info acpToolCallInfo) (kind, target string, isPath bool) {
	in := extractACPInputFields(info.RawInput)
	kind = strings.ToLower(strings.TrimSpace(info.Kind))
	switch kind {
	case "execute":
		kind = "shell"
	case "edit":
		kind = "write"
	}

	if len(info.Locations) > 0 && info.Locations[0] != "" {
		target = info.Locations[0]
		isPath = true
	} else if in.Path != "" {
		target = in.Path
		isPath = true
	} else if in.Command != "" {
		target = in.Command
	} else if in.Search != "" {
		target = in.Search
	} else if in.URL != "" {
		target = in.URL
	} else if raw := strings.TrimSpace(string(info.RawInput)); raw != "" && raw != "null" && raw != "{}" {
		target = raw
	} else if info.Title != "" && info.Title != "[tool]" {
		target = info.Title
	} else if info.Name != "" && info.Name != "[tool]" {
		target = info.Name
	}

	// Infer kind when ACP server omits kind or uses generic placeholders like "other"/"tool".
	if kind == "" || kind == "other" || kind == "tool" {
		hint := strings.ToLower(info.Title + " " + info.Name)
		switch {
		case in.Command != "":
			kind = "shell"
		case in.IsWrite || strings.Contains(hint, "write") || strings.Contains(hint, "edit") || strings.Contains(hint, "replace") || strings.Contains(hint, "create"):
			kind = "write"
		case strings.Contains(hint, "delete") || strings.Contains(hint, "remove"):
			kind = "delete"
		case in.Path != "" || len(info.Locations) > 0 || strings.Contains(hint, "read") || strings.Contains(hint, "view") || strings.Contains(hint, "list"):
			kind = "read"
		case in.Search != "" || strings.Contains(hint, "search") || strings.Contains(hint, "grep") || strings.Contains(hint, "find"):
			kind = "search"
		case in.URL != "":
			kind = "fetch"
		}
	}

	if kind == "read" || kind == "write" || kind == "edit" || kind == "delete" {
		if target != "" && in.URL == "" {
			isPath = true
		}
	} else {
		isPath = false
	}
	return kind, target, isPath
}

func formatACPToolLabel(info acpToolCallInfo, wsPath string) string {
	base := strings.TrimSpace(info.Title)
	if base == "" || base == "[tool]" {
		base = strings.TrimSpace(info.Name)
	}
	if base == "" || base == "[tool]" {
		base = strings.TrimSpace(info.Kind)
	}

	in := extractACPInputFields(info.RawInput)
	detail := ""
	switch {
	case in.Command != "":
		detail = in.Command
	case len(info.Locations) > 0:
		detail = shortenACPPath(info.Locations[0], wsPath)
	case in.Path != "":
		detail = shortenACPPath(in.Path, wsPath)
	case in.Search != "":
		detail = in.Search
	case in.URL != "":
		detail = in.URL
	case in.Summary != "":
		detail = in.Summary
	}

	if detail != "" {
		detail = strings.ReplaceAll(detail, "\n", " ")
		if r := []rune(detail); len(r) > 96 {
			detail = string(r[:93]) + "..."
		}
	}

	switch {
	case base != "" && detail != "" && !strings.Contains(base, detail):
		return base + ": " + detail
	case base != "":
		return base
	case detail != "":
		return detail
	default:
		return "执行工具"
	}
}

func shortenACPPath(p, wsPath string) string {
	p = strings.TrimSpace(p)
	if p == "" || wsPath == "" {
		return p
	}
	if rel, err := filepath.Rel(wsPath, p); err == nil && rel != "." && !strings.HasPrefix(rel, "..") {
		return rel
	}
	return p
}

// sliceTextLines implements ACP fs/read_text_file optional 1-based `line` and `limit` pagination.
func sliceTextLines(content string, line, limit int) string {
	if line <= 0 && limit <= 0 {
		return content
	}
	lines := strings.Split(content, "\n")
	start := 0
	if line > 1 {
		start = line - 1
	}
	if start >= len(lines) {
		return ""
	}
	end := len(lines)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	return strings.Join(lines[start:end], "\n")
}

func dirOf(path string) string {
	idx := strings.LastIndex(path, "/")
	if idx <= 0 {
		return "."
	}
	return path[:idx]
}

func (p *acpProc) isDead() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// awaitDone reports whether real process exit (cmd.Wait returned) was
// observed within d — the bounded confirmation a cancel path needs
// before it may claim the turn really stopped.
func (p *acpProc) awaitDone(d time.Duration) bool {
	select {
	case <-p.done:
		return true
	case <-time.After(d):
		return false
	}
}

// exitBySignal reports whether the observed process exit came from a
// fatal SIGTERM/SIGKILL — the evidence a cancel path needs to attribute
// the death to its own kill. A natural exit or a crash signal (SIGSEGV,
// SIGABRT, ...) leaves the outcome ambiguous. Call only after done has
// closed: waitErr is written before done.
func (p *acpProc) exitBySignal() bool {
	return procExitBySignal(p.waitErr)
}

func (p *acpProc) stderrTail() string {
	if p.stderr == nil {
		return ""
	}
	return p.stderr.String()
}

// exitErr reports the recorded process exit (Wait status + stderr tail).
// Only call after observing done.
func (p *acpProc) exitErr() error {
	return exitError("acp process", p.waitErr, p.stderrTail())
}

// beginCall registers a pending request and writes it to the agent,
// returning the pending key and the response channel. Unlike call it
// never waits: the caller owns the receive side, which lets RunTurn keep
// draining the channel across its cancel sequence so a response written
// before the process died is still observed.
func (p *acpProc) beginCall(method string, params any) (string, chan rpcEnvelope, error) {
	id := p.nextID.Add(1)
	idKey := fmt.Sprintf("%d", id)
	ch := make(chan rpcEnvelope, 1)

	msg := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return "", nil, err
	}

	p.pendMu.Lock()
	if p.isDead() {
		p.pendMu.Unlock()
		return "", nil, p.exitErr()
	}
	p.pending[idKey] = ch
	p.pendMu.Unlock()

	p.writeMu.Lock()
	_, wErr := p.stdin.Write(append(b, '\n'))
	p.writeMu.Unlock()
	if wErr != nil {
		p.dropPending(idKey)
		if p.isDead() {
			return "", nil, p.exitErr()
		}
		return "", nil, wErr
	}
	return idKey, ch, nil
}

func (p *acpProc) dropPending(idKey string) {
	p.pendMu.Lock()
	delete(p.pending, idKey)
	delete(p.preempted, idKey)
	p.pendMu.Unlock()
}

// wasPreempted reports whether the request's response slot was failed
// synthetically while the read loop was still draining, meaning a real
// response may have been suppressed before it could be delivered.
func (p *acpProc) wasPreempted(idKey string) bool {
	p.pendMu.Lock()
	defer p.pendMu.Unlock()
	_, ok := p.preempted[idKey]
	return ok
}

// acpCallResult maps a response envelope to call's result contract.
func acpCallResult(env rpcEnvelope) (json.RawMessage, error) {
	if env.Error != nil {
		if isAuthErrorText(env.Error.Message) || isAuthErrorText(string(env.Error.Data)) {
			return nil, fmt.Errorf("%w: %s", ErrAuthRequired, env.Error.Message)
		}
		return nil, fmt.Errorf("acp rpc error %d: %s", env.Error.Code, env.Error.Message)
	}
	return env.Result, nil
}

func (p *acpProc) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	idKey, ch, err := p.beginCall(method, params)
	if err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		// A response delivered concurrently with the cancel still wins:
		// the request observably completed.
		if env, ok := takeCallAnswer(ch); ok {
			return acpCallResult(env)
		}
		p.dropPending(idKey)
		return nil, ctx.Err()
	case env := <-ch:
		return acpCallResult(env)
	}
}

func (p *acpProc) replyResult(id json.RawMessage, result any) error {
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	})
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_, err := p.stdin.Write(append(b, '\n'))
	return err
}

func (p *acpProc) replyError(id json.RawMessage, code int, msg string) error {
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   map[string]any{"code": code, "message": msg},
	})
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_, err := p.stdin.Write(append(b, '\n'))
	return err
}

// failAllPending resolves every still-registered call with the synthetic
// process-exit notice. preempted marks the requests as having lost their
// answer slot while the read loop was still draining: the notice then
// replaces a possibly-written response, so "no answer observed" can no
// longer prove the agent stayed silent for those requests.
func (p *acpProc) failAllPending(err error, preempted bool) {
	p.pendMu.Lock()
	defer p.pendMu.Unlock()
	if preempted && p.preempted == nil {
		p.preempted = make(map[string]struct{})
	}
	for k, ch := range p.pending {
		if preempted {
			p.preempted[k] = struct{}{}
		}
		ch <- rpcEnvelope{Error: &rpcError{Code: -32000, Message: err.Error()}, synthetic: true}
		delete(p.pending, k)
	}
}
