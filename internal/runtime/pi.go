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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/store"
)

// PiOptions configures the Pi (`pi --mode rpc`) runtime.
type PiOptions struct {
	Command      string // defaults to "pi"
	Args         []string
	MaxIdleProcs func() int
	IdleTimeout  func() time.Duration
	// MaxWarmProcs bounds pre-spawned warm processes — a total cap across all
	// spawn-arg fingerprints (workspace + tool mode + system prompt) for this
	// runtime — so the next EnsureSession skips exec. Warm procs run no model
	// inference and no tools; they are reaped after IdleTimeout and on
	// Shutdown. Nil or negative disables warm-up (0 warm procs).
	MaxWarmProcs func() int
}

// PiRuntime drives a long-lived `pi --mode rpc` subprocess per session.
//
// Pi has no built-in approval/permission channel, so agent.Mode is mapped to
// a startup `--tools` allowlist instead of runtime permission prompts:
//   - "plan":         read-only tools only (read, grep, find, ls)
//   - "accept-edits": file editing without shell (read, write, edit, grep, find, ls)
//   - "auto"/other:   pi default toolset (includes bash) with no per-action gate
//
// The mapping is fixed at process spawn; a mode change respawns the process
// and resumes the persisted pi session via `--session`.
type PiRuntime struct {
	opts PiOptions

	mu       sync.Mutex
	sessions map[string]*piSession

	// warm holds pre-spawned, session-less processes keyed by spawn-arg
	// fingerprint. Pi bakes --tools/--append-system-prompt/--session into
	// argv at exec time, so a warm proc only serves an EnsureSession whose
	// (workspace, mode, initPrompt) match exactly; session resumes always
	// spawn fresh because they require --session.
	warm       map[string][]*piWarmProc
	warmCount  int
	shutdown   bool
	lifeCtx    context.Context
	lifeCancel context.CancelFunc

	coAuthor coAuthorHookManager

	summaryProbe cliCapabilityProbe
}

// piWarmProc is an exec'd pi process awaiting its first session.
type piWarmProc struct {
	proc *piProc
	stop *time.Timer
}

type piSession struct {
	sessionKey  string // persisted pi session file path (or session id fallback); also the map key
	piSessionID string
	agent       store.Agent
	thread      store.Thread
	initPrompt  string
	mode        string
	model       string // last model reported by pi get_state for this session

	proc     *piProc
	idle     bool
	lastUsed time.Time
	idleStop *time.Timer
}

type piProc struct {
	cmd    *exec.Cmd
	pgid   int
	stdin  io.WriteCloser
	done   chan struct{}
	nextID atomic.Int64

	writeMu sync.Mutex
	pendMu  sync.Mutex
	pending map[string]chan piResponse

	turnMu     sync.Mutex
	activeTurn *piTurn

	// stderr is a rolling tail fed by cmd.Stderr; waitErr is the cmd.Wait
	// result, written before done closes so readers that observed done
	// always see it.
	stderr  *tailBuffer
	waitErr error
}

type piResponse struct {
	Command string          `json:"command"`
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data"`
	Error   string          `json:"error"`
}

type piTurn struct {
	onEvent func(Event)

	mu            sync.Mutex
	text          strings.Builder
	needSep       bool
	deltaSeen     map[int]bool
	toolLabels    map[string]string
	settled       chan struct{}
	settledOnce   sync.Once
	pendingSettle *time.Timer
	aborted       bool
	// cancelAbort records that the runtime's session Cancel() targeted
	// this turn's abort: explicit evidence the stop was requested even
	// when the turn context itself was never cancelled.
	cancelAbort bool
	usage       string
	authErr     string
	turnErr     string
}

// reply returns the accumulated assistant text. Callers must not hold t.mu.
func (t *piTurn) reply() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(t.text.String())
}

func (t *piTurn) wasAborted() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.aborted
}

func (t *piTurn) cancelAbortRequested() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cancelAbort
}

func (t *piTurn) usageText() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.usage
}

func (t *piTurn) authError() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.authErr
}

func (t *piTurn) turnError() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.turnErr
}

func NewPiRuntime(opts PiOptions) *PiRuntime {
	if opts.Command == "" {
		opts.Command = "pi"
	}
	if len(opts.Args) == 0 {
		opts.Args = []string{"--mode", "rpc"}
	}
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	return &PiRuntime{
		opts:       opts,
		sessions:   make(map[string]*piSession),
		warm:       make(map[string][]*piWarmProc),
		lifeCtx:    lifeCtx,
		lifeCancel: lifeCancel,
	}
}

func (r *PiRuntime) maxIdle() int {
	if r.opts.MaxIdleProcs != nil {
		if n := r.opts.MaxIdleProcs(); n >= 0 {
			return n
		}
	}
	return 1
}

func (r *PiRuntime) idleTimeout() time.Duration {
	if r.opts.IdleTimeout != nil {
		if d := r.opts.IdleTimeout(); d > 0 {
			return d
		}
	}
	return 10 * time.Minute
}

func (r *PiRuntime) maxWarm() int {
	if r.opts.MaxWarmProcs != nil {
		if n := r.opts.MaxWarmProcs(); n >= 0 {
			return n
		}
	}
	return 0
}

// piWarmKey fingerprints the spawn arguments a warm process is created with:
// workspace dir, tool allowlist mode, and appended system prompt. Resume
// keys are excluded — warm procs never carry --session.
func piWarmKey(wsPath, mode, initPrompt string) string {
	return wsPath + "\x1f" + mode + "\x1f" + initPrompt
}

func (r *PiRuntime) takeWarmProc(key string) *piProc {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		q := r.warm[key]
		if len(q) == 0 {
			return nil
		}
		w := q[0]
		r.warm[key] = q[1:]
		r.warmCount--
		if len(r.warm[key]) == 0 {
			delete(r.warm, key)
		}
		if w.stop != nil {
			w.stop.Stop()
		}
		if w.proc.isDead() {
			continue
		}
		return w.proc
	}
}

// topUpWarm asynchronously keeps one warm process ready for the given spawn
// arguments after a session creates its process. Bounded by MaxWarmProcs;
// procs idle longer than IdleTimeout are reaped, Shutdown cancels spawns.
func (r *PiRuntime) topUpWarm(wsPath, mode, initPrompt string) {
	key := piWarmKey(wsPath, mode, initPrompt)
	r.mu.Lock()
	if r.shutdown || r.warmCount >= r.maxWarm() {
		r.mu.Unlock()
		return
	}
	r.warmCount++
	r.mu.Unlock()

	proc, err := r.startProc(r.lifeCtx, wsPath, mode, "", initPrompt)
	if err != nil {
		r.mu.Lock()
		r.warmCount--
		r.mu.Unlock()
		return
	}

	r.mu.Lock()
	if r.shutdown {
		r.mu.Unlock()
		r.closeProc(proc)
		return
	}
	w := &piWarmProc{proc: proc}
	w.stop = time.AfterFunc(r.idleTimeout(), func() { r.expireWarmProc(key, w) })
	r.warm[key] = append(r.warm[key], w)
	r.mu.Unlock()
}

func (r *PiRuntime) expireWarmProc(key string, w *piWarmProc) {
	r.mu.Lock()
	q := r.warm[key]
	found := false
	for i, x := range q {
		if x == w {
			r.warm[key] = append(q[:i], q[i+1:]...)
			r.warmCount--
			found = true
			break
		}
	}
	if len(r.warm[key]) == 0 {
		delete(r.warm, key)
	}
	r.mu.Unlock()
	// Only close when this callback actually reclaimed the entry; a warm
	// proc already consumed by EnsureSession is live session state.
	if found {
		r.closeProc(w.proc)
	}
}

// piModeFor maps the logical agent mode (plus the per-thread bypass flag) to
// the tool allowlist enforced through `pi --tools`. Pi cannot ask for
// per-action approval, so restricted modes must exclude powerful tools
// entirely rather than silently widening permissions.
func piModeFor(mode string, bypass bool) string {
	// Never escalate a read-only plan agent even when thread bypass is enabled.
	if strings.TrimSpace(mode) == "plan" {
		return "plan"
	}
	if bypass {
		return "auto"
	}
	switch strings.TrimSpace(mode) {
	case "plan":
		return "plan"
	case "accept-edits":
		return "accept-edits"
	default:
		return "auto"
	}
}

func piToolsArg(mode string) string {
	switch mode {
	case "plan":
		return "read,grep,find,ls"
	case "accept-edits":
		return "read,write,edit,grep,find,ls"
	default:
		return ""
	}
}

// piModelKey joins a pi provider and model id into the composite
// "provider/modelId" form accepted by --model and set_model.
func piModelKey(provider, id string) string {
	provider = strings.TrimSpace(provider)
	id = strings.TrimSpace(id)
	if provider == "" || id == "" {
		return id
	}
	return provider + "/" + id
}

func splitPiModel(id string) (provider, modelID string) {
	id = strings.TrimSpace(id)
	if i := strings.Index(id, "/"); i > 0 {
		return id[:i], id[i+1:]
	}
	return "", id
}

func (r *PiRuntime) EnsureSession(ctx context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	r.coAuthor.sync(ctx)
	mode := piModeFor(agent.Mode, false)
	proc := r.takeWarmProc(piWarmKey(thread.WorkspacePath, mode, initPrompt))
	if proc == nil {
		var err error
		proc, err = r.spawnProc(ctx, thread.WorkspacePath, mode, "", initPrompt)
		if err != nil {
			return "", err
		}
	} else {
		// A warm proc becoming a session proc counts against the idle
		// budget just like a fresh spawn would.
		r.evictIdleProcs()
	}
	state, err := r.readState(ctx, proc)
	if err != nil {
		r.closeProc(proc)
		return "", err
	}
	key := state.sessionKey()
	if key == "" {
		r.closeProc(proc)
		return "", errors.New("pi did not report a session id or session file")
	}

	r.applyModelAndEffort(ctx, proc, agent)
	model := r.currentModel(ctx, proc)

	sess := &piSession{
		sessionKey:  key,
		piSessionID: state.SessionID,
		agent:       agent,
		thread:      thread,
		initPrompt:  initPrompt,
		mode:        piModeFor(agent.Mode, false),
		model:       model,
		proc:        proc,
		idle:        true,
		lastUsed:    time.Now(),
	}
	r.mu.Lock()
	r.sessions[key] = sess
	r.scheduleIdleLocked(sess)
	r.mu.Unlock()
	go r.topUpWarm(thread.WorkspacePath, mode, initPrompt)
	return key, nil
}

func (r *PiRuntime) ResumeSession(ctx context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	r.coAuthor.sync(ctx)
	r.mu.Lock()
	sess, ok := r.sessions[sessionID]
	if ok && sess.proc != nil && !sess.proc.isDead() {
		if sess.idleStop != nil {
			sess.idleStop.Stop()
		}
		sess.agent = agent
		sess.thread = thread
		if initPrompt != "" {
			sess.initPrompt = initPrompt
		}
		sess.idle = false
		proc := sess.proc
		r.mu.Unlock()
		r.applyModelAndEffort(ctx, proc, agent)
		if m := r.currentModel(ctx, proc); m != "" {
			r.mu.Lock()
			if cur, ok := r.sessions[sessionID]; ok {
				cur.model = m
			}
			r.mu.Unlock()
		}
		return sessionID, nil
	}
	r.mu.Unlock()

	// Process evicted or daemon restarted: spawn a fresh proc resumed on the
	// persisted pi session, then verify pi actually attached to it.
	proc, err := r.spawnProc(ctx, thread.WorkspacePath, piModeFor(agent.Mode, false), sessionID, initPrompt)
	if err != nil {
		return "", err
	}
	state, err := r.readState(ctx, proc)
	if err != nil || !state.matches(sessionID) {
		r.closeProc(proc)
		if err != nil {
			return "", err
		}
		return "", fmt.Errorf("pi session %s is not resumable", sessionID)
	}
	r.applyModelAndEffort(ctx, proc, agent)
	model := r.currentModel(ctx, proc)

	newSess := &piSession{
		sessionKey:  sessionID,
		piSessionID: state.SessionID,
		agent:       agent,
		thread:      thread,
		initPrompt:  initPrompt,
		mode:        piModeFor(agent.Mode, false),
		model:       model,
		proc:        proc,
		idle:        true,
		lastUsed:    time.Now(),
	}
	r.mu.Lock()
	r.sessions[sessionID] = newSess
	r.scheduleIdleLocked(newSess)
	r.mu.Unlock()
	// The respawned proc carries --session and cannot serve future
	// EnsureSession calls, but a fresh warm proc for the same spawn args
	// can — top up so the next new-session path skips exec.
	go r.topUpWarm(thread.WorkspacePath, piModeFor(agent.Mode, false), initPrompt)
	return sessionID, nil
}

type piState struct {
	SessionID     string `json:"sessionId"`
	SessionFile   string `json:"sessionFile"`
	ThinkingLevel string `json:"thinkingLevel"`
	IsStreaming   bool   `json:"isStreaming"`
	Model         struct {
		ID       string `json:"id"`
		Provider string `json:"provider"`
	} `json:"model"`
}

// modelKey renders the state's model in the composite "provider/modelId"
// form, or "" when pi did not disclose one.
func (s piState) modelKey() string {
	return piModelKey(s.Model.Provider, s.Model.ID)
}

func (s piState) sessionKey() string {
	if s.SessionFile != "" {
		return s.SessionFile
	}
	return s.SessionID
}

func (s piState) matches(key string) bool {
	if key == "" {
		return false
	}
	if s.SessionID == key || s.SessionFile == key {
		return true
	}
	// Compare cleaned absolute paths when the key is a file path.
	if strings.Contains(key, "/") {
		kf, _ := filepath.Abs(key)
		if sf, err := filepath.Abs(s.SessionFile); err == nil && filepath.Clean(kf) == filepath.Clean(sf) {
			return true
		}
	}
	return false
}

func (r *PiRuntime) readState(ctx context.Context, proc *piProc) (piState, error) {
	raw, err := proc.call(ctx, "get_state", nil)
	if err != nil {
		return piState{}, err
	}
	var st piState
	if err := json.Unmarshal(raw, &st); err != nil {
		return piState{}, fmt.Errorf("parse pi get_state: %w", err)
	}
	return st, nil
}

// currentModel asks pi for the model currently selected in the session,
// returning "" when pi does not disclose one.
func (r *PiRuntime) currentModel(ctx context.Context, proc *piProc) string {
	state, err := r.readState(ctx, proc)
	if err != nil {
		return ""
	}
	return state.modelKey()
}

func (r *PiRuntime) applyModelAndEffort(ctx context.Context, proc *piProc, agent store.Agent) {
	if agent.Model != "" {
		provider, modelID := splitPiModel(agent.Model)
		fields := map[string]any{"modelId": modelID}
		if provider != "" {
			fields["provider"] = provider
		}
		_, _ = proc.call(ctx, "set_model", fields)
	}
	if agent.Effort != "" {
		_, _ = proc.call(ctx, "set_thinking_level", map[string]any{
			"level": agent.Effort,
		})
	}
}

func (r *PiRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event)) (string, error) {
	r.coAuthor.sync(ctx)
	r.mu.Lock()
	sess, ok := r.sessions[sessionID]
	if !ok {
		r.mu.Unlock()
		return "", fmt.Errorf("pi session %s not found", sessionID)
	}
	if sess.idleStop != nil {
		sess.idleStop.Stop()
		sess.idleStop = nil
	}
	sess.idle = false
	agent := sess.agent
	r.mu.Unlock()

	meta := TurnMetaFromContext(ctx)
	wantMode := piModeFor(agent.Mode, meta.IsBypass != nil && meta.IsBypass())
	needProc := false
	r.mu.Lock()
	if sess.proc == nil || sess.proc.isDead() || sess.mode != wantMode {
		needProc = true
	}
	r.mu.Unlock()
	if needProc {
		if err := r.respawnProc(ctx, sess, wantMode); err != nil {
			return "", err
		}
	}
	r.mu.Lock()
	proc := sess.proc
	r.mu.Unlock()
	if proc == nil {
		return "", fmt.Errorf("pi session %s has no running process", sessionID)
	}

	proc.turnMu.Lock()
	if proc.activeTurn != nil {
		proc.turnMu.Unlock()
		return "", fmt.Errorf("pi session %s already has an active turn", sessionID)
	}
	turn := &piTurn{
		onEvent:    onEvent,
		deltaSeen:  make(map[int]bool),
		toolLabels: make(map[string]string),
		settled:    make(chan struct{}),
	}
	proc.activeTurn = turn
	proc.turnMu.Unlock()

	defer func() {
		proc.turnMu.Lock()
		proc.activeTurn = nil
		proc.turnMu.Unlock()

		r.mu.Lock()
		if cur, exists := r.sessions[sessionID]; exists && cur.proc == proc && !proc.isDead() {
			cur.idle = true
			cur.lastUsed = time.Now()
			r.scheduleIdleLocked(cur)
		}
		r.mu.Unlock()
	}()

	// A context already done before dispatch proves the prompt RPC was
	// never written to the process: the turn deterministically never
	// started, so the cancel proof applies without any abort evidence.
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("%w: %w", ErrTurnStoppedByCancel, err)
	}

	resp, err := proc.call(ctx, "prompt", map[string]any{"message": prompt})
	if err != nil {
		if ctx.Err() != nil {
			killed := r.abortAndSettle(proc, turn)
			if reply, cerr, ok := piCanceledTurnResult(ctx, proc, turn, killed, onEvent); ok {
				return reply, cerr
			}
		}
		return "", err
	}
	var pres struct {
		Disposition string `json:"disposition"`
	}
	_ = json.Unmarshal(resp, &pres)
	if pres.Disposition == "handled" {
		if onEvent != nil {
			onEvent(Event{Kind: "notice", Text: "提示已被 Pi 扩展直接处理，未启动模型回合"})
		}
		return turn.reply(), nil
	}

	select {
	case <-turn.settled:
	case <-ctx.Done():
		killed := r.abortAndSettle(proc, turn)
		if reply, cerr, ok := piCanceledTurnResult(ctx, proc, turn, killed, onEvent); ok {
			return reply, cerr
		}
		return "", ctx.Err()
	case <-proc.done:
		if !turn.settledFired() {
			return "", piProcExitError(proc, turn)
		}
		// The turn reached its terminal event before the process exited;
		// fall through and report the settled outcome — a late process
		// exit must not mask a turn that already finished.
	}

	return piSettledResult(turn, ctx.Err(), onEvent)
}

// piSettledResult evaluates a turn that reached its terminal event. The
// turn's own settled/aborted state decides the verdict: a real abort
// requested by the turn's cancel path carries the ErrTurnStoppedByCancel
// proof, an abort without any cancel evidence stays a plain failure, and
// a normally settled turn reports its reply even when the caller's
// context died during teardown — a late ctx.Err() must not override a
// completed turn.
func piSettledResult(turn *piTurn, ctxErr error, onEvent func(Event)) (string, error) {
	if turn.wasAborted() {
		if ctxErr != nil {
			return "", fmt.Errorf("%w: %w: pi turn aborted", ErrTurnStoppedByCancel, ctxErr)
		}
		if turn.cancelAbortRequested() {
			return "", fmt.Errorf("%w: pi turn aborted", ErrTurnStoppedByCancel)
		}
		return "", errors.New("pi turn aborted")
	}
	if authErr := turn.authError(); authErr != "" {
		return "", fmt.Errorf("%w: %s", ErrAuthRequired, authErr)
	}
	if turnErr := turn.turnError(); turnErr != "" {
		return "", fmt.Errorf("pi turn failed: %s", turnErr)
	}
	if usage := turn.usageText(); usage != "" && onEvent != nil {
		onEvent(Event{Kind: "usage", Text: usage})
	}
	return turn.reply(), nil
}

// piCanceledTurnResult classifies the turn after its context was
// cancelled and the abort/kill cleanup ran. It returns ok=true with a
// definitive verdict whenever the evidence is sufficient: the turn's own
// settled/aborted terminal events, a normally completed reply, or a
// process exit caused by the cancel teardown signal. ok=false means
// nothing definitive was observed — callers keep the ambiguous context
// error rather than claiming the cancel succeeded.
func piCanceledTurnResult(ctx context.Context, proc *piProc, turn *piTurn, killed bool, onEvent func(Event)) (reply string, err error, ok bool) {
	if turn.settledFired() {
		reply, err := piSettledResult(turn, ctx.Err(), onEvent)
		return reply, err, true
	}
	if proc.isDead() {
		if killed && killedByCancelSignal(proc.waitErr) {
			return "", fmt.Errorf("%w: %w: pi process %v", ErrTurnStoppedByCancel, ctx.Err(), proc.waitErr), true
		}
		return "", piProcExitError(proc, turn), true
	}
	return "", nil, false
}

// abortAndSettle asks pi to abort the active run, waits briefly for
// agent_settled, and escalates to SIGKILL on the process group if the turn
// does not settle in time. It reports whether the kill escalation ran and
// waits for the process exit to be observed, so callers can distinguish a
// proven cancel stop from an ambiguous one.
func (r *PiRuntime) abortAndSettle(proc *piProc, turn *piTurn) (killed bool) {
	abortCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, _ = proc.call(abortCtx, "abort", nil)
	cancel()
	select {
	case <-turn.settled:
	case <-time.After(2 * time.Second):
	case <-proc.done:
	}
	if turn.settledFired() {
		return false
	}
	killProcessGroup(proc.pgid, proc.done)
	select {
	case <-proc.done:
	case <-time.After(2 * time.Second):
	}
	return true
}

func (t *piTurn) settledFired() bool {
	select {
	case <-t.settled:
		return true
	default:
		return false
	}
}

func (r *PiRuntime) respawnProc(ctx context.Context, sess *piSession, mode string) error {
	r.mu.Lock()
	old := sess.proc
	wsPath := sess.thread.WorkspacePath
	sessionKey := sess.sessionKey
	agent := sess.agent
	initPrompt := sess.initPrompt
	sess.proc = nil
	sess.mode = mode
	r.mu.Unlock()
	if old != nil {
		r.closeProc(old)
	}

	proc, err := r.spawnProc(ctx, wsPath, mode, sessionKey, initPrompt)
	if err != nil {
		return err
	}
	state, err := r.readState(ctx, proc)
	if err != nil || !state.matches(sessionKey) {
		r.closeProc(proc)
		if err != nil {
			return err
		}
		return fmt.Errorf("pi session %s is not resumable", sessionKey)
	}
	r.mu.Lock()
	sess.proc = proc
	sess.piSessionID = state.SessionID
	r.mu.Unlock()
	r.applyModelAndEffort(ctx, proc, agent)
	if m := r.currentModel(ctx, proc); m != "" {
		r.mu.Lock()
		if cur, ok := r.sessions[sessionKey]; ok {
			cur.model = m
		}
		r.mu.Unlock()
	}
	return nil
}

func (r *PiRuntime) Cancel(sessionID string) error {
	r.mu.Lock()
	sess, ok := r.sessions[sessionID]
	if !ok {
		r.mu.Unlock()
		return nil
	}
	if sess.idleStop != nil {
		sess.idleStop.Stop()
		sess.idleStop = nil
	}
	proc := sess.proc
	r.mu.Unlock()

	if proc != nil && !proc.isDead() {
		// Mark the active turn before sending abort so a settled-aborted
		// outcome is attributable to this session cancel even when the
		// turn's own context was never cancelled.
		proc.turnMu.Lock()
		turn := proc.activeTurn
		proc.turnMu.Unlock()
		if turn != nil {
			turn.mu.Lock()
			turn.cancelAbort = true
			turn.mu.Unlock()
		}
		// Best-effort graceful abort; RunTurn's ctx path also sends abort and
		// escalates to SIGKILL if the turn does not settle.
		go func() {
			cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = proc.call(cctx, "abort", nil)
		}()
	}
	return nil
}

// ConfirmedModel reports the model pi last reported for the session via
// get_state, or "" when pi never disclosed one.
func (r *PiRuntime) ConfirmedModel(sessionID string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if sess, ok := r.sessions[sessionID]; ok {
		return sess.model
	}
	return ""
}

// Shutdown closes all pi subprocesses cleanly.
func (r *PiRuntime) Shutdown() {
	r.mu.Lock()
	r.shutdown = true
	var procs []*piProc
	for _, s := range r.sessions {
		if s.idleStop != nil {
			s.idleStop.Stop()
			s.idleStop = nil
		}
		if s.proc != nil {
			procs = append(procs, s.proc)
			s.proc = nil
		}
	}
	for _, q := range r.warm {
		for _, w := range q {
			if w.stop != nil {
				w.stop.Stop()
			}
			procs = append(procs, w.proc)
		}
	}
	r.warm = make(map[string][]*piWarmProc)
	r.warmCount = 0
	r.mu.Unlock()
	r.lifeCancel()
	for _, p := range procs {
		r.closeProc(p)
	}
	r.coAuthor.close()
}

func (r *PiRuntime) scheduleIdleLocked(sess *piSession) {
	if sess.idleStop != nil {
		sess.idleStop.Stop()
	}
	timeout := r.idleTimeout()
	sess.idleStop = time.AfterFunc(timeout, func() {
		r.mu.Lock()
		cur, ok := r.sessions[sess.sessionKey]
		if !ok || !cur.idle || cur.proc == nil {
			r.mu.Unlock()
			return
		}
		proc := cur.proc
		cur.proc = nil
		cur.idle = false
		r.mu.Unlock()
		r.closeProc(proc)
	})
}

func (r *PiRuntime) evictIdleIfNeededLocked() []*piProc {
	maxIdle := r.maxIdle()
	var idleList []*piSession
	for _, s := range r.sessions {
		if s.idle && s.proc != nil && !s.proc.isDead() {
			idleList = append(idleList, s)
		}
	}
	var toClose []*piProc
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
func (r *PiRuntime) evictIdleProcs() {
	r.mu.Lock()
	evict := r.evictIdleIfNeededLocked()
	r.mu.Unlock()
	for _, p := range evict {
		r.closeProc(p)
	}
}

func (r *PiRuntime) spawnProc(ctx context.Context, wsPath, mode, resumeKey, initPrompt string) (*piProc, error) {
	r.evictIdleProcs()
	return r.startProc(ctx, wsPath, mode, resumeKey, initPrompt)
}

// startProc execs a pi process without touching session idle accounting;
// used by both spawnProc and warm-process top-up.
func (r *PiRuntime) startProc(ctx context.Context, wsPath, mode, resumeKey, initPrompt string) (*piProc, error) {
	args := append([]string(nil), r.opts.Args...)
	if tl := piToolsArg(mode); tl != "" {
		args = append(args, "--tools", tl)
	}
	if strings.TrimSpace(initPrompt) != "" {
		args = append(args, "--append-system-prompt", initPrompt)
	}
	if resumeKey != "" {
		args = append(args, "--session", resumeKey)
	}

	cmd := exec.Command(r.opts.Command, args...)
	if wsPath != "" {
		cmd.Dir = wsPath
	}
	cmd.Env = r.coAuthor.envForResident(ctx, os.Environ())
	setProcGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderrTail := newTailBuffer(procStderrTailBytes)
	cmd.Stderr = stderrTail
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", r.opts.Command, err)
	}

	proc := &piProc{
		cmd:     cmd,
		pgid:    cmd.Process.Pid,
		stdin:   stdin,
		done:    make(chan struct{}),
		pending: make(map[string]chan piResponse),
		stderr:  stderrTail,
	}
	tuneChildOOMScore(cmd.Process.Pid, 500)

	go r.readLoop(proc, stdout)
	go func() {
		waitErr := cmd.Wait()
		proc.waitErr = waitErr
		close(proc.done)
		proc.failAllPending(exitError("pi process", waitErr, proc.stderrTail()))
	}()
	return proc, nil
}

func (p *piProc) isDead() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *piProc) stderrTail() string {
	if p.stderr == nil {
		return ""
	}
	return strings.TrimSpace(p.stderr.String())
}

func (r *PiRuntime) closeProc(p *piProc) {
	if p == nil || p.isDead() {
		return
	}
	// Orderly shutdown: closing stdin lets pi finish pending work and exit.
	_ = p.stdin.Close()
	select {
	case <-p.done:
		return
	case <-time.After(1500 * time.Millisecond):
		killProcessGroup(p.pgid, p.done)
	}
}

func (r *PiRuntime) readLoop(p *piProc, rd io.Reader) {
	sc := bufio.NewScanner(rd)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var head struct {
			Type string `json:"type"`
			ID   string `json:"id"`
		}
		if err := json.Unmarshal([]byte(line), &head); err != nil {
			continue
		}
		switch head.Type {
		case "response":
			if head.ID == "" {
				continue
			}
			var resp piResponse
			if err := json.Unmarshal([]byte(line), &resp); err != nil {
				continue
			}
			p.pendMu.Lock()
			ch := p.pending[head.ID]
			delete(p.pending, head.ID)
			p.pendMu.Unlock()
			if ch != nil {
				ch <- resp
			}
		case "extension_ui_request":
			r.handleExtensionUI(p, []byte(line))
		default:
			r.handleSessionEvent(p, []byte(line))
		}
	}
}

// handleExtensionUI answers Pi extension dialogs with cancellation so a
// permission-gate style extension fails closed instead of hanging the turn.
// Fire-and-forget methods (notify/setStatus/setWidget/setTitle/set_editor_text)
// are ignored.
func (r *PiRuntime) handleExtensionUI(p *piProc, raw []byte) {
	var req struct {
		ID     string `json:"id"`
		Method string `json:"method"`
	}
	if err := json.Unmarshal(raw, &req); err != nil || req.ID == "" {
		return
	}
	switch req.Method {
	case "select", "confirm", "input", "editor":
		resp, _ := json.Marshal(map[string]any{
			"type":      "extension_ui_response",
			"id":        req.ID,
			"cancelled": true,
		})
		p.writeMu.Lock()
		_, _ = p.stdin.Write(append(resp, '\n'))
		p.writeMu.Unlock()
	}
}

func (r *PiRuntime) handleSessionEvent(p *piProc, raw []byte) {
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return
	}

	p.turnMu.Lock()
	turn := p.activeTurn
	p.turnMu.Unlock()
	if turn == nil {
		return
	}

	// pi <= 0.74.x has no agent_settled event: agent_end ends one low-level
	// run, but auto-retry/compaction may continue it. Arm a short pending
	// settle that any continuation event cancels; newer versions emit
	// agent_settled which settles immediately. Continuation also clears a
	// previous attempt's terminal error, which auto-retry supersedes.
	switch head.Type {
	case "agent_start", "turn_start", "auto_retry_start", "compaction_start":
		turn.mu.Lock()
		turn.turnErr = ""
		turn.authErr = ""
		turn.mu.Unlock()
		turn.cancelPendingSettle()
	}

	switch head.Type {
	case "message_start":
		var ev struct {
			Message struct {
				Role string `json:"role"`
			} `json:"message"`
		}
		if json.Unmarshal(raw, &ev) == nil && ev.Message.Role == "assistant" {
			turn.mu.Lock()
			if turn.text.Len() > 0 {
				turn.needSep = true
			}
			turn.deltaSeen = make(map[int]bool)
			turn.mu.Unlock()
		}

	case "message_update":
		var ev struct {
			Usage json.RawMessage `json:"usage"`
			AEM   struct {
				Type         string          `json:"type"`
				ContentIndex int             `json:"contentIndex"`
				Delta        string          `json:"delta"`
				Content      string          `json:"content"`
				Reason       string          `json:"reason"`
				Error        json.RawMessage `json:"error"`
			} `json:"assistantMessageEvent"`
		}
		if json.Unmarshal(raw, &ev) != nil {
			return
		}
		turn.mu.Lock()
		if len(ev.Usage) > 0 && string(ev.Usage) != "null" {
			turn.usage = string(ev.Usage)
		}
		switch ev.AEM.Type {
		case "text_delta":
			if ev.AEM.Delta == "" {
				turn.mu.Unlock()
				return
			}
			turn.deltaSeen[ev.AEM.ContentIndex] = true
			turn.appendText(ev.AEM.Delta)
			turn.mu.Unlock()
			if turn.onEvent != nil {
				turn.onEvent(Event{Kind: "text", Text: ev.AEM.Delta})
			}
		case "text_end":
			// Authoritative block content; only used when no deltas arrived.
			if !turn.deltaSeen[ev.AEM.ContentIndex] && ev.AEM.Content != "" {
				turn.appendText(ev.AEM.Content)
				turn.mu.Unlock()
				if turn.onEvent != nil {
					turn.onEvent(Event{Kind: "text", Text: ev.AEM.Content})
				}
			} else {
				turn.mu.Unlock()
			}
		case "error":
			errText := extractPiErrorMessage(ev.AEM.Error)
			if isAuthErrorText(errText) || isAuthErrorText(ev.AEM.Reason) {
				if turn.authErr == "" {
					turn.authErr = errText
				}
				if turn.authErr == "" {
					turn.authErr = ev.AEM.Reason
				}
			}
			turn.mu.Unlock()
			if msg := errText; msg != "" && turn.onEvent != nil {
				turn.onEvent(Event{Kind: "notice", Text: "模型流错误: " + truncateRunes(msg, 200)})
			}
		default:
			turn.mu.Unlock()
		}

	case "message_end":
		// Authoritative final message: surface terminal error stop reasons
		// that produced no streaming error event.
		var ev struct {
			Message struct {
				Role         string          `json:"role"`
				StopReason   string          `json:"stopReason"`
				ErrorMessage json.RawMessage `json:"errorMessage"`
			} `json:"message"`
		}
		if json.Unmarshal(raw, &ev) != nil || ev.Message.Role != "assistant" {
			return
		}
		if ev.Message.StopReason == "aborted" {
			turn.mu.Lock()
			turn.aborted = true
			turn.mu.Unlock()
			return
		}
		if ev.Message.StopReason != "error" {
			return
		}
		msg := extractPiErrorMessage(ev.Message.ErrorMessage)
		if msg == "" {
			msg = "unknown model error"
		}
		turn.mu.Lock()
		turn.turnErr = msg
		if isAuthErrorText(msg) && turn.authErr == "" {
			turn.authErr = msg
		}
		turn.mu.Unlock()
		if turn.onEvent != nil {
			turn.onEvent(Event{Kind: "notice", Text: "模型回合失败: " + truncateRunes(msg, 200)})
		}

	case "tool_execution_start":
		var ev struct {
			ToolCallID string          `json:"toolCallId"`
			ToolName   string          `json:"toolName"`
			Args       json.RawMessage `json:"args"`
		}
		if json.Unmarshal(raw, &ev) != nil {
			return
		}
		label := piToolLabel(ev.ToolName, ev.Args)
		turn.mu.Lock()
		turn.toolLabels[ev.ToolCallID] = label
		turn.needSep = true
		turn.mu.Unlock()
		if turn.onEvent != nil {
			turn.onEvent(Event{Kind: "tool", Text: label})
		}

	case "tool_execution_end":
		var ev struct {
			ToolCallID string `json:"toolCallId"`
			ToolName   string `json:"toolName"`
			IsError    bool   `json:"isError"`
		}
		if json.Unmarshal(raw, &ev) != nil {
			return
		}
		turn.mu.Lock()
		label := turn.toolLabels[ev.ToolCallID]
		delete(turn.toolLabels, ev.ToolCallID)
		turn.mu.Unlock()
		if ev.IsError && turn.onEvent != nil {
			if label == "" {
				label = ev.ToolName
			}
			turn.onEvent(Event{Kind: "notice", Text: "工具执行失败: " + label})
		}

	case "auto_retry_start":
		var ev struct {
			Attempt    int    `json:"attempt"`
			MaxAttempt int    `json:"maxAttempts"`
			ErrorMsg   string `json:"errorMessage"`
		}
		if json.Unmarshal(raw, &ev) == nil && turn.onEvent != nil {
			turn.onEvent(Event{Kind: "notice", Text: fmt.Sprintf("模型请求失败，自动重试 (%d/%d)", ev.Attempt, ev.MaxAttempt)})
		}

	case "compaction_start":
		if turn.onEvent != nil {
			turn.onEvent(Event{Kind: "notice", Text: "上下文接近上限，正在压缩"})
		}

	case "agent_end":
		turn.armPendingSettle()

	case "agent_settled":
		var ev struct {
			Aborted bool `json:"aborted"`
		}
		_ = json.Unmarshal(raw, &ev)
		turn.mu.Lock()
		turn.aborted = turn.aborted || ev.Aborted
		turn.mu.Unlock()
		turn.settleNow()
	}
}

// settleGrace is how long agent_end waits for a possible auto-retry or
// compaction continuation before declaring the turn settled.
const settleGrace = 400 * time.Millisecond

func (t *piTurn) settleNow() {
	t.mu.Lock()
	if t.pendingSettle != nil {
		t.pendingSettle.Stop()
		t.pendingSettle = nil
	}
	t.mu.Unlock()
	t.settledOnce.Do(func() { close(t.settled) })
}

func (t *piTurn) armPendingSettle() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pendingSettle != nil {
		t.pendingSettle.Stop()
	}
	t.pendingSettle = time.AfterFunc(settleGrace, func() {
		t.settleNow()
	})
}

func (t *piTurn) cancelPendingSettle() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pendingSettle != nil {
		t.pendingSettle.Stop()
		t.pendingSettle = nil
	}
}

// extractPiErrorMessage normalizes the assistantMessageEvent.error payload,
// which may be a plain string, an object carrying errorMessage/message, or a
// string containing serialized JSON of either shape.
func extractPiErrorMessage(raw json.RawMessage) string {
	return extractPiErrorMessageDepth(raw, 0)
}

func extractPiErrorMessageDepth(raw json.RawMessage, depth int) string {
	if len(raw) == 0 || string(raw) == "null" || depth > 4 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		s = strings.TrimSpace(s)
		// Some providers embed a serialized JSON error object in the string.
		if strings.HasPrefix(s, "{") || strings.HasPrefix(s, "[") {
			if inner := extractPiErrorMessageDepth(json.RawMessage(s), depth+1); inner != "" {
				return inner
			}
		}
		return s
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err == nil {
		for _, k := range []string{"errorMessage", "message", "reason", "error"} {
			if v, ok := m[k]; ok {
				if msg := extractPiErrorMessageDepth(v, depth+1); msg != "" {
					return msg
				}
			}
		}
	}
	return truncateRunes(strings.TrimSpace(string(raw)), 200)
}

// appendText mutates the reply buffer; callers must hold t.mu.
func (t *piTurn) appendText(s string) {
	if s == "" {
		return
	}
	if t.needSep && t.text.Len() > 0 && !strings.HasPrefix(s, "\n") {
		t.text.WriteString("\n\n")
	}
	t.needSep = false
	t.text.WriteString(s)
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "..."
}

// piToolLabel renders a short human-readable label for a tool execution,
// preferring the most descriptive argument field.
func piToolLabel(toolName string, args json.RawMessage) string {
	name := strings.TrimSpace(toolName)
	if name == "" {
		name = "tool"
	}
	detail := ""
	if len(args) > 0 {
		var m map[string]any
		if err := json.Unmarshal(args, &m); err == nil {
			pick := func(keys ...string) string {
				for _, k := range keys {
					if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
						return strings.TrimSpace(v)
					}
				}
				return ""
			}
			detail = pick("command", "cmd", "CommandLine", "script", "file_path", "path", "target_file", "pattern", "query", "url", "directory", "dir")
		}
	}
	if detail != "" {
		if r := []rune(detail); len(r) > 64 {
			detail = string(r[:61]) + "..."
		}
		return name + ": " + detail
	}
	return name
}

func (p *piProc) call(ctx context.Context, cmdType string, fields map[string]any) (json.RawMessage, error) {
	id := fmt.Sprintf("req-%d", p.nextID.Add(1))
	ch := make(chan piResponse, 1)

	p.pendMu.Lock()
	if p.isDead() {
		p.pendMu.Unlock()
		return nil, errors.New("pi process is not running")
	}
	p.pending[id] = ch
	p.pendMu.Unlock()

	rec := map[string]any{"id": id, "type": cmdType}
	for k, v := range fields {
		rec[k] = v
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	p.writeMu.Lock()
	_, wErr := p.stdin.Write(append(b, '\n'))
	p.writeMu.Unlock()
	if wErr != nil {
		p.pendMu.Lock()
		delete(p.pending, id)
		p.pendMu.Unlock()
		if p.isDead() {
			return nil, exitError("pi process", p.waitErr, p.stderrTail())
		}
		return nil, wErr
	}

	select {
	case <-ctx.Done():
		p.pendMu.Lock()
		delete(p.pending, id)
		p.pendMu.Unlock()
		return nil, ctx.Err()
	case resp := <-ch:
		if !resp.Success {
			msg := strings.TrimSpace(resp.Error)
			if msg == "" {
				msg = "command failed"
			}
			if isAuthErrorText(msg) {
				return nil, fmt.Errorf("%w: %s", ErrAuthRequired, msg)
			}
			return nil, fmt.Errorf("pi %s failed: %s", resp.Command, msg)
		}
		return resp.Data, nil
	case <-p.done:
		p.pendMu.Lock()
		delete(p.pending, id)
		p.pendMu.Unlock()
		return nil, exitError("pi process", p.waitErr, p.stderrTail())
	}
}

// piProcExitError builds the RunTurn error for a process that died mid-turn:
// the Wait exit status, any terminal turn error, and the stderr tail are
// combined, with auth classification preserved.
func piProcExitError(proc *piProc, turn *piTurn) error {
	turnErr := turn.turnError()
	authErr := turn.authError()
	detail := joinErrorDetails(proc.waitErrString(), turnErr, proc.stderrTail())
	if authErr != "" || piAuthErrorText(detail) {
		return procExitAuthError(detail, authErr)
	}
	return exitError("pi process", proc.waitErr, turnErr, proc.stderrTail())
}

func (p *piProc) waitErrString() string {
	if p.waitErr == nil {
		return ""
	}
	return p.waitErr.Error()
}

func (p *piProc) failAllPending(err error) {
	p.pendMu.Lock()
	defer p.pendMu.Unlock()
	for k, ch := range p.pending {
		ch <- piResponse{Command: "unknown", Success: false, Error: err.Error()}
		delete(p.pending, k)
	}
}
