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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/store"
)

// errClaudeShutdown is returned when a turn tries to (re)spawn a process
// after ClaudeRuntime.Shutdown.
var errClaudeShutdown = errors.New("claude runtime is shut down")

// claudeStdoutDrainTimeout bounds how long RunTurn waits for the stdout
// reader to flush after the process exits. Normally the reader finishes in
// milliseconds; the bound only matters when a descendant inherited the
// pipe write end and keeps EOF from arriving.
const claudeStdoutDrainTimeout = 2 * time.Second

// claudeCancelDoneTimeout bounds the post-kill wait for cmd.Wait to
// report process exit before a cancelled turn may claim the explicit
// stop proof. closeProc already spends its own grace period trying to
// reap the process, so this only covers the SIGKILL-in-flight window.
const claudeCancelDoneTimeout = time.Second

// ClaudeOptions configures the resident Claude Code runtime.
type ClaudeOptions struct {
	Command string // defaults to "claude"
	// MaxIdleProcs bounds resident claude processes kept alive across turns;
	// IdleTimeout is how long an idle session process is kept before being
	// closed (the conversation stays resumable via --resume).
	MaxIdleProcs func() int
	IdleTimeout  func() time.Duration
}

// ClaudeRuntime drives one resident `claude -p --input-format stream-json
// --output-format stream-json --verbose` process per session.
//
// Resident-protocol evaluation (verified against claude 2.1.x): with
// --input-format stream-json the CLI accepts {"type":"user","message":...}
// JSONL on stdin and serves sequential turns on a single session_id — the
// same transport the official Agent SDK uses. Session continuity survives
// process restarts through --resume <session_id>, so idle eviction or
// cancellation never loses the conversation, and turns after the first skip
// process startup entirely. Permission semantics are unchanged:
// --permission-mode remains a startup flag identical to the previous
// per-turn invocation, and print mode never opens an interactive approval
// channel.
type ClaudeRuntime struct {
	opts ClaudeOptions
	seq  atomic.Int64

	mu       sync.Mutex
	sessions map[string]*claudeSess

	shutdown   bool
	lifeCtx    context.Context
	lifeCancel context.CancelFunc

	summaryProbe cliCapabilityProbe

	coAuthor coAuthorHookManager
}

type claudeSess struct {
	localID    string
	claudeID   string
	agent      store.Agent
	thread     store.Thread
	initPrompt string

	proc     *claudeProc
	idle     bool
	lastUsed time.Time
	idleStop *time.Timer
}

// claudeProc is a resident claude process. Turns are serialized through
// turnMu; the stdout reader dispatches parsed records to the registered
// turn sink until a "result" record ends the turn. done closes on real
// process exit; readerDone closes when stdout finishes flushing — the two
// are distinguished so a final result record is never mistaken for a
// crash.
type claudeProc struct {
	cmd        *exec.Cmd
	pgid       int
	stdin      io.WriteCloser
	stdout     *os.File // read end of the explicit stdout pipe; closed to force readerDone
	done       chan struct{}
	doneOnce   sync.Once
	readerDone chan struct{}
	writeMu    sync.Mutex
	turnMu     sync.Mutex

	// procKey fingerprints the spawn-defining session fields (effective
	// mode/model/effort/workspace); initPrompt records the system prompt the
	// proc was spawned with ("" when spawned via --resume, which never
	// receives --append-system-prompt). A mismatch on either forces a
	// respawn through --resume so permission/model changes take effect.
	procKey    string
	initPrompt string

	mu       sync.Mutex
	sink     chan claudeOutbound
	sinkDone chan struct{} // closed when the turn unregisters its sink
	lastSID  string
	// stderr is the rolling cmd.Stderr tail; waitErr is the cmd.Wait
	// result written before done closes, so readers that observed done
	// always see it.
	stderr  *tailBuffer
	waitErr error
}

// claudeOutbound is one parsed stdout record delivered to the active turn.
type claudeOutbound struct {
	sessionID string
	isResult  bool
	events    []Event
	usageJSON string
	errText   string
	isAuth    bool
}

func NewClaudeRuntime(opts ClaudeOptions) *ClaudeRuntime {
	if opts.Command == "" {
		opts.Command = "claude"
	}
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	return &ClaudeRuntime{
		opts:       opts,
		sessions:   make(map[string]*claudeSess),
		lifeCtx:    lifeCtx,
		lifeCancel: lifeCancel,
	}
}

func (c *ClaudeRuntime) maxIdle() int {
	if c.opts.MaxIdleProcs != nil {
		if n := c.opts.MaxIdleProcs(); n >= 0 {
			return n
		}
	}
	return 1
}

func (c *ClaudeRuntime) idleTimeout() time.Duration {
	if c.opts.IdleTimeout != nil {
		if d := c.opts.IdleTimeout(); d > 0 {
			return d
		}
	}
	return 10 * time.Minute
}

func (c *ClaudeRuntime) EnsureSession(ctx context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	c.coAuthor.sync(ctx)
	id := fmt.Sprintf("claude-pending-%d", c.seq.Add(1))
	c.mu.Lock()
	c.sessions[id] = &claudeSess{
		localID:    id,
		agent:      agent,
		thread:     thread,
		initPrompt: initPrompt,
	}
	c.mu.Unlock()
	return id, nil
}

func (c *ClaudeRuntime) ResumeSession(ctx context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	c.coAuthor.sync(ctx)
	c.mu.Lock()
	sess, ok := c.sessions[sessionID]
	if !ok {
		sess = &claudeSess{localID: sessionID, claudeID: sessionID}
		c.sessions[sessionID] = sess
	}
	if sess.idleStop != nil {
		sess.idleStop.Stop()
		sess.idleStop = nil
	}
	sess.agent = agent
	sess.thread = thread
	if initPrompt != "" {
		sess.initPrompt = initPrompt
	}
	sess.idle = false
	c.mu.Unlock()
	return sessionID, nil
}

func (c *ClaudeRuntime) BuildArgs(agent store.Agent, resumeID, initPrompt string) []string {
	args := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose"}

	switch agent.Mode {
	case "plan":
		args = append(args, "--permission-mode", "plan")
	case "auto":
		args = append(args, "--permission-mode", "bypassPermissions", "--allow-dangerously-skip-permissions")
	default: // accept-edits or fallback
		args = append(args, "--permission-mode", "acceptEdits")
	}

	if agent.Model != "" {
		args = append(args, "--model", agent.Model)
	}
	if agent.Effort != "" {
		args = append(args, "--effort", agent.Effort)
	}
	if resumeID != "" {
		args = append(args, "--resume", resumeID)
	} else if strings.TrimSpace(initPrompt) != "" {
		args = append(args, "--append-system-prompt", initPrompt)
	}
	return args
}

func (c *ClaudeRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event)) (string, error) {
	return c.runTurn(ctx, sessionID, prompt, onEvent, 2)
}

// runTurn executes one turn. A fresh resident process may be spawned when
// the previous one died before the prompt was written, and the prompt may
// be resent only when the stdin write provably delivered zero bytes — in
// both windows nothing reached the model, so resending cannot duplicate
// side effects. Once any part of the prompt may have been delivered, a
// missing result is reported as ErrOutcomeUnknown rather than replayed.
// attemptsLeft bounds those safe retries.
func (c *ClaudeRuntime) runTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event), attemptsLeft int) (string, error) {
	c.coAuthor.sync(ctx)
	c.mu.Lock()
	sess, ok := c.sessions[sessionID]
	c.mu.Unlock()
	if !ok {
		return "", fmt.Errorf("claude session %s not found", sessionID)
	}

	agent := sess.agent
	if agent.Mode != "plan" {
		if meta := TurnMetaFromContext(ctx); meta.IsBypass != nil && meta.IsBypass() {
			agent.Mode = "auto"
		}
	}

	// Reuse the resident proc while the spawn-defining fields match. The
	// init prompt only matters while the claude session id is unresolved —
	// once resolved, resumes never receive --append-system-prompt anyway.
	wantKey := claudeProcKey(agent, sess.thread.WorkspacePath)
	resumeID := sess.claudeID
	args := c.BuildArgs(agent, resumeID, sess.initPrompt)

	// Acquire a live proc and serialize the turn on it. A proc can die in
	// the window between the liveness check and turnMu acquisition — done
	// only closes when cmd.Wait returns, which lags stdout EOF — so the
	// check repeats under turnMu and a dead proc triggers a bounded
	// respawn instead of writing into a corpse.
	var proc *claudeProc
	for attempt := 0; ; attempt++ {
		c.mu.Lock()
		proc = sess.proc
		needSpawn := proc == nil || proc.isDead() || proc.stdoutClosed() ||
			proc.procKey != wantKey ||
			(sess.claudeID == "" && proc.initPrompt != sess.initPrompt)
		c.mu.Unlock()
		if needSpawn {
			if proc != nil {
				c.closeProc(proc)
			}
			var err error
			initUsed := ""
			if resumeID == "" {
				initUsed = sess.initPrompt
			}
			proc, err = c.spawnProc(ctx, sess, args, wantKey, initUsed)
			if err != nil {
				return "", err
			}
			c.mu.Lock()
			if c.shutdown {
				// Shutdown raced the spawn; don't leak the fresh process.
				c.mu.Unlock()
				c.closeProc(proc)
				return "", errClaudeShutdown
			}
			sess.proc = proc
			if sess.idleStop != nil {
				sess.idleStop.Stop()
				sess.idleStop = nil
			}
			sess.idle = false
			sess.lastUsed = time.Now()
			c.mu.Unlock()
		}

		proc.turnMu.Lock()
		if !proc.isDead() && !proc.stdoutClosed() {
			break
		}
		proc.turnMu.Unlock()
		c.closeProc(proc)
		c.mu.Lock()
		if sess.proc == proc {
			sess.proc = nil
		}
		c.mu.Unlock()
		if attempt >= 2 {
			return "", fmt.Errorf("claude process keeps dying during turn setup")
		}
	}
	defer proc.turnMu.Unlock()

	sink := make(chan claudeOutbound, 256)
	sinkDone := make(chan struct{})
	proc.mu.Lock()
	proc.sink = sink
	proc.sinkDone = sinkDone
	proc.mu.Unlock()
	defer func() {
		proc.mu.Lock()
		if proc.sink == sink {
			proc.sink = nil
			proc.sinkDone = nil
		}
		proc.mu.Unlock()
		// Unblock any reader still trying to deliver to this sink; the
		// channel close is the send-side cancellation, independent of
		// process liveness.
		close(sinkDone)
		// Unified idle bookkeeping: every turn exit — success, model or
		// auth error, broken stdin — leaves a live proc eligible for idle
		// reclaim instead of leaking it attached to the session forever.
		c.mu.Lock()
		if sess.proc == proc && !proc.isDead() {
			sess.idle = true
			sess.lastUsed = time.Now()
			c.scheduleIdleLocked(sess)
		}
		c.mu.Unlock()
	}()

	userMsg, _ := json.Marshal(map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": []map[string]any{{"type": "text", "text": prompt}},
		},
	})
	proc.writeMu.Lock()
	n, werr := proc.stdin.Write(append(userMsg, '\n'))
	proc.writeMu.Unlock()
	if werr != nil || n != len(userMsg)+1 {
		// The prompt was not fully delivered. Retry is only safe when the
		// write provably delivered zero bytes (broken pipe before any
		// byte reached the process); a partial or unconfirmed delivery
		// leaves the outcome unknowable — the process may already be
		// acting on it — so it must surface as outcome_unknown instead of
		// being replayed.
		c.closeProc(proc)
		c.mu.Lock()
		if sess.proc == proc {
			sess.proc = nil
		}
		c.mu.Unlock()
		if ctx.Err() != nil {
			// A zero-byte write means no part of the prompt ever
			// reached the process — across every retry attempt, since
			// only zero-byte failures are retried — so the turn
			// deterministically never started and may carry the
			// explicit stop proof. A partial write stays ambiguous.
			if n == 0 {
				return "", turnCancelProofErr(ctx)
			}
			return "", ctx.Err()
		}
		c.mu.Lock()
		shutdown := c.shutdown
		c.mu.Unlock()
		if shutdown {
			return "", errClaudeShutdown
		}
		if claudeStdinRetryable(n, werr) && attemptsLeft > 0 {
			return c.runTurn(ctx, sessionID, prompt, onEvent, attemptsLeft-1)
		}
		return "", fmt.Errorf("%w: claude stdin write incomplete (%d/%d bytes): %v",
			ErrOutcomeUnknown, n, len(userMsg)+1, werr)
	}

	var finalText string
	var usageJSON string
	var turnErrMsg string
	var authErrMsg string
	sidEmitted := sess.claudeID != ""
	handle := func(out claudeOutbound) bool {
		if out.sessionID != "" {
			c.mu.Lock()
			if sess.claudeID == "" {
				sess.claudeID = out.sessionID
				c.sessions[out.sessionID] = sess
			}
			c.mu.Unlock()
			if !sidEmitted {
				sidEmitted = true
				if onEvent != nil {
					onEvent(Event{Kind: "session_id", Text: out.sessionID})
				}
			}
		}
		if out.errText != "" {
			turnErrMsg = out.errText
			if out.isAuth {
				authErrMsg = out.errText
			}
		}
		for _, ev := range out.events {
			if ev.Kind == "text" && ev.Text != "" {
				finalText = ev.Text
			}
			if onEvent != nil {
				onEvent(ev)
			}
		}
		if out.usageJSON != "" {
			usageJSON = out.usageJSON
		}
		return out.isResult
	}
	// drainSink flushes records already delivered before output ended; the
	// reader sends every parsed line before closing readerDone, so a final
	// result sitting in the buffer is always harvested.
	drainSink := func() bool {
		for {
			select {
			case out := <-sink:
				if handle(out) {
					return true
				}
			default:
				return false
			}
		}
	}
	dropProc := func() {
		c.mu.Lock()
		if sess.proc == proc {
			sess.proc = nil
		}
		c.mu.Unlock()
	}

	for {
		select {
		case out := <-sink:
			if handle(out) {
				goto turnDone
			}
		case <-proc.readerDone:
			// stdout ended. Flush buffered records — a final result may
			// already sit in the sink — then retire the proc: with stdout
			// gone it cannot serve further turns even if this one completed.
			// The prompt was fully written, so a missing result means the
			// outcome is unknowable — never replay it.
			gotResult := drainSink()
			c.closeProc(proc)
			dropProc()
			if gotResult {
				goto turnDone
			}
			return "", claudeProcExitError(proc, "claude stdout closed before result", turnErrMsg, authErrMsg)
		case <-proc.done:
			// Real process exit races the reader's final flush. Keep
			// consuming the sink until the reader finishes so no trailing
			// record — including a final result — is lost. A descendant
			// may inherit the pipe write end and hold EOF open, so the
			// wait is bounded; on timeout the read deadline forces the
			// reader to finish.
			drainTimer := time.NewTimer(claudeStdoutDrainTimeout)
			gotResult := false
		drainLoop:
			for {
				select {
				case out := <-sink:
					if handle(out) {
						gotResult = true
						break drainLoop
					}
				case <-proc.readerDone:
					break drainLoop
				case <-drainTimer.C:
					_ = proc.stdout.SetReadDeadline(time.Now())
					select {
					case <-proc.readerDone:
					case <-time.After(500 * time.Millisecond):
					}
					break drainLoop
				case <-ctx.Done():
					drainTimer.Stop()
					c.closeProc(proc)
					dropProc()
					return "", ctx.Err()
				}
			}
			drainTimer.Stop()
			if !gotResult {
				gotResult = drainSink()
			}
			dropProc()
			if gotResult {
				goto turnDone
			}
			return "", claudeProcExitError(proc, "claude process exited before result", turnErrMsg, authErrMsg)
		case <-ctx.Done():
			// Match previous semantics: cancellation kills the process. The
			// conversation survives via --resume on the next turn.
			alive := !proc.isDead()
			c.closeProc(proc)
			dropProc()
			// Confirm the stop before claiming it: the process must have
			// been running when the cancel landed (a proc that already
			// exited on its own leaves the outcome ambiguous) and must
			// really be gone now. While waiting, keep draining the sink
			// so a result record flushed just before death is still
			// harvested — a completed turn keeps its normal reply rather
			// than being misreported as cancelled.
			flushTimer := time.NewTimer(claudeStdoutDrainTimeout)
			gotResult := false
		flushLoop:
			for {
				select {
				case out := <-sink:
					if handle(out) {
						gotResult = true
						break flushLoop
					}
				case <-proc.readerDone:
					break flushLoop
				case <-flushTimer.C:
					_ = proc.stdout.SetReadDeadline(time.Now())
					select {
					case <-proc.readerDone:
					case <-time.After(500 * time.Millisecond):
					}
					break flushLoop
				}
			}
			flushTimer.Stop()
			if !gotResult {
				gotResult = drainSink()
			}
			if gotResult {
				goto turnDone
			}
			if alive && proc.awaitDone(claudeCancelDoneTimeout) {
				return "", turnCancelProofErr(ctx)
			}
			return "", ctx.Err()
		}
	}

turnDone:
	if usageJSON != "" && onEvent != nil {
		onEvent(Event{Kind: "usage", Text: usageJSON})
	}
	if authErrMsg != "" {
		return "", fmt.Errorf("%w: %s", ErrAuthRequired, authErrMsg)
	}
	if turnErrMsg != "" {
		return "", fmt.Errorf("claude error: %s", turnErrMsg)
	}
	return strings.TrimSpace(finalText), nil
}

// claudeSummaryRequiredFlags are the `claude --help` capabilities the
// summarization path relies on. `--tools ""` removes the entire built-in
// tool surface (documented in --help), `--safe-mode` disables hooks,
// plugins, MCP servers, skills and CLAUDE.md while keeping normal auth,
// `--strict-mcp-config` ignores every MCP configuration source, and
// `--no-session-persistence` keeps the call from writing session files.
// A version missing any of these cannot prove tool-free summarization and
// must report SummaryAvailable() == false.
var claudeSummaryRequiredFlags = []string{
	"-p",
	"--print",
	"--output-format",
	"--tools",
	"--system-prompt",
	"--safe-mode",
	"--strict-mcp-config",
	"--no-session-persistence",
}

// claudeSummaryArgs builds the fully isolated one-shot `claude -p`
// invocation used for stateless summarization. It never reuses resident
// agent sessions or the workspace: a fresh temp dir is the cwd (no
// project settings, CLAUDE.md, or .claude state), the history payload
// travels on stdin, all built-in tools are disabled, MCP/plugins/hooks/
// skills/CLAUDE.md are off via --safe-mode + --strict-mcp-config, and no
// session is persisted. --system-prompt replaces the agent persona with
// the shared summarizeSystemPrompt.
func (c *ClaudeRuntime) claudeSummaryArgs(model string) []string {
	args := []string{
		"-p",
		"--output-format", "json",
		"--tools", "",
		"--safe-mode",
		"--strict-mcp-config",
		"--no-session-persistence",
		"--system-prompt", summarizeSystemPrompt,
	}
	if model != "" {
		args = append(args, "--model", model)
	}
	return args
}

// SummaryAvailable reports whether the installed claude CLI supports every
// isolation flag claudeSummaryArgs needs. The probe is a single cached
// `claude --help` invocation — no model call, no side effects.
func (c *ClaudeRuntime) SummaryAvailable() bool {
	return c.summaryProbe.check(c.opts.Command, []string{"--help"}, claudeSummaryRequiredFlags)
}

// SummarizeInputBudget reports the rune budget for one Summarize input.
func (c *ClaudeRuntime) SummarizeInputBudget() int {
	return SummarizeMaxInputRunes
}

// Summarize performs one stateless summarization through `claude -p` in a
// throwaway temp directory, reusing only the node's CLI login state. It
// is only reachable when SummaryAvailable confirms the CLI can disable
// its tool surface; otherwise it fails fast rather than silently
// degrading to a toold agent.
func (c *ClaudeRuntime) Summarize(ctx context.Context, model, input string, maxRunes int) (string, error) {
	if maxRunes <= 0 {
		maxRunes = summarizeDefaultMaxRunes
	}
	input, err := checkCLISummaryInput(input)
	if err != nil {
		return "", err
	}
	if !c.SummaryAvailable() {
		return "", fmt.Errorf("claude CLI %s cannot guarantee tool-free summarization", c.opts.Command)
	}

	ctx, cancel := context.WithTimeout(ctx, summarizeTimeout)
	defer cancel()

	dir, err := os.MkdirTemp("", "claude-summary-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)

	cmd := exec.Command(c.opts.Command, c.claudeSummaryArgs(model)...)
	cmd.Dir = dir
	cmd.Env = os.Environ()

	stdout, stderr, err := runCLISummaryCmd(ctx, cmd, input, summarizeCLIMaxStdout)
	if err != nil {
		// Non-zero exit: recover the failure from the captured stdout JSON
		// result record (is_error/result text) and the non-JSON stdout tail
		// when stderr is empty, keeping auth classification intact.
		_, _, _, _, errText, isAuth := parseClaudeStreamLineAll(strings.TrimSpace(string(stdout)))
		detail := joinErrorDetails(stderr, errText)
		if errText == "" {
			detail = joinErrorDetails(detail, nonJSONLinesTail(stdout))
		}
		authMsg := ""
		if isAuth {
			authMsg = errText
		}
		if isAuth || isAuthErrorText(detail) {
			return "", procExitAuthError(detail, authMsg)
		}
		return "", fmt.Errorf("summarize: %w%s", err, detailSuffix(detail))
	}

	// --output-format json emits exactly one result record; reuse the
	// stream parser so auth-error detection stays identical to RunTurn.
	_, typ, events, _, errText, isAuth := parseClaudeStreamLineAll(strings.TrimSpace(string(stdout)))
	if typ != "result" {
		return "", fmt.Errorf("summarize: unexpected claude output (type %q): %.200s", typ, stderr)
	}
	if isAuth {
		return "", fmt.Errorf("%w: %s", ErrAuthRequired, errText)
	}
	if errText != "" {
		return "", fmt.Errorf("claude error: %s", errText)
	}
	var finalText string
	for _, ev := range events {
		if ev.Kind == "text" && ev.Text != "" {
			finalText = ev.Text
		}
	}
	summary := strings.TrimSpace(finalText)
	if summary == "" {
		return "", errors.New("summarize: empty model response")
	}
	return boundSummaryRunes(summary, maxRunes), nil
}

// claudeStdinRetryable reports whether a failed stdin write provably
// delivered zero bytes — the only failure where resending the prompt
// cannot duplicate side effects. Any partial write (n>0) leaves the
// outcome unknowable.
func claudeStdinRetryable(n int, werr error) bool {
	return werr != nil && n == 0
}

// claudeProcKey fingerprints the session fields that change proc behavior:
// effective permission mode, model, effort, and workspace directory.
func claudeProcKey(agent store.Agent, wsPath string) string {
	return strings.Join([]string{agent.Mode, agent.Model, agent.Effort, wsPath}, "\x00")
}

// spawnProc execs a resident claude process.
func (c *ClaudeRuntime) spawnProc(ctx context.Context, sess *claudeSess, args []string, procKey, initPrompt string) (*claudeProc, error) {
	c.mu.Lock()
	if c.shutdown {
		c.mu.Unlock()
		return nil, errClaudeShutdown
	}
	evict := c.evictIdleIfNeededLocked()
	c.mu.Unlock()
	for _, p := range evict {
		c.closeProc(p)
	}

	cmd := exec.Command(c.opts.Command, args...)
	if sess.thread.WorkspacePath != "" {
		cmd.Dir = sess.thread.WorkspacePath
	}
	cmd.Env = c.coAuthor.envForResident(ctx, os.Environ())
	setProcGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	// Explicit os.Pipe for stdout: cmd.StdoutPipe forbids calling Wait
	// before reads complete (Wait closes the pipe and can truncate the
	// final result record), and an inherited-fd pipe keeps EOF semantics
	// under our control — done tracks real process exit independently.
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdout = stdoutW
	stderrTail := newTailBuffer(procStderrTailBytes)
	cmd.Stderr = stderrTail

	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, fmt.Errorf("start claude: %w", err)
	}
	// The child holds its own dup of the write end; closing ours lets the
	// reader observe EOF once the process (and any fd-inheriting
	// descendants) closes stdout.
	_ = stdoutW.Close()
	pgid := cmd.Process.Pid
	tuneChildOOMScore(cmd.Process.Pid, 500)

	proc := &claudeProc{
		cmd:        cmd,
		pgid:       pgid,
		stdin:      stdin,
		stdout:     stdoutR,
		done:       make(chan struct{}),
		readerDone: make(chan struct{}),
		procKey:    procKey,
		initPrompt: initPrompt,
		stderr:     stderrTail,
	}
	go func() {
		c.readLoop(proc, stdoutR)
		_ = stdoutR.Close()
	}()
	go func() {
		waitErr := cmd.Wait()
		proc.waitErr = waitErr
		proc.finish()
	}()
	return proc, nil
}

// finish closes done on real process exit (cmd.Wait). stdout completion is
// tracked separately via readerDone so a final result record flushed just
// before exit is never mistaken for a crash.
func (p *claudeProc) finish() {
	p.doneOnce.Do(func() { close(p.done) })
}

// readLoop parses claude's stream-json stdout and forwards each record to
// the active turn's sink. Records arriving between turns (late init noise)
// are dropped except for session-id capture on the proc. readerDone closes
// only after every buffered line has been dispatched.
func (c *ClaudeRuntime) readLoop(p *claudeProc, rd io.Reader) {
	defer close(p.readerDone)
	sc := bufio.NewScanner(rd)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		sid, typ, events, usage, errText, isAuth := parseClaudeStreamLineAll(line)
		out := claudeOutbound{
			sessionID: sid,
			isResult:  typ == "result",
			events:    events,
			usageJSON: usage,
			errText:   errText,
			isAuth:    isAuth,
		}
		p.mu.Lock()
		if sid != "" {
			p.lastSID = sid
		}
		sink, sinkDone := p.sink, p.sinkDone
		p.mu.Unlock()
		if sink != nil {
			select {
			case sink <- out:
			case <-sinkDone:
				// The turn consumer is gone; drop the record but keep
				// draining stdout so readerDone still marks real EOF.
			}
		}
	}
}

func (p *claudeProc) isDead() bool {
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
func (p *claudeProc) awaitDone(d time.Duration) bool {
	select {
	case <-p.done:
		return true
	case <-time.After(d):
		return false
	}
}

// stdoutClosed reports whether the reader finished (stdout EOF). A proc
// whose stdout ended cannot serve another turn even if the process itself
// has not exited yet.
func (p *claudeProc) stdoutClosed() bool {
	select {
	case <-p.readerDone:
		return true
	default:
		return false
	}
}

func (p *claudeProc) stderrTail() string {
	if p.stderr == nil {
		return ""
	}
	return strings.TrimSpace(p.stderr.String())
}

// exitWaitErr returns the recorded cmd.Wait result, waiting briefly for
// process exit when done has not closed yet (stdout can end slightly before
// Wait returns). Reading waitErr is only safe after observing done.
func (p *claudeProc) exitWaitErr() error {
	select {
	case <-p.done:
		return p.waitErr
	case <-time.After(500 * time.Millisecond):
		return nil
	}
}

// claudeProcExitError builds the turn error for a proc that died or whose
// stdout ended before the result record: Wait exit status (when known),
// the last turn/auth error text, and the stderr tail are combined, with
// auth classification preserved.
func claudeProcExitError(proc *claudeProc, prefix string, turnErrMsg, authErrMsg string) error {
	var waitTxt string
	if werr := proc.exitWaitErr(); werr != nil {
		waitTxt = werr.Error()
	}
	detail := joinErrorDetails(waitTxt, turnErrMsg, proc.stderrTail())
	if authErrMsg != "" || isAuthErrorText(detail) {
		return procExitAuthError(detail, authErrMsg)
	}
	return fmt.Errorf("%w: %s%s", ErrOutcomeUnknown, prefix, detailSuffix(detail))
}

func (c *ClaudeRuntime) closeProc(p *claudeProc) {
	if p == nil {
		return
	}
	_ = p.stdin.Close()
	_ = p.stdout.Close()
	if p.isDead() {
		return
	}
	select {
	case <-p.done:
		return
	case <-time.After(1500 * time.Millisecond):
		killProcessGroup(p.pgid, p.done)
	}
}

func (c *ClaudeRuntime) Cancel(sessionID string) error {
	c.mu.Lock()
	sess := c.sessions[sessionID]
	var proc *claudeProc
	if sess != nil {
		proc = sess.proc
		sess.proc = nil
		sess.idle = false
		if sess.idleStop != nil {
			sess.idleStop.Stop()
			sess.idleStop = nil
		}
	}
	c.mu.Unlock()
	if proc != nil {
		c.closeProc(proc)
	}
	return nil
}

func (c *ClaudeRuntime) scheduleIdleLocked(sess *claudeSess) {
	if sess.idleStop != nil {
		sess.idleStop.Stop()
	}
	timeout := c.idleTimeout()
	sess.idleStop = time.AfterFunc(timeout, func() {
		c.mu.Lock()
		cur, ok := c.sessions[sess.localID]
		if !ok || cur != sess || !cur.idle || cur.proc == nil {
			c.mu.Unlock()
			return
		}
		proc := cur.proc
		cur.proc = nil
		cur.idle = false
		c.mu.Unlock()
		c.closeProc(proc)
	})
}

func (c *ClaudeRuntime) evictIdleIfNeededLocked() []*claudeProc {
	maxIdle := c.maxIdle()
	var idleList []*claudeSess
	// sessions is double-keyed (localID + claudeID) once the real session
	// id resolves; dedupe so one proc is never counted twice.
	seen := make(map[*claudeSess]struct{}, len(c.sessions))
	for _, s := range c.sessions {
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		if s.idle && s.proc != nil && !s.proc.isDead() {
			idleList = append(idleList, s)
		}
	}
	var toClose []*claudeProc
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

// Shutdown closes all resident claude processes cleanly.
func (c *ClaudeRuntime) Shutdown() {
	c.mu.Lock()
	c.shutdown = true
	var procs []*claudeProc
	for _, s := range c.sessions {
		if s.idleStop != nil {
			s.idleStop.Stop()
			s.idleStop = nil
		}
		if s.proc != nil {
			procs = append(procs, s.proc)
			s.proc = nil
		}
	}
	c.mu.Unlock()
	c.lifeCancel()
	for _, p := range procs {
		c.closeProc(p)
	}
	c.coAuthor.close()
}

// ParseClaudeStreamJSONLine parses one `claude -p --output-format stream-json --verbose` JSONL line.
func ParseClaudeStreamJSONLine(line string) (sessionID, kind, text, usageJSON, errText string, isAuth bool) {
	sid, _, events, usage, errTxt, auth := parseClaudeStreamLineAll(line)
	if len(events) > 0 {
		kind = events[0].Kind
		text = events[0].Text
	}
	return sid, kind, text, usage, errTxt, auth
}

func parseClaudeStreamLineAll(line string) (sessionID, typ string, events []Event, usageJSON, errText string, isAuth bool) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		return "", "", nil, "", "", false
	}
	if sid, ok := raw["session_id"].(string); ok {
		sessionID = strings.TrimSpace(sid)
	}
	typ, _ = raw["type"].(string)

	switch typ {
	case "assistant":
		msg, _ := raw["message"].(map[string]any)
		if msg == nil {
			break
		}
		content, _ := msg["content"].([]any)
		for _, item := range content {
			blk, _ := item.(map[string]any)
			if blk == nil {
				continue
			}
			bType, _ := blk["type"].(string)
			switch bType {
			case "text":
				if txt, ok := blk["text"].(string); ok && txt != "" {
					events = append(events, Event{Kind: "text", Text: txt})
				}
			case "tool_use":
				name, _ := blk["name"].(string)
				summary := summarizeToolInput(blk["input"])
				if summary != "" {
					events = append(events, Event{Kind: "tool", Text: fmt.Sprintf("%s(%s)", name, summary)})
				} else if name != "" {
					events = append(events, Event{Kind: "tool", Text: name})
				}
			}
		}
	case "result":
		isErr, _ := raw["is_error"].(bool)
		resTxt, _ := raw["result"].(string)
		if u, ok := raw["usage"]; ok && u != nil {
			if b, err := json.Marshal(u); err == nil {
				usageJSON = string(b)
			}
		}
		if isErr {
			errText = resTxt
			if errText == "" {
				if errs, ok := raw["errors"].([]any); ok && len(errs) > 0 {
					errText = fmt.Sprint(errs[0])
				}
			}
			isAuth = isAuthErrorText(errText)
		} else if strings.TrimSpace(resTxt) != "" {
			events = append(events, Event{Kind: "text", Text: resTxt})
		}
	}
	return sessionID, typ, events, usageJSON, errText, isAuth
}

func summarizeToolInput(v any) string {
	m, _ := v.(map[string]any)
	if len(m) == 0 {
		return ""
	}
	for _, k := range []string{"command", "file_path", "path", "pattern", "query"} {
		if val, ok := m[k].(string); ok && val != "" {
			val = strings.TrimSpace(val)
			if len(val) > 60 {
				val = val[:60] + "..."
			}
			return val
		}
	}
	return ""
}
