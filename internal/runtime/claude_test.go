package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"cordloom/internal/store"
)

func TestClaudeBuildArgsAndParseStreamJSON(t *testing.T) {
	cr := NewClaudeRuntime(ClaudeOptions{Command: "claude"})

	argsPlan := cr.BuildArgs(store.Agent{Mode: "plan", Model: "claude-opus-4-6"}, "", "sys prompt")
	wantPlan := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--permission-mode", "plan", "--model", "claude-opus-4-6", "--append-system-prompt", "sys prompt"}
	if !reflect.DeepEqual(argsPlan, wantPlan) {
		t.Fatalf("plan args mismatch:\n got=%v\nwant=%v", argsPlan, wantPlan)
	}

	argsAutoResume := cr.BuildArgs(store.Agent{Mode: "auto", Effort: "max"}, "sid-99", "ignored on resume")
	wantAuto := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--permission-mode", "bypassPermissions", "--allow-dangerously-skip-permissions", "--effort", "max", "--resume", "sid-99"}
	if !reflect.DeepEqual(argsAutoResume, wantAuto) {
		t.Fatalf("auto resume args mismatch:\n got=%v\nwant=%v", argsAutoResume, wantAuto)
	}

	sid, kind, txt, _, _, _ := ParseClaudeStreamJSONLine(`{"type":"assistant","session_id":"s-1","message":{"content":[{"type":"tool_use","name":"Bash","input":{"command":"go test ./..."}}]}}`)
	if sid != "s-1" || kind != "tool" || !strings.Contains(txt, "Bash(go test ./...)") {
		t.Fatalf("unexpected tool parse: sid=%q kind=%q txt=%q", sid, kind, txt)
	}

	sid, kind, txt, usage, errTxt, isAuth := ParseClaudeStreamJSONLine(`{"type":"result","session_id":"s-1","is_error":false,"result":"done","usage":{"input_tokens":10}}`)
	if sid != "s-1" || kind != "text" || txt != "done" || !strings.Contains(usage, "10") || errTxt != "" || isAuth {
		t.Fatalf("unexpected result parse: sid=%q kind=%q txt=%q usage=%q err=%q auth=%v", sid, kind, txt, usage, errTxt, isAuth)
	}

	_, _, _, _, errTxt, isAuth = ParseClaudeStreamJSONLine(`{"type":"result","is_error":true,"result":"authentication required: login"}`)
	if !isAuth || errTxt == "" {
		t.Fatalf("expected auth error detection, got err=%q isAuth=%v", errTxt, isAuth)
	}
}

// fakeClaudeScript emulates resident `claude -p --input-format stream-json`:
// emits a system/init record at startup, then answers each user message
// line on stdin with assistant + result records, staying alive across
// turns. FAKE_CLAUDE_SPAWN_COUNT (if set) counts process spawns.
const fakeClaudeScript = `#!/usr/bin/env python3
import json, sys, os

spawn_count = os.environ.get("FAKE_CLAUDE_SPAWN_COUNT")
if spawn_count:
    with open(spawn_count, "a") as f:
        f.write("x")

resume = None
for i, a in enumerate(sys.argv):
    if a == "--resume" and i + 1 < len(sys.argv):
        resume = sys.argv[i + 1]
sid = resume or ("cs-%d" % os.getpid())

def emit(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

emit({"type": "system", "subtype": "init", "session_id": sid,
      "cwd": os.getcwd(), "model": "fake"})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except Exception:
        continue
    if msg.get("type") != "user":
        continue
    content = (msg.get("message") or {}).get("content") or []
    text = ""
    for blk in content:
        if isinstance(blk, dict) and blk.get("type") == "text":
            text = blk.get("text", "")
            break
    if "HANG" in text:
        continue
    if "DIE_NOW" in text:
        os._exit(1)
    if "DIE_STDERR" in text:
        sys.stderr.write("claude fatal stderr marker\n")
        sys.stderr.flush()
        os._exit(1)
    if "DIE_AUTH" in text:
        sys.stderr.write("authentication required: login\n")
        sys.stderr.flush()
        os._exit(1)
    if "COUNT_EXIT" in text:
        # Record that the request was received (a stand-in for a real
        # side effect), then exit without emitting any result record.
        seen = os.environ.get("FAKE_CLAUDE_SEEN")
        if seen:
            with open(seen, "a") as f:
                f.write(text + "\n")
        os._exit(0)
    if "FLOOD" in text:
        for i in range(400):
            emit({"type": "assistant", "session_id": sid,
                  "message": {"role": "assistant", "content": [
                      {"type": "text", "text": "chunk-%d" % i}]}})
        emit({"type": "result", "session_id": sid, "is_error": False,
              "result": "echo:" + text, "usage": {"output_tokens": 1}})
        sys.stdout.flush()
        os._exit(0)
    if "DIE_AFTER" in text:
        emit({"type": "result", "session_id": sid, "is_error": False,
              "result": "echo:" + text, "usage": {"output_tokens": 3}})
        sys.stdout.flush()
        os._exit(0)
    if "FORCE_AUTH" in text:
        emit({"type": "result", "session_id": sid, "is_error": True,
              "result": "authentication required: login"})
        continue
    emit({"type": "assistant", "session_id": sid,
          "message": {"role": "assistant", "content": [
              {"type": "tool_use", "name": "Read", "input": {"file_path": "a.txt"}},
              {"type": "text", "text": "working"}]}})
    emit({"type": "result", "session_id": sid, "is_error": False,
          "result": "echo:" + text, "usage": {"output_tokens": 12}})
`

func writeFakeClaude(t *testing.T) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fake-claude.py")
	if err := os.WriteFile(script, []byte(fakeClaudeScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func claudeSpawnCount(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	return len(strings.TrimSpace(string(b)))
}

func TestClaudeRuntimeResidentMultiTurn(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)
	spawnFile := filepath.Join(t.TempDir(), "spawns.txt")
	t.Setenv("FAKE_CLAUDE_SPAWN_COUNT", spawnFile)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Runtime: "claude", Mode: "accept-edits", Model: "sonnet"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}

	sid, err := cr.EnsureSession(context.Background(), ag, th, "init")
	if err != nil {
		t.Fatal(err)
	}

	var seenSID, seenTool, seenUsage string
	out1, err := cr.RunTurn(context.Background(), sid, "first turn", func(ev Event) {
		switch ev.Kind {
		case "session_id":
			seenSID = ev.Text
		case "tool":
			seenTool = ev.Text
		case "usage":
			seenUsage = ev.Text
		}
	})
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	if !strings.HasPrefix(seenSID, "cs-") {
		t.Fatalf("expected claude session id event, got %q", seenSID)
	}
	if !strings.Contains(seenTool, "Read") || !strings.Contains(seenUsage, "12") || out1 != "echo:first turn" {
		t.Fatalf("unexpected turn 1 outputs: tool=%q usage=%q out=%q", seenTool, seenUsage, out1)
	}

	// Second turn on the resolved claude session id must reuse the same
	// resident process — exactly one spawn total.
	out2, err := cr.RunTurn(context.Background(), seenSID, "second turn", nil)
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	if out2 != "echo:second turn" {
		t.Fatalf("unexpected turn 2 output: %q", out2)
	}
	if got := claudeSpawnCount(t, spawnFile); got != 1 {
		t.Fatalf("expected 1 resident proc across 2 turns, got %d spawns", got)
	}

	if _, err := cr.RunTurn(context.Background(), seenSID, "FORCE_AUTH", nil); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired, got %v", err)
	}
}

func TestClaudeRuntimeRespawnsOnModeChange(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)
	spawnFile := filepath.Join(t.TempDir(), "spawns.txt")
	t.Setenv("FAKE_CLAUDE_SPAWN_COUNT", spawnFile)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	agPlan := store.Agent{ID: "cl", Name: "Claude", Mode: "plan"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), agPlan, th, "")
	if err != nil {
		t.Fatal(err)
	}
	var seenSID string
	if _, err := cr.RunTurn(context.Background(), sid, "one", func(ev Event) {
		if ev.Kind == "session_id" {
			seenSID = ev.Text
		}
	}); err != nil {
		t.Fatalf("turn1: %v", err)
	}

	// Resume with a different mode -> proc fingerprint changes -> respawn
	// through --resume (second spawn), conversation continues on same sid.
	agAuto := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	if _, err := cr.ResumeSession(context.Background(), seenSID, agAuto, th, ""); err != nil {
		t.Fatal(err)
	}
	out, err := cr.RunTurn(context.Background(), seenSID, "two", nil)
	if err != nil {
		t.Fatalf("turn2: %v", err)
	}
	if out != "echo:two" {
		t.Fatalf("unexpected output %q", out)
	}
	if got := claudeSpawnCount(t, spawnFile); got != 2 {
		t.Fatalf("expected respawn on mode change (2 spawns), got %d", got)
	}
}

func TestClaudeRuntimeErrorTurnRegistersIdle(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cr.RunTurn(context.Background(), sid, "hi", nil); err != nil {
		t.Fatalf("turn1: %v", err)
	}
	if _, err := cr.RunTurn(context.Background(), sid, "FORCE_AUTH", nil); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired, got %v", err)
	}
	// The failed turn must still leave the live proc eligible for idle
	// reclaim — otherwise it would stay attached forever.
	cr.mu.Lock()
	sess := cr.sessions[sid]
	idle, hasTimer, procAlive := sess.idle, sess.idleStop != nil, sess.proc != nil && !sess.proc.isDead()
	cr.mu.Unlock()
	if !idle || !hasTimer || !procAlive {
		t.Fatalf("error turn did not register bounded idle reclaim: idle=%v timer=%v procAlive=%v", idle, hasTimer, procAlive)
	}
}

func TestClaudeRuntimeResultSurvivesImmediateExit(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)
	spawnFile := filepath.Join(t.TempDir(), "spawns.txt")
	t.Setenv("FAKE_CLAUDE_SPAWN_COUNT", spawnFile)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// The fake emits its result record then exits instantly; process exit
	// races the reader's final flush and must not swallow the result.
	out, err := cr.RunTurn(context.Background(), sid, "DIE_AFTER please", nil)
	if err != nil {
		t.Fatalf("turn with trailing result failed: %v", err)
	}
	if out != "echo:DIE_AFTER please" {
		t.Fatalf("unexpected output %q", out)
	}

	// Wait for the exited proc to be observably dead before the next turn;
	// otherwise needSpawn could still see it as alive in the exit window.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cr.mu.Lock()
		p := cr.sessions[sid].proc
		dead := p == nil || p.isDead() || p.stdoutClosed()
		cr.mu.Unlock()
		if dead {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// The dead proc is detached; the next turn respawns via --resume.
	out2, err := cr.RunTurn(context.Background(), sid, "again", nil)
	if err != nil {
		t.Fatalf("turn after exit failed: %v", err)
	}
	if out2 != "echo:again" {
		t.Fatalf("unexpected output %q", out2)
	}
	if got := claudeSpawnCount(t, spawnFile); got != 2 {
		t.Fatalf("expected respawn after exit (2 spawns), got %d", got)
	}
}

func TestClaudeRuntimeExitWithoutResultAndCancel(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)
	spawnFile := filepath.Join(t.TempDir(), "spawns.txt")
	t.Setenv("FAKE_CLAUDE_SPAWN_COUNT", spawnFile)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// Process dies mid-turn after the prompt was fully written but before
	// any result: the outcome is unknowable, so the runtime must NOT
	// replay it — it surfaces ErrOutcomeUnknown for manual confirmation.
	// Either the exit or the stdout-close signal may win the race.
	_, err = cr.RunTurn(context.Background(), sid, "DIE_NOW", nil)
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("expected ErrOutcomeUnknown, got %v", err)
	}
	cr.mu.Lock()
	procDetached := cr.sessions[sid].proc == nil
	cr.mu.Unlock()
	if !procDetached {
		t.Fatal("dead proc was not detached from session")
	}

	// Cancellation kills the resident proc; the next turn resumes.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := cr.RunTurn(ctx, sid, "HANG forever", nil)
		done <- err
	}()
	time.Sleep(300 * time.Millisecond)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	cr.mu.Lock()
	procNilAfterCancel := cr.sessions[sid].proc == nil
	cr.mu.Unlock()
	if !procNilAfterCancel {
		t.Fatal("cancelled turn left proc attached")
	}

	out, err := cr.RunTurn(context.Background(), sid, "back", nil)
	if err != nil {
		t.Fatalf("turn after cancel failed: %v", err)
	}
	if out != "echo:back" {
		t.Fatalf("unexpected output %q", out)
	}
	// DIE_NOW delivers the prompt then dies with no result — outcome
	// unknown, no replay (1 spawn); HANG adds one cancelled spawn;
	// "back" adds the final respawn.
	if got := claudeSpawnCount(t, spawnFile); got != 3 {
		t.Fatalf("expected 3 spawns (unknown-outcome + cancel + resume), got %d", got)
	}
}

func TestClaudeRuntimeCancelReturnsStopProof(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// The fake never answers a HANG prompt, so the turn is genuinely in
	// flight when the context is cancelled. Killing the resident proc is
	// the runtime's stop signal; observing its exit earns the explicit
	// proof — a bare context error would not.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := cr.RunTurn(ctx, sid, "HANG forever", nil)
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cr.mu.Lock()
		proc := cr.sessions[sid].proc
		cr.mu.Unlock()
		if proc != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("resident proc never appeared")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	cancel()
	err = <-done
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected cancel proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must stay in the canceled class, got %v", err)
	}
	if errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("proof gained foreign verdicts: %v", err)
	}
}

func TestClaudeRuntimeDeadlineReturnsStopProof(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// A deadline-stopped turn takes the same kill path; the proof must
	// preserve the DeadlineExceeded verdict alongside the strict one.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = cr.RunTurn(ctx, sid, "HANG forever", nil)
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected cancel proof, got %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline cause lost in proof: %v", err)
	}
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("proof must not satisfy outcome_unknown: %v", err)
	}
}

func TestClaudeRuntimeCancelZeroByteWriteProof(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// Warm up the resident proc, then break its stdin so the next
	// prompt write fails with zero bytes delivered — the only failure
	// mode where resending (or claiming a stop) is provably safe.
	if out, err := cr.RunTurn(context.Background(), sid, "warmup", nil); err != nil || out != "echo:warmup" {
		t.Fatalf("warmup: out=%q err=%v", out, err)
	}
	cr.mu.Lock()
	proc := cr.sessions[sid].proc
	cr.mu.Unlock()
	if proc == nil {
		t.Fatal("expected resident proc after warmup")
	}
	if err := proc.stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if proc.isDead() {
		t.Fatal("proc died before the cancelled write; test cannot pin the zero-byte path")
	}

	// A context already cancelled before the turn means the failed
	// zero-byte write is also a never-started proof.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = cr.RunTurn(ctx, sid, "never delivered", nil)
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected never-started proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must stay in the canceled class: %v", err)
	}
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("zero-byte write must not be outcome_unknown: %v", err)
	}
}

func TestClaudeRuntimeFloodThenExitKeepsResult(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// The fake emits 400 assistant records (more than the 256-slot turn
	// sink, exercising pipe+sink backpressure) then a final result and
	// exits instantly. Repeated turns must each return the complete
	// result — never a truncated stream or a hang.
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		evCount := 0
		out, err := cr.RunTurn(ctx, sid, fmt.Sprintf("FLOOD turn %d", i), func(ev Event) {
			evCount++
		})
		cancel()
		if err != nil {
			t.Fatalf("flood turn %d failed (events=%d): %v", i, evCount, err)
		}
		want := fmt.Sprintf("echo:FLOOD turn %d", i)
		if out != want {
			t.Fatalf("flood turn %d: got %q, want %q", i, out, want)
		}
		// The fake exits right after its result, so the proc may still be
		// attached when RunTurn returns. Wait until its death is observable
		// before the next turn — reusing a proc that is mid-exit would
		// deliver the prompt into a corpse, which correctly surfaces as
		// outcome_unknown rather than a replay.
		deadline := time.Now().Add(2 * time.Second)
		for {
			cr.mu.Lock()
			p := cr.sessions[sid].proc
			cr.mu.Unlock()
			if p == nil || p.isDead() || p.stdoutClosed() {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("flood turn %d: proc never observed dead", i)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func TestClaudeRuntimeShutdownBlocksNewSpawns(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}
	cr.Shutdown()

	if _, err := cr.RunTurn(context.Background(), sid, "hi", nil); !errors.Is(err, errClaudeShutdown) {
		t.Fatalf("expected errClaudeShutdown, got %v", err)
	}
	cr.mu.Lock()
	procNil := cr.sessions[sid].proc == nil
	cr.mu.Unlock()
	if !procNil {
		t.Fatal("shutdown turn leaked a proc")
	}
}

func TestClaudeRuntimeOutcomeUnknownNoReplay(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)
	seenFile := filepath.Join(t.TempDir(), "seen.txt")
	t.Setenv("FAKE_CLAUDE_SEEN", seenFile)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// The fake records receipt of the prompt (its stand-in for a real side
	// effect) then exits without a result. The runtime must report
	// ErrOutcomeUnknown and must NOT resend — the side effect may already
	// have happened, so exactly one delivery is required.
	if _, err := cr.RunTurn(context.Background(), sid, "COUNT_EXIT once", nil); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("expected ErrOutcomeUnknown, got %v", err)
	}
	seen, err := os.ReadFile(seenFile)
	if err != nil {
		t.Fatalf("side-effect file missing: %v", err)
	}
	if got := strings.Count(string(seen), "COUNT_EXIT"); got != 1 {
		t.Fatalf("expected side effect exactly once, got %d deliveries: %q", got, seen)
	}
}

func TestClaudeRuntimeStdinZeroByteWriteRetry(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)
	spawnFile := filepath.Join(t.TempDir(), "spawns.txt")
	t.Setenv("FAKE_CLAUDE_SPAWN_COUNT", spawnFile)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), ag, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// First turn spawns the resident proc (EnsureSession is lazy).
	if out, err := cr.RunTurn(context.Background(), sid, "warmup", nil); err != nil || out != "echo:warmup" {
		t.Fatalf("warmup turn failed: out=%q err=%v", out, err)
	}

	// Break the resident proc's stdin: the write then fails with zero
	// bytes delivered, which is the only failure mode allowed to retry —
	// the prompt provably never reached the process.
	cr.mu.Lock()
	proc := cr.sessions[sid].proc
	cr.mu.Unlock()
	if proc == nil {
		t.Fatal("expected resident proc after warmup turn")
	}
	if err := proc.stdin.Close(); err != nil {
		t.Fatal(err)
	}

	out, err := cr.RunTurn(context.Background(), sid, "after-close", nil)
	if err != nil {
		t.Fatalf("zero-byte write failure should retry on a fresh proc: %v", err)
	}
	if out != "echo:after-close" {
		t.Fatalf("unexpected output %q", out)
	}
	if got := claudeSpawnCount(t, spawnFile); got != 2 {
		t.Fatalf("expected 2 spawns (initial + zero-byte retry), got %d", got)
	}
}

func TestClaudeStdinRetryable(t *testing.T) {
	werr := errors.New("write: broken pipe")
	cases := []struct {
		name string
		n    int
		werr error
		want bool
	}{
		{"zero bytes with error", 0, werr, true},
		{"partial write with error", 17, werr, false},
		{"full write with error", 64, werr, false},
		{"zero bytes without error", 0, nil, false},
		{"clean write", 64, nil, false},
	}
	for _, tc := range cases {
		if got := claudeStdinRetryable(tc.n, tc.werr); got != tc.want {
			t.Fatalf("%s: claudeStdinRetryable(%d, %v) = %v, want %v", tc.name, tc.n, tc.werr, got, tc.want)
		}
	}
}
