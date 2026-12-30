package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/store"
)

func TestMockRuntime(t *testing.T) {
	mr := NewMockRuntime(nil)
	sid, err := mr.EnsureSession(context.Background(), store.Agent{ID: "planner", Name: "规划者"}, store.Thread{ID: "th-1"}, "sys")
	if err != nil || sid == "" {
		t.Fatalf("ensure failed: %v", err)
	}
	out, err := mr.RunTurn(context.Background(), sid, "hi", nil)
	if err != nil || !strings.Contains(out, "\"action\":\"report\"") {
		t.Fatalf("unexpected mock output: %q err=%v", out, err)
	}
}

func TestCodexBuildArgsAndJSONL(t *testing.T) {
	wsNoGit := t.TempDir()
	wsGit := t.TempDir()
	if err := os.MkdirAll(filepath.Join(wsGit, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}

	cr := NewCodexRuntime("codex")
	argsPlan := strings.Join(cr.BuildArgs(store.Agent{Mode: "plan"}, store.Thread{WorkspacePath: wsNoGit}, ""), " ")
	if !strings.Contains(argsPlan, `-c approval_policy="never"`) || !strings.Contains(argsPlan, "-s read-only") || !strings.Contains(argsPlan, "--skip-git-repo-check") {
		t.Fatalf("unexpected plan args: %s", argsPlan)
	}

	argsAuto := strings.Join(cr.BuildArgs(store.Agent{Mode: "auto", Model: "o3", Effort: "high"}, store.Thread{WorkspacePath: wsGit}, "sid-99"), " ")
	if !strings.Contains(argsAuto, `-s danger-full-access -c model_reasoning_effort="high" resume --json -m o3 sid-99 -`) || strings.Contains(argsAuto, "--skip-git-repo-check") {
		t.Fatalf("unexpected auto resume args: %s", argsAuto)
	}

	sid, _, _, _, _ := ParseCodexJSONLLine(`{"type":"thread.started","thread_id":"0194-uuid"}`)
	if sid != "0194-uuid" {
		t.Fatalf("expected thread_id, got %q", sid)
	}
	_, kind, txt, _, _ := ParseCodexJSONLLine(`{"type":"item.completed","item":{"type":"agent_message","text":"done!"}}`)
	if kind != "text" || txt != "done!" {
		t.Fatalf("unexpected message parse: %s %q", kind, txt)
	}
	_, _, _, usage, _ := ParseCodexJSONLLine(`{"type":"turn.completed","usage":{"input_tokens":100,"output_tokens":20}}`)
	if !strings.Contains(usage, "input_tokens") {
		t.Fatalf("expected usage json, got %q", usage)
	}
}

func TestACPRuntimeFakeStdioRPCAndLRU(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()

	// Write a tiny python3 fake ACP stdio server to verify initialize, systemPrompt, fs/*, permission, LRU, and auth_required.
	script := filepath.Join(t.TempDir(), "fake_acp.py")
	py := `import sys, json, os
mode = os.environ.get("FAKE_ACP_MODE", "ok")
seq = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    mid = msg.get("id")
    m = msg.get("method")
    if m == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"protocolVersion":1}}) + "\n")
    elif m == "session/new":
        seq += 1
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"sessionId":"sid-%d-%d" % (os.getpid(), seq)}}) + "\n")
    elif m == "session/set_mode" or m == "session/set_model":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{}}) + "\n")
    elif m == "session/prompt":
        if mode == "auth":
            sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"error":{"code":-32000,"message":"Authentication required"}}) + "\n")
            sys.stdout.flush()
            continue
        # Test reverse fs/write_text_file inside workspace
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":9001,"method":"fs/write_text_file","params":{"path":"hello.txt","content":"world"}}) + "\n")
        sys.stdout.flush()
        _ = sys.stdin.readline()
        # Test reverse fs/write_text_file escape
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":9002,"method":"fs/write_text_file","params":{"path":"../evil.txt","content":"bad"}}) + "\n")
        sys.stdout.flush()
        esc_resp = json.loads(sys.stdin.readline())
        assert "error" in esc_resp
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sid-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"ok-reply"}}}}) + "\n")
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn","usage":{"inputTokens":10,"outputTokens":5}}}) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(script, []byte(py), 0o755); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	acp := NewACPRuntime(ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		Coordinator:  approval.NewCoordinator(st, nil),
		MaxIdleProcs: func() int { return 1 },
		IdleTimeout:  func() time.Duration { return 5 * time.Minute },
	})
	t.Cleanup(acp.Shutdown)

	agent := store.Agent{ID: "executor", Name: "执行者", Mode: "accept-edits"}
	th := store.Thread{ID: "th-1", WorkspacePath: ws}

	sid1, err := acp.EnsureSession(ctx, agent, th, "sys1")
	if err != nil {
		t.Fatalf("ensure 1: %v", err)
	}
	var gotUsage string
	reply, err := acp.RunTurn(ctx, sid1, "write hello", func(ev Event) {
		if ev.Kind == "usage" {
			gotUsage = ev.Text
		}
	})
	if err != nil || reply != "ok-reply" || !strings.Contains(gotUsage, "inputTokens") {
		t.Fatalf("unexpected runturn: reply=%q usage=%q err=%v", reply, gotUsage, err)
	}
	if data, err := os.ReadFile(filepath.Join(ws, "hello.txt")); err != nil || string(data) != "world" {
		t.Fatalf("expected reverse fs/write_text_file to write hello.txt, got %q err=%v", data, err)
	}

	// Spawning a second session when maxIdle=1 must evict the first idle process.
	sid2, err := acp.EnsureSession(ctx, agent, th, "sys2")
	if err != nil {
		t.Fatalf("ensure 2: %v", err)
	}
	acp.mu.Lock()
	if acp.sessions[sid1].proc != nil {
		acp.mu.Unlock()
		t.Fatalf("expected sid1 idle proc to be LRU-evicted")
	}
	if acp.sessions[sid2].proc == nil {
		acp.mu.Unlock()
		t.Fatalf("expected sid2 proc alive")
	}
	acp.mu.Unlock()

	// Verify ErrAuthRequired detection
	t.Setenv("FAKE_ACP_MODE", "auth")
	sid3, err := acp.EnsureSession(ctx, agent, th, "sys3")
	if err != nil {
		t.Fatalf("ensure 3: %v", err)
	}
	if _, err := acp.RunTurn(ctx, sid3, "hi", nil); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired, got %v", err)
	}
}

// fakeACPHangScript answers initialize/session/* setup like a minimal ACP
// server but never responds to session/prompt, so a turn stays in flight
// until the context is cancelled. FAKE_ACP_PROMPT_SEEN (if set) is appended
// to when the prompt arrives; FAKE_ACP_PROMPT_ERROR (if set) makes the
// server answer session/prompt with an RPC error instead of hanging.
const fakeACPHangScript = `import sys, json, os
seq = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    mid = msg.get("id")
    m = msg.get("method")
    if m == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"protocolVersion":1}}) + "\n")
    elif m == "session/new":
        seq += 1
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"sessionId":"sid-hang-%d-%d" % (os.getpid(), seq)}}) + "\n")
    elif m == "session/resume" or m == "session/load":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{}}) + "\n")
    elif m == "session/prompt":
        seen = os.environ.get("FAKE_ACP_PROMPT_SEEN")
        if seen:
            with open(seen, "a") as f:
                f.write("x")
        if os.environ.get("FAKE_ACP_PROMPT_ERROR"):
            sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"error":{"code":-32000,"message":"prompt rejected"}}) + "\n")
        # Otherwise never respond: the call stays in flight.
    sys.stdout.flush()
`

func writeFakeACPHang(t *testing.T) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fake-acp-hang.py")
	if err := os.WriteFile(script, []byte(fakeACPHangScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func waitForFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}

func TestACPRuntimeCancelReturnsStopProof(t *testing.T) {
	ws := t.TempDir()
	script := writeFakeACPHang(t)
	marker := filepath.Join(t.TempDir(), "prompt.seen")
	t.Setenv("FAKE_ACP_PROMPT_SEEN", marker)

	acp := NewACPRuntime(ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 2 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(acp.Shutdown)

	sid, err := acp.EnsureSession(context.Background(), store.Agent{ID: "a1"}, store.Thread{ID: "th-1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatal(err)
	}

	// The fake never answers session/prompt, so once the marker lands the
	// turn is provably in flight. Cancelling makes proc.call return the
	// context error; the runtime then kills the agent process and only
	// the confirmed exit upgrades the error to the explicit proof.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := acp.RunTurn(ctx, sid, "hi", nil)
		done <- err
	}()
	waitForFile(t, marker, 10*time.Second)
	cancel()
	err = <-done
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected cancel proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must stay in the canceled class, got %v", err)
	}
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("proof must not satisfy outcome_unknown: %v", err)
	}
}

func TestACPRuntimePreCancelNeverStartedProof(t *testing.T) {
	ws := t.TempDir()
	script := writeFakeACPHang(t)

	acp := NewACPRuntime(ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 2 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(acp.Shutdown)

	sid, err := acp.EnsureSession(context.Background(), store.Agent{ID: "a1"}, store.Thread{ID: "th-1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatal(err)
	}
	// Drop the session's process so RunTurn must reattach via
	// session/resume before it could ever send the prompt.
	if err := acp.Cancel(sid); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = acp.RunTurn(ctx, sid, "hi", nil)
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected never-started proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must stay in the canceled class, got %v", err)
	}
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("never-started turn must not be outcome_unknown: %v", err)
	}
}

func TestACPRuntimePromptRPCErrorIsNotProof(t *testing.T) {
	ws := t.TempDir()
	script := writeFakeACPHang(t)
	t.Setenv("FAKE_ACP_PROMPT_ERROR", "1")

	acp := NewACPRuntime(ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 2 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(acp.Shutdown)

	sid, err := acp.EnsureSession(context.Background(), store.Agent{ID: "a1"}, store.Thread{ID: "th-1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatal(err)
	}
	// An ordinary RPC failure is not a cancellation and must never
	// satisfy the strict proof verdict.
	if _, err := acp.RunTurn(context.Background(), sid, "hi", nil); err == nil || errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected plain rpc error, got %v", err)
	}
}

func TestMockRuntimeCancelProofContract(t *testing.T) {
	agent := store.Agent{ID: "a1", Name: "A"}
	th := store.Thread{ID: "th-1"}

	t.Run("default handler in-flight cancel proves stop", func(t *testing.T) {
		mr := NewMockRuntime(nil)
		sid, err := mr.EnsureSession(context.Background(), agent, th, "")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			// Cancel as soon as the turn is observably in flight; the
			// default handler's whole execution is the wait, so its
			// ctx.Done return is a confirmed stop.
			_, err := mr.RunTurn(ctx, sid, "hi", func(ev Event) {
				if ev.Kind == "tool" {
					cancel()
				}
			})
			done <- err
		}()
		err = <-done
		if !errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("expected cancel proof, got %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("proof must stay in the canceled class, got %v", err)
		}
	})

	t.Run("session cancel proves stop for default handler", func(t *testing.T) {
		mr := NewMockRuntime(nil)
		sid, err := mr.EnsureSession(context.Background(), agent, th, "")
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := mr.RunTurn(context.Background(), sid, "hi", func(ev Event) {
				if ev.Kind == "tool" {
					_ = mr.Cancel(sid)
				}
			})
			done <- err
		}()
		err = <-done
		if !errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("expected cancel proof, got %v", err)
		}
	})

	t.Run("custom handler plain ctx error is not upgraded", func(t *testing.T) {
		started := make(chan struct{})
		mr := NewMockRuntime(func(ctx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(Event)) (string, error) {
			close(started)
			<-ctx.Done()
			return "", ctx.Err()
		})
		sid, err := mr.EnsureSession(context.Background(), agent, th, "")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := mr.RunTurn(ctx, sid, "hi", nil)
			done <- err
		}()
		<-started
		cancel()
		err = <-done
		if errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("custom handler's plain ctx error must not become proof: %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("custom handler proof passes through", func(t *testing.T) {
		mr := NewMockRuntime(func(context.Context, store.Agent, store.Thread, string, string, func(Event)) (string, error) {
			return "", fmt.Errorf("handler confirmed stop: %w", ErrTurnStoppedByCancel)
		})
		sid, err := mr.EnsureSession(context.Background(), agent, th, "")
		if err != nil {
			t.Fatal(err)
		}
		_, err = mr.RunTurn(context.Background(), sid, "hi", nil)
		if !errors.Is(err, ErrTurnStoppedByCancel) || !errors.Is(err, context.Canceled) {
			t.Fatalf("handler proof must pass through unchanged, got %v", err)
		}
	})

	t.Run("pre-cancelled context never dispatches", func(t *testing.T) {
		calls := 0
		mr := NewMockRuntime(func(context.Context, store.Agent, store.Thread, string, string, func(Event)) (string, error) {
			calls++
			return "should not run", nil
		})
		sid, err := mr.EnsureSession(context.Background(), agent, th, "")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = mr.RunTurn(ctx, sid, "hi", nil)
		if !errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("expected never-started proof, got %v", err)
		}
		if calls != 0 {
			t.Fatalf("handler ran on a pre-cancelled turn: calls=%d", calls)
		}
	})
}
