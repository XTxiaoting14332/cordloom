package scheduler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// schedFakePiScript is a minimal `pi --mode rpc` fake for scheduler-level
// tests. It replies with a valid action block so threads reach a terminal
// state, supports hang-once (first prompt stalls until aborted), and auth
// failures via FAKE_PI_MODE.
const schedFakePiScript = `#!/usr/bin/env python3
import sys, json, os

mode = os.environ.get("FAKE_PI_MODE", "ok")
marker = os.path.join(os.getcwd(), ".sched_fake_pi_hung")

def emit(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    t = msg.get("type")
    if t == "get_state":
        emit({"type": "response", "id": rid, "command": t, "success": True,
              "data": {"sessionFile": os.path.join(os.getcwd(), "sched-sess.jsonl"),
                       "sessionId": "sched-sid", "thinkingLevel": "medium",
                       "isStreaming": False}})
    elif t == "prompt":
        emit({"type": "response", "id": rid, "command": t, "success": True,
              "data": {"disposition": "started"}})
        if mode == "hang-once" and not os.path.exists(marker):
            with open(marker, "w") as f:
                f.write("1")
        elif mode == "auth":
            emit({"type": "message_end", "message": {"role": "assistant",
                  "stopReason": "error",
                  "errorMessage": "authentication required: token expired"}})
            emit({"type": "agent_end"})
        else:
            emit({"type": "message_start", "message": {"role": "assistant"}})
            emit({"type": "message_update", "assistantMessageEvent":
                  {"type": "text_delta", "contentIndex": 0,
                   "delta": "done\n" + chr(96)*3 + "action\n" +
                            '{"action":"report","summary":"ok"}' +
                            "\n" + chr(96)*3}})
            emit({"type": "agent_end"})
    elif t == "abort":
        emit({"type": "message_end", "message": {"role": "assistant",
              "stopReason": "aborted"}})
        emit({"type": "agent_end"})
        emit({"type": "response", "id": rid, "command": t, "success": True, "data": {}})
    sys.stdout.flush()
`

func writeSchedFakePi(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	script := filepath.Join(dir, "fake_pi.py")
	if err := os.WriteFile(script, []byte(schedFakePiScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func setupPiSchedulerTest(t *testing.T, piOpts runtime.PiOptions) (*store.Store, *Scheduler, *fakeMessenger) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    4,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1",
		Title: "task", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	mockRT := runtime.NewMockRuntime(reportHandler)
	piRT := runtime.NewPiRuntime(piOpts)
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT, "pi": piRT}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	return st, sched, fm
}

func setExecutorRuntime(t *testing.T, st *store.Store, rt string) store.Agent {
	t.Helper()
	a, err := st.GetAgent(context.Background(), "executor")
	if err != nil {
		t.Fatal(err)
	}
	a.Runtime = rt
	if err := st.UpdateAgent(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	return a
}

func TestPiSchedulerTwoTurnsSessionReuse(t *testing.T) {
	ctx := context.Background()
	script := writeSchedFakePi(t)
	st, sched, _ := setupPiSchedulerTest(t, runtime.PiOptions{
		Command: "python3", Args: []string{script},
	})
	exec := setExecutorRuntime(t, st, "pi")

	if err := sched.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 第一轮", "m-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	sess1, err := st.GetSession(ctx, exec.ID, "th-1")
	if err != nil || sess1.RuntimeSessionID == "" {
		t.Fatalf("expected persisted runtime session id, sess=%+v err=%v", sess1, err)
	}

	// Second turn must resume the persisted session id rather than rebuild.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 第二轮", "m-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	sess2, err := st.GetSession(ctx, exec.ID, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess2.RuntimeSessionID != sess1.RuntimeSessionID {
		t.Fatalf("session id changed across turns: %q -> %q", sess1.RuntimeSessionID, sess2.RuntimeSessionID)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected thread done, got %s", th.Status)
	}
}

func TestPiSchedulerRestartResume(t *testing.T) {
	ctx := context.Background()
	script := writeSchedFakePi(t)

	// First "daemon": establish a persisted pi session.
	st, sched1, _ := setupPiSchedulerTest(t, runtime.PiOptions{
		Command: "python3", Args: []string{script},
	})
	exec := setExecutorRuntime(t, st, "pi")
	if err := sched1.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 第一轮", "m-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched1, "th-1")
	sess1, err := st.GetSession(ctx, exec.ID, "th-1")
	if err != nil || sess1.RuntimeSessionID == "" {
		t.Fatalf("no persisted session: %+v err=%v", sess1, err)
	}
	sched1.Shutdown(ctx)

	// Second "daemon": brand-new runtime map, same store. The cold
	// SessionResumer path must respawn pi with --session <key>.
	mockRT := runtime.NewMockRuntime(reportHandler)
	piRT2 := runtime.NewPiRuntime(runtime.PiOptions{Command: "python3", Args: []string{script}})
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched2 := New(st, map[string]runtime.Runtime{"mock": mockRT, "pi": piRT2}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched2.Shutdown(c)
	})

	if err := sched2.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 重启后第二轮", "m-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched2, "th-1")

	sess2, err := st.GetSession(ctx, exec.ID, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess2.RuntimeSessionID != sess1.RuntimeSessionID {
		t.Fatalf("resume changed session id: %q -> %q", sess1.RuntimeSessionID, sess2.RuntimeSessionID)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected thread done after restart resume, got %s", th.Status)
	}
}

func TestPiSchedulerStopThenRerun(t *testing.T) {
	ctx := context.Background()
	script := writeSchedFakePi(t)
	t.Setenv("FAKE_PI_MODE", "hang-once")

	st, sched, fm := setupPiSchedulerTest(t, runtime.PiOptions{
		Command: "python3", Args: []string{script},
	})
	exec := setExecutorRuntime(t, st, "pi")

	if err := sched.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 会挂起的任务", "m-1"); err != nil {
		t.Fatal(err)
	}
	// Wait until the run is actually inside the hanging prompt.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		sched.mu.Lock()
		tc := sched.threads["th-1"]
		running := tc != nil && tc.running && tc.activeSessionID != ""
		sched.mu.Unlock()
		if running {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("StopThread returned false")
	}
	waitIdle(t, sched, "th-1")

	// Same thread, next turn: hang-once marker lets the fake reply normally.
	t.Setenv("FAKE_PI_MODE", "ok")
	if err := sched.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 取消后再来", "m-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected done after rerun, got %s (system=%v)", th.Status, fm.hasSystem("执行回合失败"))
	}
}

func TestPiSchedulerMissingCLIAndAuthError(t *testing.T) {
	ctx := context.Background()

	t.Run("missing cli", func(t *testing.T) {
		st, sched, fm := setupPiSchedulerTest(t, runtime.PiOptions{
			Command: "definitely-not-a-real-pi-binary-xyz",
		})
		exec := setExecutorRuntime(t, st, "pi")
		if err := sched.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 任务", "m-1"); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
		if !fm.hasSystem("执行回合失败") {
			t.Fatalf("expected failure system message for missing CLI")
		}
	})

	t.Run("auth required", func(t *testing.T) {
		script := writeSchedFakePi(t)
		t.Setenv("FAKE_PI_MODE", "auth")
		st, sched, fm := setupPiSchedulerTest(t, runtime.PiOptions{
			Command: "python3", Args: []string{script},
		})
		exec := setExecutorRuntime(t, st, "pi")
		if err := sched.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 任务", "m-1"); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
		if !fm.hasSystem("登录已过期") {
			t.Fatalf("expected auth-expired system message")
		}
		if sched.AuthHealth()["pi"] == "" {
			t.Fatalf("expected AuthHealth entry for pi")
		}
	})
}

// TestKimiSchedulerSmoke exercises the kimi ACP runtime through the
// scheduler with a fake `kimi acp` script: two turns on one thread reuse
// the ACP session, and a fresh runtime instance resumes via session/resume.
const schedFakeKimiScript = `#!/usr/bin/env python3
import sys, json, os

seq = 0
last_sid = None

def send(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

def result(mid, res):
    send({"jsonrpc": "2.0", "id": mid, "result": res})

CONFIG = [
  {"type": "select", "id": "model", "category": "model",
   "currentValue": "kimi-code/kimi-for-coding", "options": []},
  {"type": "select", "id": "thinking", "category": "thought_level",
   "currentValue": "high", "options": []},
  {"type": "select", "id": "mode", "category": "mode",
   "currentValue": "default", "options": []},
]

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    m = msg.get("method")
    if m == "initialize":
        result(mid, {"protocolVersion": 1,
                     "agentCapabilities": {"loadSession": True,
                                           "sessionCapabilities": {"resume": {}}}})
    elif m == "session/new":
        seq += 1
        last_sid = "ksess-%d" % seq
        result(mid, {"sessionId": last_sid, "configOptions": CONFIG})
    elif m == "session/resume":
        last_sid = (msg.get("params") or {}).get("sessionId")
        result(mid, {"configOptions": CONFIG})
    elif m in ("session/set_mode", "session/set_config_option", "session/set_model"):
        result(mid, {})
    elif m == "session/prompt":
        seq += 1
        last_sid = (msg.get("params") or {}).get("sessionId")
        send({"jsonrpc": "2.0", "method": "session/update",
              "params": {"sessionId": last_sid, "update": {
                  "sessionUpdate": "agent_message_chunk",
                  "content": {"type": "text",
                              "text": "done\n" + chr(96)*3 + "action\n" +
                                      '{"action":"report","summary":"ok"}' +
                                      "\n" + chr(96)*3}}}})
        result(mid, {"stopReason": "end_turn",
                     "usage": {"inputTokens": 1, "outputTokens": 1}})
    sys.stdout.flush()
`

func writeSchedFakeKimi(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	script := filepath.Join(dir, "fake_kimi.py")
	if err := os.WriteFile(script, []byte(schedFakeKimiScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func setupKimiSchedulerTest(t *testing.T, kimiOpts runtime.ACPOptions) (*store.Store, *Scheduler, *fakeMessenger) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns: 1, MaxIdleACPProcs: 4, TurnBudget: 12,
			TurnTimeoutMin: 15, ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1",
		Title: "task", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	mockRT := runtime.NewMockRuntime(reportHandler)
	kimiRT := runtime.NewACPRuntime(kimiOpts)
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT, "kimi": kimiRT}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	return st, sched, fm
}

func TestKimiSchedulerTwoTurnsAndRestartResume(t *testing.T) {
	ctx := context.Background()
	script := writeSchedFakeKimi(t)
	opts := func() runtime.ACPOptions {
		return runtime.ACPOptions{
			Command: "python3", Args: []string{script},
			ModeMap:          map[string]string{"plan": "plan", "accept-edits": "default", "auto": "auto"},
			ThinkingConfigID: "thinking",
			MaxIdleProcs:     func() int { return 4 },
			IdleTimeout:      func() time.Duration { return 5 * time.Minute },
		}
	}

	st, sched1, _ := setupKimiSchedulerTest(t, opts())
	exec := setExecutorRuntime(t, st, "kimi")
	if err := sched1.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 第一轮", "m-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched1, "th-1")
	sess1, err := st.GetSession(ctx, exec.ID, "th-1")
	if err != nil || sess1.RuntimeSessionID == "" {
		t.Fatalf("no persisted acp session: %+v err=%v", sess1, err)
	}
	sched1.Shutdown(ctx)

	mockRT := runtime.NewMockRuntime(reportHandler)
	kimiRT2 := runtime.NewACPRuntime(opts())
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched2 := New(st, map[string]runtime.Runtime{"mock": mockRT, "kimi": kimiRT2}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched2.Shutdown(c)
	})

	if err := sched2.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 重启后第二轮", "m-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched2, "th-1")
	sess2, err := st.GetSession(ctx, exec.ID, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess2.RuntimeSessionID != sess1.RuntimeSessionID {
		t.Fatalf("kimi session id changed: %q -> %q", sess1.RuntimeSessionID, sess2.RuntimeSessionID)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected done after kimi restart resume, got %s", th.Status)
	}
}

var _ = strings.Contains // keep strings import if unused elsewhere
