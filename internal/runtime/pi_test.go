package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/store"
)

const fakePiScript = `#!/usr/bin/env python3
import sys, json, os

mode = os.environ.get("FAKE_PI_MODE", "ok")
argv_dump = os.environ.get("FAKE_PI_ARGV_DUMP")
if argv_dump:
    with open(argv_dump, "w") as f:
        f.write("\n".join(sys.argv[1:]))

ui_dump = os.environ.get("FAKE_PI_UI_DUMP")
resume = None
if "--session" in sys.argv:
    resume = sys.argv[sys.argv.index("--session") + 1]

sess_file = resume or os.path.join(os.getcwd(), "sess-fake.jsonl")
sess_id = "sid-" + str(abs(hash(sess_file)) % 100000)
marker = os.path.join(os.getcwd(), ".fake_pi_state")

def emit(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

def respond(rid, cmd, data=None, ok=True, err=""):
    rec = {"type": "response", "id": rid, "command": cmd, "success": ok}
    if data is not None:
        rec["data"] = data
    if err:
        rec["error"] = err
    emit(rec)

def normal_turn():
    emit({"type": "message_start", "message": {"role": "assistant"}})
    emit({"type": "message_update", "assistantMessageEvent":
          {"type": "text_delta", "contentIndex": 0, "delta": "Hello "}})
    emit({"type": "tool_execution_start", "toolCallId": "tc1",
          "toolName": "bash", "args": {"command": "ls"}})
    emit({"type": "tool_execution_end", "toolCallId": "tc1",
          "toolName": "bash", "result": {}, "isError": False})
    emit({"type": "message_update", "assistantMessageEvent":
          {"type": "text_delta", "contentIndex": 0, "delta": "world"}})
    emit({"type": "message_update",
          "usage": {"input": 10, "output": 5, "totalTokens": 15}})
    # pi 0.74.x ends a run with agent_end (no agent_settled on the wire)
    emit({"type": "agent_end"})

pending_ui = False
cur_model = None
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    t = msg.get("type")
    if t == "extension_ui_response" and pending_ui:
        pending_ui = False
        if ui_dump:
            with open(ui_dump, "a") as f:
                f.write(json.dumps(msg) + "\n")
        normal_turn()
        continue
    if t == "get_state":
        data = {"sessionFile": sess_file, "sessionId": sess_id,
                "thinkingLevel": "medium", "isStreaming": False}
        if cur_model is not None:
            data["model"] = cur_model
        respond(rid, t, data)
    elif t == "get_available_models":
        respond(rid, t, {"models": [
            {"id": "m1", "name": "Model One", "provider": "prov", "reasoning": True},
            {"id": "m2", "name": "Model Two", "provider": "prov2", "reasoning": False},
            {"id": "img", "name": "Image Model", "provider": "prov", "type": "image"},
        ]})
    elif t == "set_model":
        mid = msg.get("modelId")
        if mid:
            cur_model = {"id": mid}
            if msg.get("provider"):
                cur_model["provider"] = msg.get("provider")
        respond(rid, t, {})
    elif t in ("set_thinking_level", "new_session"):
        respond(rid, t, {})
    elif t == "prompt":
        respond(rid, t, {"disposition": "started"})
        if mode == "auth":
            emit({"type": "message_update", "assistantMessageEvent":
                  {"type": "error", "reason": "auth", "error": "authentication required"}})
            emit({"type": "message_end", "message": {"role": "assistant",
                  "stopReason": "error", "errorMessage": "authentication required: bad key"}})
            emit({"type": "agent_end"})
        elif mode == "authobj":
            emit({"type": "message_end", "message": {"role": "assistant",
                  "stopReason": "error",
                  "errorMessage": {"error": {"message": "authentication required: token expired"}}}})
            emit({"type": "agent_end"})
        elif mode == "hang":
            pass
        elif mode == "hang-once":
            if os.path.exists(marker):
                normal_turn()
            else:
                with open(marker, "w") as f:
                    f.write("1")
        elif mode == "crash-once":
            if os.path.exists(marker):
                normal_turn()
            else:
                with open(marker, "w") as f:
                    f.write("1")
                emit({"type": "message_start", "message": {"role": "assistant"}})
                emit({"type": "message_update", "assistantMessageEvent":
                      {"type": "text_delta", "contentIndex": 0, "delta": "partial"}})
                sys.stdout.flush()
                os._exit(1)
        elif mode == "exit-stderr":
            respond(rid, t, {"disposition": "started"})
            sys.stderr.write("pi fatal stderr marker\n")
            sys.stderr.flush()
            os._exit(1)
        elif mode == "exit-turnerr":
            respond(rid, t, {"disposition": "started"})
            emit({"type": "message_end", "message": {"role": "assistant",
                  "stopReason": "error", "errorMessage": "provider exploded hard"}})
            sys.stdout.flush()
            os._exit(1)
        elif mode == "exit-auth":
            respond(rid, t, {"disposition": "started"})
            sys.stderr.write("authentication required: token expired\n")
            sys.stderr.flush()
            os._exit(1)
        elif mode == "extui":
            pending_ui = True
            emit({"type": "extension_ui_request", "id": "ui1",
                  "method": "confirm", "message": "allow?"})
        else:
            normal_turn()
    elif t == "abort":
        if mode in ("hang", "hang-once") and not os.path.exists(
                os.path.join(os.getcwd(), ".fake_pi_aborted")):
            with open(os.path.join(os.getcwd(), ".fake_pi_aborted"), "w") as f:
                f.write("1")
            emit({"type": "message_end", "message": {"role": "assistant",
                  "stopReason": "aborted"}})
            emit({"type": "agent_end"})
        respond(rid, t, {})
    sys.stdout.flush()
`

func writeFakePi(t *testing.T) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fake_pi.py")
	if err := os.WriteFile(script, []byte(fakePiScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func piTestOptions(script, argvDump string) PiOptions {
	return PiOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return 5 * time.Minute },
	}
}

func TestPiModeMapping(t *testing.T) {
	if got := piModeFor("plan", false); got != "plan" {
		t.Fatalf("plan mode: %q", got)
	}
	if got := piModeFor("accept-edits", false); got != "accept-edits" {
		t.Fatalf("accept-edits mode: %q", got)
	}
	if got := piModeFor("auto", false); got != "auto" {
		t.Fatalf("auto mode: %q", got)
	}
	if got := piModeFor("plan", true); got != "plan" {
		t.Fatalf("bypass must not escalate read-only plan mode: %q", got)
	}
	if got := piModeFor("accept-edits", true); got != "auto" {
		t.Fatalf("bypass should widen accept-edits to auto: %q", got)
	}
	if got := piToolsArg("plan"); got != "read,grep,find,ls" {
		t.Fatalf("plan tools: %q", got)
	}
	if got := piToolsArg("accept-edits"); got != "read,write,edit,grep,find,ls" {
		t.Fatalf("accept-edits tools: %q", got)
	}
	if got := piToolsArg("auto"); got != "" {
		t.Fatalf("auto tools should be empty: %q", got)
	}
}

func TestPiRuntimeTwoTurnsAndEvents(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)
	dump := filepath.Join(t.TempDir(), "argv.txt")
	t.Setenv("FAKE_PI_ARGV_DUMP", dump)

	rt := NewPiRuntime(piTestOptions(script, dump))
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "pi-agent", Name: "Pi Agent", Mode: "auto", Model: "prov/m1", Effort: "high"}
	th := store.Thread{ID: "th-1", WorkspacePath: ws}

	sid, err := rt.EnsureSession(ctx, agent, th, "sys prompt")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if sid == "" || !strings.Contains(sid, "sess-fake.jsonl") {
		t.Fatalf("unexpected session key: %q", sid)
	}

	// auto mode must not pass --tools, but initPrompt must reach pi via
	// --append-system-prompt so role prompts survive process spawns.
	argvBytes, _ := os.ReadFile(dump)
	if strings.Contains(string(argvBytes), "--tools") {
		t.Fatalf("auto mode should not restrict tools, argv=%q", argvBytes)
	}
	if !strings.Contains(string(argvBytes), "--append-system-prompt") ||
		!strings.Contains(string(argvBytes), "sys prompt") {
		t.Fatalf("expected --append-system-prompt sys prompt, argv=%q", argvBytes)
	}

	var kinds []string
	var texts []string
	reply, err := rt.RunTurn(ctx, sid, "hello", func(ev Event) {
		kinds = append(kinds, ev.Kind)
		texts = append(texts, ev.Text)
	})
	if err != nil {
		t.Fatalf("runturn: %v", err)
	}
	if reply != "Hello \n\nworld" {
		t.Fatalf("unexpected reply: %q", reply)
	}
	if !contains(kinds, "text") || !contains(kinds, "tool") || !contains(kinds, "usage") {
		t.Fatalf("missing event kinds: %v", kinds)
	}

	// Second turn on the same session reuses the process.
	reply2, err := rt.RunTurn(ctx, sid, "again", nil)
	if err != nil || reply2 != "Hello \n\nworld" {
		t.Fatalf("second runturn: reply=%q err=%v", reply2, err)
	}
}

func TestPiRuntimePlanModeToolsAndResume(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)
	dump := filepath.Join(t.TempDir(), "argv.txt")
	t.Setenv("FAKE_PI_ARGV_DUMP", dump)

	rt1 := NewPiRuntime(piTestOptions(script, dump))
	agent := store.Agent{ID: "pi-plan", Name: "Pi Plan", Mode: "plan"}
	th := store.Thread{ID: "th-1", WorkspacePath: ws}

	sid, err := rt1.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	argvBytes, _ := os.ReadFile(dump)
	argv := string(argvBytes)
	if !strings.Contains(argv, "--tools") || !strings.Contains(argv, "read,grep,find,ls") {
		t.Fatalf("plan mode should restrict tools, argv=%q", argv)
	}
	rt1.Shutdown()

	// A fresh runtime (simulating daemon restart) resumes via --session <key>.
	rt2 := NewPiRuntime(piTestOptions(script, dump))
	t.Cleanup(rt2.Shutdown)
	sid2, err := rt2.ResumeSession(ctx, sid, agent, th, "")
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if sid2 != sid {
		t.Fatalf("resume returned different key: %q vs %q", sid2, sid)
	}
	argvBytes, _ = os.ReadFile(dump)
	if !strings.Contains(string(argvBytes), "--session") || !strings.Contains(string(argvBytes), sid) {
		t.Fatalf("expected --session %s in argv, got %q", sid, argvBytes)
	}
	reply, err := rt2.RunTurn(ctx, sid2, "continue", nil)
	if err != nil || reply != "Hello \n\nworld" {
		t.Fatalf("resumed runturn: reply=%q err=%v", reply, err)
	}
}

func TestPiRuntimeCancelAndAuth(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)

	t.Run("cancel", func(t *testing.T) {
		t.Setenv("FAKE_PI_MODE", "hang")
		rt := NewPiRuntime(piTestOptions(script, ""))
		t.Cleanup(rt.Shutdown)
		agent := store.Agent{ID: "a", Mode: "auto"}
		th := store.Thread{ID: "th-c", WorkspacePath: ws}
		sid, err := rt.EnsureSession(ctx, agent, th, "")
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		cctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err = rt.RunTurn(cctx, sid, "hang", nil)
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatalf("expected ctx error, got %v", err)
		}
		if time.Since(start) > 5*time.Second {
			t.Fatalf("cancel took too long")
		}
		// Session survives cancel: next turn works after switching mode is
		// not possible per-process, but a new prompt on same proc still works
		// only if fake leaves hang mode; instead just ensure Cancel is safe.
		if err := rt.Cancel(sid); err != nil {
			t.Fatalf("cancel: %v", err)
		}
	})

	t.Run("auth", func(t *testing.T) {
		t.Setenv("FAKE_PI_MODE", "auth")
		rt := NewPiRuntime(piTestOptions(script, ""))
		t.Cleanup(rt.Shutdown)
		agent := store.Agent{ID: "a", Mode: "auto"}
		th := store.Thread{ID: "th-a", WorkspacePath: ws}
		sid, err := rt.EnsureSession(ctx, agent, th, "")
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		if _, err := rt.RunTurn(ctx, sid, "hi", nil); !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})

	t.Run("auth object errorMessage", func(t *testing.T) {
		t.Setenv("FAKE_PI_MODE", "authobj")
		rt := NewPiRuntime(piTestOptions(script, ""))
		t.Cleanup(rt.Shutdown)
		agent := store.Agent{ID: "a", Mode: "auto"}
		th := store.Thread{ID: "th-ao", WorkspacePath: ws}
		sid, err := rt.EnsureSession(ctx, agent, th, "")
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		_, err = rt.RunTurn(ctx, sid, "hi", nil)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired from object errorMessage, got %v", err)
		}
	})
}

func TestPiRuntimeCancelThenRerun(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)
	t.Setenv("FAKE_PI_MODE", "hang-once")

	rt := NewPiRuntime(piTestOptions(script, ""))
	t.Cleanup(rt.Shutdown)
	agent := store.Agent{ID: "a", Mode: "auto"}
	th := store.Thread{ID: "th-cr", WorkspacePath: ws}
	sid, err := rt.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}

	cctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if _, err := rt.RunTurn(cctx, sid, "hang", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline error, got %v", err)
	}

	// After abort settles, the same session must accept a new turn.
	reply, err := rt.RunTurn(ctx, sid, "again", nil)
	if err != nil {
		t.Fatalf("rerun after cancel: %v", err)
	}
	if reply != "Hello \n\nworld" {
		t.Fatalf("unexpected reply after cancel: %q", reply)
	}
}

func TestPiRuntimeCrashAndRecover(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)
	t.Setenv("FAKE_PI_MODE", "crash-once")

	rt := NewPiRuntime(piTestOptions(script, ""))
	t.Cleanup(rt.Shutdown)
	agent := store.Agent{ID: "a", Mode: "auto"}
	th := store.Thread{ID: "th-crash", WorkspacePath: ws}
	sid, err := rt.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}

	if _, err := rt.RunTurn(ctx, sid, "crash", nil); err == nil ||
		!strings.Contains(err.Error(), "exited") {
		t.Fatalf("expected process exit error, got %v", err)
	}

	// The dead process is respawned and the persisted session resumed.
	reply, err := rt.RunTurn(ctx, sid, "recover", nil)
	if err != nil {
		t.Fatalf("recover after crash: %v", err)
	}
	if reply != "Hello \n\nworld" {
		t.Fatalf("unexpected reply after recovery: %q", reply)
	}
}

func TestPiRuntimeAcceptEditsToolsAndModeChange(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)
	dump := filepath.Join(t.TempDir(), "argv.txt")
	t.Setenv("FAKE_PI_ARGV_DUMP", dump)

	rt := NewPiRuntime(piTestOptions(script, dump))
	t.Cleanup(rt.Shutdown)
	th := store.Thread{ID: "th-m", WorkspacePath: ws}

	// accept-edits: editing tools but no bash.
	agent := store.Agent{ID: "a", Mode: "accept-edits"}
	sid, err := rt.EnsureSession(ctx, agent, th, "role")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	argvBytes, _ := os.ReadFile(dump)
	argv := string(argvBytes)
	for _, want := range []string{"--tools", "read,write,edit,grep,find,ls"} {
		if !strings.Contains(argv, want) {
			t.Fatalf("accept-edits argv missing %q: %q", want, argv)
		}
	}

	// Widening to auto respawns the process on the same session and drops
	// the tool restriction instead of silently keeping stale argv.
	agentAuto := store.Agent{ID: "a", Mode: "auto"}
	if _, err := rt.ResumeSession(ctx, sid, agentAuto, th, ""); err != nil {
		t.Fatalf("resume for mode change: %v", err)
	}
	if _, err := rt.RunTurn(ctx, sid, "go", nil); err != nil {
		t.Fatalf("runturn after mode change: %v", err)
	}
	argvBytes, _ = os.ReadFile(dump)
	argv = string(argvBytes)
	if strings.Contains(argv, "--tools") {
		t.Fatalf("auto respawn should drop --tools, argv=%q", argv)
	}
	if !strings.Contains(argv, "--session") || !strings.Contains(argv, "--append-system-prompt") {
		t.Fatalf("respawn should keep session and system prompt, argv=%q", argv)
	}
}

func TestPiRuntimeExtensionUIFailClosed(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)
	t.Setenv("FAKE_PI_MODE", "extui")
	uiDump := filepath.Join(t.TempDir(), "ui.jsonl")
	t.Setenv("FAKE_PI_UI_DUMP", uiDump)

	rt := NewPiRuntime(piTestOptions(script, ""))
	t.Cleanup(rt.Shutdown)
	agent := store.Agent{ID: "a", Mode: "auto"}
	th := store.Thread{ID: "th-ui", WorkspacePath: ws}
	sid, err := rt.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}

	reply, err := rt.RunTurn(ctx, sid, "hi", nil)
	if err != nil {
		t.Fatalf("runturn with extension ui: %v", err)
	}
	if reply != "Hello \n\nworld" {
		t.Fatalf("unexpected reply: %q", reply)
	}

	// The extension dialog must have been answered with cancellation so a
	// permission-style extension fails closed rather than hanging the turn.
	deadline := time.Now().Add(2 * time.Second)
	var data []byte
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(uiDump)
		if len(data) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(string(data), `"cancelled": true`) {
		t.Fatalf("expected cancelled extension_ui_response, got %q", data)
	}
}

func TestPiModelDiscovery(t *testing.T) {
	script := writeFakePi(t)
	d := NewModelDiscoverer(ModelDiscovererOptions{
		PiCommand:    script,
		TTL:          time.Minute,
		ProbeTimeout: 5 * time.Second,
	})
	res, err := d.Discover(context.Background(), "pi", true)
	if err != nil {
		t.Fatalf("discover pi: %v", err)
	}
	if res.DefaultModel != "prov/m1" {
		t.Fatalf("unexpected default model: %+v", res)
	}
	if len(res.Models) != 2 {
		t.Fatalf("expected 2 chat models (image filtered), got %+v", res.Models)
	}
	var m1, m2 *ModelOption
	for i := range res.Models {
		switch res.Models[i].ID {
		case "prov/m1":
			m1 = &res.Models[i]
		case "prov2/m2":
			m2 = &res.Models[i]
		}
	}
	if m1 == nil || len(m1.Efforts) != len(piThinkingLevels) || m1.Efforts[0] != "off" {
		t.Fatalf("expected full thinking levels on reasoning model prov/m1, got %+v", res.Models)
	}
	if m2 == nil || len(m2.Efforts) != 0 {
		t.Fatalf("expected no efforts on non-reasoning model prov2/m2, got %+v", res.Models)
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func TestPiRuntimeConfirmedModel(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)

	rt := NewPiRuntime(piTestOptions(script, ""))
	t.Cleanup(rt.Shutdown)

	// Agent with configured model: set_model is applied, then get_state
	// reports the confirmed "provider/modelId" composite.
	agent := store.Agent{ID: "pi-1", Name: "Pi", Mode: "auto", Model: "prov/m1"}
	sid, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if got := rt.ConfirmedModel(sid); got != "prov/m1" {
		t.Fatalf("expected confirmed model prov/m1, got %q", got)
	}

	// Switching model on ResumeSession updates the confirmed model.
	agentSwitched := store.Agent{ID: "pi-1", Name: "Pi", Mode: "auto", Model: "prov2/m2"}
	if _, err := rt.ResumeSession(ctx, sid, agentSwitched, store.Thread{ID: "th-1", WorkspacePath: ws}, ""); err != nil {
		t.Fatalf("resume switched: %v", err)
	}
	if got := rt.ConfirmedModel(sid); got != "prov2/m2" {
		t.Fatalf("expected confirmed model prov2/m2 after resume, got %q", got)
	}

	// Agent without configured model and pi disclosing none: empty.
	rt2 := NewPiRuntime(piTestOptions(script, ""))
	t.Cleanup(rt2.Shutdown)
	sid2, err := rt2.EnsureSession(ctx, store.Agent{ID: "pi-2", Name: "Pi2", Mode: "auto"}, store.Thread{ID: "th-2", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatalf("ensure2: %v", err)
	}
	if got := rt2.ConfirmedModel(sid2); got != "" {
		t.Fatalf("expected empty confirmed model, got %q", got)
	}
	if got := rt2.ConfirmedModel("missing"); got != "" {
		t.Fatalf("expected empty for unknown session, got %q", got)
	}
}

func waitPiWarmProc(t *testing.T, rt *PiRuntime, key string) *piProc {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rt.mu.Lock()
		if q := rt.warm[key]; len(q) > 0 && !q[0].proc.isDead() {
			p := q[0].proc
			rt.mu.Unlock()
			return p
		}
		rt.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("warm proc did not appear for key")
	return nil
}

func TestPiRuntimeWarmProcReusedByEnsureSession(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)

	opts := piTestOptions(script, "")
	opts.MaxWarmProcs = func() int { return 2 }
	rt := NewPiRuntime(opts)
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "pi-agent", Name: "Pi", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: ws}

	if _, err := rt.EnsureSession(ctx, agent, th, "sys prompt"); err != nil {
		t.Fatalf("ensure1: %v", err)
	}
	mode := piModeFor(agent.Mode, false)
	key := piWarmKey(ws, mode, "sys prompt")
	warmProc := waitPiWarmProc(t, rt, key)

	// Same spawn args -> warm proc is consumed by the next EnsureSession.
	sid2, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-2", WorkspacePath: ws}, "sys prompt")
	if err != nil {
		t.Fatalf("ensure2: %v", err)
	}
	rt.mu.Lock()
	got := rt.sessions[sid2].proc
	rt.mu.Unlock()
	if got != warmProc {
		t.Fatal("expected EnsureSession to consume the warm proc")
	}

	// A different initPrompt changes the spawn argv (--append-system-prompt),
	// so its warm entries live under a different fingerprint.
	sid3, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-3", WorkspacePath: ws}, "other prompt")
	if err != nil {
		t.Fatalf("ensure3: %v", err)
	}
	rt.mu.Lock()
	got3 := rt.sessions[sid3].proc
	rt.mu.Unlock()
	if got3 == warmProc {
		t.Fatal("warm proc must not be consumed across different init prompts")
	}

	// The "other prompt" warm proc spawned after sid3's ensure must remain
	// unconsumed — and alive — when a later "sys prompt" ensure runs.
	otherKey := piWarmKey(ws, mode, "other prompt")
	warmOther := waitPiWarmProc(t, rt, otherKey)
	sid4, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-4", WorkspacePath: ws}, "sys prompt")
	if err != nil {
		t.Fatalf("ensure4: %v", err)
	}
	rt.mu.Lock()
	got4 := rt.sessions[sid4].proc
	rt.mu.Unlock()
	if got4 == warmOther {
		t.Fatal("sys-prompt ensure consumed the other-prompt warm proc")
	}
	if warmOther.isDead() {
		t.Fatal("unconsumed warm proc was killed")
	}
	rt.mu.Lock()
	stillQueued := false
	for _, w := range rt.warm[otherKey] {
		if w.proc == warmOther {
			stillQueued = true
			break
		}
	}
	rt.mu.Unlock()
	if !stillQueued {
		t.Fatal("other-prompt warm proc missing from its fingerprint queue")
	}
}

func TestPiRuntimeWarmProcLateExpiryKeepsConsumedProc(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakePi(t)

	opts := piTestOptions(script, "")
	opts.MaxWarmProcs = func() int { return 1 }
	rt := NewPiRuntime(opts)
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "pi-agent", Name: "Pi", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: ws}
	if _, err := rt.EnsureSession(ctx, agent, th, "sys prompt"); err != nil {
		t.Fatalf("ensure1: %v", err)
	}
	mode := piModeFor(agent.Mode, false)
	key := piWarmKey(ws, mode, "sys prompt")
	warmProc := waitPiWarmProc(t, rt, key)
	rt.mu.Lock()
	var entry *piWarmProc
	for _, w := range rt.warm[key] {
		if w.proc == warmProc {
			entry = w
			break
		}
	}
	rt.mu.Unlock()
	if entry == nil {
		t.Fatal("warm queue entry not found")
	}

	sid2, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-2", WorkspacePath: ws}, "sys prompt")
	if err != nil {
		t.Fatalf("ensure2: %v", err)
	}
	rt.mu.Lock()
	got := rt.sessions[sid2].proc
	rt.mu.Unlock()
	if got != warmProc {
		t.Fatal("expected warm proc consumption")
	}

	// A late idle-timer callback for the consumed entry must not find it
	// and must not kill the session-owned proc.
	rt.expireWarmProc(key, entry)
	if warmProc.isDead() {
		t.Fatal("late warm expiry killed a proc owned by a live session")
	}
}

func TestPiRuntimeWarmConsumeEvictsIdleSessions(t *testing.T) {
	ctx := context.Background()
	wsA := t.TempDir()
	wsB := t.TempDir()
	script := writeFakePi(t)

	opts := piTestOptions(script, "")
	opts.MaxIdleProcs = func() int { return 2 } // idle target = 1
	opts.MaxWarmProcs = func() int { return 2 }
	rt := NewPiRuntime(opts)
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "pi-agent", Name: "Pi", Mode: "auto"}
	mode := piModeFor(agent.Mode, false)
	keyB := piWarmKey(wsB, mode, "sys prompt")

	sidA, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-a", WorkspacePath: wsA}, "sys prompt")
	if err != nil {
		t.Fatalf("ensureA: %v", err)
	}
	sidB, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-b", WorkspacePath: wsB}, "sys prompt")
	if err != nil {
		t.Fatalf("ensureB: %v", err)
	}
	warmB := waitPiWarmProc(t, rt, keyB)

	// Two idle sessions exceed the budget of 1; consuming the warm proc
	// must evict the oldest idle session proc like a fresh spawn would.
	sidC, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-c", WorkspacePath: wsB}, "sys prompt")
	if err != nil {
		t.Fatalf("ensureC: %v", err)
	}
	rt.mu.Lock()
	procA := rt.sessions[sidA].proc
	procB := rt.sessions[sidB].proc
	procC := rt.sessions[sidC].proc
	rt.mu.Unlock()
	if procA != nil {
		t.Fatal("expected oldest idle session proc evicted on warm consume")
	}
	if procB == nil {
		t.Fatal("younger idle session proc should have survived")
	}
	if procC != warmB {
		t.Fatal("expected warm proc consumed by third session")
	}
}
