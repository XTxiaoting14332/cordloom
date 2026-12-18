package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/store"
)

// fakeKimiScript emulates `kimi acp` (ACP JSON-RPC over stdio) closely
// enough to exercise session config, permission requests, resume, cancel,
// crash recovery and auth failures. Interesting traffic is appended to the
// file named by FAKE_KIMI_DUMP.
const fakeKimiScript = `#!/usr/bin/env python3
import sys, json, os

mode = os.environ.get("FAKE_KIMI_MODE", "ok")
dump_path = os.environ.get("FAKE_KIMI_DUMP")
marker = os.path.join(os.getcwd(), ".fake_kimi_state")
seq = 0
last_sid = None
pending_perm = {}

CONFIG = [
  {"type": "select", "id": "model", "name": "Model", "category": "model",
   "currentValue": "kimi-code/kimi-for-coding",
   "options": [{"value": "kimi-code/kimi-for-coding", "name": "Kimi For Coding"}]},
  {"type": "select", "id": "thinking", "name": "Thinking", "category": "thought_level",
   "currentValue": "high",
   "options": [{"value": "low"}, {"value": "high"}, {"value": "max"}]},
  {"type": "select", "id": "mode", "name": "Mode", "category": "mode",
   "currentValue": "default",
   "options": [{"value": "default"}, {"value": "plan"}, {"value": "auto"}, {"value": "yolo"}]},
]

def dump(rec):
    if dump_path:
        with open(dump_path, "a") as f:
            f.write(json.dumps(rec) + "\n")

def send(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

def result(mid, res):
    send({"jsonrpc": "2.0", "id": mid, "result": res})

def session_result(sid):
    return {"sessionId": sid, "configOptions": CONFIG,
            "modes": {"currentModeId": "default",
                      "availableModes": [{"id": "default"}, {"id": "plan"},
                                         {"id": "auto"}, {"id": "yolo"}]}}

def text_turn(mid, tag):
    global seq
    seq += 1
    send({"jsonrpc": "2.0", "method": "session/update",
          "params": {"sessionId": last_sid, "update": {
              "sessionUpdate": "agent_message_chunk",
              "content": {"type": "text", "text": "%s-%d" % (tag, seq)}}}})
    send({"jsonrpc": "2.0", "method": "session/update",
          "params": {"sessionId": last_sid, "update": {
              "sessionUpdate": "usage_update",
              "used": 11, "size": 100}}})
    result(mid, {"stopReason": "end_turn",
                 "usage": {"inputTokens": 7, "outputTokens": 3}})

def once_or(marker_name):
    p = os.path.join(os.getcwd(), marker_name)
    if os.path.exists(p):
        return True
    with open(p, "w") as f:
        f.write("1")
    return False

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    m = msg.get("method")

    # Response to a session/request_permission we issued.
    if m is None and mid is not None and mid in pending_perm:
        pmid = pending_perm.pop(mid)
        outcome = (msg.get("result") or {}).get("outcome") or {}
        dump({"permission": outcome})
        text_turn(pmid, "perm")
        continue

    if m == "initialize":
        result(mid, {"protocolVersion": 1,
                     "agentCapabilities": {"loadSession": True,
                                           "sessionCapabilities": {"resume": {}},
                                           "promptCapabilities": {"image": True}},
                     "agentInfo": {"name": "Kimi Code CLI", "version": "2.10.0"}})
    elif m == "session/new":
        seq += 1
        last_sid = "sess-%d-%d" % (os.getpid(), seq)
        dump({"session/new": msg.get("params")})
        result(mid, session_result(last_sid))
    elif m == "session/resume":
        dump({"session/resume": msg.get("params")})
        if mode == "resume-fail":
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32601, "message": "resume unsupported"}})
        else:
            last_sid = (msg.get("params") or {}).get("sessionId")
            result(mid, session_result(last_sid))
    elif m == "session/load":
        dump({"session/load": msg.get("params")})
        last_sid = (msg.get("params") or {}).get("sessionId")
        result(mid, session_result(last_sid))
    elif m == "session/set_mode":
        dump({"set_mode": (msg.get("params") or {}).get("modeId")})
        result(mid, {})
    elif m == "session/set_config_option":
        p = msg.get("params") or {}
        cid = p.get("configId")
        val = p.get("value")
        dump({"set_config_option": {"configId": cid, "value": val}})
        if cid == "model" and val:
            CONFIG[0]["currentValue"] = val
        result(mid, {"configOptions": CONFIG})
    elif m == "session/set_model":
        val = (msg.get("params") or {}).get("modelId")
        dump({"set_model": val})
        if val:
            CONFIG[0]["currentValue"] = val
        result(mid, {})
    elif m == "session/prompt":
        last_sid = (msg.get("params") or {}).get("sessionId")
        dump({"prompt": (msg.get("params") or {}).get("prompt")})
        if mode == "auth":
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32000,
                            "message": "Authentication required: subscription does not have access"}})
        elif mode == "hang" or (mode == "hang-once" and not once_or(".fake_kimi_hung")):
            pass
        elif mode == "crash" or (mode == "crash-once" and not once_or(".fake_kimi_crashed")):
            sys.stdout.flush()
            os._exit(1)
        elif mode == "perm":
            pid = "perm-%d" % seq
            seq += 1
            pending_perm[pid] = mid
            options = [
                {"optionId": "allow_once", "kind": "allow_once", "name": "Allow once"},
                {"optionId": "allow_always", "kind": "allow_always", "name": "Always allow"},
                {"optionId": "reject_once", "kind": "reject_once", "name": "Reject"}]
            if os.environ.get("FAKE_KIMI_PERM_NO_ONCE"):
                options = [o for o in options if o["optionId"] != "allow_once"]
            send({"jsonrpc": "2.0", "id": pid,
                  "method": "session/request_permission",
                  "params": {
                      "sessionId": last_sid,
                      "toolCall": {"toolCallId": "tc1", "kind": "execute",
                                   "title": "run_command",
                                   "rawInput": {"command": "rm -rf build/"},
                                   "locations": []},
                      "options": options}})
        else:
            text_turn(mid, "pong")
    sys.stdout.flush()
`

func writeFakeKimi(t *testing.T) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fake_kimi.py")
	if err := os.WriteFile(script, []byte(fakeKimiScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func kimiTestOptions(script, dump string, coord *approval.Coordinator) ACPOptions {
	return ACPOptions{
		Command:          "python3",
		Args:             []string{script},
		ModeMap:          map[string]string{"plan": "plan", "accept-edits": "default", "auto": "auto"},
		ThinkingConfigID: "thinking",
		Coordinator:      coord,
		MaxIdleProcs:     func() int { return 4 },
		IdleTimeout:      func() time.Duration { return 5 * time.Minute },
		ApprovalTimeout:  func() time.Duration { return 10 * time.Second },
	}
}

func kimiDumpRecords(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

func kimiNewStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	return st
}

func TestKimiACPSessionConfigAndTwoTurns(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)
	dump := filepath.Join(t.TempDir(), "kimi.jsonl")
	t.Setenv("FAKE_KIMI_DUMP", dump)

	rt := NewACPRuntime(kimiTestOptions(script, dump, nil))
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "k", Name: "Kimi", Mode: "accept-edits",
		Model: "kimi-code/kimi-for-coding", Effort: "high"}
	th := store.Thread{ID: "th-k", WorkspacePath: ws}

	sid, err := rt.EnsureSession(ctx, agent, th, "you are kimi agent")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if sid == "" {
		t.Fatal("empty session id")
	}

	recs := kimiDumpRecords(t, dump)
	var sawNew, sawMode, sawModel, sawThinking bool
	for _, r := range recs {
		if p, ok := r["session/new"].(map[string]any); ok {
			sawNew = true
			if p["cwd"] != ws {
				t.Fatalf("session/new cwd = %v, want %s", p["cwd"], ws)
			}
			meta, _ := p["_meta"].(map[string]any)
			sp, _ := meta["systemPrompt"].(map[string]any)
			if sp["append"] != "you are kimi agent" {
				t.Fatalf("systemPrompt.append missing: %v", p["_meta"])
			}
		}
		if r["set_mode"] == "default" {
			sawMode = true
		}
		if co, ok := r["set_config_option"].(map[string]any); ok {
			if co["configId"] == "model" && co["value"] == "kimi-code/kimi-for-coding" {
				sawModel = true
			}
			if co["configId"] == "thinking" && co["value"] == "high" {
				sawThinking = true
			}
		}
	}
	if !sawNew || !sawMode || !sawModel || !sawThinking {
		t.Fatalf("missing config calls: new=%v mode=%v model=%v thinking=%v recs=%v",
			sawNew, sawMode, sawModel, sawThinking, recs)
	}

	// session/new consumes seq 1, so turns reply pong-2 / pong-3.
	reply1, err := rt.RunTurn(ctx, sid, "hi", nil)
	if err != nil || reply1 != "pong-2" {
		t.Fatalf("turn1: reply=%q err=%v", reply1, err)
	}
	reply2, err := rt.RunTurn(ctx, sid, "again", nil)
	if err != nil || reply2 != "pong-3" {
		t.Fatalf("turn2: reply=%q err=%v", reply2, err)
	}
}

func TestACPRuntimeResumeAndLoadSendSystemPromptMeta(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)

	assertMeta := func(t *testing.T, dump, method string) {
		t.Helper()
		for _, r := range kimiDumpRecords(t, dump) {
			params, ok := r[method].(map[string]any)
			if !ok {
				continue
			}
			meta, _ := params["_meta"].(map[string]any)
			sp, _ := meta["systemPrompt"].(map[string]any)
			if sp["append"] != "identity prompt" {
				t.Fatalf("%s systemPrompt.append = %v, params=%v", method, sp["append"], params)
			}
			return
		}
		t.Fatalf("missing %s record in dump %s", method, dump)
	}

	t.Run("resume", func(t *testing.T) {
		dump := filepath.Join(t.TempDir(), "kimi.jsonl")
		t.Setenv("FAKE_KIMI_DUMP", dump)
		rt := NewACPRuntime(kimiTestOptions(script, dump, nil))
		t.Cleanup(rt.Shutdown)
		rt2 := NewACPRuntime(kimiTestOptions(script, dump, nil))
		t.Cleanup(rt2.Shutdown)

		agent := store.Agent{ID: "k", Name: "Kimi"}
		th := store.Thread{ID: "th-resume-meta", WorkspacePath: ws}
		sid, err := rt.EnsureSession(ctx, agent, th, "identity prompt")
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		if _, err := rt2.ResumeSession(ctx, sid, agent, th, "identity prompt"); err != nil {
			t.Fatalf("resume: %v", err)
		}
		assertMeta(t, dump, "session/resume")
	})

	t.Run("load fallback", func(t *testing.T) {
		t.Setenv("FAKE_KIMI_MODE", "resume-fail")
		dump := filepath.Join(t.TempDir(), "kimi.jsonl")
		t.Setenv("FAKE_KIMI_DUMP", dump)
		rt := NewACPRuntime(kimiTestOptions(script, dump, nil))
		t.Cleanup(rt.Shutdown)
		rt2 := NewACPRuntime(kimiTestOptions(script, dump, nil))
		t.Cleanup(rt2.Shutdown)

		agent := store.Agent{ID: "k", Name: "Kimi"}
		th := store.Thread{ID: "th-load-meta", WorkspacePath: ws}
		sid, err := rt.EnsureSession(ctx, agent, th, "identity prompt")
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		if _, err := rt2.ResumeSession(ctx, sid, agent, th, "identity prompt"); err != nil {
			t.Fatalf("resume: %v", err)
		}
		assertMeta(t, dump, "session/load")
	})
}

// PrefixInitPrompt prepends initPrompt to the first session/prompt only,
// for ACP servers (kimi) that ignore _meta.systemPrompt.append.
func TestKimiACPPrefixInitPrompt(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)
	dump := filepath.Join(t.TempDir(), "kimi.jsonl")
	t.Setenv("FAKE_KIMI_DUMP", dump)

	opts := kimiTestOptions(script, dump, nil)
	opts.PrefixInitPrompt = true
	rt := NewACPRuntime(opts)
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "k", Mode: "accept-edits"}
	th := store.Thread{ID: "th-prefix", WorkspacePath: ws}
	sid, err := rt.EnsureSession(ctx, agent, th, "ROLE-X")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if _, err := rt.RunTurn(ctx, sid, "hi", nil); err != nil {
		t.Fatalf("turn1: %v", err)
	}
	if _, err := rt.RunTurn(ctx, sid, "again", nil); err != nil {
		t.Fatalf("turn2: %v", err)
	}

	var texts []string
	for _, r := range kimiDumpRecords(t, dump) {
		if blocks, ok := r["prompt"].([]any); ok {
			for _, b := range blocks {
				if bm, ok := b.(map[string]any); ok {
					if tx, ok := bm["text"].(string); ok {
						texts = append(texts, tx)
					}
				}
			}
		}
	}
	if len(texts) != 2 {
		t.Fatalf("expected 2 prompt texts, got %v", texts)
	}
	if texts[0] != "ROLE-X\n\nhi" {
		t.Fatalf("first prompt not prefixed: %q", texts[0])
	}
	if texts[1] != "again" {
		t.Fatalf("second prompt unexpectedly prefixed: %q", texts[1])
	}
}

func decidePendingApproval(t *testing.T, st *store.Store, coord *approval.Coordinator,
	threadID, decision string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		app, err := st.GetPendingApprovalByThread(context.Background(), threadID)
		if err == nil && app != nil {
			if _, err := coord.Decide(context.Background(), app.ID, decision); err != nil {
				t.Fatalf("decide %s: %v", decision, err)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no pending approval appeared for thread %s", threadID)
}

func TestKimiACPRequestPermissionAllowAndReject(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name     string
		mode     string
		decision string
		wantOpt  string
	}{
		{"allow", "approved", "approved", "allow_once"},
		{"reject", "rejected", "rejected", "reject_once"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ws := t.TempDir()
			script := writeFakeKimi(t)
			dump := filepath.Join(t.TempDir(), "kimi.jsonl")
			t.Setenv("FAKE_KIMI_MODE", "perm")
			t.Setenv("FAKE_KIMI_DUMP", dump)

			st := kimiNewStore(t)
			coord := approval.NewCoordinator(st, nil)
			rt := NewACPRuntime(kimiTestOptions(script, dump, coord))
			t.Cleanup(rt.Shutdown)

			agent := store.Agent{ID: "k", Mode: "accept-edits"}
			th := store.Thread{ID: "th-" + tc.name, WorkspacePath: ws}
			sid, err := rt.EnsureSession(ctx, agent, th, "")
			if err != nil {
				t.Fatalf("ensure: %v", err)
			}

			metaCtx := WithTurnMeta(ctx, TurnMeta{RunID: "run-" + tc.name})
			type res struct {
				reply string
				err   error
			}
			ch := make(chan res, 1)
			go func() {
				r, e := rt.RunTurn(metaCtx, sid, "delete build dir", nil)
				ch <- res{r, e}
			}()
			decidePendingApproval(t, st, coord, th.ID, tc.decision)
			select {
			case r := <-ch:
				if r.err != nil {
					t.Fatalf("runturn: %v", r.err)
				}
				if !strings.HasPrefix(r.reply, "perm-") {
					t.Fatalf("unexpected reply %q", r.reply)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("runturn did not finish after approval decision")
			}

			// ACP outcome shape: {"outcome": {"outcome":"selected","optionId":"..."}}
			found := false
			for _, rec := range kimiDumpRecords(t, dump) {
				raw, _ := json.Marshal(rec["permission"])
				if strings.Contains(string(raw), tc.wantOpt) {
					found = true
				}
			}
			if !found {
				t.Fatalf("expected permission optionId %q, recs=%v", tc.wantOpt,
					kimiDumpRecords(t, dump))
			}
		})
	}
}

// TestKimiACPBypassPermissionSingleUse verifies that a thread-bypass
// approval of a high-risk command (the rm -rf case from the bug report)
// only ever selects a single-use allow option — never allow_always, which
// would keep auto-approving inside the agent client after !bypass off.
// It also covers toggling back to human approval, the plan hard-deny, and
// the fail-closed case where the agent offers no single-use allow option.
func TestKimiACPBypassPermissionSingleUse(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)
	dump := filepath.Join(t.TempDir(), "kimi.jsonl")
	t.Setenv("FAKE_KIMI_MODE", "perm")
	t.Setenv("FAKE_KIMI_DUMP", dump)

	st := kimiNewStore(t)
	coord := approval.NewCoordinator(st, nil)
	rt := NewACPRuntime(kimiTestOptions(script, dump, coord))
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "k", Mode: "accept-edits"}
	th := store.Thread{ID: "th-bypass-perm", WorkspacePath: ws}
	sid, err := rt.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}

	// bypass stands in for the scheduler's live !bypass state.
	var bypass int32
	metaCtx := WithTurnMeta(ctx, TurnMeta{
		RunID:    "run-bypass-perm",
		ThreadID: th.ID,
		IsBypass: func() bool { return atomic.LoadInt32(&bypass) != 0 },
	})

	approvalCount := func() int {
		t.Helper()
		apps, err := st.ListApprovalsFiltered(ctx, "", th.ID, 20)
		if err != nil {
			t.Fatalf("list approvals: %v", err)
		}
		return len(apps)
	}
	// Each perm-mode turn appends exactly one {"permission": outcome}
	// record; outcomes[i] is the i-th permission reply sent to the agent.
	permissionOutcomes := func() []string {
		t.Helper()
		var out []string
		for _, rec := range kimiDumpRecords(t, dump) {
			if raw, ok := rec["permission"]; ok {
				b, _ := json.Marshal(raw)
				out = append(out, string(b))
			}
		}
		return out
	}
	// runTurnBypass expects the turn to complete without any coordinator
	// round-trip (bypass on, or plan hard-deny).
	runTurnBypass := func() {
		t.Helper()
		reply, err := rt.RunTurn(metaCtx, sid, "delete build dir", nil)
		if err != nil {
			t.Fatalf("runturn: %v", err)
		}
		if !strings.HasPrefix(reply, "perm-") {
			t.Fatalf("unexpected reply %q", reply)
		}
	}
	// runTurnApproved expects the turn to park on a human approval which
	// we approve — exactly one coordinator request per turn.
	runTurnApproved := func() {
		t.Helper()
		ch := make(chan error, 1)
		go func() {
			_, err := rt.RunTurn(metaCtx, sid, "delete build dir", nil)
			ch <- err
		}()
		decidePendingApproval(t, st, coord, th.ID, "approved")
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("runturn: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("runturn did not finish after approval decision")
		}
	}

	// Turn 1: bypass on — auto-approved, must pick allow_once (never
	// allow_always) and must NOT create a coordinator approval record.
	atomic.StoreInt32(&bypass, 1)
	runTurnBypass()
	if got := approvalCount(); got != 0 {
		t.Fatalf("bypass turn created %d approval records, want 0", got)
	}

	// Turn 2: bypass off — restores the human approval path; an approved
	// High decision still selects the single-use option.
	atomic.StoreInt32(&bypass, 0)
	runTurnApproved()
	if got := approvalCount(); got != 1 {
		t.Fatalf("expected exactly 1 approval record after bypass-off turn, got %d", got)
	}

	// Turn 3: bypass back on — auto-approved again with allow_once; no
	// further approval records.
	atomic.StoreInt32(&bypass, 1)
	runTurnBypass()
	if got := approvalCount(); got != 1 {
		t.Fatalf("bypass re-enabled turn created extra approvals, got %d", got)
	}

	outcomes := permissionOutcomes()
	if len(outcomes) != 3 {
		t.Fatalf("expected 3 permission outcomes, got %v", outcomes)
	}
	for i, want := range []string{`"optionId":"allow_once"`, `"optionId":"allow_once"`, `"optionId":"allow_once"`} {
		if !strings.Contains(outcomes[i], want) {
			t.Fatalf("outcome[%d] = %s, want optionId %s", i, outcomes[i], want)
		}
		if strings.Contains(outcomes[i], "allow_always") {
			t.Fatalf("outcome[%d] granted permanent permission: %s", i, outcomes[i])
		}
	}

	// Plan mode stays hard-denied even with bypass on: the permission
	// reply must be a rejection and no approval record may appear.
	planAgent := store.Agent{ID: "kp", Name: "KimiPlan", Mode: "plan"}
	planTh := store.Thread{ID: "th-bypass-plan", WorkspacePath: ws}
	planSid, err := rt.EnsureSession(ctx, planAgent, planTh, "")
	if err != nil {
		t.Fatalf("plan ensure: %v", err)
	}
	planCtx := WithTurnMeta(ctx, TurnMeta{
		RunID:    "run-bypass-plan",
		ThreadID: planTh.ID,
		IsBypass: func() bool { return true },
	})
	reply, err := rt.RunTurn(planCtx, planSid, "delete build dir", nil)
	if err != nil {
		t.Fatalf("plan runturn: %v", err)
	}
	if !strings.HasPrefix(reply, "perm-") {
		t.Fatalf("unexpected plan reply %q", reply)
	}
	planApps, err := st.ListApprovalsFiltered(ctx, "", planTh.ID, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(planApps) != 0 {
		t.Fatalf("plan+bypass created %d approval records, want 0", len(planApps))
	}
	outcomes = permissionOutcomes()
	if len(outcomes) != 4 || !strings.Contains(outcomes[3], `"optionId":"reject_once"`) {
		t.Fatalf("plan outcome = %v, want reject_once", outcomes)
	}
}

// TestKimiACPBypassNoSingleUseOptionFailsClosed covers agents that offer
// no allow_once option: bypass must not fall back to allow_always (a
// permanent grant), so the reply fails closed to the reject option.
func TestKimiACPBypassNoSingleUseOptionFailsClosed(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)
	dump := filepath.Join(t.TempDir(), "kimi.jsonl")
	t.Setenv("FAKE_KIMI_MODE", "perm")
	t.Setenv("FAKE_KIMI_PERM_NO_ONCE", "1")
	t.Setenv("FAKE_KIMI_DUMP", dump)

	st := kimiNewStore(t)
	coord := approval.NewCoordinator(st, nil)
	rt := NewACPRuntime(kimiTestOptions(script, dump, coord))
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "k", Mode: "accept-edits"}
	th := store.Thread{ID: "th-bypass-no-once", WorkspacePath: ws}
	sid, err := rt.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	metaCtx := WithTurnMeta(ctx, TurnMeta{
		RunID:    "run-bypass-no-once",
		ThreadID: th.ID,
		IsBypass: func() bool { return true },
	})
	reply, err := rt.RunTurn(metaCtx, sid, "delete build dir", nil)
	if err != nil {
		t.Fatalf("runturn: %v", err)
	}
	if !strings.HasPrefix(reply, "perm-") {
		t.Fatalf("unexpected reply %q", reply)
	}
	for _, rec := range kimiDumpRecords(t, dump) {
		raw, _ := json.Marshal(rec["permission"])
		if strings.Contains(string(raw), "allow_always") {
			t.Fatalf("bypass granted permanent permission without a single-use option: %s", raw)
		}
		if strings.Contains(string(raw), `"optionId":"reject_once"`) {
			return
		}
	}
	t.Fatalf("expected fail-closed reject_once outcome, recs=%v", kimiDumpRecords(t, dump))
}

func TestKimiACPCancelRerunResumeAndCrash(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)
	dump := filepath.Join(t.TempDir(), "kimi.jsonl")

	t.Run("cancel then rerun", func(t *testing.T) {
		t.Setenv("FAKE_KIMI_MODE", "hang-once")
		t.Setenv("FAKE_KIMI_DUMP", dump)
		rt := NewACPRuntime(kimiTestOptions(script, dump, nil))
		t.Cleanup(rt.Shutdown)
		agent := store.Agent{ID: "k", Mode: "auto"}
		th := store.Thread{ID: "th-hang", WorkspacePath: ws}
		sid, err := rt.EnsureSession(ctx, agent, th, "")
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		cctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		if _, err := rt.RunTurn(cctx, sid, "hang", nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline, got %v", err)
		}
		reply, err := rt.RunTurn(ctx, sid, "again", nil)
		if err != nil || reply != "pong-1" {
			t.Fatalf("rerun after cancel: reply=%q err=%v", reply, err)
		}
	})

	t.Run("crash then resume", func(t *testing.T) {
		t.Setenv("FAKE_KIMI_MODE", "crash-once")
		t.Setenv("FAKE_KIMI_DUMP", dump)
		rt := NewACPRuntime(kimiTestOptions(script, dump, nil))
		t.Cleanup(rt.Shutdown)
		agent := store.Agent{ID: "k", Mode: "auto"}
		th := store.Thread{ID: "th-crash", WorkspacePath: ws}
		sid, err := rt.EnsureSession(ctx, agent, th, "")
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		if _, err := rt.RunTurn(ctx, sid, "boom", nil); err == nil {
			t.Fatal("expected crash error")
		}
		// Fresh runtime instance simulates daemon restart: session/resume.
		rt2 := NewACPRuntime(kimiTestOptions(script, dump, nil))
		t.Cleanup(rt2.Shutdown)
		sid2, err := rt2.ResumeSession(ctx, sid, agent, th, "")
		if err != nil {
			t.Fatalf("resume: %v", err)
		}
		reply, err := rt2.RunTurn(ctx, sid2, "recover", nil)
		if err != nil || reply != "pong-1" {
			t.Fatalf("post-resume turn: reply=%q err=%v", reply, err)
		}
		var sawResume bool
		for _, rec := range kimiDumpRecords(t, dump) {
			if _, ok := rec["session/resume"]; ok {
				sawResume = true
			}
		}
		if !sawResume {
			t.Fatal("expected session/resume call")
		}
	})
}

func TestKimiACPAuthRequired(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)
	dump := filepath.Join(t.TempDir(), "kimi.jsonl")
	t.Setenv("FAKE_KIMI_MODE", "auth")
	t.Setenv("FAKE_KIMI_DUMP", dump)

	rt := NewACPRuntime(kimiTestOptions(script, dump, nil))
	t.Cleanup(rt.Shutdown)
	agent := store.Agent{ID: "k", Mode: "auto"}
	th := store.Thread{ID: "th-auth", WorkspacePath: ws}
	sid, err := rt.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if _, err := rt.RunTurn(ctx, sid, "hi", nil); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired, got %v", err)
	}
}

func TestKimiACPConfirmedModel(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)
	dump := filepath.Join(t.TempDir(), "kimi.jsonl")
	t.Setenv("FAKE_KIMI_DUMP", dump)

	rt := NewACPRuntime(kimiTestOptions(script, dump, nil))
	t.Cleanup(rt.Shutdown)

	// Agent with explicit model+effort: set_config_option response carries
	// configOptions whose model currentValue confirms the selection.
	agent := store.Agent{ID: "k1", Name: "Kimi", Mode: "accept-edits",
		Model: "kimi-code/kimi-for-coding", Effort: "high"}
	sid, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if got := rt.ConfirmedModel(sid); got != "kimi-code/kimi-for-coding" {
		t.Fatalf("expected confirmed model, got %q", got)
	}

	// Agent without model: session/new configOptions disclose the server
	// default, which is the runtime-confirmed model.
	agent2 := store.Agent{ID: "k2", Name: "Kimi2", Mode: "plan"}
	sid2, err := rt.EnsureSession(ctx, agent2, store.Thread{ID: "th-2", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatalf("ensure2: %v", err)
	}
	if got := rt.ConfirmedModel(sid2); got != "kimi-code/kimi-for-coding" {
		t.Fatalf("expected session-disclosed default model, got %q", got)
	}

	// Resuming with a switched model re-applies config and re-confirms the new model.
	agent3 := store.Agent{ID: "k3", Name: "Kimi3", Mode: "auto",
		Model: "kimi-code/kimi-k2", Effort: "low"}
	if _, err := rt.ResumeSession(ctx, sid2, agent3, store.Thread{ID: "th-2", WorkspacePath: ws}, ""); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got := rt.ConfirmedModel(sid2); got != "kimi-code/kimi-k2" {
		t.Fatalf("expected confirmed model after resume switch, got %q", got)
	}
	if got := rt.ConfirmedModel("missing"); got != "" {
		t.Fatalf("expected empty for unknown session, got %q", got)
	}
}

func waitACPWarmProc(t *testing.T, rt *ACPRuntime, ws string) *acpProc {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rt.mu.Lock()
		if q := rt.warm[ws]; len(q) > 0 && !q[0].proc.isDead() {
			p := q[0].proc
			rt.mu.Unlock()
			return p
		}
		rt.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("warm proc did not appear for workspace")
	return nil
}

func TestACPRuntimeWarmProcReusedByEnsureSession(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)

	rt := NewACPRuntime(ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
		MaxWarmProcs: func() int { return 2 },
	})
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "k", Name: "Kimi", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: ws}

	if _, err := rt.EnsureSession(ctx, agent, th, "sys"); err != nil {
		t.Fatalf("ensure1: %v", err)
	}
	// The session attach triggers an async warm top-up for the workspace.
	warmProc := waitACPWarmProc(t, rt, ws)

	// A second session on the same workspace must reuse the warm proc —
	// ACP procs are workspace-scoped; session identity travels in
	// session/new params, so no new exec+initialize is needed.
	sid2, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-2", WorkspacePath: ws}, "sys")
	if err != nil {
		t.Fatalf("ensure2: %v", err)
	}
	rt.mu.Lock()
	got := rt.sessions[sid2].proc
	rt.mu.Unlock()
	if got != warmProc {
		t.Fatal("expected second EnsureSession to consume the warm proc")
	}

	// Shutdown must reap the replacement warm proc spawned after consumption.
	repl := waitACPWarmProc(t, rt, ws)
	rt.Shutdown()
	deadline := time.Now().Add(3 * time.Second)
	for !repl.isDead() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !repl.isDead() {
		t.Fatal("warm proc still alive after Shutdown")
	}
}

func TestACPRuntimeWarmProcLateExpiryKeepsConsumedProc(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)

	rt := NewACPRuntime(ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
		MaxWarmProcs: func() int { return 1 },
	})
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "k", Name: "Kimi", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: ws}
	if _, err := rt.EnsureSession(ctx, agent, th, "sys"); err != nil {
		t.Fatalf("ensure1: %v", err)
	}
	warmProc := waitACPWarmProc(t, rt, ws)
	rt.mu.Lock()
	var entry *acpWarmProc
	for _, w := range rt.warm[ws] {
		if w.proc == warmProc {
			entry = w
			break
		}
	}
	rt.mu.Unlock()
	if entry == nil {
		t.Fatal("warm queue entry not found")
	}

	// Consume the warm proc into a real session.
	sid2, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-2", WorkspacePath: ws}, "sys")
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
	// in the queue and must not kill the now-session-owned proc.
	rt.expireWarmProc(ws, entry)
	if warmProc.isDead() {
		t.Fatal("late warm expiry killed a proc owned by a live session")
	}
	rt.mu.Lock()
	stillAttached := rt.sessions[sid2].proc == warmProc
	rt.mu.Unlock()
	if !stillAttached {
		t.Fatal("session lost its proc after late warm expiry")
	}
}

func TestACPRuntimeWarmConsumeEvictsIdleSessions(t *testing.T) {
	ctx := context.Background()
	wsA := t.TempDir()
	wsB := t.TempDir()
	script := writeFakeKimi(t)

	rt := NewACPRuntime(ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 2 }, // idle target = 1
		IdleTimeout:  func() time.Duration { return time.Minute },
		MaxWarmProcs: func() int { return 2 },
	})
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "k", Name: "Kimi", Mode: "auto"}
	sidA, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-a", WorkspacePath: wsA}, "sys")
	if err != nil {
		t.Fatalf("ensureA: %v", err)
	}
	sidB, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-b", WorkspacePath: wsB}, "sys")
	if err != nil {
		t.Fatalf("ensureB: %v", err)
	}
	// Both sessions are idle with live procs -> 2 idle > target 1.
	warmB := waitACPWarmProc(t, rt, wsB)

	// Consuming the warm proc for wsB must evict the oldest idle session
	// proc (sidA), keeping the idle budget just like a fresh spawn would.
	sidC, err := rt.EnsureSession(ctx, agent, store.Thread{ID: "th-c", WorkspacePath: wsB}, "sys")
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

func TestACPRuntimeWarmProcDisabledByDefault(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	script := writeFakeKimi(t)

	rt := NewACPRuntime(kimiTestOptions(script, "", nil))
	t.Cleanup(rt.Shutdown)

	agent := store.Agent{ID: "k", Name: "Kimi", Mode: "auto"}
	th := store.Thread{ID: "th-1", WorkspacePath: ws}
	if _, err := rt.EnsureSession(ctx, agent, th, "sys"); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	rt.mu.Lock()
	n := rt.warmCount
	rt.mu.Unlock()
	if n != 0 {
		t.Fatalf("warm procs should stay empty without MaxWarmProcs, got %d", n)
	}
}
