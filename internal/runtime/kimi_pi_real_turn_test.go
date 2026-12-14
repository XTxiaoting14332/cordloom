package runtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/store"
)

// Real-turn smoke tests against live CLIs. These are skipped unless explicitly
// enabled AND working provider credentials exist:
//
//	KIMI_REAL_TURN=1  requires `kimi` on PATH and a working model configured in
//	                  ~/.kimi-code/config.toml (verified with deepseek/deepseek-flash).
//	PI_REAL_TURN=1    requires `pi` on PATH and DEEPSEEK_API_KEY in the env
//	                  (pi deepseek provider, model deepseek/deepseek-v4-flash).
//
// Run:
//
//	KIMI_REAL_TURN=1 go test ./internal/runtime -run TestKimiRealTurn -v
//	PI_REAL_TURN=1 DEEPSEEK_API_KEY=sk-... go test ./internal/runtime -run TestPiRealTurn -v

func realTurnTimeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 4*time.Minute)
}

func randomMarker(t *testing.T) string {
	t.Helper()
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return "MARKER-" + hex.EncodeToString(b)
}

func kimiRealACPOptions(coord *approval.Coordinator) ACPOptions {
	return ACPOptions{
		Command:          "kimi",
		Args:             []string{"acp"},
		ModeMap:          map[string]string{"plan": "plan", "accept-edits": "default", "auto": "auto"},
		ThinkingConfigID: "thinking",
		PrefixInitPrompt: true, // real kimi ignores _meta.systemPrompt.append
		Coordinator:      coord,
		MaxIdleProcs:     func() int { return 4 },
		IdleTimeout:      func() time.Duration { return 5 * time.Minute },
		ApprovalTimeout:  func() time.Duration { return 3 * time.Minute },
	}
}

// decidePendingApprovalReal polls longer than the fake-CLI variant because a
// real model needs tens of seconds before it issues a tool call.
func decidePendingApprovalReal(t *testing.T, st *store.Store, coord *approval.Coordinator,
	threadID, decision string) {
	t.Helper()
	deadline := time.Now().Add(150 * time.Second)
	for time.Now().Before(deadline) {
		app, err := st.GetPendingApprovalByThread(context.Background(), threadID)
		if err == nil && app != nil {
			if _, err := coord.Decide(context.Background(), app.ID, decision); err != nil {
				t.Fatalf("decide %s: %v", decision, err)
			}
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("no pending approval appeared for thread %s within deadline", threadID)
}

func TestKimiRealTurnResumeRoleAndApproval(t *testing.T) {
	if os.Getenv("KIMI_REAL_TURN") != "1" {
		t.Skip("set KIMI_REAL_TURN=1")
	}
	kimi, err := exec.LookPath("kimi")
	if err != nil {
		t.Skip("kimi CLI not on PATH")
	}
	ctx, cancel := realTurnTimeout()
	defer cancel()

	ws := t.TempDir()
	st := kimiNewStore(t)
	coord := approval.NewCoordinator(st, nil)
	opts := kimiRealACPOptions(coord)
	opts.Command = kimi

	agent := store.Agent{
		ID:      "k-real",
		Runtime: "kimi",
		Mode:    "accept-edits",
		Model:   "deepseek/deepseek-flash",
	}
	thread := store.Thread{ID: "th-kimi-real", WorkspacePath: ws}
	rolePrompt := "You are a test agent. You MUST begin every reply with the exact prefix ZXQ-ROLE."
	marker := randomMarker(t)

	rt := NewACPRuntime(opts)
	defer rt.Shutdown()

	sid, err := rt.EnsureSession(ctx, agent, thread, rolePrompt)
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}
	t.Logf("kimi session: %s", sid)

	// Turn 1: real reply + role prompt marker.
	reply1, err := rt.RunTurn(ctx, sid,
		fmt.Sprintf("My secret marker is %s. Remember it. Then reply with exactly: TURN1-OK", marker),
		func(e Event) {
			if e.Kind == "text" || e.Kind == "notice" {
				t.Logf("event %s: %.120s", e.Kind, e.Text)
			}
		})
	if err != nil {
		t.Fatalf("RunTurn 1: %v", err)
	}
	t.Logf("reply1: %q", reply1)
	if !strings.Contains(reply1, "TURN1-OK") {
		t.Fatalf("reply1 missing expected token: %q", reply1)
	}
	if !strings.Contains(reply1, "ZXQ-ROLE") {
		t.Fatalf("role prompt (_meta.systemPrompt.append) not effective, reply1=%q", reply1)
	}

	// Cross-process resume: fresh runtime instance reattaches via session/resume.
	// Shut down the first runtime first — kimi rejects resuming a session that
	// is still loaded in a live acp process (simulates daemon restart).
	rt.Shutdown()
	rt2 := NewACPRuntime(opts)
	defer rt2.Shutdown()
	sid2, err := rt2.ResumeSession(ctx, sid, agent, thread, rolePrompt)
	if err != nil {
		t.Fatalf("ResumeSession: %v", err)
	}
	if sid2 != sid {
		t.Fatalf("resume changed session id: %q != %q", sid2, sid)
	}
	reply2, err := rt2.RunTurn(ctx, sid2,
		"What was my secret marker? Reply with only the marker, nothing else.", nil)
	if err != nil {
		t.Fatalf("RunTurn after resume: %v", err)
	}
	t.Logf("reply2: %q", reply2)
	if !strings.Contains(reply2, marker) {
		t.Fatalf("resumed session lost marker, reply2=%q want substring %q", reply2, marker)
	}

	// Approval allow: delete a file inside the workspace.
	target := ws + "/todelete-allow.txt"
	if err := os.WriteFile(target, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	metaCtx := WithTurnMeta(ctx, TurnMeta{RunID: "run-kimi-allow"})
	type turnRes struct {
		reply string
		err   error
	}
	ch := make(chan turnRes, 1)
	go func() {
		r, e := rt2.RunTurn(metaCtx, sid2,
			"Please delete the file todelete-allow.txt in the current directory using your tools.", nil)
		ch <- turnRes{r, e}
	}()
	decidePendingApprovalReal(t, st, coord, thread.ID, "approved")
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("approval turn: %v", r.err)
		}
		t.Logf("approve reply: %.200s", r.reply)
	case <-time.After(3 * time.Minute):
		t.Fatal("approval turn did not finish")
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("approved delete did not remove file (stat err=%v)", err)
	}

	// Approval reject: same operation must leave the file in place.
	target2 := ws + "/todelete-reject.txt"
	if err := os.WriteFile(target2, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	metaCtx2 := WithTurnMeta(ctx, TurnMeta{RunID: "run-kimi-reject"})
	ch2 := make(chan turnRes, 1)
	go func() {
		r, e := rt2.RunTurn(metaCtx2, sid2,
			"Please delete the file todelete-reject.txt in the current directory using your tools.", nil)
		ch2 <- turnRes{r, e}
	}()
	decidePendingApprovalReal(t, st, coord, thread.ID, "rejected")
	select {
	case r := <-ch2:
		if r.err != nil {
			t.Fatalf("reject turn: %v", r.err)
		}
		t.Logf("reject reply: %.200s", r.reply)
	case <-time.After(3 * time.Minute):
		t.Fatal("reject turn did not finish")
	}
	if _, err := os.Stat(target2); err != nil {
		t.Fatalf("rejected delete removed file anyway (stat err=%v)", err)
	}
}

func TestPiRealTurnResume(t *testing.T) {
	if os.Getenv("PI_REAL_TURN") != "1" {
		t.Skip("set PI_REAL_TURN=1")
	}
	if os.Getenv("DEEPSEEK_API_KEY") == "" {
		t.Skip("DEEPSEEK_API_KEY not set")
	}
	pi, err := exec.LookPath("pi")
	if err != nil {
		t.Skip("pi CLI not on PATH")
	}
	ctx, cancel := realTurnTimeout()
	defer cancel()

	ws := t.TempDir()
	agent := store.Agent{
		ID:      "p-real",
		Runtime: "pi",
		Mode:    "auto",
		Model:   "deepseek/deepseek-v4-flash",
	}
	thread := store.Thread{ID: "th-pi-real", WorkspacePath: ws}
	rolePrompt := "You are a test agent. You MUST begin every reply with the exact prefix ZXQ-ROLE."
	marker := randomMarker(t)

	rt := NewPiRuntime(PiOptions{Command: pi})
	defer rt.Shutdown()

	key, err := rt.EnsureSession(ctx, agent, thread, rolePrompt)
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}
	t.Logf("pi session key: %s", key)

	reply1, err := rt.RunTurn(ctx, key,
		fmt.Sprintf("My secret marker is %s. Remember it. Then reply with exactly: TURN1-OK", marker),
		func(e Event) {
			if e.Kind == "text" || e.Kind == "notice" {
				t.Logf("event %s: %.120s", e.Kind, e.Text)
			}
		})
	if err != nil {
		if errors.Is(err, ErrAuthRequired) {
			t.Fatalf("RunTurn blocked by auth (DEEPSEEK_API_KEY invalid?): %v", err)
		}
		t.Fatalf("RunTurn 1: %v", err)
	}
	t.Logf("reply1: %q", reply1)
	if !strings.Contains(reply1, "TURN1-OK") {
		t.Fatalf("reply1 missing expected token: %q", reply1)
	}
	if !strings.Contains(reply1, "ZXQ-ROLE") {
		t.Fatalf("role prompt (--append-system-prompt) not effective, reply1=%q", reply1)
	}

	// Cross-process resume via --session (first runtime stopped, like a restart).
	rt.Shutdown()
	rt2 := NewPiRuntime(PiOptions{Command: pi})
	defer rt2.Shutdown()
	key2, err := rt2.ResumeSession(ctx, key, agent, thread, rolePrompt)
	if err != nil {
		t.Fatalf("ResumeSession: %v", err)
	}
	if key2 != key {
		t.Fatalf("resume key changed: %q != %q", key2, key)
	}
	reply2, err := rt2.RunTurn(ctx, key2,
		"What was my secret marker? Reply with only the marker, nothing else.", nil)
	if err != nil {
		t.Fatalf("RunTurn after resume: %v", err)
	}
	t.Logf("reply2: %q", reply2)
	if !strings.Contains(reply2, marker) {
		t.Fatalf("resumed session lost marker, reply2=%q want substring %q", reply2, marker)
	}
}
