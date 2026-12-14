package runtime

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"cordloom/internal/store"
)

// Real-CLI smoke: skipped unless PI_REAL=1 and a pi binary is on PATH.
// Run: PI_REAL=1 go test ./internal/runtime -run TestPiReal -v
func piBinary(t *testing.T) string {
	t.Helper()
	if os.Getenv("PI_REAL") != "1" {
		t.Skip("set PI_REAL=1")
	}
	pi, err := exec.LookPath("pi")
	if err != nil {
		t.Skip("pi CLI not on PATH")
	}
	return pi
}

func TestPiRealModelDiscovery(t *testing.T) {
	pi := piBinary(t)
	d := NewModelDiscoverer(ModelDiscovererOptions{
		PiCommand:    pi,
		PiArgs:       []string{"--mode", "rpc"},
		TTL:          time.Minute,
		ProbeTimeout: 30 * time.Second,
	})
	res, err := d.Discover(context.Background(), "pi", true)
	if err != nil {
		t.Fatalf("discover pi: %v", err)
	}
	t.Logf("default=%s models=%d", res.DefaultModel, len(res.Models))
	for _, m := range res.Models[:min(5, len(res.Models))] {
		t.Logf("  %s default=%v efforts=%v", m.ID, m.IsDefault, m.Efforts)
	}
	if len(res.Models) == 0 {
		t.Fatal("no models")
	}
}

// TestPiRealRuntimeSmoke exercises EnsureSession (--append-system-prompt),
// RunTurn through the real event stream (agent_end settle path), and
// ResumeSession across runtime instances. A prompt turn may fail with
// ErrAuthRequired when no provider credentials are configured; that still
// validates protocol handling end to end.
func TestPiRealRuntimeSmoke(t *testing.T) {
	pi := piBinary(t)
	ctx := context.Background()
	ws := t.TempDir()
	agent := store.Agent{Mode: "auto", Model: ""}
	thread := store.Thread{WorkspacePath: ws}

	rt := NewPiRuntime(PiOptions{Command: pi})
	defer rt.Shutdown()

	key, err := rt.EnsureSession(ctx, agent, thread, "You are a smoke-test agent. Reply briefly.")
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}
	if key == "" {
		t.Fatal("empty session key")
	}
	t.Logf("session key: %s", key)

	reply, err := rt.RunTurn(ctx, key, "Reply with exactly: PONG", func(e Event) {
		t.Logf("event %s: %s", e.Kind, e.Text)
	})
	if err != nil {
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("RunTurn unexpected error: %v", err)
		}
		t.Logf("turn blocked by auth as expected: %v", err)
	} else {
		t.Logf("reply: %q", reply)
	}

	// Daemon-restart resume: a fresh runtime must reattach via --session.
	rt2 := NewPiRuntime(PiOptions{Command: pi})
	defer rt2.Shutdown()
	key2, err := rt2.ResumeSession(ctx, key, agent, thread, "You are a smoke-test agent. Reply briefly.")
	if err != nil {
		t.Fatalf("ResumeSession: %v", err)
	}
	if key2 != key {
		t.Fatalf("resume key changed: %q != %q", key2, key)
	}
	reply2, err := rt2.RunTurn(ctx, key2, "What did I ask you to reply with earlier? One word.", nil)
	if err != nil {
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("RunTurn after resume: %v", err)
		}
		t.Logf("post-resume turn blocked by auth as expected: %v", err)
	} else {
		t.Logf("post-resume reply: %q", reply2)
	}
}
