package update

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// The respawn supervisor must relaunch the CURRENT launch entry on every
// iteration — this is what makes a version swap take effect without any
// extra coordination. Uses a real child process that fails fast; the
// supervisor must keep respawning it with backoff.
func TestRunSupervisorRespawnsCurrentEntry(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell-script child is unix-only")
	}
	root := t.TempDir()
	countFile := filepath.Join(t.TempDir(), "count")
	// The "daemon" is a script that records each spawn then exits 1.
	bin := filepath.Join(root, "cordloom")
	script := "#!/bin/sh\necho x >> " + countFile + "\nexit 1\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	// Point the launch entry at it via a real versioned install layout.
	vbin := filepath.Join(root, "versions", "v1.0.0", "cordloom")
	if err := os.MkdirAll(filepath.Dir(vbin), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vbin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	inst := &Installer{Root: root}
	if err := inst.swapLink(vbin); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunSupervisor(ctx, inst, StandaloneSpec{Args: []string{}}, nil)
	}()

	// Wait for at least 2 respawns (proves the loop works), then swap the
	// launch entry to a DIFFERENT version mid-run and prove the next spawn
	// uses it — the core upgrade-recovery property.
	deadline := time.Now().Add(6 * time.Second)
	for {
		b, _ := os.ReadFile(countFile)
		if strings.Count(string(b), "x") >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("supervisor did not respawn the child")
		}
		time.Sleep(50 * time.Millisecond)
	}
	// Swap to v2 whose script writes a marker file.
	marker := filepath.Join(t.TempDir(), "v2-ran")
	v2bin := filepath.Join(root, "versions", "v2.0.0", "cordloom")
	if err := os.MkdirAll(filepath.Dir(v2bin), 0o755); err != nil {
		t.Fatal(err)
	}
	v2script := "#!/bin/sh\ntouch " + marker + "\nexit 1\n"
	if err := os.WriteFile(v2bin, []byte(v2script), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := inst.swapLink(v2bin); err != nil {
		t.Fatal(err)
	}
	// Within a few respawns the v2 script must run.
	deadline = time.Now().Add(6 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("supervisor kept spawning the OLD version after link swap")
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("supervisor did not stop on cancel")
	}
}
