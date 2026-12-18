package update

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeScript installs an executable shell script as a versioned binary.
func writeScript(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []string
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if l != "" {
			out = append(out, l)
		}
	}
	return out
}

// A target that crashes before readiness, repeatedly and independently of
// the journal, must be rolled back by the SUPERVISOR — the child is too
// broken to run recovery itself. Covers config-panic/exec-failure class.
func TestSupervisorRollsBackPreReadyCrashLoop(t *testing.T) {
	root := t.TempDir()
	inst := &Installer{Root: root}
	marker := filepath.Join(t.TempDir(), "runs")
	v1 := filepath.Join(root, "versions", "v1.0.0", "cordloom")
	v2 := filepath.Join(root, "versions", "v2.0.0", "cordloom")
	writeScript(t, v1, "echo v1 >> "+marker+"\nexit 1\n")
	writeScript(t, v2, "echo v2 >> "+marker+"\nexit 1\n")
	if err := inst.swapLink(v2); err != nil {
		t.Fatal(err)
	}
	j := &Journal{Root: root}
	rec, err := j.Begin("v2.0.0", "v1.0.0", "v2.0.0", "", "", v1, "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Transition(rec, UpgradeInstalled); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunSupervisor(ctx, inst, StandaloneSpec{
			InstallRoot:    root,
			Args:           []string{},
			Env:            []string{},
			Dir:            root,
			StartupTimeout: 2 * time.Second,
		}, func(string, ...any) {})
	}()

	// Wait for the rollback: suppression recorded + journal cleared.
	deadline := time.Now().Add(30 * time.Second)
	for {
		supp, err := LoadSuppression(root)
		if err == nil && supp.IsSuppressed("v2.0.0", time.Now(), 0) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("supervisor never rolled back the crash-looping target")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if rec2, _ := j.Load(); rec2 != nil {
		t.Fatalf("journal still active after supervisor rollback: %+v", rec2)
	}
	// The launch entry now resolves to the previous version.
	bin, err := inst.BinPath()
	if err != nil || bin != v1 {
		t.Fatalf("entry not rolled back: %q err=%v", bin, err)
	}
	// And the previous version actually ran afterwards.
	deadline = time.Now().Add(10 * time.Second)
	for {
		lines := readLines(t, marker)
		if len(lines) > 0 && lines[len(lines)-1] == "v1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("previous version never respawned; runs=%v", lines)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("supervisor did not stop")
	}
}

// A target that stays alive but never proves readiness (hang before the
// listener binds — e.g. wedged config load) is killed at StartupTimeout
// and counted toward rollback.
func TestSupervisorKillsStartupHang(t *testing.T) {
	root := t.TempDir()
	inst := &Installer{Root: root}
	marker := filepath.Join(t.TempDir(), "runs")
	v1 := filepath.Join(root, "versions", "v1.0.0", "cordloom")
	v2 := filepath.Join(root, "versions", "v2.0.0", "cordloom")
	writeScript(t, v1, "echo v1 >> "+marker+"\nexit 1\n")
	writeScript(t, v2, "exec sleep 30\n") // alive forever, never ready
	if err := inst.swapLink(v2); err != nil {
		t.Fatal(err)
	}
	j := &Journal{Root: root}
	rec, err := j.Begin("v2.0.0", "v1.0.0", "v2.0.0", "", "", v1, "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Transition(rec, UpgradeInstalled); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunSupervisor(ctx, inst, StandaloneSpec{
			InstallRoot:    root,
			Args:           []string{},
			Env:            []string{},
			Dir:            root,
			StartupTimeout: 1500 * time.Millisecond,
		}, func(string, ...any) {})
	}()

	deadline := time.Now().Add(35 * time.Second)
	for {
		supp, err := LoadSuppression(root)
		if err == nil && supp.IsSuppressed("v2.0.0", time.Now(), 0) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("hung target was never rolled back")
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	<-done
}

// A healthy target proves readiness via the ready file; when the child
// then fails to commit before deadline+grace, the SUPERVISOR commits on
// its behalf — the upgrade resolves without trusting the child process.
func TestSupervisorCommitsOnBehalfAfterDeadline(t *testing.T) {
	old := commitGrace
	commitGrace = time.Second
	defer func() { commitGrace = old }()

	root := t.TempDir()
	inst := &Installer{Root: root}
	v1 := filepath.Join(root, "versions", "v1.0.0", "cordloom")
	v2 := filepath.Join(root, "versions", "v2.0.0", "cordloom")
	readyPath := filepath.Join(root, "ready.json")
	// Child publishes a matching readiness record (version + own pid),
	// then idles — it has no commit logic, like a wedged timer would.
	writeScript(t, v2, "printf '{\"version\":\"v2.0.0\",\"pid\":%s}' \"$$\" > \"$CORDLOOM_READY_FILE\"\nexec sleep 30\n")
	writeScript(t, v1, "exit 1\n")
	if err := inst.swapLink(v2); err != nil {
		t.Fatal(err)
	}
	j := &Journal{Root: root}
	deadline := time.Now().Add(2 * time.Second).Unix()
	rec := &UpgradeRecord{
		ID: "v2.0.0", From: "v1.0.0", To: "v2.0.0",
		State: UpgradeHealthPending, Boots: 1,
		PrevBin: v1, PrevVer: "v1.0.0",
		Created: time.Now().Unix(), DeadlineAt: deadline,
	}
	if err := j.Save(rec); err != nil {
		t.Fatal(err)
	}
	_ = readyPath

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunSupervisor(ctx, inst, StandaloneSpec{
			InstallRoot:    root,
			Args:           []string{},
			Env:            []string{},
			Dir:            root,
			StartupTimeout: 5 * time.Second,
		}, func(string, ...any) {})
	}()

	// Journal must be cleared by deadline+grace while the child still runs.
	waitUntil := time.Now().Add(15 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(root, "upgrade.json")); os.IsNotExist(err) {
			break
		}
		if time.Now().After(waitUntil) {
			t.Fatal("supervisor never committed the healthy upgrade")
		}
		time.Sleep(100 * time.Millisecond)
	}
	// The child is still alive — commit did not kill it.
	select {
	case err := <-done:
		t.Fatalf("supervisor exited early: %v", err)
	default:
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("supervisor did not stop")
	}
}

// End-to-end: with WaitPID set, the supervisor's FIRST spawn must wait
// for the replaced process to exit — never overlap its port/DB holds.
func TestSupervisorWaitsForReplacedPID(t *testing.T) {
	root := t.TempDir()
	inst := &Installer{Root: root}
	marker := filepath.Join(t.TempDir(), "spawned")
	bin := filepath.Join(root, "versions", "v2.0.0", "cordloom")
	writeScript(t, bin, "echo spawned >> "+marker+"\nexit 0\n")
	if err := inst.swapLink(bin); err != nil {
		t.Fatal(err)
	}

	// A live "old process" the supervisor must wait for.
	old := exec.Command(os.Args[0], "-test.run=^TestWaitPIDGoneHelperProcess$")
	old.Env = append(os.Environ(), "CORDLOOM_TEST_HELPER=1", "CORDLOOM_TEST_HELPER_SLEEP=30s")
	if err := old.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = old.Process.Kill()
		_ = old.Wait()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunSupervisor(ctx, inst, StandaloneSpec{
			InstallRoot:    root,
			Args:           []string{},
			Env:            []string{},
			Dir:            root,
			WaitPID:        old.Process.Pid,
			StartupTimeout: 5 * time.Second,
		}, func(string, ...any) {})
	}()

	// While the replaced pid lives, nothing may spawn.
	time.Sleep(600 * time.Millisecond)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("supervisor spawned while the replaced pid was still alive")
	}

	// Old process exits → the spawn proceeds promptly.
	if err := old.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = old.Wait()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no spawn after the replaced pid exited")
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("supervisor did not stop")
	}
}

func TestHeartbeatFresh(t *testing.T) {
	root := t.TempDir()
	if heartbeatFresh(root, time.Second) {
		t.Fatal("fresh heartbeat reported on empty root")
	}
	writeHeartbeat(root)
	if !heartbeatFresh(root, 5*time.Second) {
		t.Fatal("heartbeat not fresh after write")
	}
	if heartbeatFresh(root, time.Nanosecond) {
		t.Fatal("stale heartbeat reported as fresh")
	}
}

func TestPidGone(t *testing.T) {
	if pidGone(os.Getpid()) {
		t.Fatal("live pid reported gone")
	}
	if !pidGone(-1) || !pidGone(0) {
		t.Fatal("invalid pid not reported gone")
	}
}

// TestWaitPIDGoneHelperProcess is spawned as a child process by
// TestWaitPIDGoneWaitsForExit; it just sleeps (or exits at once when the
// sleep env is 0).
func TestWaitPIDGoneHelperProcess(t *testing.T) {
	if os.Getenv("CORDLOOM_TEST_HELPER") != "1" {
		return
	}
	d := 30 * time.Second
	if v := os.Getenv("CORDLOOM_TEST_HELPER_SLEEP"); v != "" {
		if p, err := time.ParseDuration(v); err == nil {
			d = p
		}
	}
	time.Sleep(d)
}

// waitPIDGone must actually WAIT: a live replaced process blocks the
// first spawn until it exits or the timeout elapses. Regression cover
// for the inverted-condition bug that returned while the old process
// was still alive.
func TestWaitPIDGoneWaitsForExit(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestWaitPIDGoneHelperProcess$")
	cmd.Env = append(os.Environ(),
		"CORDLOOM_TEST_HELPER=1", "CORDLOOM_TEST_HELPER_SLEEP=30s")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	killed := false
	defer func() {
		if !killed {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}()

	done := make(chan struct{})
	go func() {
		waitPIDGone(context.Background(), pid, 10*time.Second)
		close(done)
	}()

	// While the child lives the wait must NOT return.
	select {
	case <-done:
		t.Fatal("waitPIDGone returned while the replaced pid was still alive")
	case <-time.After(400 * time.Millisecond):
	}

	// Kill + reap: the wait must observe the exit well before its
	// 10s timeout.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	killed = true
	_ = cmd.Wait()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waitPIDGone did not observe the child exit")
	}
}

// A pid that is already gone returns immediately — no needless delay.
func TestWaitPIDGoneReturnsForDeadPid(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestWaitPIDGoneHelperProcess$")
	cmd.Env = append(os.Environ(), "CORDLOOM_TEST_HELPER=1", "CORDLOOM_TEST_HELPER_SLEEP=0s")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	waitPIDGone(context.Background(), pid, 30*time.Second)
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("waitPIDGone took %v for an already-dead pid", elapsed)
	}
}

func TestSupervisorGracefulShutdownForwardsSIGTERM(t *testing.T) {
	root := t.TempDir()
	inst := &Installer{Root: root}
	started := filepath.Join(t.TempDir(), "started")
	graceful := filepath.Join(t.TempDir(), "graceful")
	v1 := filepath.Join(root, "versions", "v1.0.0", "cordloom")
	writeScript(t, v1, ""+
		"trap 'echo graceful > \""+graceful+"\"; exit 0' TERM\n"+
		"echo ok > \""+started+"\"\n"+
		"while true; do sleep 0.05; done\n")
	if err := os.Symlink(v1, filepath.Join(root, "cordloom")); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunSupervisor(ctx, inst, StandaloneSpec{
			InstallRoot: root,
			Args:        []string{},
			Env:         []string{},
			Dir:         root,
		}, nil)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(started); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := os.Stat(started); err != nil {
		cancel()
		t.Fatal("child never started")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not exit after graceful SIGTERM")
	}

	b, err := os.ReadFile(graceful)
	if err != nil || strings.TrimSpace(string(b)) != "graceful" {
		t.Fatalf("expected child to handle SIGTERM gracefully, got %q err=%v", string(b), err)
	}
}

func TestSupervisorShutdownEscalatesToSIGKILL(t *testing.T) {
	oldGrace := shutdownGrace
	shutdownGrace = 300 * time.Millisecond
	defer func() { shutdownGrace = oldGrace }()

	root := t.TempDir()
	inst := &Installer{Root: root}
	started := filepath.Join(t.TempDir(), "started")
	v1 := filepath.Join(root, "versions", "v1.0.0", "cordloom")
	writeScript(t, v1, ""+
		"trap '' TERM\n"+
		"echo ok > \""+started+"\"\n"+
		"while true; do sleep 0.1; done\n")
	if err := os.Symlink(v1, filepath.Join(root, "cordloom")); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunSupervisor(ctx, inst, StandaloneSpec{
			InstallRoot: root,
			Args:        []string{},
			Env:         []string{},
			Dir:         root,
		}, nil)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(started); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := os.Stat(started); err != nil {
		cancel()
		t.Fatal("child never started")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("supervisor did not escalate to SIGKILL after grace elapsed")
	}
}
