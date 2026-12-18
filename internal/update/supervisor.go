package update

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// supervisor.go — P1-2: non-service-manager auto-recovery.
//
// When no init system supervises the daemon, the respawn supervisor keeps
// it alive: it launches the CURRENT versioned binary through the stable
// launch entry on every iteration, so an upgrade swap takes effect on the
// next respawn with no further coordination. The supervisor itself is a
// hidden `cordloom __supervise` invocation — the same binary, so it needs
// no separate artifact.

// RunSupervisor is the respawn loop behind `cordloom __supervise`. It
// resolves the launch entry fresh on every spawn (picking up version swaps
// automatically), forwards stdio, and backs off exponentially on rapid
// failures. It returns only on SIGINT/SIGTERM or a permanent spawn error.
func RunSupervisor(ctx context.Context, inst *Installer, spec StandaloneSpec, logf func(format string, args ...any)) error {
	if inst == nil {
		return fmt.Errorf("supervisor requires an installer")
	}
	failures := 0
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		bin, err := inst.BinPath()
		if err != nil {
			if logf != nil {
				logf("supervisor: resolve launch entry: %v", err)
			}
			if !sleepCtx(ctx, RestartBackoff(failures+1)) {
				return ctx.Err()
			}
			failures++
			continue
		}
		cmd := exec.Command(bin, spec.Args...)
		cmd.Dir = spec.Dir
		cmd.Env = append(append([]string{}, spec.Env...), SupervisedMarker())
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		setChildProcAttr(cmd)
		start := time.Now()
		err = cmd.Run()
		uptime := time.Since(start)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if logf != nil {
			logf("supervisor: child %s exited (err=%v, uptime=%s)", bin, err, uptime.Round(time.Millisecond))
		}
		// A child that stayed up for a while counts as healthy: reset the
		// backoff so routine restictions do not escalate the delay.
		if uptime > restartDelayMax {
			failures = 0
		} else {
			failures++
		}
		if !sleepCtx(ctx, RestartBackoff(failures)) {
			return ctx.Err()
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// SpawnDetachedSupervisor launches `cordloom __supervise` detached from
// this process so it survives our exit. exe is the current executable —
// any cordloom build can act as supervisor because __supervise only needs
// the stable launch entry, not the newest code.
func SpawnDetachedSupervisor(inst *Installer, spec StandaloneSpec) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	args := []string{"__supervise", "--root=" + inst.Root, "--"}
	args = append(args, spec.Args...)
	cmd := exec.Command(exe, args...)
	cmd.Env = append(append([]string{}, spec.Env...), SupervisedMarker())
	cmd.Dir = spec.Dir
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	setDetachedProcAttr(cmd)
	// Resolve through /dev/null so the supervisor is not tied to our stdio.
	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer devNull.Close()
	cmd.Stdin = devNull
	cmd.Stdout = devNull
	cmd.Stderr = devNull
	return cmd.Start()
}

// EnsureSupervisor guarantees a respawn supervisor exists for standalone
// (unmanaged) deployments: if this process is already supervised it does
// nothing; otherwise it spawns a detached supervisor. The caller then only
// needs to exit for the upgrade to take effect.
func EnsureSupervisor(inst *Installer, spec StandaloneSpec, svc Service) error {
	switch svc.Kind {
	case ServiceSystemdSystem, ServiceSystemdUser, ServiceLaunchd, ServiceWindowsTask:
		return nil // init system owns respawn
	}
	if IsSupervised() {
		return nil // our parent respawns us
	}
	return SpawnDetachedSupervisor(inst, spec)
}

// InstallRootFromEnv resolves the install root for supervisor mode.
func InstallRootFromEnv() string {
	return os.Getenv("CORDLOOM_INSTALL_ROOT")
}

// SanitizeVersion strips characters that could escape the versions dir.
func SanitizeVersion(v string) string {
	return filepath.Base(strings.TrimSpace(v))
}
