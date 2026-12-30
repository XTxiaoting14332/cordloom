//go:build !windows

package runtime

import (
	"errors"
	"os/exec"
	"syscall"
	"time"
)

func setProcGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// killProcessGroup sends SIGTERM to -pgid, waits up to 3s, then sends SIGKILL.
func killProcessGroup(pgid int, done <-chan struct{}) {
	if pgid <= 0 {
		return
	}
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	if done != nil {
		select {
		case <-done:
			return
		case <-time.After(3 * time.Second):
		}
	} else {
		time.Sleep(3 * time.Second)
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
}

// procExitBySignal reports whether waitErr shows the process died on
// SIGTERM or SIGKILL — the only exits a cancel path may attribute to its
// own kill. Natural exits and crash signals (SIGSEGV, SIGABRT, ...) stay
// ambiguous. waitErr is only meaningful after the process's done channel
// has been observed closed.
func procExitBySignal(waitErr error) bool {
	var ee *exec.ExitError
	if !errors.As(waitErr, &ee) {
		return false
	}
	ws, ok := ee.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() {
		return false
	}
	return ws.Signal() == syscall.SIGTERM || ws.Signal() == syscall.SIGKILL
}
