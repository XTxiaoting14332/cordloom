//go:build !windows

package update

import (
	"errors"
	"os/exec"
	"syscall"
)

// pidGone reports whether pid no longer exists. ESRCH means gone; EPERM
// means it exists but is not ours to signal — still alive.
func pidGone(pid int) bool {
	if pid <= 0 {
		return true
	}
	err := syscall.Kill(pid, 0)
	return errors.Is(err, syscall.ESRCH)
}

// setChildProcAttr gives the supervised child its own process group so a
// signal aimed at the supervisor does not blindly kill it mid-write.
func setChildProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// setDetachedProcAttr fully detaches the supervisor from our session so it
// survives this process exiting.
func setDetachedProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

// terminateChildGroup sends SIGTERM to the child's process group so the
// daemon and any spawned subprocesses shut down cleanly.
func terminateChildGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil || cmd.Process.Pid <= 0 {
		return
	}
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM); err != nil {
		_ = cmd.Process.Signal(syscall.SIGTERM)
	}
}

// killChildGroup forcefully terminates the child's process group when
// graceful shutdown times out or startup hangs.
func killChildGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil || cmd.Process.Pid <= 0 {
		return
	}
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
		_ = cmd.Process.Kill()
	}
}
