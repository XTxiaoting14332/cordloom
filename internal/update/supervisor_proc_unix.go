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
