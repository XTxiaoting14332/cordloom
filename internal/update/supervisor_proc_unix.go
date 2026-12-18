//go:build !windows

package update

import (
	"os/exec"
	"syscall"
)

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
