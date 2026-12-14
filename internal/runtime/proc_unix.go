//go:build !windows

package runtime

import (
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
