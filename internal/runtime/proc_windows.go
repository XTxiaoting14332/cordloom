//go:build windows

package runtime

import (
	"os"
	"os/exec"
)

func setProcGroup(_ *exec.Cmd) {}

func killProcessGroup(pid int, _ <-chan struct{}) {
	if pid <= 0 {
		return
	}
	if p, err := os.FindProcess(pid); err == nil {
		_ = p.Kill()
	}
}
