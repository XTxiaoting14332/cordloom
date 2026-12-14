//go:build windows

package workspace

import (
	"os"
	"os/exec"
)

func setProcGroup(_ *exec.Cmd) {}

func killProcGroup(pid int) {
	if pid <= 0 {
		return
	}
	if p, err := os.FindProcess(pid); err == nil {
		_ = p.Kill()
	}
}
