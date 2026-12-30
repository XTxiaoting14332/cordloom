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

// procExitBySignal cannot distinguish a kill from a natural exit on
// Windows, so it conservatively reports false: cancel paths keep the
// outcome unknown instead of claiming a stop they cannot prove.
func procExitBySignal(error) bool { return false }
