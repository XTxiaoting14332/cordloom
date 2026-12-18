package update

import (
	"os"
	"strings"
)

// runmode.go — best-effort detection of how the daemon was launched. This
// is display metadata for the WebUI update panel; the actual restart
// mechanics land in P1 and re-detect at that point.

// RunMode describes the launch context:
//
//	"systemd-user"   — systemd user service (loginctl --user)
//	"systemd-system" — system-level systemd service
//	"process"        — foreground/shell/docker/unknown supervisor
//
// CORDLOOM_RUN_MODE overrides detection (useful in containers/tests).
func RunMode() string {
	if v := strings.TrimSpace(os.Getenv("CORDLOOM_RUN_MODE")); v != "" {
		return v
	}
	if strings.TrimSpace(os.Getenv("INVOCATION_ID")) == "" {
		return "process"
	}
	// User services see the per-user runtime dir; system services do not.
	if dir := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); dir != "" {
		return "systemd-user"
	}
	return "systemd-system"
}
