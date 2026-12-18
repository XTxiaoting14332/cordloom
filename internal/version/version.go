// Package version carries build-time identity injected via -ldflags:
//
//	go build -ldflags "-X cordloom/internal/version.Version=v0.3.0 \
//	  -X cordloom/internal/version.Commit=$(git rev-parse --short HEAD) \
//	  -X cordloom/internal/version.Date=$(date -u +%Y-%m-%dT%H:%M:%SZ)" ./cmd/cordloom
//
// Plain `go build` leaves Version == "dev", which is reported as a
// development build everywhere (CLI, WebUI, update checks refuse dev).
package version

import (
	"fmt"
	"runtime"
	"strings"
)

var (
	// Version is the release tag (e.g. "v0.3.0"); "dev" for plain builds.
	Version = "dev"
	// Commit is the short git SHA the binary was built from.
	Commit = "unknown"
	// Date is the UTC build timestamp (ISO 8601).
	Date = "unknown"
)

// IsDev reports whether this is a non-release build. Dev builds are never
// auto-updated: there is no trustworthy "current version" to compare.
func IsDev() bool {
	v := strings.TrimSpace(Version)
	return v == "" || v == "dev" || !strings.HasPrefix(v, "v")
}

// Platform describes the runtime target in release-asset terms.
func Platform() string {
	return runtime.GOOS + "/" + runtime.GOARCH
}

// AssetName is the release asset filename for this platform.
func AssetName() string {
	name := "cordloom-" + runtime.GOOS + "-" + runtime.GOARCH
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return name
}

// String renders the full version banner line.
func String() string {
	if IsDev() {
		return fmt.Sprintf("cordloom dev (%s@%s, %s)", Commit, Platform(), Date)
	}
	return fmt.Sprintf("cordloom %s (%s@%s, %s)", Version, Commit, Platform(), Date)
}
