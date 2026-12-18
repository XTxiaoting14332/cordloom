//go:build !unix && !windows

package update

import "context"

// lockInstallRoot is a no-op on platforms without flock/LockFileEx: the
// versioned install layout is only supported on unix and windows anyway
// (service detection, supervisor semantics), so there is nothing to
// exclude here. Returning a nil unlock keeps InstallGuarded portable.
func lockInstallRoot(_ context.Context, _ string) (func(), error) {
	return func() {}, nil
}
