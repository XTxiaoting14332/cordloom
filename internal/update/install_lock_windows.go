//go:build windows

package update

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/windows"
)

// lockInstallRoot takes an exclusive LockFileEx lock on
// <root>\.install.lock, retrying until ctx expires. LockFileEx locks are
// per-handle and released by the OS if the holder dies.
func lockInstallRoot(ctx context.Context, root string) (func(), error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	path, err := windows.UTF16PtrFromString(filepath.Join(root, ".install.lock"))
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(path, windows.GENERIC_READ|windows.GENERIC_WRITE,
		0, nil, windows.OPEN_ALWAYS, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, fmt.Errorf("open install lock: %w", err)
	}
	var ov windows.Overlapped
	for {
		err := windows.LockFileEx(h, windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
			0, 1, 0, &ov)
		if err == nil {
			return func() {
				_ = windows.UnlockFileEx(h, 0, 1, 0, &ov)
				_ = windows.CloseHandle(h)
			}, nil
		}
		if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			_ = windows.CloseHandle(h)
			return nil, fmt.Errorf("lock install root: %w", err)
		}
		select {
		case <-ctx.Done():
			_ = windows.CloseHandle(h)
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
