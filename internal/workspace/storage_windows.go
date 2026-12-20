//go:build windows

package workspace

import (
	"errors"
	"os"
)

type storageFileKey struct {
	dev uint64
	ino uint64
}

func storageFileStats(info os.FileInfo) (key storageFileKey, hasKey bool, allocated int64, hasAllocated bool) {
	return storageFileKey{}, false, info.Size(), false
}

func storagePlatformAccounting() (allocatedSupported, hardlinkDedupSupported bool) {
	return false, false
}

func storageDiskSpace(path string) (total, free, avail uint64, ok bool) {
	return 0, 0, 0, false
}

func isBrokenSymlinkErr(err error) bool {
	return errors.Is(err, os.ErrNotExist)
}
