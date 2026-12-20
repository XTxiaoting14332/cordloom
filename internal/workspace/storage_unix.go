//go:build !windows

package workspace

import (
	"errors"
	"os"
	"syscall"
)

type storageFileKey struct {
	dev uint64
	ino uint64
}

func storageFileStats(info os.FileInfo) (key storageFileKey, hasKey bool, allocated int64, hasAllocated bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return storageFileKey{}, false, info.Size(), false
	}
	return storageFileKey{
		dev: uint64(st.Dev),
		ino: uint64(st.Ino),
	}, true, int64(st.Blocks) * 512, true
}

func storagePlatformAccounting() (allocatedSupported, hardlinkDedupSupported bool) {
	return true, true
}

func storageDiskSpace(path string) (total, free, avail uint64, ok bool) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, 0, false
	}
	bsize := uint64(st.Bsize)
	return uint64(st.Blocks) * bsize, uint64(st.Bfree) * bsize, uint64(st.Bavail) * bsize, true
}

func isBrokenSymlinkErr(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}
