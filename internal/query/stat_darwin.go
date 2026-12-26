package query

import (
	"io/fs"
	"syscall"
)

// fileChange is the inode of st's file and when the inode last changed,
// which a copy that keeps the modification time does not keep.
func fileChange(st fs.FileInfo) (inode uint64, changed int64) {
	if sys, ok := st.Sys().(*syscall.Stat_t); ok {
		return sys.Ino, sys.Ctimespec.Nano()
	}
	return 0, 0
}
