//go:build linux || darwin

package segments

import (
	"io/fs"
	"syscall"
)

// allocatedBytes is the space allocated to st's file. st_blocks counts
// 512-byte units on both platforms, whatever the filesystem's block
// size. A filesystem that reports no blocks at all (some FUSE ones)
// cannot be told from a wholly sparse file, so that is 0 bytes: too low
// a size deletes nothing, too high a one deletes other segments.
func allocatedBytes(st fs.FileInfo) (int64, bool) {
	sys, ok := st.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return sys.Blocks * 512, true
}
