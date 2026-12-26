//go:build !linux && !darwin

package query

import "io/fs"

// fileChange has nothing to tell on this platform.
func fileChange(fs.FileInfo) (inode uint64, changed int64) { return 0, 0 }
