//go:build !(linux || darwin)

package segments

import "io/fs"

// allocatedBytes is not known here; the caller uses the length.
func allocatedBytes(fs.FileInfo) (int64, bool) { return 0, false }
