package segments

import "os"

// DiskSize is how much of the disk the file at path takes, for a file
// Logpond did not write itself (#410): 0 when it is missing or is not a
// regular file, and otherwise its length or the blocks allocated to it,
// whichever is less. A link is not followed. The blocks keep a sparse
// file from counting as more than it holds.
func DiskSize(path string) int64 {
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() {
		return 0
	}
	if n, ok := allocatedBytes(st); ok {
		return min(st.Size(), n)
	}
	return st.Size()
}
