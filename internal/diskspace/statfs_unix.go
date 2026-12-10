//go:build unix

package diskspace

import (
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func statfs(path string) (Usage, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return Usage{}, err
	}
	bs := uint64(st.Bsize) //nolint:unconvert // uint32 on darwin
	return Usage{Free: int64(uint64(st.Bavail) * bs), Total: int64(uint64(st.Blocks) * bs)}, nil
}

func device(path string) (uint64, error) {
	st, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	sys, ok := st.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, ErrUnsupported
	}
	return uint64(sys.Dev), nil //nolint:unconvert // int32 on darwin
}
