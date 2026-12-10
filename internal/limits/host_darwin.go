//go:build darwin

package limits

import "golang.org/x/sys/unix"

// detectPlatform reads the machine's memory; macOS has no cgroups.
func detectPlatform() Host {
	n, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return Host{}
	}
	return Host{MemoryBytes: int64(n)}
}
