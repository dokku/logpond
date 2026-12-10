//go:build linux

package limits

func detectPlatform() Host { return detectLinux("/") }
