//go:build !linux && !darwin

package limits

// detectPlatform knows no memory limit on other systems.
func detectPlatform() Host { return Host{} }
