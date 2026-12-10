//go:build !soaksample

package segments

// soakHoldOverrides does nothing in normal builds; soak builds read the
// checkpoint hold from the environment (hold_override.go).
func soakHoldOverrides(*Manager) {}
