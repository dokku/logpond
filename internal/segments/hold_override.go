//go:build soaksample

package segments

import "os"

// soakHoldOverrides lets a soak build change what the open segments do
// while another segment seals (holdCheckpoints, #161):
// LOGPOND_SOAK_HOLD_THRESHOLD sets the WAL size they checkpoint at (a
// size such as "256MB", #116's hold; "16MB" is no hold), and
// LOGPOND_SOAK_HOLD_MEMORY the memory limit they run under (a size such
// as "96MB", or "off" to leave their limit alone). Built only with the
// soaksample tag; see docs/soak-test.md.
func soakHoldOverrides(m *Manager) {
	if v := os.Getenv("LOGPOND_SOAK_HOLD_THRESHOLD"); v != "" {
		m.holdThreshold = v
	}
	if v := os.Getenv("LOGPOND_SOAK_HOLD_MEMORY"); v != "" {
		m.holdMemory = v
	}
	m.logger.Info("soak checkpoint hold", "threshold", m.holdThreshold, "memory", m.holdMemory)
}
