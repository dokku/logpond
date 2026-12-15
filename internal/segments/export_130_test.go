package segments

// SetMinuteCountsHook installs the #130 seam: it runs after a seal
// counts its events per minute, and its error drops the counts.
func SetMinuteCountsHook(m *Manager, h func(id string) error) { m.hooks.minuteCounts = h }
