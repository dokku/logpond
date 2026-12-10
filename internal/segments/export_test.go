package segments

// TestHooks are the #208 seams; see testHooks.
type TestHooks struct {
	AfterResolve   func(ids []string)
	BeforeInsert   func(id string) error
	BeforeOpenLock func(id string)
	BeforeOpen     func(id string)
	AfterExport    func(id string)
	// BeforeCheckpoint runs just before each checkpoint of a segment
	// opened after it is set.
	BeforeCheckpoint func(id string)
}

// WaitForShrink waits for a shrinkClosed pass that Flush started in
// the background.
func WaitForShrink(m *Manager) { m.shrinkWG.Wait() }

// SetTestHooks installs h on m. Call it before the goroutines it stops
// start.
func SetTestHooks(m *Manager, h TestHooks) {
	m.hooks = testHooks{
		afterResolve:     h.AfterResolve,
		beforeInsert:     h.BeforeInsert,
		beforeOpenLock:   h.BeforeOpenLock,
		beforeOpen:       h.BeforeOpen,
		afterExport:      h.AfterExport,
		beforeCheckpoint: h.BeforeCheckpoint,
	}
}

// SealRemovalOrder is sealRemovalOrder for tests.
func SealRemovalOrder(path string) []string { return sealRemovalOrder(path) }
