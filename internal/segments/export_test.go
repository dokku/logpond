package segments

// TestHooks are the #208 seams; see testHooks.
type TestHooks struct {
	AfterResolve   func(ids []string)
	BeforeInsert   func(id string) error
	BeforeOpenLock func(id string)
	BeforeOpen     func(id string)
	AfterExport    func(id string)
}

// SetTestHooks installs h on m. Call it before the goroutines it stops
// start.
func SetTestHooks(m *Manager, h TestHooks) {
	m.hooks = testHooks{
		afterResolve:   h.AfterResolve,
		beforeInsert:   h.BeforeInsert,
		beforeOpenLock: h.BeforeOpenLock,
		beforeOpen:     h.BeforeOpen,
		afterExport:    h.AfterExport,
	}
}
