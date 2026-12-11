package query

// AcquireForTest exposes the executor's per-segment refcount for tests
// that need to simulate an in-flight query (e.g., the rehydrated-delete
// busy check). The returned function releases the refcount; callers
// must invoke it exactly once.
func (e *Executor) AcquireForTest(id string) func() {
	return e.acquireSegment(id)
}

// SetActiveExportPageForTest sets how many rows one page of an active
// segment's export reads, and returns a function that restores it.
func SetActiveExportPageForTest(n int) func() {
	old := activeExportPage
	activeExportPage = n
	return func() { activeExportPage = old }
}

// SetAfterActiveKeysForTest sets the function run between an open
// segment's keys query and its fetches by rowid, which may change the
// keys (the file and rowid are the last two values of each), and
// returns a function that removes it.
func SetAfterActiveKeysForTest(fn func(id string, keys [][]any)) func() {
	afterActiveKeys = fn
	return func() { afterActiveKeys = nil }
}
