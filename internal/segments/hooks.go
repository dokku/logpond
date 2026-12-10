package segments

// testHooks are seams tests use to stop the write path and the seal at
// fixed points (#208). All nil outside tests.
type testHooks struct {
	afterResolve     func(ids []string)    // Flush, after targets are resolved
	beforeInsert     func(id string) error // insert, before InsertBatch; an error is the insert's
	beforeOpenLock   func(id string)       // openOrCreate's miss path, before openMu
	beforeOpen       func(id string)       // openOrCreate, before the file is opened
	afterExport      func(id string)       // sealOne, after ExportParquet returns
	beforeCheckpoint func(id string)       // just before each checkpoint of a segment's file
}
