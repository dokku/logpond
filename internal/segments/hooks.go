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
	timeRange        func(id string) error // open, before the event times are read; an error fails the read (#210)

	// #144: the seal's catalog calls. markSealed runs after
	// MarkSegmentSealed, and its error replaces the call's; getSegment
	// runs before its call and fails it; deleteSegment decides whether
	// the delete runs.
	markSealed    func(id string, err error) error
	getSegment    func(id string) error
	deleteSegment func(id string, del func() error) error
	beforeReopen  func(id string) error                 // the failure branch's Reopen; an error fails it
	beforeAttach  func(id string) error                 // each reopen's attach of a segment's files; an error fails it (#233)
	queueJob      func(j leftoverJob)                   // the runner, as a job starts
	openFile      func(path string) error               // before a segment's files are opened; an error fails the open
	fold          func(path string)                     // before a leftover file's WAL is folded
	lateSealed    func(lid string)                      // a queue job sealed a late file
	orphaned      func(id string)                       // a copy check moved a window's files to orphans/
	tempCap       func(id string, capBytes int64) int64 // the seal's spill cap; returns the cap to set

	// #229: windowLookup runs before Flush reads the current window's
	// catalog row; sealRow before a seal reads the segment's row, and
	// its error fails the read; placeParquet before a seal's Parquet is
	// moved into segments/sealed/.
	windowLookup func(id string)
	sealRow      func(id string) error
	placeParquet func(final string)
	lateInsert   func(lid string) error // before a late seal's row insert; an error fails it
	handOff      func(id string)        // a seal's hand-off, before it takes m.mu

	minuteCounts func(id string) error // #130: after a seal counts its events per minute; an error drops the counts
}
