# #176 fix: data race in the archive older-than test

**Cause.** The race was in the test, not in production code. `TestArchive_OlderThan_SelectsAgedSegments` polled `fakeBackend.archived` from the test goroutine while the archive job, which `jobs.Manager.Run` starts on its own goroutine, appended to the same slice in `fakeBackend.Archive`. Nothing ordered the two, so `go test -race` reported a write in `Archive` against a read in the test's polling loop. `TestArchive_BySegmentID_AcceptedAndExecutes` read the slice the same way after waiting on the catalog, and only went unreported because the catalog's own locking happened to order it.

**Production code checked.** `handleArchive` hands the selected segments to the job goroutine and only reads them afterwards (`segIDs` for the response), and the job owns its output buffers. The only shared state in the report was the fake's own slice, so nothing in production code needed a change.

**What changed.** `fakeBackend` guards `archived` and `failNext` with a mutex, and the tests read the archived ids through `archivedIDs`, which returns a copy. The older-than test now also checks that the archived id is `old`.
