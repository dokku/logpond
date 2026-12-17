package ingest

import "time"

// SetJournalRepairForTest turns decodeEvent's repairs (#323, #324) off
// or on, so an external test can journal a record a real segment
// refuses; it returns a function that restores them.
func SetJournalRepairForTest(on bool) func() {
	old := journalRepair
	journalRepair = on
	return func() { journalRepair = old }
}

// SetSuspectRulesForTest shortens the quarantine's waits for tests.
func (f *Flusher) SetSuspectRulesForTest(minRetry, maxRetry time.Duration, failures int, minAge time.Duration) {
	f.suspectMinRetry, f.suspectMaxRetry, f.suspectMaxRetained = minRetry, maxRetry, maxRetry
	f.suspectFailures, f.suspectMinAge = failures, minAge
}
