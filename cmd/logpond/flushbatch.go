package main

import "github.com/dokku/logpond/internal/limits"

// flushBatch is the cap on one flusher drain and one journal replay
// chunk (#381).
func flushBatch(r limits.Result) limits.FlushBatch {
	return limits.FlushBatchFor(r)
}
