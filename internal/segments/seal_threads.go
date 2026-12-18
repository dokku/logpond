package segments

import (
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// sealExportOptions are the options a seal exports with (#141): its
// final copy runs on Options.SealThreads, whatever memory limit the seal
// runs under, cutting slices of Options.SealSliceBytes when it is set
// (#322).
func (m *Manager) sealExportOptions() duckdb.SealExportOptions {
	return duckdb.SealExportOptions{CopyThreads: m.sealThreads, ThreadedSliceBytes: m.sealSliceBytes}
}

// observeSealCopy logs a copy that fell back to one thread and tells
// the observer how the copy ran.
func (m *Manager) observeSealCopy(id string, o duckdb.SealExportOptions, res duckdb.SealExportResult) {
	if res.CopyFallback {
		m.logger.Warn("sealing segment: the copy ran out of memory on several threads, copied again on one",
			"id", id, "threads", o.CopyThreads)
	}
	if m.sealCopyObs != nil {
		m.sealCopyObs.ObserveSealCopy(res.CopyThreads, res.CopyFallback)
	}
}
