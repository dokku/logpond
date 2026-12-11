package limits

import (
	"math"
	"runtime"
)

// Reader threads (#217). Every DuckDB thread that scans an open segment
// holds its own 2,048-row vectors of the columns it reads, and a search
// reads both bodies, raw and message. An instance runs one thread per
// core by default, so its working set grows with the host's cores while
// its memory_limit does not: with 2KB events at 128MB, 1-6 threads
// passed every query and 8 or more ran out of memory. The measured need
// is about 8,192 × S bytes a thread; ReaderThreadBytes doubles it, which
// leaves room for rows waiting for a checkpoint.
const (
	readerThreadFactor   = 16384   // bytes a reader thread needs, per byte of event
	minReaderThreadBytes = 16 * mi // fixed per-thread costs dominate small events
)

// ReaderThreadBytes is the memory one DuckDB reader thread needs with
// events of size bytes: max(16,384 × S, 16MiB).
func ReaderThreadBytes(size int64) int64 {
	return max(readerThreadFactor*size, minReaderThreadBytes)
}

// MaxThreads is the most DuckDB threads an instance may run on a host
// with cpus CPUs: cpus rounded up, as DuckDB rounds a fractional cgroup
// quota, and runtime.NumCPU() when cpus is unknown (0).
func MaxThreads(cpus float64) int {
	if cpus <= 0 {
		return max(1, runtime.NumCPU())
	}
	return max(1, int(math.Ceil(cpus)))
}

// ReaderThreads is how many threads a DuckDB instance whose memory_limit
// is limitBytes runs with events of size bytes: as many reader threads
// as the limit holds, at least one and at most maxThreads. It returns 0,
// meaning DuckDB's own default, when the limit or the size is unknown
// (0 or less).
func ReaderThreads(limitBytes, size int64, maxThreads int) int {
	if limitBytes <= 0 || size <= 0 {
		return 0
	}
	t := limitBytes / ReaderThreadBytes(size)
	return int(min(max(t, 1), int64(max(maxThreads, 1))))
}
