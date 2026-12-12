package diskspace

import (
	"math"
	"time"

	"github.com/dokku/logpond/internal/limits"
)

// Terms are what the reserve and the seal's need are computed from:
// #192's limits and the expected load.
type Terms struct {
	// RingBuffer, Checkpoint and SealCheckpoint are #192's limits.
	RingBuffer     int64
	Checkpoint     int64
	SealCheckpoint int64
	// OpenLimit and SealLimit are the DuckDB memory limits in bytes as
	// DuckDB reads them; 0 is unknown. OpenLimit is without its
	// reader-thread term (#217), which holds no waiting rows.
	OpenLimit int64
	SealLimit int64
	// ExpectedGrowth is α × S × R: the expected load's write rate into
	// the open segment, in bytes a second.
	ExpectedGrowth float64
	// Window is segment_window.
	Window time.Duration
	// SealSeconds is §8.6.2's estimate of a full window's seal, used
	// for the seal's duration until one has been measured.
	SealSeconds float64
	// QuerySpill is S_spill, the spill every sealed-segment read shares
	// (#173); TermsFrom sets it to QuerySpillBytes.
	QuerySpill int64
	// Explicit is storage.disk_reserve; 0 derives the reserve.
	Explicit int64
}

// QuerySpillBytes is S_spill: the most that all sealed-segment reads
// together may spill to <data_dir>/query-tmp (#173).
const QuerySpillBytes = int64(1) << 30

// TermsFrom builds the terms from #192's derived limits.
func TermsFrom(r limits.Result, window time.Duration, explicit int64) Terms {
	s := float64(r.Load.EventSize)
	scale := window.Seconds() / 3600
	return Terms{
		RingBuffer:     r.RingBuffer.Bytes,
		Checkpoint:     r.Checkpoint.Bytes,
		SealCheckpoint: r.SealCheckpoint.Bytes,
		OpenLimit:      r.OpenRowsBytes,
		SealLimit:      r.Seal.Bytes,
		ExpectedGrowth: r.Terms.ActiveBytesPerByte(s) * s * float64(r.Load.Rate),
		Window:         window,
		SealSeconds:    r.Terms.SealSeconds(r.Load) * scale,
		QuerySpill:     QuerySpillBytes,
		Explicit:       explicit,
	}
}

// MinReserve is the reserve's floor: small loads, and the other writers
// on a shared Dokku host.
const MinReserve = int64(1) << 30

// ReserveGrowthSeconds is how much ingest growth the reserve holds: the
// time between the level being crossed and senders backing off.
const ReserveGrowthSeconds = 60

// SpillPerSegment is #204's checkpoint-lag spill bound for one open
// segment at its seal-time worst case: 2 × 4 × the larger checkpoint
// threshold, less the lower of the memory limits.
func (t Terms) SpillPerSegment() int64 {
	ck := max(t.Checkpoint, t.SealCheckpoint)
	lim := t.OpenLimit
	if t.SealLimit > 0 && (lim <= 0 || t.SealLimit < lim) {
		lim = t.SealLimit
	}
	return max(0, 2*4*ck-lim)
}

// Reserve is F with openSegments open (at least 1) and ingest growing
// the open segment by growth bytes a second, and where it comes from:
// "explicit", "observed" when the observed rate is above the expected
// load's, otherwise "derived".
func (t Terms) Reserve(openSegments int, growth float64) (int64, string) {
	if t.Explicit > 0 {
		return t.Explicit, "explicit"
	}
	source := "derived"
	if growth > t.ExpectedGrowth {
		source = "observed"
	}
	g := math.Max(growth, t.ExpectedGrowth)
	// Twice the ring buffer: the ingest journal holds up to that at a
	// stop (#166).
	f := 2*t.RingBuffer + 4*t.Checkpoint + int64(max(1, openSegments))*t.SpillPerSegment() + int64(ReserveGrowthSeconds*g)
	// The sealed-read spill is on top of the floor, which is for small
	// loads and other writers on the host (#173).
	return max(MinReserve, f) + t.QuerySpill, source
}

// ReleaseThreshold is the free space flood is released at: F plus the
// larger of 512MiB and F/2, so it cannot flap.
func ReleaseThreshold(f int64) int64 { return f + max(512<<20, f/2) }

// SealNeed is the free space a seal of a segment of a bytes needs
// besides the reserve: up to 2 × a of spill, at most a of Parquet, and
// the open segment's growth while the seal runs.
func SealNeed(a int64, growth, sealSeconds float64) int64 {
	if a <= 0 {
		return 0
	}
	return 3*a + int64(growth*sealSeconds)
}

// LateSealFactor is the late seal's disk use per byte of the file it
// seals: the in-memory copy's spill and the Parquet, measured at 4.5 at
// 2KB under a 64MB limit (#144, step 1), rounded up.
const LateSealFactor = 5
