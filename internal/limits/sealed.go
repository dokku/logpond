package limits

import (
	"github.com/dokku/logpond/internal/config"
)

// Sealed reads (#173). Every read of a sealed Parquet segment runs on
// an in-memory DuckDB whose memory_limit and threads are set per
// statement from a grant out of one pool, memory_limits.sealed_reads
// (L_read). A statement on one thread needs about one 2,048-row vector
// of each body column it reads, read from the file's footer
// (internal/query); L_read is derived so that the keys-first fetch of a
// segment with events somewhat larger than expected still fits.

const (
	// SealedReadFloor is the smallest L_read, and the least an
	// aggregation statement is given a thread: DuckDB's "64MB".
	SealedReadFloor = config.MinSealedReadBytes
	// sealedPoolFactor is P_s's bytes per byte of event: the budgeting
	// figure from the expected size, 32,768 × S.
	sealedPoolFactor = 32768
	// minSealedThreadBytes is P_s's floor.
	minSealedThreadBytes = 16 * mi
	// sealedNeedBase is the footer need's fixed term (16MiB).
	sealedNeedBase = 16 * mi
	// sealedRowGroupRows is the fewest rows a sealed row group holds.
	sealedRowGroupRows = 2048
	// sealedRowGroupBytes is the size seal aims a row group at
	// (ROW_GROUP_SIZE_BYTES '8MB').
	sealedRowGroupBytes = 8_000_000
	// sealedAttributesBytes is the attributes a row the worst shape
	// carries.
	sealedAttributesBytes = 1024
	// sealedFetchMargin is how much larger than expected an event a
	// derived L_read fits above 4KB; up to 4KB it is 4×.
	sealedFetchMargin = 4 * kib
)

// SealedReaderThreadBytes is P_s: the budgeting figure for one sealed
// reader thread with events of size bytes, max(32,768 × S, 16MiB). It
// sizes the pool's thread count, not the reads.
func SealedReaderThreadBytes(size int64) int64 {
	return max(sealedPoolFactor*size, minSealedThreadBytes)
}

// SealedReaderThreads is the most threads a sealed statement plans for
// with a pool of limitBytes and events of size bytes: as many P_s as
// the pool holds, at least one and at most the host's CPUs.
func SealedReaderThreads(limitBytes, size int64, cpus float64) int {
	t := limitBytes / max(SealedReaderThreadBytes(size), 1)
	return int(min(max(t, 1), int64(MaxThreads(cpus))))
}

// SealedFetchEventSize is E_S: the largest event a derived L_read fits
// the keys-first fetch of, 4 × S up to 4KB and S + 4KB above.
func SealedFetchEventSize(size int64) int64 {
	if size <= 4*kib {
		return 4 * size
	}
	return size + sealedFetchMargin
}

// SealedFetchNeed is F(E): the one-thread need of a keys-first fetch
// (message, raw and attributes in the select list) on the worst shape
// of a segment whose events are E bytes. Row groups hold
// max(2,048, 8MB / (2.1 × E + 1KB)) rows; message is about E, raw
// about 1.1 × E, attributes about 1KB, and the text compresses to 0.75.
// Parquet's 4-byte length prefixes are left out: real messages are E
// less their envelope, which keeps them under the power of two.
func SealedFetchNeed(e int64) int64 {
	if e <= 0 {
		return sealedNeedBase
	}
	ef := float64(e)
	rows := max(float64(sealedRowGroupRows), float64(sealedRowGroupBytes)/(2.1*ef+float64(sealedAttributesBytes)))
	var sum int64
	for _, per := range []float64{ef, 1.1 * ef, sealedAttributesBytes} {
		u := rows * per
		sum += pow2Bytes(u) + pow2Bytes(0.75*u)
	}
	return sealedNeedBase + 2*sum
}

// SealedJSONNeed is J(S): the one-thread need of a statement that runs
// JSON over attributes in a segment of S-byte events with 2,048-row row
// groups, 16MiB + 4 × (nextpow2(2,048 × S) + nextpow2(0.75 × 2,048 × S)).
func SealedJSONNeed(size int64) int64 {
	u := float64(sealedRowGroupRows) * float64(size)
	return sealedNeedBase + 4*(pow2Bytes(u)+pow2Bytes(0.75*u))
}

// DeriveSealedReads is the derived L_read for events of size bytes:
// max(64MB, 32,768 × S, F(E_S)).
func DeriveSealedReads(size int64) int64 {
	return max(SealedReadFloor, sealedPoolFactor*size, SealedFetchNeed(SealedFetchEventSize(size)))
}

// sealedFitNeed is what an explicit L_read must hold for segments of
// the expected size: the keys-first fetch or a JSON statement on one
// thread, whichever is larger.
func sealedFitNeed(size int64) int64 {
	return max(SealedFetchNeed(size), SealedJSONNeed(size))
}

// sealedFitSize is the largest event size an explicit L_read of
// limitBytes holds sealedFitNeed of, 0 when none.
func sealedFitSize(limitBytes int64) int64 {
	lo, hi := int64(0), int64(config.MaxExpectedEventSize)
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if sealedFitNeed(mid) <= limitBytes {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}

// pow2Bytes is the smallest power of two at least x bytes.
func pow2Bytes(x float64) int64 {
	return int64(pow2Ceil(x))
}

// roundEventSize rounds a size down to whole KB from 1KB up, for a
// warning.
func roundEventSize(n int64) int64 {
	if n >= kib {
		return n - n%kib
	}
	return n
}
