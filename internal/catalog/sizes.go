package catalog

import "math"

// SumSizes is the bytes of segs, at most the largest int64. A manifest
// imported before #410 chose its size, so the sum must not wrap around and
// come out small.
func SumSizes(segs []Segment) int64 {
	var n int64
	for _, seg := range segs {
		n += min(max(seg.SizeBytes, 0), math.MaxInt64-n)
	}
	return n
}
