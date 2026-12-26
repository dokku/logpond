package api

import (
	"math"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
)

func TestSumSizes(t *testing.T) {
	segs := func(sizes ...int64) (out []catalog.Segment) {
		for _, n := range sizes {
			out = append(out, catalog.Segment{SizeBytes: n})
		}
		return out
	}
	for _, c := range []struct {
		segs []catalog.Segment
		want int64
	}{
		{nil, 0}, {segs(3, 4), 7}, {segs(-5, 4), 4},
		{segs(1<<62, 1<<62, 1<<62), math.MaxInt64}, {segs(math.MaxInt64, 1), math.MaxInt64},
	} {
		if got := catalog.SumSizes(c.segs); got != c.want {
			t.Errorf("%d segments: %d, want %d", len(c.segs), got, c.want)
		}
	}
}
