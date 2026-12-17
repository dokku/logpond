package query

import (
	"context"
	"testing"
	"time"
)

// #269: the match cache's holds in the sealed-read pool.

// Held bytes count as free for a waiter's threads: it is granted as if
// the cache held nothing, the holds it needs revoked least recently used
// first, and the pool's in-use is exactly the grants and the holds left.
func TestGrantPool_HoldsGiveWay(t *testing.T) {
	p := newGrantPool(100)
	q := &poolQueue{}
	ctx := context.Background()
	if _, err := p.acquire(ctx, q, 30, 0, 1, 0); err != nil {
		t.Fatal(err)
	}
	old := p.releaseKeeping(30, 20)
	if _, err := p.acquire(ctx, q, 30, 0, 1, 0); err != nil {
		t.Fatal(err)
	}
	recent := p.releaseKeeping(30, 20)
	if got := p.inUse(); got != 40 {
		t.Fatalf("in use %d, want the two holds' 40", got)
	}
	p.touch(old) // old is now the most recently used
	// 4 threads of 20 + 3 × 20 = 80: free is 60, so it takes 20 back.
	tt, err := p.acquire(ctx, q, 20, 20, 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	if tt != 4 {
		t.Errorf("threads %d, want 4 as with no holds", tt)
	}
	if !recent.revoked.Load() || old.revoked.Load() {
		t.Errorf("revoked recent=%v old=%v, want the least recently used alone", recent.revoked.Load(), old.revoked.Load())
	}
	if got := p.inUse(); got != 100 {
		t.Errorf("in use %d, want the grant's 80 and the hold's 20", got)
	}
	p.drop(recent) // revoked: nothing to give back
	p.release(80)
	if got := p.inUse(); got != 20 {
		t.Errorf("in use %d, want the hold's 20", got)
	}
	p.drop(old)
	p.drop(old)
	if got, held := p.inUse(), p.heldBytes(); got != 0 || held != 0 {
		t.Errorf("in use %d, held %d, want 0", got, held)
	}
}

// A waiter that does not fit even with every hold revoked waits, and
// the holds stay.
func TestGrantPool_HoldsStayWhenNoFit(t *testing.T) {
	p := newGrantPool(100)
	q, other := &poolQueue{}, &poolQueue{}
	ctx := context.Background()
	if _, err := p.acquire(ctx, q, 50, 0, 1, 0); err != nil {
		t.Fatal(err)
	}
	h := p.releaseKeeping(50, 10)
	if _, err := p.acquire(ctx, q, 50, 0, 1, 0); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, err := p.acquire(cctx, other, 60, 0, 1, 0); err == nil {
		t.Fatal("granted 60 with 50 free and 10 held")
	}
	if h.revoked.Load() {
		t.Error("the hold was revoked for a waiter that did not fit")
	}
	p.release(50)
	p.drop(h)
	if got := p.inUse(); got != 0 {
		t.Errorf("in use %d, want 0", got)
	}
}

// The candidates of a page by milliseconds: the cursor's millisecond
// whole, then limit rows past it and their ties.
func TestMatchCandidates(t *testing.T) {
	rows, _ := packMatches([]int64{0, 1, 2, 3, 4, 5, 6}, []int64{10, 20, 20, 30, 30, 30, 40})
	m := &matchEntry{rows: rows}
	cur := &cursorState{vals: []any{time.UnixMilli(30).Add(500 * time.Microsecond)}}
	got, ok := matchCandidates(m, cur, true, 2)
	if !ok || len(got) != 5 {
		t.Fatalf("desc after 30.5ms: %v %v, want 3,4,5 and 1,2", got, ok)
	}
	want := []int64{3, 4, 5, 1, 2}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("desc after 30.5ms: %v, want %v", got, want)
		}
	}
	got, ok = matchCandidates(m, nil, false, 2)
	if !ok || len(got) != 3 || got[0] != 0 {
		t.Errorf("asc first page: %v %v, want 0,1,2", got, ok)
	}
}
