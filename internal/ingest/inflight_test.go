package ingest

import (
	"sync"
	"testing"
)

func TestInflightLimiter_GrowWithinLimit(t *testing.T) {
	l := NewInflightLimiter(100)
	a := l.Reserve()
	b := l.Reserve()
	if !a.Grow(60) {
		t.Fatal("a: 60 of 100 refused")
	}
	if b.Grow(50) {
		t.Fatal("b: 50 granted with 60 of 100 held")
	}
	if b.Held() != 0 {
		t.Errorf("refused grow left %d held", b.Held())
	}
	if !b.Grow(40) {
		t.Fatal("b: 40 refused with 60 of 100 held")
	}
	if got := l.Bytes(); got != 100 {
		t.Errorf("bytes: got %d, want 100", got)
	}
	a.Release()
	a.Release() // idempotent
	if got := l.Bytes(); got != 40 {
		t.Errorf("bytes after release: got %d, want 40", got)
	}
	b.Shrink(15)
	if got := l.Bytes(); got != 25 || b.Held() != 25 {
		t.Errorf("after shrink: limiter %d, held %d, want 25", got, b.Held())
	}
	b.Release()
	if got := l.Bytes(); got != 0 {
		t.Errorf("bytes after all released: %d", got)
	}
}

func TestInflightLimiter_SoleHolderMayExceed(t *testing.T) {
	l := NewInflightLimiter(100)
	a := l.Reserve()
	if !a.Grow(150) {
		t.Fatal("oversize first reservation refused")
	}
	if !a.Grow(100) {
		t.Fatal("sole holder growing past the limit refused")
	}
	b := l.Reserve()
	if b.Grow(1) {
		t.Fatal("second request granted while an oversize one runs")
	}
	a.Release()
	if !b.Grow(1) {
		t.Fatal("refused after the oversize request finished")
	}
}

func TestInflightLimiter_NilIsUnlimited(t *testing.T) {
	var l *InflightLimiter
	r := l.Reserve()
	if !r.Grow(1 << 40) {
		t.Fatal("nil limiter refused")
	}
	r.Release()
	if l.Bytes() != 0 || l.Limit() != 0 {
		t.Error("nil limiter reports usage")
	}
}

func TestInflightLimiter_ConcurrentStaysUnderLimit(t *testing.T) {
	const limit = 1000
	l := NewInflightLimiter(limit)
	var wg sync.WaitGroup
	var mu sync.Mutex
	peak := int64(0)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				r := l.Reserve()
				for r.Grow(64) {
					got := l.Bytes()
					mu.Lock()
					peak = max(peak, got)
					mu.Unlock()
					if r.Held() >= 256 {
						break
					}
				}
				r.Release()
			}
		}()
	}
	wg.Wait()
	if peak > limit {
		t.Errorf("peak %d over the %d limit", peak, limit)
	}
	if got := l.Bytes(); got != 0 {
		t.Errorf("bytes after all released: %d", got)
	}
}
