package ws

import (
	"math/rand/v2"
	"testing"
	"time"
)

// fakeClock is a clock tests move by hand.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func testSampler(clock *fakeClock, rateCap int, byteCap int64) *sampler {
	return newSampler(clock.now, rand.New(rand.NewPCG(1, 2)), func() int { return rateCap }, func() int64 { return byteCap })
}

// batch runs n matching events through s as the flusher delivers them,
// all queued at once, each frame size bytes, and returns which were sent.
func batch(s *sampler, n, size int) []bool {
	sent := make([]bool, n)
	for i := 0; i < n; i++ {
		s.seen()
		if s.match(int64(size), n-1-i) && s.charge(size) {
			sent[i] = true
		}
	}
	return sent
}

func count(sent []bool) int {
	n := 0
	for _, ok := range sent {
		if ok {
			n++
		}
	}
	return n
}

// A second's batch of 1,000 matches at a cap of 100 sends about 100,
// spread across the batch rather than its first 100: no tenth of the
// batch holds more than 30% of what was sent (#142).
func TestSampler_SpreadsOverTheBatch(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)}
	s := testSampler(clock, 100, 1<<30)
	for sec := 0; sec < 3; sec++ {
		clock.advance(time.Second)
		sent := batch(s, 1000, 200)
		n := count(sent)
		if n < 70 || n > 130 {
			t.Fatalf("second %d: %d sent, want about 100", sec, n)
		}
		for slice := 0; slice < 10; slice++ {
			if k := count(sent[slice*100 : slice*100+100]); float64(k) > 0.3*float64(n) {
				t.Errorf("second %d: slice %d holds %d of %d sent", sec, slice, k, n)
			}
		}
	}
}

// A step from 10 a second to 1,000 is sampled on the batch it arrives
// in, spread over it, not sent until the cap runs out.
func TestSampler_RateStep(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)}
	s := testSampler(clock, 100, 1<<30)
	for sec := 0; sec < 3; sec++ {
		clock.advance(time.Second)
		if n := count(batch(s, 10, 200)); n != 10 {
			t.Fatalf("at 10/s second %d: %d of 10 sent", sec, n)
		}
	}
	for sec := 0; sec < 2; sec++ {
		clock.advance(time.Second)
		sent := batch(s, 1000, 200)
		n := count(sent)
		if n < 70 || n > 130 {
			t.Fatalf("after the step, second %d: %d sent", sec, n)
		}
		for slice := 0; slice < 10; slice++ {
			if k := count(sent[slice*100 : slice*100+100]); float64(k) > 0.3*float64(n) {
				t.Errorf("after the step, second %d: slice %d holds %d of %d sent", sec, slice, k, n)
			}
		}
	}
}

// The byte cap binds on frame bytes: 10KB frames at 100KB a second send
// about ten a second, and the status names bytes as the reason.
func TestSampler_ByteCap(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)}
	s := testSampler(clock, 100, 100_000)
	for sec := 0; sec < 3; sec++ {
		clock.advance(time.Second)
		n := count(batch(s, 200, 10_000))
		if n < 5 || n > 13 {
			t.Fatalf("second %d: %d sent, want about 10", sec, n)
		}
	}
	st, _ := s.status(10_000)
	if !st.Active || st.Reason != "bytes" || st.BytesPerSecond > 130_000 {
		t.Errorf("status %+v", st)
	}
}

// Under the caps every match is sent and sampling is not active.
func TestSampler_UnderTheCap(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)}
	s := testSampler(clock, 100, 1<<20)
	clock.advance(time.Second)
	if n := count(batch(s, 50, 500)); n != 50 {
		t.Fatalf("%d of 50 sent", n)
	}
	// Rates a second are averaged over two seconds.
	if st, _ := s.status(500); st.Active || st.Ratio != 1 || st.MatchedPerSecond != 25 || st.SentPerSecond != 25 {
		t.Errorf("status %+v", st)
	}
	// Two seconds later the window is empty.
	clock.advance(2100 * time.Millisecond)
	if st, _ := s.status(500); st.Active || st.MatchedPerSecond != 0 {
		t.Errorf("status after a quiet second %+v", st)
	}
}

// Queue drops happen before the filter, so only the share that would
// have matched counts against what is shown: with a filter matching 10%
// and 1,000 drops, about 100 of them would have matched, and showing
// the 100 matches that arrived is about half (#142 r2 N1).
func TestSampler_QueueDropsCountTheirMatchingShare(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)}
	s := testSampler(clock, 1000, 1<<30)
	clock.advance(time.Second)
	for i := 0; i < 1000; i++ {
		s.seen()
		if i%10 == 0 {
			if !s.match(200, 0) || !s.charge(200) {
				t.Fatal("a match under the cap was not sent")
			}
		}
	}
	s.queueDropped(1000)
	st, share := s.status(200)
	if share < 0.09 || share > 0.11 {
		t.Fatalf("matching share %v, want 0.1", share)
	}
	if !st.Active || st.Reason != "queue" || st.Ratio < 0.45 || st.Ratio > 0.55 {
		t.Errorf("status %+v, want a ratio near 0.5 for the queue", st)
	}
}
