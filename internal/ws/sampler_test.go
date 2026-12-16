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

func newClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC)}
}

func testSampler(clock *fakeClock, seed uint64, rateCap int, byteCap int64) *sampler {
	return newSampler(clock.now, rand.New(rand.NewPCG(seed, 2)), func() int { return rateCap }, func() int64 { return byteCap })
}

// send runs one match through s as the server does.
func send(s *sampler, size, pending int) bool {
	return s.match(int64(size), pending) && s.canSend() && s.charge(size)
}

// batch runs n events through s as the flusher delivers them, all
// queued at once, each frame size bytes; matches(i) says which match.
// It returns which matches were sent, by position in the batch, and
// moves the clock by step per event.
func batch(s *sampler, clock *fakeClock, n, size int, step time.Duration, matches func(int) bool) (sent, matched []bool) {
	sent, matched = make([]bool, n), make([]bool, n)
	for i := 0; i < n; i++ {
		clock.advance(step)
		s.seen()
		if matches(i) {
			matched[i] = true
			sent[i] = send(s, size, n-1-i)
		}
	}
	return sent, matched
}

func all(int) bool { return true }

func count(sent []bool) int {
	n := 0
	for _, ok := range sent {
		if ok {
			n++
		}
	}
	return n
}

// tenths counts what was sent in each tenth of the batch, over many
// batches, and checks every tenth is within tol of the mean, so neither
// the start nor the end of a batch is favoured (#142 review S3).
func checkTenths(t *testing.T, name string, tenths [10]int, tol float64) {
	t.Helper()
	sum := 0
	for _, n := range tenths {
		sum += n
	}
	mean := float64(sum) / 10
	for i, n := range tenths {
		if d := (float64(n) - mean) / mean; d > tol || d < -tol {
			t.Errorf("%s: tenth %d got %d sent against a mean of %.0f (%+.1f%%); all %v", name, i, n, mean, 100*d, tenths)
		}
	}
}

// A second's batch of 1,000 matches at a cap of 100 sends about 100 a
// second, spread evenly over the batch: over 1,000 seconds no tenth
// gets more than 5% more or fewer than the mean.
func TestSampler_UniformOverTheBatch(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 7, 100, 1<<30)
	var tenths [10]int
	total := 0
	for sec := 0; sec < 1000; sec++ {
		clock.advance(time.Second)
		sent, _ := batch(s, clock, 1000, 200, 0, all)
		for i, ok := range sent {
			if ok {
				tenths[i/100]++
				total++
			}
		}
	}
	if per := float64(total) / 1000; per < 95 || per > 105 {
		t.Errorf("%.1f sent a second, want about 100", per)
	}
	checkTenths(t, "instant batches", tenths, 0.05)
}

// A batch the server takes half a second over, across five buckets, is
// sampled as evenly.
func TestSampler_UniformOverASlowBatch(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 3, 100, 1<<30)
	var tenths [10]int
	for sec := 0; sec < 1000; sec++ {
		clock.advance(500 * time.Millisecond)
		sent, _ := batch(s, clock, 1000, 200, 500*time.Microsecond, all)
		for i, ok := range sent {
			if ok {
				tenths[i/100]++
			}
		}
	}
	checkTenths(t, "batches over 500ms", tenths, 0.05)
}

// A step from 10 a second to 1,000 is sampled on the batch it arrives
// in, spread over it, not sent until the cap runs out.
func TestSampler_RateStep(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 1, 100, 1<<30)
	for sec := 0; sec < 3; sec++ {
		clock.advance(time.Second)
		if sent, _ := batch(s, clock, 10, 200, 0, all); count(sent) != 10 {
			t.Fatalf("at 10/s second %d: %d of 10 sent", sec, count(sent))
		}
	}
	clock.advance(time.Second)
	sent, _ := batch(s, clock, 1000, 200, 0, all)
	if n := count(sent); n < 70 || n > 140 {
		t.Fatalf("on the step: %d sent", n)
	}
	if late := count(sent[500:]); late < 30 {
		t.Errorf("only %d of %d sent from the second half of the step's batch", late, count(sent))
	}
}

// Under the cap every match is sent, also for a narrow filter on a
// burst after a quiet spell, where the first match comes early in the
// batch (#142 review S2): 10 matches in a batch of 1,000, at a cap of
// 100, over 200 trials.
func TestSampler_NarrowFilterAfterQuiet(t *testing.T) {
	for _, offset := range []int{0, 1, 50} {
		dropped, total := 0, 0
		for trial := 0; trial < 200; trial++ {
			clock := newClock()
			s := testSampler(clock, uint64(trial), 100, 1<<30)
			clock.advance(10 * time.Second)
			sent, matched := batch(s, clock, 1000, 200, 0, func(i int) bool { return i%100 == offset })
			dropped += count(matched) - count(sent)
			total += count(matched)
		}
		if dropped > 0 {
			t.Errorf("matches at %d of each 100: %d of %d dropped under the cap", offset, dropped, total)
		}
	}
}

// The byte cap binds on frame bytes: 10KB frames at 100KB a second send
// about ten a second, and the status names bytes as the reason with the
// bytes a second all matches would take.
func TestSampler_ByteCap(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 1, 100, 100_000)
	total := 0
	for sec := 0; sec < 20; sec++ {
		clock.advance(time.Second)
		sent, _ := batch(s, clock, 200, 10_000, 0, all)
		total += count(sent)
	}
	if per := float64(total) / 20; per < 8 || per > 12 {
		t.Fatalf("%.1f sent a second, want about 10", per)
	}
	st := s.status(10_000)
	if !st.Active || st.Reason != "bytes" || st.MatchedBytesPerSecond < 1_000_000 {
		t.Errorf("status %+v", st)
	}
}

// Under the caps every match is sent and sampling is not active.
func TestSampler_UnderTheCap(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 1, 100, 1<<20)
	clock.advance(time.Second)
	if sent, _ := batch(s, clock, 50, 500, 0, all); count(sent) != 50 {
		t.Fatalf("%d of 50 sent", count(sent))
	}
	// Rates a second are averaged over two seconds.
	if st := s.status(500); st.Active || st.Ratio != 1 || st.MatchedPerSecond != 25 || st.SentPerSecond != 25 {
		t.Errorf("status %+v", st)
	}
	clock.advance(2100 * time.Millisecond)
	if st := s.status(500); st.Active || st.MatchedPerSecond != 0 {
		t.Errorf("status after a quiet spell %+v", st)
	}
}

// Matches while paused count in the rate but not as left out, so the
// status after a resume under the cap is not sampling (#142 review S1).
func TestSampler_PausedMatchesAreNotSampling(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 1, 100, 1<<20)
	clock.advance(time.Second)
	for i := 0; i < 20; i++ {
		s.seen()
		s.matchPaused()
	}
	st := s.status(500)
	if st.Active || st.Ratio != 1 || st.MatchedPerSecond != 10 {
		t.Errorf("status after a resume %+v", st)
	}
}

// Queue drops happen before the filter, so only the share of their
// batch that matched counts against what is shown (#142 review S4).
// The first event of each batch matches and one in a hundred after
// it: the estimate follows the whole batch, not the first event.
func TestSampler_QueueDropsUseTheirBatchShare(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 1, 1000, 1<<30)
	for sec := 0; sec < 3; sec++ {
		clock.advance(time.Second)
		s.queueDropped(1000)
		for i := 0; i < 1000; i++ {
			s.seen()
			if i%100 == 0 {
				send(s, 200, 999-i)
			}
			if i == 0 {
				if got := s.queueMatchingTotal(); got > float64(10*(sec+1)) {
					t.Fatalf("second %d, after the first event: %.0f queue drops estimated to match", sec, got)
				}
			}
		}
	}
	clock.advance(200 * time.Millisecond)
	if got := s.queueMatchingTotal(); got < 25 || got > 35 {
		t.Fatalf("%.1f queue drops estimated to match, want about 30", got)
	}
	st := s.status(200)
	if !st.Active || st.Reason != "queue" || st.Ratio < 0.4 || st.Ratio > 0.6 {
		t.Errorf("status %+v, want a ratio near 0.5 for the queue", st)
	}
}

// No batch sends more than the caps: batches a second apart, each
// taken at a jittered start and over up to half a second, with 50 to
// 2,000 matches of 100 to 400 bytes, against a cap of 100 frames and
// 20KB, never send more than 100 frames or 20KB in a batch.
func TestSampler_NoBatchOverTheCaps(t *testing.T) {
	const rateCap, byteCap = 100, 20_000
	clock := newClock()
	s := testSampler(clock, 5, rateCap, byteCap)
	r := rand.New(rand.NewPCG(9, 9))
	start := clock.t
	type perBatch struct{ frames, bytes int }
	batches := make([]perBatch, 500)
	for sec := 0; sec < 500; sec++ {
		at := start.Add(time.Duration(sec)*time.Second + time.Duration(r.IntN(200))*time.Millisecond)
		clock.advance(at.Sub(clock.t))
		n := 50 + r.IntN(1950)
		step := time.Duration(r.IntN(500)) * time.Millisecond / time.Duration(n)
		for i := 0; i < n; i++ {
			clock.advance(step)
			s.seen()
			size := 100 + r.IntN(300)
			if send(s, size, n-1-i) {
				batches[sec].frames++
				batches[sec].bytes += size
			}
		}
	}
	for k, got := range batches {
		if got.frames > rateCap || got.bytes > byteCap {
			t.Errorf("batch %d sent %d frames and %d bytes, over the caps of %d and %d", k, got.frames, got.bytes, rateCap, byteCap)
		}
	}
}

// A batch's queue-drop estimate leaves the window with the batch, also
// when the batch is settled late, so the status does not go on saying
// sampling with none shown after its matches are gone (#142 review R2).
func TestSampler_QueueDropsLeaveWithTheirBatch(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 1, 1000, 1<<30)
	clock.advance(time.Second)
	s.queueDropped(1000)
	for i := 0; i < 1000; i++ {
		s.seen()
		if i%100 == 0 {
			send(s, 200, 999-i)
		}
	}
	// The next tick settles the batch most of a second later.
	clock.advance(900 * time.Millisecond)
	if st := s.status(200); !st.Active || st.Reason != "queue" {
		t.Fatalf("status while the batch is in the window %+v", st)
	}
	clock.advance(1200 * time.Millisecond)
	if st := s.status(200); st.Active {
		t.Errorf("status once the batch left the window %+v", st)
	}
}

// A batch the client saw few events of, behind a small queue that
// dropped most of it, estimates the drops that would have matched over
// at least 100 events, not from a share of 1 in 9 (#142 review T3).
func TestSampler_SmallQueueDropEstimate(t *testing.T) {
	clock := newClock()
	s := testSampler(clock, 1, 100, 1<<30)
	clock.advance(time.Second)
	s.queueDropped(3991)
	for i := 0; i < 9; i++ {
		s.seen()
		if i == 0 {
			send(s, 200, 8)
		}
	}
	clock.advance(200 * time.Millisecond)
	if got := s.queueMatchingTotal(); got > 50 {
		t.Fatalf("%.0f queue drops estimated to match, want about 40", got)
	}
}
