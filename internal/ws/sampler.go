package ws

import (
	"math"
	"math/rand/v2"
	"time"
)

// The sampler decides which of a client's matches it is sent (#142).
//
// It keeps twenty 100ms buckets of what the client saw: events taken
// off its queue, matches, frames sent and their bytes, and queue drops.
// The flusher hands live tail a second's stored events at once, so a
// one-second window would hold none or one batch by phase; two seconds
// always hold one or two, and rates a second are half their sums.
//
// The match rate is the larger of that average and the current batch's:
// the matches since the batch began plus the events still queued times
// the share of events that matched lately. A step from 50/s to 1,000/s
// is so seen on the batch it arrives in. The share counts at least 100
// events seen, so the first matches of a batch after a quiet spell do
// not read the whole batch as matching. Each match is then sent with
// probability
//
//	p = min(1, rate_cap / match_rate, byte_cap / match_bytes_rate)
//
// where match_bytes_rate is the match rate times the mean size of the
// frames sent lately, so what is sent is a uniform random sample spread
// over each batch rather than its first matches. A token bucket is a
// hard ceiling behind the draw: it refills at 110% of rate_cap frames
// and byte_cap bytes a second, and holds a second's worth plus three
// standard deviations of the sample's size. The draw aims at the caps,
// so the bucket stays near full and cuts the end of a batch only when
// the estimate is wrong, not when the draw comes out high; refilled at
// exactly the caps, its level would wander about half a burst low and
// cut the end of most batches.

const (
	bucketWidth = 100 * time.Millisecond
	bucketCount = 20
	// windowSeconds is the span the buckets cover.
	windowSeconds = 2
	// batchGap is the pause between events that starts a new batch; a
	// batch also ends after batchSpan.
	batchGap  = 100 * time.Millisecond
	batchSpan = time.Second
	// minShareSeen is the fewest events the matching share is taken
	// over: below it the share counts the missing events as not
	// matching.
	minShareSeen = 100
	// frameMeanWeight is the weight of the newest frame in the mean
	// frame size.
	frameMeanWeight = 0.1
	// ceilingHeadroom is how much faster than the caps the token
	// bucket refills.
	ceilingHeadroom = 1.1
)

type bucket struct {
	slot                       int64 // time / bucketWidth
	seen, matched, sent, bytes int64
	// pausedMatched are matches while paused: counted in the match
	// rate, not as matches left out.
	pausedMatched int64
	queueDropped  int64
	// queueMatching is the estimate of the queue drops that would
	// have matched, added when their batch ends.
	queueMatching float64
}

type sampler struct {
	now     func() time.Time
	rng     *rand.Rand
	buckets [bucketCount]bucket

	rateCap func() int
	byteCap func() int64

	tokens, byteTokens float64
	refilled           time.Time

	meanFrame float64 // mean rendered frame size, bytes; 0 before the first

	// The current batch.
	batchStart, lastEvent   time.Time
	batchSeen, batchMatched int64
	// pendingDrops are queue drops seen during the current batch, not
	// yet turned into an estimate of how many would have matched.
	pendingDrops int64
	// queueMatching is the estimate, since the start, of the queue
	// drops that would have matched.
	queueMatching float64
}

func newSampler(now func() time.Time, rng *rand.Rand, rateCap func() int, byteCap func() int64) *sampler {
	if now == nil {
		now = time.Now
	}
	if rng == nil {
		rng = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	s := &sampler{now: now, rng: rng, rateCap: rateCap, byteCap: byteCap}
	s.refilled = now()
	s.tokens, s.byteTokens = s.bursts()
	return s
}

// bursts are the token bucket's capacities: a second of each cap plus
// three standard deviations of a sample of that many frames.
func (s *sampler) bursts() (frames, bytes float64) {
	rc, bc := float64(s.rateCap()), float64(s.byteCap())
	frames = rc + 3*math.Sqrt(rc) + 1
	size := s.meanFrame
	if size <= 0 {
		size = bc / 100
	}
	n := max(bc/size, 1)
	bytes = bc * min(1+3/math.Sqrt(n), 2)
	return frames, bytes
}

// cur is the bucket for t, cleared when it last held an older slot.
func (s *sampler) cur(t time.Time) *bucket {
	slot := t.UnixNano() / int64(bucketWidth)
	b := &s.buckets[slot%bucketCount]
	if b.slot != slot {
		*b = bucket{slot: slot}
	}
	return b
}

// window sums the buckets of the last windowSeconds at t.
func (s *sampler) window(t time.Time) bucket {
	slot := t.UnixNano() / int64(bucketWidth)
	var w bucket
	for _, b := range s.buckets {
		if b.slot > slot-bucketCount && b.slot <= slot {
			w.seen += b.seen
			w.matched += b.matched
			w.pausedMatched += b.pausedMatched
			w.sent += b.sent
			w.bytes += b.bytes
			w.queueDropped += b.queueDropped
			w.queueMatching += b.queueMatching
		}
	}
	return w
}

// settle ends the current batch when it is over at t: no event for
// batchGap, or begun batchSpan ago. Its queue drops are then estimated
// from the share of its events that matched.
func (s *sampler) settle(t time.Time) {
	if s.batchSeen == 0 && s.pendingDrops == 0 {
		return
	}
	if t.Sub(s.lastEvent) < batchGap && t.Sub(s.batchStart) < batchSpan {
		return
	}
	if s.pendingDrops > 0 {
		share := 0.0
		if s.batchSeen > 0 {
			share = float64(s.batchMatched) / float64(s.batchSeen)
		}
		est := float64(s.pendingDrops) * share
		s.queueMatching += est
		s.cur(t).queueMatching += est
		s.pendingDrops = 0
	}
	s.batchSeen, s.batchMatched = 0, 0
}

// pendingMatching estimates how many of the current batch's queue drops
// would have matched, from its events so far.
func (s *sampler) pendingMatching() float64 {
	if s.pendingDrops == 0 {
		return 0
	}
	return float64(s.pendingDrops) * float64(s.batchMatched) / float64(max(s.batchSeen, minShareSeen))
}

// seen records an event taken off the queue, matching or not.
func (s *sampler) seen() {
	t := s.now()
	s.settle(t)
	if s.batchSeen == 0 {
		s.batchStart = t
	}
	s.batchSeen++
	s.lastEvent = t
	s.cur(t).seen++
}

// queueDropped records n events the fan-out dropped before the filter,
// counted against the current batch.
func (s *sampler) queueDropped(n int64) {
	if n <= 0 {
		return
	}
	t := s.now()
	if s.batchSeen == 0 && s.pendingDrops == 0 {
		s.batchStart, s.lastEvent = t, t
	}
	s.pendingDrops += n
	s.cur(t).queueDropped += n
}

// rates are the match rate a second and the probability of sending a
// match, with the term that set it ("events" or "bytes"). pending is
// the number of events still queued.
func (s *sampler) rates(t time.Time, fallbackSize int64, pending int) (matchRate, p float64, reason string) {
	w := s.window(t)
	all := w.matched + w.pausedMatched
	matchRate = float64(all) / windowSeconds
	share := float64(all) / float64(max(w.seen, minShareSeen))
	if c := float64(s.batchMatched) + float64(pending)*share; c > matchRate {
		matchRate = c
	}
	p, reason = 1, "events"
	if matchRate <= 0 {
		return matchRate, p, reason
	}
	pe := float64(s.rateCap()) / matchRate
	pb := float64(s.byteCap()) / (matchRate * s.frameSize(fallbackSize))
	if pe < p {
		p = pe
	}
	if pb < p {
		p, reason = pb, "bytes"
	}
	return matchRate, p, reason
}

func (s *sampler) frameSize(fallback int64) float64 {
	if s.meanFrame > 0 {
		return s.meanFrame
	}
	return float64(fallback)
}

// match records a match and draws whether it is sent. fallbackSize is
// the event's size, used as the frame size before any frame was sent;
// pending is the number of events still queued.
func (s *sampler) match(fallbackSize int64, pending int) bool {
	t := s.now()
	s.cur(t).matched++
	s.batchMatched++
	_, p, _ := s.rates(t, fallbackSize, pending)
	return p >= 1 || s.rng.Float64() < p
}

// matchPaused records a match that is not sent because the client is
// paused, so the rate is right the moment it resumes.
func (s *sampler) matchPaused() {
	s.cur(s.now()).pausedMatched++
	s.batchMatched++
}

// canSend refills the token bucket and reports whether it has room for
// a frame, so a frame the ceiling refuses is not rendered.
func (s *sampler) canSend() bool {
	t := s.now()
	if dt := t.Sub(s.refilled).Seconds(); dt > 0 {
		frames, bytes := s.bursts()
		s.tokens = min(s.tokens+ceilingHeadroom*float64(s.rateCap())*dt, frames)
		s.byteTokens = min(s.byteTokens+ceilingHeadroom*float64(s.byteCap())*dt, bytes)
		s.refilled = t
	}
	return s.tokens >= 1 && s.byteTokens > 0
}

// charge takes a frame of size bytes from the token bucket after
// canSend said there is room; a frame may overdraw the byte budget so
// one larger than the burst is not refused for ever.
func (s *sampler) charge(size int) {
	t := s.now()
	s.tokens--
	s.byteTokens -= float64(size)
	b := s.cur(t)
	b.sent++
	b.bytes += int64(size)
	if s.meanFrame <= 0 {
		s.meanFrame = float64(size)
	} else {
		s.meanFrame += frameMeanWeight * (float64(size) - s.meanFrame)
	}
}

// SamplingStatus is a client's stream lately, for the status frame:
// the counts are a second's, averaged over the last two.
type SamplingStatus struct {
	// Active is set while matches are not all sent: the sample or the
	// ceiling left some out, or the queue dropped events that would
	// have matched. Matches while paused do not count.
	Active bool
	// Ratio is sent / (matched + queue drops that would have matched).
	Ratio float64
	// Reason is what holds the sample down: "events" (the rate cap),
	// "bytes" (the byte cap) or "queue" (the client's queue).
	Reason           string
	MatchedPerSecond int64
	SentPerSecond    int64
	BytesPerSecond   int64
	// MatchedBytesPerSecond is the frame bytes a second all matches
	// would take: the match rate times the mean frame size.
	MatchedBytesPerSecond int64
}

// status reports the last two seconds.
func (s *sampler) status(fallbackSize int64) SamplingStatus {
	t := s.now()
	s.settle(t)
	w := s.window(t)
	_, p, reason := s.rates(t, fallbackSize, 0)
	queueMatching := w.queueMatching + s.pendingMatching()
	all := w.matched + w.pausedMatched
	st := SamplingStatus{
		// Rounded, so one match in the window is not 0 a second.
		MatchedPerSecond:      (all + windowSeconds/2) / windowSeconds,
		SentPerSecond:         (w.sent + windowSeconds/2) / windowSeconds,
		BytesPerSecond:        (w.bytes + windowSeconds/2) / windowSeconds,
		MatchedBytesPerSecond: int64(float64(all) / windowSeconds * s.frameSize(fallbackSize)),
		Ratio:                 1,
		Reason:                reason,
	}
	if total := float64(w.matched) + queueMatching; total > 0 {
		st.Ratio = min(1, float64(w.sent)/total)
	}
	notSent := float64(w.matched - w.sent)
	st.Active = p < 1 || notSent > 0 || queueMatching >= 1
	if queueMatching > notSent {
		st.Reason = "queue"
	}
	return st
}

// queueMatchingTotal is the estimate, since the start, of the queue
// drops that would have matched.
func (s *sampler) queueMatchingTotal() float64 {
	return s.queueMatching + s.pendingMatching()
}
