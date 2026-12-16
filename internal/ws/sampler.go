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
// Each match is drawn by selection sampling (Knuth, TAOCP vol. 2,
// 3.4.2): it is sent with probability
//
//	p = min(1, frames_left / matches_left, bytes_left / (matches_left × frame))
//
// where frames_left and bytes_left are what the token bucket holds plus
// what it will refill before the batch is done, matches_left is this
// match plus the events still queued times the share of events that
// matched lately, and frame is the mean size of the frames sent lately.
// So what is sent is spread evenly over the batch, and the budget runs
// out at its end rather than its middle. The share counts at least 100
// events seen, so a narrow filter's first match after a quiet spell does
// not read the whole batch as matching.
//
// The token bucket refills at exactly rate_cap frames and byte_cap
// bytes a second and holds one second of each, and a batch, at most a
// second long, sends no more than the caps. So a client averages at most
// the caps; a second that spans two batches can hold more.
//
// The match rate for the status is the larger of the window's average
// and the current batch's: the matches since it began plus the events
// still queued times the share.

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

	// ahead is the seconds of refill the current batch may still draw
	// on, from how long its events have taken so far: the bucket may
	// lend that much, so a batch the server takes a while over is not
	// cut at its end. Zero for a batch taken all at once.
	ahead float64

	// The current batch.
	batchStart, lastEvent   time.Time
	batchSeen, batchMatched int64
	// batchSent and batchBytes are the frames and frame bytes the
	// current batch has sent: a batch sends at most the caps.
	batchSent, batchBytes int64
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
	s.tokens, s.byteTokens = float64(rateCap()), float64(byteCap())
	return s
}

// refill tops the token bucket up to t: the caps a second, holding a
// second of each.
func (s *sampler) refill(t time.Time) {
	if dt := t.Sub(s.refilled).Seconds(); dt > 0 {
		rc, bc := float64(s.rateCap()), float64(s.byteCap())
		s.tokens = min(s.tokens+rc*dt, rc)
		s.byteTokens = min(s.byteTokens+bc*dt, bc)
		s.refilled = t
	}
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

// at is the bucket for t if it still holds t's slot, nil when t has
// left the window.
func (s *sampler) at(t time.Time) *bucket {
	slot := t.UnixNano() / int64(bucketWidth)
	b := &s.buckets[slot%bucketCount]
	if b.slot == slot {
		return b
	}
	if b.slot < slot {
		*b = bucket{slot: slot}
		return b
	}
	return nil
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
			share = float64(s.batchMatched) / float64(max(s.batchSeen, minShareSeen))
		}
		est := float64(s.pendingDrops) * share
		s.queueMatching += est
		// Booked when the batch began, so it leaves the window with
		// the batch's matches (#142 review R2).
		if b := s.at(s.batchStart); b != nil {
			b.queueMatching += est
		}
		s.pendingDrops = 0
	}
	s.batchSeen, s.batchMatched = 0, 0
	s.batchSent, s.batchBytes = 0, 0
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
	s.settle(t)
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

// match records a match and draws whether it is sent, by selection
// sampling over what is left of the batch. fallbackSize is the event's
// size, used as the frame size before any frame was sent; pending is
// the number of events still queued.
func (s *sampler) match(fallbackSize int64, pending int) bool {
	t := s.now()
	s.cur(t).matched++
	s.batchMatched++
	s.refill(t)
	// The matches left: this one and the queued events' share.
	w := s.window(t)
	share := float64(w.matched+w.pausedMatched) / float64(max(w.seen, minShareSeen))
	left := 1 + float64(pending)*share
	// What the bucket will refill before the batch is done, from how
	// long its events have taken so far.
	s.ahead = 0
	if s.batchSeen > 1 {
		per := t.Sub(s.batchStart).Seconds() / float64(s.batchSeen-1)
		s.ahead = min(per*float64(pending), 1-min(t.Sub(s.batchStart).Seconds(), 1))
	}
	// Whole frames only: a fraction of a frame cannot be sent, so
	// counting it would draw matches at the end that are then refused.
	frames, bytes := s.budget()
	size := s.frameSize(fallbackSize)
	p := min(1, math.Floor(frames)/left, math.Floor(bytes/size)/left)
	return p >= 1 || s.rng.Float64() < p
}

// budget is the frames and bytes the current batch may still send: the
// token bucket plus the refill the batch can still draw on, and no more
// than the caps less what the batch sent.
func (s *sampler) budget() (frames, bytes float64) {
	rc, bc := float64(s.rateCap()), float64(s.byteCap())
	frames = min(s.tokens+s.ahead*rc, rc-float64(s.batchSent))
	bytes = min(s.byteTokens+s.ahead*bc, bc-float64(s.batchBytes))
	return frames, bytes
}

// matchPaused records a match that is not sent because the client is
// paused, so the rate is right the moment it resumes.
func (s *sampler) matchPaused() {
	s.cur(s.now()).pausedMatched++
	s.batchMatched++
}

// canSend refills the token bucket and reports whether it has room for
// a frame, so a frame it would refuse is not rendered.
func (s *sampler) canSend() bool {
	s.refill(s.now())
	frames, bytes := s.budget()
	return frames >= 1 && bytes > 0
}

// charge takes a frame of size bytes from the token bucket, after
// canSend, and reports false, the frame not sent, when the byte budget
// lacks room for it. A frame larger than byte_cap goes alone, when the
// bucket is full, so it is not refused for ever.
func (s *sampler) charge(size int) bool {
	t := s.now()
	if _, bytes := s.budget(); float64(size) > bytes {
		if s.batchBytes > 0 || s.byteTokens < float64(s.byteCap()) {
			return false
		}
	}
	s.tokens--
	s.byteTokens -= float64(size)
	s.batchSent++
	s.batchBytes += int64(size)
	b := s.cur(t)
	b.sent++
	b.bytes += int64(size)
	if s.meanFrame <= 0 {
		s.meanFrame = float64(size)
	} else {
		s.meanFrame += frameMeanWeight * (float64(size) - s.meanFrame)
	}
	return true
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
