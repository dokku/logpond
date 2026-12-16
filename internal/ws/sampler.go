package ws

import (
	"math/rand/v2"
	"time"
)

// The sampler decides which of a client's matches it is sent (#142).
//
// It keeps twenty 100ms buckets of what the client saw: events taken
// off its queue, matches, frames sent and their bytes, and queue drops.
// The flusher hands live tail a second's stored events at once, so a
// one-second window would hold none or one batch by phase; two seconds
// always hold one or two, and rates a second are half their sums. The
// match rate is the larger of that and the current batch's: the matches in this 100ms bucket plus the events
// still queued times the share of events that matched lately. A step
// from 50/s to 1,000/s is so seen on the batch it arrives in. Each match
// is then sent with probability
//
//	p = min(1, rate_cap / match_rate, byte_cap / match_bytes_rate)
//
// where match_bytes_rate is the match rate times the mean size of the
// frames sent lately, so what is sent is a uniform random sample spread
// over each batch rather than its first matches. A token bucket of
// rate_cap frames and byte_cap bytes a second, with a second of burst
// (one batch), is a hard ceiling behind the draw; with p right it
// rarely binds.

const (
	bucketWidth = 100 * time.Millisecond
	bucketCount = 20
	// windowSeconds is the span the buckets cover.
	windowSeconds = 2
	burstSeconds  = 1.0
	// frameMeanWeight is the weight of the newest frame in the mean
	// frame size.
	frameMeanWeight = 0.1
)

type bucket struct {
	slot                       int64 // time / bucketWidth
	seen, matched, sent, bytes int64
	queueDropped               int64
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
	s.tokens = float64(rateCap()) * burstSeconds
	s.byteTokens = float64(byteCap()) * burstSeconds
	return s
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
			w.sent += b.sent
			w.bytes += b.bytes
			w.queueDropped += b.queueDropped
		}
	}
	return w
}

// seen records an event taken off the queue, matching or not.
func (s *sampler) seen() { s.cur(s.now()).seen++ }

// queueDropped records n events the fan-out dropped before the filter.
func (s *sampler) queueDropped(n int64) {
	if n > 0 {
		s.cur(s.now()).queueDropped += n
	}
}

// rates are the match rate a second and the probability of sending a
// match, with the term that set it ("events" or "bytes"). pending is
// the number of events still queued.
func (s *sampler) rates(t time.Time, fallbackSize int64, pending int) (matchRate, p float64, reason string) {
	w := s.window(t)
	matchRate = float64(w.matched) / windowSeconds
	share := float64(w.matched+1) / float64(w.seen+1)
	if c := float64(s.cur(t).matched) + float64(pending)*share; c > matchRate {
		matchRate = c
	}
	p, reason = 1, "events"
	if matchRate <= 0 {
		return matchRate, p, reason
	}
	size := s.meanFrame
	if size <= 0 {
		size = float64(fallbackSize)
	}
	pe := float64(s.rateCap()) / matchRate
	pb := float64(s.byteCap()) / (matchRate * size)
	if pe < p {
		p = pe
	}
	if pb < p {
		p, reason = pb, "bytes"
	}
	return matchRate, p, reason
}

// match records a match and draws whether it is sent. fallbackSize is
// the event's size, used as the frame size before any frame was sent;
// pending is the number of events still queued.
func (s *sampler) match(fallbackSize int64, pending int) bool {
	t := s.now()
	s.cur(t).matched++
	_, p, _ := s.rates(t, fallbackSize, pending)
	return p >= 1 || s.rng.Float64() < p
}

// matchPaused records a match that is not sent because the client is
// paused, so the rate is right the moment it resumes.
func (s *sampler) matchPaused() { s.cur(s.now()).matched++ }

// charge takes a frame of size bytes from the token bucket. It reports
// false, and the frame is not sent, when either budget is spent; a
// frame may overdraw the byte budget so one larger than the burst is
// not refused for ever.
func (s *sampler) charge(size int) bool {
	t := s.now()
	if dt := t.Sub(s.refilled).Seconds(); dt > 0 {
		rc, bc := float64(s.rateCap()), float64(s.byteCap())
		s.tokens = min(s.tokens+rc*dt, rc*burstSeconds)
		s.byteTokens = min(s.byteTokens+bc*dt, bc*burstSeconds)
		s.refilled = t
	}
	if s.tokens < 1 || s.byteTokens <= 0 {
		return false
	}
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
	return true
}

// SamplingStatus is a client's stream lately, for the status frame:
// the counts are a second's, averaged over the last two.
type SamplingStatus struct {
	// Active is set while matches are not all sent: the sample or the
	// ceiling left some out, or the queue dropped events that would
	// have matched.
	Active bool
	// Ratio is sent / (matched + queue drops that would have matched).
	Ratio float64
	// Reason is what holds the sample down: "events" (the rate cap),
	// "bytes" (the byte cap) or "queue" (the client's queue).
	Reason           string
	MatchedPerSecond int64
	SentPerSecond    int64
	BytesPerSecond   int64
}

// status reports the last two seconds. share is the share of the
// events seen that matched, for estimating how many queue drops would
// have matched (queueDropped × matched / seen).
func (s *sampler) status(fallbackSize int64) (SamplingStatus, float64) {
	t := s.now()
	w := s.window(t)
	_, p, reason := s.rates(t, fallbackSize, 0)
	share := 0.0
	if w.seen > 0 {
		share = float64(w.matched) / float64(w.seen)
	}
	queueMatching := float64(w.queueDropped) * share
	st := SamplingStatus{
		MatchedPerSecond: w.matched / windowSeconds,
		SentPerSecond:    w.sent / windowSeconds,
		BytesPerSecond:   w.bytes / windowSeconds,
		Ratio:            1,
		Reason:           reason,
	}
	if total := float64(w.matched) + queueMatching; total > 0 {
		st.Ratio = min(1, float64(w.sent)/total)
	}
	notSent := float64(w.matched - w.sent)
	st.Active = p < 1 || notSent > 0 || queueMatching >= 1
	if queueMatching > notSent {
		st.Reason = "queue"
	}
	return st, share
}
