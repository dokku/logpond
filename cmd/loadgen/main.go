// Command loadgen drives a Logpond instance with sustained and/or burst
// NDJSON ingest. It targets the §8.1 performance envelope: 1,000 events/sec
// sustained and 5,000 events/sec bursts of up to 10 seconds. Output is a
// summary of accepted, skipped, 429s (rate refusals and disk_full apart),
// errors, and request-latency percentiles.
//
// Each event is an NDJSON line of -event-bytes bytes (1,024 by default, the
// standard soak's event size), padded through its message field. Pass
// -message-bytes instead for a fixed-size message and lines that vary in
// length with the other fields. The filler is fresh random text in every
// event, so sealed segments compress more like real messages;
// -fixed-filler repeats one filler in every event, as loadgen did before,
// to compare with earlier soaks.
//
// Example: 7-day soak at 1k events/sec into the default source:
//
//	go run ./cmd/loadgen \
//	  -url http://localhost:8080 \
//	  -source default \
//	  -rate 1000 -duration 168h
//
// Burst then sustained:
//
//	go run ./cmd/loadgen \
//	  -url http://localhost:8080 \
//	  -burst-rate 5000 -burst-duration 10s \
//	  -rate 1000 -duration 60s
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptrace"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type flags struct {
	URL           string
	Source        string
	Rate          float64
	Duration      time.Duration
	BurstRate     float64
	BurstDuration time.Duration
	BatchSize     int
	Concurrency   int
	EventBytes    int
	MessageBytes  int
	FixedFiller   bool
	Services      int
	Levels        string
	ReportEvery   time.Duration
	Seed          uint64
	HTTPTimeout   time.Duration
	IdleConns     int
	TraceFile     string
}

func parseFlags() flags {
	var f flags
	flag.StringVar(&f.URL, "url", "http://localhost:8080", "Logpond base URL")
	flag.StringVar(&f.Source, "source", "default", "ingest source name (must match config sources[].name)")
	flag.Float64Var(&f.Rate, "rate", 1000, "sustained events/sec (0 disables sustained phase)")
	flag.DurationVar(&f.Duration, "duration", 60*time.Second, "sustained phase duration")
	flag.Float64Var(&f.BurstRate, "burst-rate", 0, "burst events/sec (0 disables burst phase)")
	flag.DurationVar(&f.BurstDuration, "burst-duration", 10*time.Second, "burst phase duration")
	flag.IntVar(&f.BatchSize, "batch-size", 50, "events per ingest request")
	flag.IntVar(&f.Concurrency, "concurrency", 8, "concurrent HTTP workers")
	flag.IntVar(&f.EventBytes, "event-bytes", 1024, "size of each NDJSON event line in bytes, without its newline; the message is padded to reach it")
	flag.IntVar(&f.MessageBytes, "message-bytes", 0, "fixed size of the synthetic message's filler, used instead of -event-bytes (0 uses -event-bytes)")
	flag.BoolVar(&f.FixedFiller, "fixed-filler", false, "repeat one random filler in every event's message, as soaks before 1KB events did, instead of fresh random text per event")
	flag.IntVar(&f.Services, "services", 8, "distinct synthetic service names")
	flag.StringVar(&f.Levels, "levels", "info,info,info,warn,error,debug", "comma-separated level pool (repeats bias the distribution)")
	flag.DurationVar(&f.ReportEvery, "report-every", 10*time.Second, "interval for progress lines (0 disables)")
	flag.Uint64Var(&f.Seed, "seed", 0, "RNG seed (0 = wall-clock)")
	flag.DurationVar(&f.HTTPTimeout, "http-timeout", 30*time.Second, "per-request HTTP timeout")
	flag.IntVar(&f.IdleConns, "idle-conns", 0, "idle connections kept per host (0: Go's default of 2; set it to -concurrency to keep every worker's connection)")
	flag.StringVar(&f.TraceFile, "trace-file", "", "write one CSV line per request with its connection and timing phases to this file")
	flag.Parse()
	return f
}

func main() {
	cfg := parseFlags()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	client := newClient(cfg)
	defer client.CloseIdleConnections()

	var tr *tracer
	if cfg.TraceFile != "" {
		f, err := os.Create(cfg.TraceFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "trace file: %v\n", err)
			os.Exit(1)
		}
		tr = newTracer(f)
		defer func() {
			if err := tr.Close(); err != nil {
				fmt.Fprintf(os.Stderr, "trace file: %v\n", err)
			}
			_ = f.Close()
		}()
	}

	seed := cfg.Seed
	if seed == 0 {
		seed = uint64(time.Now().UnixNano())
	}

	gen := newEventGenerator(seed, cfg.EventBytes, cfg.MessageBytes, cfg.FixedFiller, cfg.Services, cfg.Levels)

	totals := &stats{}
	if cfg.BurstRate > 0 {
		fmt.Fprintf(os.Stdout, "phase=burst rate=%.0f duration=%s %s\n", cfg.BurstRate, cfg.BurstDuration, gen.sizeLabel())
		run(ctx, client, cfg, cfg.BurstRate, cfg.BurstDuration, gen, totals, tr, "burst")
	}
	if cfg.Rate > 0 && ctx.Err() == nil {
		fmt.Fprintf(os.Stdout, "phase=sustained rate=%.0f duration=%s %s\n", cfg.Rate, cfg.Duration, gen.sizeLabel())
		run(ctx, client, cfg, cfg.Rate, cfg.Duration, gen, totals, tr, "sustained")
	}

	totals.report(os.Stdout, "total")
}

// newClient returns the HTTP client the workers share. -idle-conns
// raises the idle connections kept per host above Go's default of 2, so
// a worker that sends while more than 2 requests are in flight reuses a
// connection instead of dialing a new one (#228).
func newClient(cfg flags) *http.Client {
	client := &http.Client{Timeout: cfg.HTTPTimeout}
	if cfg.IdleConns > 0 {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.MaxIdleConnsPerHost = cfg.IdleConns
		t.MaxIdleConns = max(t.MaxIdleConns, cfg.IdleConns)
		client.Transport = t
	}
	return client
}

func run(ctx context.Context, client *http.Client, cfg flags, rate float64, dur time.Duration, gen *eventGenerator, totals *stats, tr *tracer, phase string) {
	phaseCtx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	phaseStats := &stats{}
	batches := make(chan []byte, cfg.Concurrency*4)

	var wg sync.WaitGroup
	for i := 0; i < cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker(phaseCtx, client, cfg, batches, phaseStats, totals, tr)
		}()
	}

	tickEvery := time.Duration(float64(time.Second) * float64(cfg.BatchSize) / rate)
	if tickEvery <= 0 {
		tickEvery = time.Microsecond
	}

	stop := make(chan struct{})
	if cfg.ReportEvery > 0 {
		go progress(phaseCtx, cfg.ReportEvery, phase, phaseStats, stop)
	}

	ticker := time.NewTicker(tickEvery)
	defer ticker.Stop()

loop:
	for {
		select {
		case <-phaseCtx.Done():
			break loop
		case <-ticker.C:
			body := gen.batch(cfg.BatchSize)
			select {
			case batches <- body:
			case <-phaseCtx.Done():
				break loop
			}
		}
	}

	close(batches)
	wg.Wait()
	close(stop)

	phaseStats.report(os.Stdout, phase)
}

func worker(ctx context.Context, client *http.Client, cfg flags, batches <-chan []byte, phase, totals *stats, tr *tracer) {
	url := cfg.URL + "/ingest/" + cfg.Source
	for body := range batches {
		send(ctx, client, url, body, phase, totals, tr)
	}
}

func send(ctx context.Context, client *http.Client, url string, body []byte, phase, totals *stats, tr *tracer) {
	var rt *requestTrace
	if tr != nil {
		rt = &requestTrace{}
		ctx = httptrace.WithClientTrace(ctx, rt.clientTrace())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		phase.recordError()
		totals.recordError()
		return
	}
	req.Header.Set("Content-Type", "application/x-ndjson")

	start := time.Now()
	resp, err := client.Do(req)
	latency := time.Since(start)
	if rt != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		tr.write(rt.record(start, latency, status, len(body), err))
	}

	if err != nil {
		phase.recordError()
		totals.recordError()
		phase.recordLatency(latency)
		totals.recordLatency(latency)
		return
	}
	defer resp.Body.Close()

	phase.recordLatency(latency)
	totals.recordLatency(latency)

	switch resp.StatusCode {
	case http.StatusAccepted:
		var r struct {
			Accepted int `json:"accepted"`
			Skipped  int `json:"skipped"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&r)
		phase.recordAccepted(r.Accepted, r.Skipped)
		totals.recordAccepted(r.Accepted, r.Skipped)
	case http.StatusTooManyRequests:
		// A disk_full 429 (#144) is not a rate refusal; it is counted
		// apart from buffer_full and ingest_busy.
		var r struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&r)
		_, _ = io.Copy(io.Discard, resp.Body)
		if r.Error.Code == "disk_full" {
			phase.recordDiskFull()
			totals.recordDiskFull()
			break
		}
		phase.recordBackpressure()
		totals.recordBackpressure()
	default:
		_, _ = io.Copy(io.Discard, resp.Body)
		phase.recordError()
		totals.recordError()
	}
}

func progress(ctx context.Context, every time.Duration, phase string, s *stats, stop <-chan struct{}) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-t.C:
			s.reportInterval(os.Stdout, phase+":progress")
		}
	}
}

type stats struct {
	accepted     atomic.Int64
	skipped      atomic.Int64
	backpressure atomic.Int64
	diskFull     atomic.Int64
	errors       atomic.Int64
	requests     atomic.Int64
	startNanos   atomic.Int64

	latencyMu sync.Mutex
	latencies []time.Duration
	// reported is how many latencies the last interval report covered;
	// the next one covers those recorded since.
	reported int
}

func (s *stats) recordAccepted(n, skipped int) {
	s.accepted.Add(int64(n))
	s.skipped.Add(int64(skipped))
	s.requests.Add(1)
	s.markStart()
}

func (s *stats) recordBackpressure() {
	s.backpressure.Add(1)
	s.requests.Add(1)
	s.markStart()
}

func (s *stats) recordDiskFull() {
	s.diskFull.Add(1)
	s.requests.Add(1)
	s.markStart()
}

func (s *stats) recordError() {
	s.errors.Add(1)
	s.requests.Add(1)
	s.markStart()
}

func (s *stats) recordLatency(d time.Duration) {
	s.latencyMu.Lock()
	defer s.latencyMu.Unlock()
	s.latencies = append(s.latencies, d)
}

func (s *stats) markStart() {
	now := time.Now().UnixNano()
	s.startNanos.CompareAndSwap(0, now)
}

func (s *stats) report(w io.Writer, label string) {
	accepted := s.accepted.Load()
	skipped := s.skipped.Load()
	backpressure := s.backpressure.Load()
	diskFull := s.diskFull.Load()
	errs := s.errors.Load()
	reqs := s.requests.Load()

	s.latencyMu.Lock()
	lats := append([]time.Duration(nil), s.latencies...)
	s.latencyMu.Unlock()

	slices.Sort(lats)

	startNanos := s.startNanos.Load()
	var rate float64
	if startNanos > 0 {
		elapsed := time.Since(time.Unix(0, startNanos)).Seconds()
		if elapsed > 0 {
			rate = float64(accepted) / elapsed
		}
	}

	p50 := pct(lats, 0.50)
	p95 := pct(lats, 0.95)
	p99 := pct(lats, 0.99)

	fmt.Fprintf(w, "%s accepted=%d skipped=%d backpressure_429=%d disk_full_429=%d errors=%d requests=%d rate_eps=%.1f p50=%s p95=%s p99=%s\n",
		label, accepted, skipped, backpressure, diskFull, errs, reqs, rate,
		p50, p95, p99,
	)
}

// reportInterval is report plus the percentiles of only the requests
// answered since the previous reportInterval (win_*), so a progress line
// shows the latency of its own interval as well as the run's cumulative
// figures, which move slowly once a run is long (#228).
func (s *stats) reportInterval(w io.Writer, label string) {
	s.latencyMu.Lock()
	win := append([]time.Duration(nil), s.latencies[s.reported:]...)
	s.reported = len(s.latencies)
	s.latencyMu.Unlock()
	slices.Sort(win)

	var line bytes.Buffer
	s.report(&line, label)
	out := strings.TrimSuffix(line.String(), "\n")
	fmt.Fprintf(w, "%s win_requests=%d win_p50=%s win_p95=%s win_p99=%s win_max=%s\n",
		out, len(win), pct(win, 0.50), pct(win, 0.95), pct(win, 0.99), pct(win, 1))
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

type eventGenerator struct {
	mu         sync.Mutex
	rng        *rand.Rand
	services   []string
	levels     []string
	msgFiller  []byte
	eventBytes int
	fixed      bool
	words      [][]byte
	counter    uint64
	hostname   string
	tail       []byte
}

// fillerWords is the size of the vocabulary random fillers draw from, a
// power of two so a word index is a fixed number of random bits.
const (
	fillerWordBits = 12
	fillerWords    = 1 << fillerWordBits
)

// newEventGenerator returns a generator whose lines are eventBytes long
// (without the newline), or, when msgBytes is positive, whose messages
// carry msgBytes of filler whatever the line's length. With fixed set,
// every event repeats the same filler; otherwise each event's filler is
// fresh random words.
func newEventGenerator(seed uint64, eventBytes, msgBytes int, fixed bool, nServices int, levels string) *eventGenerator {
	r := rand.New(rand.NewPCG(seed, seed^0x9E3779B97F4A7C15))
	if nServices < 1 {
		nServices = 1
	}
	services := make([]string, nServices)
	for i := range services {
		services[i] = fmt.Sprintf("svc-%02d", i)
	}
	parsedLevels := splitCSV(levels)
	if len(parsedLevels) == 0 {
		parsedLevels = []string{"info"}
	}

	fillerBytes := max(eventBytes, 0)
	if msgBytes > 0 {
		eventBytes = 0
		fillerBytes = max(msgBytes, 32)
	}
	filler := make([]byte, fillerBytes)
	const alphabet = "abcdefghijklmnopqrstuvwxyz "
	for i := range filler {
		filler[i] = alphabet[r.IntN(len(alphabet))]
	}

	// The vocabulary for random fillers: words of 2-10 letters. Picking
	// from a fixed vocabulary, as log messages reuse their words, makes the
	// fillers compress more like real text, where random letters would
	// barely compress at all.
	var words [][]byte
	if !fixed {
		words = make([][]byte, fillerWords)
		for i := range words {
			w := make([]byte, 2+r.IntN(9))
			for j := range w {
				w[j] = alphabet[r.IntN(len(alphabet)-1)]
			}
			words[i] = w
		}
	}

	hn, _ := os.Hostname()
	if hn == "" {
		hn = "loadgen"
	}

	return &eventGenerator{
		rng:        r,
		services:   services,
		levels:     parsedLevels,
		msgFiller:  filler,
		eventBytes: eventBytes,
		fixed:      fixed,
		words:      words,
		hostname:   hn,
	}
}

// sizeLabel describes the event size and filler for the phase lines.
func (g *eventGenerator) sizeLabel() string {
	filler := "random"
	if g.fixed {
		filler = "fixed"
	}
	if g.eventBytes > 0 {
		return fmt.Sprintf("event_bytes=%d filler=%s", g.eventBytes, filler)
	}
	return fmt.Sprintf("message_bytes=%d filler=%s", len(g.msgFiller), filler)
}

// writeRandomFiller writes exactly n bytes of random words separated by
// spaces. Called with g.mu held.
func (g *eventGenerator) writeRandomFiller(buf *bytes.Buffer, n int) {
	var bits uint64
	left := 0
	for n > 0 {
		if left < fillerWordBits {
			bits, left = g.rng.Uint64(), 64
		}
		w := g.words[bits&(fillerWords-1)]
		bits >>= fillerWordBits
		left -= fillerWordBits
		if len(w) >= n {
			_, _ = buf.Write(w[:n])
			return
		}
		_, _ = buf.Write(w)
		_ = buf.WriteByte(' ')
		n -= len(w) + 1
	}
}

// batch returns an NDJSON body containing n synthetic events. With
// eventBytes set, each line's filler is cut so the line comes out at
// eventBytes, unless its other fields alone are longer.
func (g *eventGenerator) batch(n int) []byte {
	var buf bytes.Buffer
	per := len(g.msgFiller) + 200
	if g.eventBytes > 0 {
		per = g.eventBytes + 1
	}
	buf.Grow(n * per)

	g.mu.Lock()
	now := time.Now().UTC()
	for i := 0; i < n; i++ {
		g.counter++
		svc := g.services[g.rng.IntN(len(g.services))]
		lvl := g.levels[g.rng.IntN(len(g.levels))]
		userID := g.rng.Uint32N(10_000)
		duration := g.rng.Uint32N(5_000)
		seq := g.counter

		start := buf.Len()
		_, _ = buf.WriteString(`{"timestamp":"`)
		_, _ = buf.WriteString(now.Add(time.Duration(i) * time.Microsecond).Format(time.RFC3339Nano))
		_, _ = buf.WriteString(`","service":"`)
		_, _ = buf.WriteString(svc)
		_, _ = buf.WriteString(`","level":"`)
		_, _ = buf.WriteString(lvl)
		_, _ = buf.WriteString(`","host":"`)
		_, _ = buf.WriteString(g.hostname)
		_, _ = buf.WriteString(`","message":"loadgen seq=`)
		_, _ = fmt.Fprintf(&buf, "%d", seq)
		_, _ = buf.WriteString(` filler=`)

		g.tail = append(g.tail[:0], `","user_id":`...)
		g.tail = strconv.AppendUint(g.tail, uint64(userID), 10)
		g.tail = append(g.tail, `,"duration_ms":`...)
		g.tail = strconv.AppendUint(g.tail, uint64(duration), 10)
		g.tail = append(g.tail, '}')

		fill := len(g.msgFiller)
		if g.eventBytes > 0 {
			fill = min(max(g.eventBytes-(buf.Len()-start)-len(g.tail), 0), fill)
		}
		if g.fixed {
			_, _ = buf.Write(g.msgFiller[:fill])
		} else {
			g.writeRandomFiller(&buf, fill)
		}
		_, _ = buf.Write(g.tail)
		_ = buf.WriteByte('\n')
	}
	g.mu.Unlock()

	return buf.Bytes()
}

func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	out := make([]string, 0, 4)
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
