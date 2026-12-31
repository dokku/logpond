// Package ws implements Logpond's live-tail WebSocket endpoint
// (PRD §7.6, §13.7). Clients connect to /api/query/stream, send a
// subscription message describing the filter they want, and the
// server fans out matching events from the ingest pipeline as they
// arrive.
package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
)

// Close codes defined by §13.7. The 4xxx range is reserved for
// application-defined close codes.
const (
	CloseFilterRequired websocket.StatusCode = 4001
	CloseInvalidFilter  websocket.StatusCode = 4002
	CloseSlowClient     websocket.StatusCode = 4003
	CloseTooManyClients websocket.StatusCode = 4004
)

// Defaults from PRD §7.6.
const (
	defaultRateCapPerSecond = 100
	defaultMaxClients       = 20
	defaultHeartbeat        = 30 * time.Second
	defaultSlowClientGrace  = 30 * time.Second
	defaultSendQueue        = 256
	// defaultByteCap is live_tail.byte_cap's default: 1MiB of frames a
	// second per client (#142).
	defaultByteCap = 1 << 20
	// statusInterval is how often a status frame is sent while the
	// client is sampled or paused.
	statusInterval = time.Second
)

// Renderer formats fan-out events and subscription status updates into
// the byte payload written to the WebSocket. The default JSON renderer
// matches PRD §13.7's wire shape; the UI package supplies an HTML
// renderer that emits oob-swap fragments for the live tail view.
//
// Returning nil from either method tells the server to skip sending
// that frame entirely.
type Renderer interface {
	Event(f EventFrame) []byte
	Status(st Status) []byte
}

// EventFrame is an event the client is sent: the event, its id (a time
// id, resolvable by GET /api/events/{id}) and the body limit
// (query.result_body_limit) its message, raw and attribute strings are
// cut at, 0 for whole.
type EventFrame struct {
	Event     ingest.Event
	ID        string
	BodyLimit int64
}

// Status is what a status frame says (PRD §13.7).
type Status struct {
	Subscribed    bool
	FilterSummary string
	Paused        bool
	// PausedDropped counts the matches since the client paused.
	PausedDropped uint64
	// RateCapped is set while Sampling is active.
	RateCapped bool
	// EventsDropped counts the matches not sent: sampled out, over the
	// ceiling, or matched while paused.
	EventsDropped uint64
	Sampling      SamplingStatus
	// QueueDropped counts the events the client's queue dropped before
	// the filter; QueueDroppedMatching estimates how many of them would
	// have matched, from the share of the events seen that matched.
	QueueDropped         uint64
	QueueDroppedMatching uint64
	RateCap              int
	ByteCap              int64
}

// Limits holds the live-tail connection cap, the per-client rate cap
// and the count of connected clients. Servers built with the same
// Limits share one client count, so the cap covers all of them
// together (#310). Set changes both caps while clients are connected:
// the rate cap applies to every client from its next event, and the
// connection cap to the next connection.
type Limits struct {
	clients    atomic.Int64
	maxClients atomic.Int64
	rateCap    atomic.Int64
	byteCap    atomic.Int64
	bodyLimit  atomic.Int64
	// The expected load sizes each client's fan-out queue.
	eventSize, eventsPerSecond atomic.Int64
}

// NewLimits returns Limits with the given caps; a value of 0 or below
// means the PRD §7.6 default.
func NewLimits(maxClients, rateCapPerSecond int) *Limits {
	l := &Limits{}
	l.Set(maxClients, rateCapPerSecond)
	return l
}

// Set changes both caps; a value of 0 or below means the default.
func (l *Limits) Set(maxClients, rateCapPerSecond int) {
	if maxClients <= 0 {
		maxClients = defaultMaxClients
	}
	if rateCapPerSecond <= 0 {
		rateCapPerSecond = defaultRateCapPerSecond
	}
	l.maxClients.Store(int64(maxClients))
	l.rateCap.Store(int64(rateCapPerSecond))
}

// MaxClients returns the connection cap.
func (l *Limits) MaxClients() int { return int(l.maxClients.Load()) }

// RateCapPerSecond returns the per-client rate cap.
func (l *Limits) RateCapPerSecond() int { return int(l.rateCap.Load()) }

// Clients returns the number of clients connected to every server that
// shares these Limits.
func (l *Limits) Clients() int { return int(l.clients.Load()) }

// SetByteCap changes the per-client cap on frame bytes a second
// (live_tail.byte_cap); 0 or below means the default, 1MiB.
func (l *Limits) SetByteCap(n int64) {
	if n <= 0 {
		n = defaultByteCap
	}
	l.byteCap.Store(n)
}

// ByteCap returns the per-client cap on frame bytes a second.
func (l *Limits) ByteCap() int64 {
	if n := l.byteCap.Load(); n > 0 {
		return n
	}
	return defaultByteCap
}

// SetBodyLimit changes the size events' message, raw and attribute
// strings are cut at in JSON frames (query.result_body_limit); 0 keeps
// them whole.
func (l *Limits) SetBodyLimit(n int64) { l.bodyLimit.Store(max(n, 0)) }

// BodyLimit returns the size bodies are cut at, 0 for whole.
func (l *Limits) BodyLimit() int64 { return l.bodyLimit.Load() }

// SetExpectedLoad sets the expected_load the fan-out queues are sized
// from: event size in bytes and events a second.
func (l *Limits) SetExpectedLoad(eventSize, eventsPerSecond int64) {
	l.eventSize.Store(max(eventSize, 0))
	l.eventsPerSecond.Store(max(eventsPerSecond, 0))
}

// The flusher hands live tail a second's events in one batch, so a
// client's fan-out queue holds one and a half seconds of input at the
// expected load (#142 review B1). Its bytes are counted in
// ingest.EventSize, which holds raw, message and the parsed attributes:
// about 3.1 times the line for a 1KB line of 15 short fields, so the
// byte bound is 5 times expected_load's bytes a second.
const (
	queueSeconds    = 1.5
	queueSizeFactor = 5
)

// QueueEvents is a client's fan-out queue bound in events: a second and
// a half of input at the expected rate, at least 256.
func (l *Limits) QueueEvents() int {
	return int(max(defaultSendQueue, int64(queueSeconds*float64(l.eventsPerSecond.Load()))))
}

// QueueBytes is a client's fan-out queue bound in bytes: a second and a
// half of input at the expected load in EventSize terms, or twice the
// byte cap if more. 5MB at the defaults (1KB at 1,000/s).
func (l *Limits) QueueBytes() int64 {
	return max(2*l.ByteCap(), queueSizeFactor*l.eventSize.Load()*l.eventsPerSecond.Load())
}

// Options bundles the wiring the server needs. Zero-valued knobs fall
// back to PRD defaults.
type Options struct {
	Fanout *ingest.Fanout
	Logger *slog.Logger
	// Limits, when set, is shared with other servers and overrides
	// MaxClients and RateCapPerSecond.
	Limits            *Limits
	MaxClients        int
	RateCapPerSecond  int
	Heartbeat         time.Duration
	SlowClientGrace   time.Duration
	SendQueueCapacity int
	Renderer          Renderer
	// Promoted is the set of promoted attribute fields, so filters on
	// them match live events the way search matches stored rows.
	Promoted *promote.Set

	// OnClose is invoked when the server initiates a close. Intended
	// for tests — the WebSocket close frame may not reach the client if
	// the underlying connection is wedged, so tests verify intent here.
	OnClose func(websocket.StatusCode)
}

// Server upgrades incoming HTTP requests to WebSocket connections and
// runs a per-connection goroutine for the lifetime of the stream.
type Server struct {
	fanout *ingest.Fanout
	logger *slog.Logger

	limits          *Limits
	heartbeat       time.Duration
	slowClientGrace time.Duration
	sendQueueCap    int
	renderer        Renderer
	promoted        *promote.Set
	onClose         func(websocket.StatusCode)
	// newSampler, when set, builds each connection's sampler (tests).
	newSampler func(rateCap func() int, byteCap func() int64) *sampler

	registryMu sync.Mutex
	registry   []*clientHandle // ordered by connection age, oldest first
	nextID     uint64
	accepting  bool
}

// clientHandle is the watchdog-visible record for a connected
// live-tail client. The cancel func tears the connection down.
type clientHandle struct {
	id     uint64
	cancel context.CancelFunc
}

// New constructs a Server. The fan-out must be non-nil; nil fan-out
// means the live-tail feature is disabled.
func New(opts Options) *Server {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	limits := opts.Limits
	if limits == nil {
		limits = NewLimits(opts.MaxClients, opts.RateCapPerSecond)
	}
	if opts.Heartbeat <= 0 {
		opts.Heartbeat = defaultHeartbeat
	}
	if opts.SlowClientGrace <= 0 {
		opts.SlowClientGrace = defaultSlowClientGrace
	}
	r := opts.Renderer
	if r == nil {
		r = jsonRenderer{}
	}
	return &Server{
		fanout:          opts.Fanout,
		logger:          opts.Logger,
		limits:          limits,
		heartbeat:       opts.Heartbeat,
		slowClientGrace: opts.SlowClientGrace,
		sendQueueCap:    opts.SendQueueCapacity,
		renderer:        r,
		onClose:         opts.OnClose,
		promoted:        opts.Promoted,
		accepting:       true,
	}
}

// SetAcceptingNewClients toggles whether new live-tail connections are
// accepted. The memory-pressure watchdog (PRD §8.2) uses this to refuse
// new connections during sustained pressure.
func (s *Server) SetAcceptingNewClients(ok bool) {
	s.registryMu.Lock()
	s.accepting = ok
	s.registryMu.Unlock()
}

// ShedOldest closes the oldest connected client. Used by the
// memory-pressure watchdog (PRD §8.2). Returns false when there are no
// clients to shed.
func (s *Server) ShedOldest() bool {
	s.registryMu.Lock()
	if len(s.registry) == 0 {
		s.registryMu.Unlock()
		return false
	}
	h := s.registry[0]
	s.registry = s.registry[1:]
	s.registryMu.Unlock()
	h.cancel()
	return true
}

func (s *Server) registerClient(cancel context.CancelFunc) *clientHandle {
	s.registryMu.Lock()
	defer s.registryMu.Unlock()
	s.nextID++
	h := &clientHandle{id: s.nextID, cancel: cancel}
	s.registry = append(s.registry, h)
	return h
}

func (s *Server) unregisterClient(h *clientHandle) {
	if h == nil {
		return
	}
	s.registryMu.Lock()
	defer s.registryMu.Unlock()
	for i, c := range s.registry {
		if c == h {
			s.registry = append(s.registry[:i], s.registry[i+1:]...)
			return
		}
	}
}

// acceptingNewClients reports whether new connections are currently
// accepted. Watchdog flips this off during sustained memory pressure.
func (s *Server) acceptingNewClients() bool {
	s.registryMu.Lock()
	defer s.registryMu.Unlock()
	return s.accepting
}

// ClientCount returns the number of currently connected live-tail
// clients, across every server sharing this one's Limits. Exposed for
// tests, metrics and admin diagnostics.
func (s *Server) ClientCount() int { return s.limits.Clients() }

// Handle upgrades the request and runs the connection loop. Mount on
// `GET /api/query/stream` (§13.7).
func (s *Server) Handle(w http.ResponseWriter, r *http.Request) {
	if s.fanout == nil {
		http.Error(w, "live tail disabled", http.StatusServiceUnavailable)
		return
	}

	if !s.acceptingNewClients() {
		http.Error(w, "live tail temporarily unavailable", http.StatusServiceUnavailable)
		return
	}

	// Per §7.6 the connection cap is global: bump the shared counter
	// atomically before the upgrade; over-cap connections still upgrade
	// so the client sees the 4004 close code.
	clients := &s.limits.clients
	if int(clients.Add(1)) > s.limits.MaxClients() {
		clients.Add(-1)
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			OriginPatterns:     []string{"*"},
		})
		if err != nil {
			return
		}
		s.fireOnClose(CloseTooManyClients)
		_ = conn.Close(CloseTooManyClients, "connection cap reached")
		return
	}
	defer clients.Add(-1)

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
		OriginPatterns:     []string{"*"},
	})
	if err != nil {
		s.logger.Warn("ws accept failed", "err", err)
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	handle := s.registerClient(cancel)
	defer s.unregisterClient(handle)

	s.runConnection(ctx, conn)
}

// statusMessage is the server's status frame (PRD §13.7).
type statusMessage struct {
	Type          string `json:"type"`
	Subscribed    bool   `json:"subscribed"`
	Paused        bool   `json:"paused"`
	PausedDropped uint64 `json:"paused_dropped"`
	RateCapped    bool   `json:"rate_capped"`
	EventsDropped uint64 `json:"events_dropped"`
	// Sampling is the last second of the stream (#142).
	Sampling             samplingMessage `json:"sampling"`
	QueueDropped         uint64          `json:"queue_dropped"`
	QueueDroppedMatching uint64          `json:"queue_dropped_matching"`
	RateCap              int             `json:"rate_cap"`
	ByteCap              int64           `json:"byte_cap"`
	FilterSummary        string          `json:"filter_summary"`
}

type samplingMessage struct {
	Active           bool    `json:"active"`
	Ratio            float64 `json:"ratio"`
	Reason           string  `json:"reason"`
	MatchedPerSecond int64   `json:"matched_per_second"`
	SentPerSecond    int64   `json:"sent_per_second"`
	BytesPerSecond   int64   `json:"bytes_per_second"`
}

// eventMessage is the server's per-event frame.
type eventMessage struct {
	Type  string       `json:"type"`
	Event eventPayload `json:"event"`
}

// eventPayload is shaped like a row in /api/query's response so the
// browser-side renderer doesn't need a second formatter: bodies are cut
// at query.result_body_limit and the event has an id (#142).
type eventPayload struct {
	Timestamp  string            `json:"timestamp"`
	Service    *string           `json:"service"`
	Level      *string           `json:"level"`
	Message    *string           `json:"message"`
	Host       *string           `json:"host"`
	Source     string            `json:"source"`
	Attributes map[string]any    `json:"attributes"`
	Raw        string            `json:"raw"`
	ID         string            `json:"id,omitempty"`
	Truncated  *truncatedPayload `json:"truncated,omitempty"`
}

// truncatedPayload gives the full byte length of each body the limit
// cut, as /api/query's truncated does.
type truncatedPayload struct {
	Message    int64            `json:"message,omitempty"`
	Raw        int64            `json:"raw,omitempty"`
	Attributes map[string]int64 `json:"attributes,omitempty"`
}

// subscribeMessage is the client → server subscription frame. At least
// one of q/filter/filters must be present, or search must be non-empty
// (§7.6). Type is "subscribe" or absent; "pause", "resume" and "stop"
// are control frames (#142).
type subscribeMessage struct {
	Type    string            `json:"type,omitempty"`
	Q       string            `json:"q,omitempty"`
	Filter  json.RawMessage   `json:"filter,omitempty"`
	Filters []json.RawMessage `json:"filters,omitempty"`
	Search  string            `json:"search,omitempty"`
}

// subscription is the compiled, ready-to-match version of a
// subscribeMessage.
type subscription struct {
	root query.Node
	// match is root with its search leaves prepared (#321).
	match   query.Node
	search  string
	summary string
	// compiled is search prepared once for matching every event (#315).
	compiled *query.Search
}

// control is a pause or resume frame.
type control int

const (
	controlNone control = iota
	controlPause
	controlResume
	// controlStop ends the subscription: nothing is matched or sent
	// until the next subscription (#142 review N9).
	controlStop
)

type subEvent struct {
	sub      *subscription
	control  control
	parseErr error // non-nil = client sent malformed/invalid filter
	readErr  error // non-nil = network/protocol error
}

// stream is one connection's state while it streams.
type stream struct {
	s       *Server
	sub     *subscription
	sampler *sampler

	paused        bool
	pausedDropped uint64
	pausedSent    uint64 // pausedDropped in the last status sent while paused
	eventsDropped uint64
	queueSeen     uint64 // the subscription's Dropped last read
	lastSize      int64  // the last event's size, the frame size before any frame
	active        bool   // sampling, as last reported
	matching      bool   // matches lately, as last reported
}

func (st *stream) status() Status {
	samp := st.sampler.status(st.lastSize)
	if st.paused {
		samp.Active = false
	}
	out := Status{
		Subscribed: st.sub != nil, Paused: st.paused, PausedDropped: st.pausedDropped,
		RateCapped: samp.Active, EventsDropped: st.eventsDropped, Sampling: samp,
		QueueDropped: st.queueSeen, QueueDroppedMatching: uint64(st.sampler.queueMatchingTotal() + 0.5),
		RateCap: st.s.limits.RateCapPerSecond(), ByteCap: st.s.limits.ByteCap(),
	}
	if st.sub != nil {
		out.FilterSummary = st.sub.summary
	}
	return out
}

// observeQueue folds the queue drops since the last look into the
// sampler, which estimates how many would have matched from the share
// of their batch that matched.
func (st *stream) observeQueue(dropped uint64) {
	if dropped <= st.queueSeen {
		return
	}
	d := dropped - st.queueSeen
	st.queueSeen = dropped
	st.sampler.queueDropped(int64(d))
}

func (s *Server) runConnection(parent context.Context, conn *websocket.Conn) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	subCh := make(chan subEvent, 1)
	go s.readLoop(ctx, conn, subCh)

	st := &stream{s: s}
	// The first subscription must arrive before we begin streaming; a
	// pause sent ahead of it applies to the stream it starts.
	for st.sub == nil {
		select {
		case msg := <-subCh:
			if msg.readErr != nil {
				s.closeWith(conn, websocket.StatusNormalClosure, "")
				return
			}
			if msg.parseErr != nil {
				s.closeWith(conn, CloseInvalidFilter, truncateReason(msg.parseErr.Error()))
				return
			}
			switch msg.control {
			case controlPause:
				st.paused = true
				continue
			case controlResume, controlStop:
				st.paused = false
				continue
			}
			if msg.sub == nil {
				s.closeWith(conn, CloseFilterRequired, "subscription requires filter or search")
				return
			}
			st.sub = msg.sub
		case <-ctx.Done():
			s.closeWith(conn, websocket.StatusNormalClosure, "")
			return
		}
	}

	// Writer goroutine: decoupled from the main select loop so a slow
	// client doesn't block subscription updates or rate-limit checks.
	writeQueue := make(chan []byte, 16)
	writeErrCh := make(chan error, 1)
	var writerOnce sync.Once
	stopWriter := func() {
		writerOnce.Do(func() { close(writeQueue) })
	}
	defer stopWriter()
	go s.writeLoop(ctx, conn, writeQueue, writeErrCh)

	if s.newSampler != nil {
		st.sampler = s.newSampler(s.limits.RateCapPerSecond, s.limits.ByteCap)
	} else {
		st.sampler = newSampler(nil, nil, s.limits.RateCapPerSecond, s.limits.ByteCap)
	}

	sendStatus := func() bool {
		status := st.status()
		st.active = status.Sampling.Active
		st.matching = status.Sampling.MatchedPerSecond > 0
		st.pausedSent = st.pausedDropped
		return s.enqueue(writeQueue, s.renderer.Status(status))
	}

	// Acknowledge subscription before delivering any events.
	if !sendStatus() {
		s.closeWith(conn, CloseSlowClient, "slow client")
		return
	}

	queueEvents := s.sendQueueCap
	if queueEvents <= 0 {
		queueEvents = s.limits.QueueEvents()
	}
	sub := s.fanout.SubscribeBounded(queueEvents, s.limits.QueueBytes())
	defer sub.Cancel()

	heartbeat := time.NewTicker(s.heartbeat)
	defer heartbeat.Stop()
	tick := time.NewTicker(statusInterval)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			s.closeWith(conn, websocket.StatusNormalClosure, "")
			return

		case err := <-writeErrCh:
			if errors.Is(err, errSlowClient) {
				s.closeWith(conn, CloseSlowClient, "slow client")
				return
			}
			// Other write errors: connection is unusable; close normally.
			s.closeWith(conn, websocket.StatusNormalClosure, "")
			return

		case msg := <-subCh:
			if msg.readErr != nil {
				s.closeWith(conn, websocket.StatusNormalClosure, "")
				return
			}
			if msg.parseErr != nil {
				s.closeWith(conn, CloseInvalidFilter, truncateReason(msg.parseErr.Error()))
				return
			}
			switch msg.control {
			case controlPause:
				if !st.paused {
					st.paused, st.pausedDropped = true, 0
				}
			case controlResume:
				st.paused = false
			case controlStop:
				st.sub, st.paused = nil, false
			default:
				if msg.sub == nil {
					s.closeWith(conn, CloseFilterRequired, "subscription requires filter or search")
					return
				}
				st.sub = msg.sub
			}
			if !sendStatus() {
				s.closeWith(conn, CloseSlowClient, "slow client")
				return
			}

		case <-heartbeat.C:
			if !sendStatus() {
				s.closeWith(conn, CloseSlowClient, "slow client")
				return
			}

		case <-tick.C:
			// Once a second while events match or it is sampled, so the
			// counts stay current, and once more when both stop; while
			// paused, once a second when more matched. A stopped stream
			// gets none.
			st.observeQueue(sub.Dropped())
			if st.sub == nil {
				continue
			}
			now := st.status().Sampling
			due := st.active || st.matching || now.Active || now.MatchedPerSecond > 0
			if st.paused {
				due = st.pausedDropped != st.pausedSent
			}
			if due {
				if !sendStatus() {
					s.closeWith(conn, CloseSlowClient, "slow client")
					return
				}
			}

		case ev, ok := <-sub.Events:
			if !ok {
				return
			}
			size := sub.Release()
			st.observeQueue(sub.Dropped())
			if st.sub == nil {
				continue
			}
			st.sampler.seen()
			if !subscriptionMatches(st.sub, ev, s.promoted.Snapshot()) {
				continue
			}
			if size <= 0 {
				size = ingest.EventSize(ev)
			}
			st.lastSize = size
			if st.paused {
				st.sampler.matchPaused()
				st.eventsDropped++
				st.pausedDropped++
				continue
			}
			sent := false
			if st.sampler.match(st.lastSize, len(sub.Events)) && st.sampler.canSend() {
				// Only a frame that passes the draw and the ceiling is
				// given an id (hashing raw) and rendered (#142 r2).
				frame := s.renderer.Event(EventFrame{Event: ev, ID: query.TailEventID(ev), BodyLimit: s.limits.BodyLimit()})
				if frame != nil && st.sampler.charge(len(frame)) {
					if !s.enqueue(writeQueue, frame) {
						s.closeWith(conn, CloseSlowClient, "slow client")
						return
					}
					sent = true
				}
			}
			if !sent {
				st.eventsDropped++
			}
			// Say at once when sampling starts.
			if !st.active && !sent {
				if !sendStatus() {
					s.closeWith(conn, CloseSlowClient, "slow client")
					return
				}
			}
		}
	}
}

// enqueue attempts a non-blocking send into the writer queue. Returns
// false when the queue is full — the caller treats that as a
// slow-client signal because the writer can't keep up.
func (s *Server) enqueue(queue chan<- []byte, data []byte) bool {
	if data == nil {
		return true
	}
	select {
	case queue <- data:
		return true
	default:
	}
	// Give the writer a brief moment to catch up before declaring the
	// client slow. The grace bounds how long the publisher will wait.
	timer := time.NewTimer(s.slowClientGrace)
	defer timer.Stop()
	select {
	case queue <- data:
		return true
	case <-timer.C:
		return false
	}
}

func (s *Server) readLoop(ctx context.Context, conn *websocket.Conn, out chan<- subEvent) {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			select {
			case out <- subEvent{readErr: err}:
			case <-ctx.Done():
			}
			return
		}
		ev := parseFrame(data)
		select {
		case out <- ev:
		case <-ctx.Done():
			return
		}
	}
}

func (s *Server) writeLoop(ctx context.Context, conn *websocket.Conn, in <-chan []byte, errCh chan<- error) {
	for {
		select {
		case <-ctx.Done():
			return
		case data, ok := <-in:
			if !ok {
				return
			}
			writeCtx, cancel := context.WithTimeout(ctx, s.slowClientGrace)
			err := conn.Write(writeCtx, websocket.MessageText, data)
			cancel()
			if err == nil {
				continue
			}
			if errors.Is(err, context.DeadlineExceeded) {
				select {
				case errCh <- errSlowClient:
				case <-ctx.Done():
				}
				return
			}
			select {
			case errCh <- err:
			case <-ctx.Done():
			}
			return
		}
	}
}

func (s *Server) closeWith(conn *websocket.Conn, code websocket.StatusCode, reason string) {
	if code == CloseSlowClient || code == CloseFilterRequired || code == CloseInvalidFilter || code == CloseTooManyClients {
		s.fireOnClose(code)
	}
	// Bound how long the close frame can take. On a wedged connection
	// the underlying Close still releases the conn after this returns.
	done := make(chan struct{})
	go func() {
		_ = conn.Close(code, truncateReason(reason))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
	}
}

func (s *Server) fireOnClose(code websocket.StatusCode) {
	if s.onClose != nil {
		s.onClose(code)
	}
}

// parseFrame reads a client frame: a pause or resume, or a
// subscription.
func parseFrame(data []byte) subEvent {
	if len(data) > 0 {
		var msg subscribeMessage
		if err := json.Unmarshal(data, &msg); err == nil {
			switch msg.Type {
			case "pause":
				return subEvent{control: controlPause}
			case "resume":
				return subEvent{control: controlResume}
			case "stop":
				return subEvent{control: controlStop}
			case "", "subscribe":
			default:
				return subEvent{parseErr: fmt.Errorf("unknown frame type %q", msg.Type)}
			}
		}
	}
	sub, err := parseSubscribe(data)
	return subEvent{sub: sub, parseErr: err}
}

func parseSubscribe(data []byte) (*subscription, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var msg subscribeMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	forms := 0
	if strings.TrimSpace(msg.Q) != "" {
		forms++
	}
	if len(msg.Filter) > 0 {
		forms++
	}
	if len(msg.Filters) > 0 {
		forms++
	}
	if forms > 1 {
		return nil, fmt.Errorf("q, filter, and filters are mutually exclusive")
	}

	var root query.Node
	search := msg.Search
	summary := ""
	switch {
	case strings.TrimSpace(msg.Q) != "":
		pres, err := parser.Parse(msg.Q)
		if err != nil {
			return nil, err
		}
		if pres.Filter != nil {
			root = pres.Filter
		}
		// Each side's terms are written again, so an open quote in the
		// raw search can't take in q's terms (#321).
		search = query.JoinSearch(search, pres.Search)
		summary = strings.TrimSpace(msg.Q)
	case len(msg.Filter) > 0:
		n, err := query.UnmarshalNode(msg.Filter)
		if err != nil {
			return nil, err
		}
		root = n
		summary = "filter:tree"
	case len(msg.Filters) > 0:
		nodes := make([]query.Node, 0, len(msg.Filters))
		for i, raw := range msg.Filters {
			n, err := query.UnmarshalNode(raw)
			if err != nil {
				return nil, fmt.Errorf("filters[%d]: %w", i, err)
			}
			nodes = append(nodes, n)
		}
		root = query.Group{Op: query.OpAnd, Children: nodes}
		summary = "filter:tree"
	}

	if err := query.CheckNewFilter(root, search); err != nil {
		return nil, err
	}
	var match query.Node
	if root != nil {
		// Search leaves are prepared once; promoted fields are still
		// read per event (#321).
		match = query.PrepareSearchLeaves(root)
	}
	if err := query.ValidateSearches(search, root); err != nil {
		return nil, err
	}
	// A search with no terms, such as `""`, matches every event, so it
	// is no filter (#321).
	compiled := query.PrepareSearch(search)
	if !compiled.Empty() && summary == "" {
		summary = "search:" + search
	}
	if root == nil && compiled.Empty() {
		return nil, nil
	}
	return &subscription{root: root, match: match, search: search, summary: summary, compiled: compiled}, nil
}

func subscriptionMatches(sub *subscription, ev ingest.Event, promoted promote.Snapshot) bool {
	if sub == nil {
		return false
	}
	if sub.match != nil && !query.MatchWith(sub.match, ev, promoted) {
		return false
	}
	if sub.compiled != nil && !sub.compiled.Match(ev) {
		return false
	}
	return true
}

// jsonRenderer emits the PRD §13.7 JSON wire shape. It's the default
// when Options.Renderer is nil.
type jsonRenderer struct{}

func (jsonRenderer) Event(f EventFrame) []byte {
	msg := eventMessage{Type: "event", Event: eventToPayload(f)}
	data, _ := json.Marshal(msg)
	return data
}

func (jsonRenderer) Status(st Status) []byte {
	msg := statusMessage{
		Type:          "status",
		Subscribed:    st.Subscribed,
		Paused:        st.Paused,
		PausedDropped: st.PausedDropped,
		RateCapped:    st.RateCapped,
		EventsDropped: st.EventsDropped,
		Sampling: samplingMessage{
			Active: st.Sampling.Active, Ratio: st.Sampling.Ratio, Reason: st.Sampling.Reason,
			MatchedPerSecond: st.Sampling.MatchedPerSecond, SentPerSecond: st.Sampling.SentPerSecond,
			BytesPerSecond: st.Sampling.BytesPerSecond,
		},
		QueueDropped:         st.QueueDropped,
		QueueDroppedMatching: st.QueueDroppedMatching,
		RateCap:              st.RateCap,
		ByteCap:              st.ByteCap,
		FilterSummary:        st.FilterSummary,
	}
	data, _ := json.Marshal(msg)
	return data
}

var errSlowClient = errors.New("slow client write timeout")

func eventToPayload(f EventFrame) eventPayload {
	ev := f.Event
	out := eventPayload{
		Timestamp: ev.Timestamp.UTC().Format(time.RFC3339Nano),
		Source:    ev.Source,
		ID:        f.ID,
	}
	// The event's strings and attribute map are shared with every other
	// client: cut copies, never the originals.
	var cut truncatedPayload
	if f.BodyLimit > 0 {
		if n := int64(len(ev.Message)); n > f.BodyLimit {
			ev.Message, cut.Message = query.CutText(ev.Message, f.BodyLimit), n
		}
	}
	// A line over the limit is built only as far as the limit (#394).
	if n := int64(f.Event.LineBytes()); f.BodyLimit > 0 && n > f.BodyLimit {
		out.Raw, cut.Raw = query.CutText(f.Event.RawLinePrefix(int(f.BodyLimit)+utf8.UTFMax), f.BodyLimit), n
	} else {
		out.Raw = f.Event.RawLine()
	}
	out.Attributes, cut.Attributes = query.CutSharedAttributes(ev.Attributes, f.BodyLimit)
	if cut.Message > 0 || cut.Raw > 0 || cut.Attributes != nil {
		out.Truncated = &cut
	}
	if ev.Service != "" {
		v := ev.Service
		out.Service = &v
	}
	if ev.Level != "" {
		v := ev.Level
		out.Level = &v
	}
	if ev.Message != "" {
		v := ev.Message
		out.Message = &v
	}
	if ev.Host != "" {
		v := ev.Host
		out.Host = &v
	}
	if out.Attributes == nil {
		out.Attributes = map[string]any{}
	}
	return out
}

// truncateReason caps a close-frame reason at 123 bytes — the WebSocket
// protocol limits the reason string to 125 bytes including the two-byte
// status code.
func truncateReason(s string) string {
	const max = 123
	if len(s) <= max {
		return s
	}
	return query.CutText(s, max)
}
