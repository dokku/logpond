package audit

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/prometheus/client_golang/prometheus"
)

// Event is one audit entry written by Record (events not tied to a
// single write request, such as sign-in failures and background work).
type Event struct {
	At time.Time
	// Actor overrides the actor in the context when non-nil.
	Actor   *Actor
	Action  string
	Outcome string // success (default) or failure
	Target  Target
	Request string
	Details map[string]any
	Status  int
	Code    string
	// Pattern is the route pattern for the failure aggregation key.
	Pattern string
	// Unmerged writes a failure as a success is written: at once, as its
	// own row, outside the aggregation and the cap on failures, and also
	// while the process shuts down. For an entry that says what was done
	// besides what failed; the caller bounds how many it writes.
	Unmerged bool
	// MergeRepeats bounds the rows of a success that a request can cause
	// at any rate: a user's first few in a window are written at once,
	// and the rest are merged into a row for each client, with a repeat
	// count and the distinct values of Details["q"].
	MergeRepeats bool
}

// Options configures a Recorder.
type Options struct {
	Catalog   *catalog.Catalog
	Logger    *slog.Logger
	Retention time.Duration
	// Events counts recorded events by result; Dropped counts failures
	// dropped because the queue was full. Nil means not counted.
	Events  *prometheus.CounterVec
	Dropped prometheus.Counter
	// Now is the clock (tests).
	Now func() time.Time
}

// Recorder writes audit events. Successes are written synchronously;
// failures go through a bounded, aggregating async writer (see
// failures.go).
type Recorder struct {
	cat       *catalog.Catalog
	logger    *slog.Logger
	events    *prometheus.CounterVec
	dropped   prometheus.Counter
	now       func() time.Time
	retention atomic.Int64

	queue chan queued
	dropN atomic.Int64
	aggMu sync.Mutex
	agg   *aggregator

	repeats repeats
}

// queueSize is the failure queue length.
const queueSize = 1024

// New builds a Recorder. Call Run to start the failure writer and the
// retention purge.
func New(opts Options) *Recorder {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	r := &Recorder{
		cat:     opts.Catalog,
		logger:  opts.Logger,
		events:  opts.Events,
		dropped: opts.Dropped,
		now:     opts.Now,
		queue:   make(chan queued, queueSize),
		agg:     newAggregator(),
	}
	if opts.Retention <= 0 {
		opts.Retention = 90 * 24 * time.Hour
	}
	r.retention.Store(int64(opts.Retention))
	return r
}

// SetRetention changes how long events are kept, from the next purge.
func (r *Recorder) SetRetention(d time.Duration) {
	if r == nil || d <= 0 {
		return
	}
	r.retention.Store(int64(d))
}

// Retention returns the current retention.
func (r *Recorder) Retention() time.Duration {
	if r == nil {
		return 0
	}
	return time.Duration(r.retention.Load())
}

// Now is the time an event recorded now gets.
func (r *Recorder) Now() time.Time {
	if r == nil {
		return time.Now()
	}
	return r.now()
}

// Catalog returns the catalog the recorder writes to.
func (r *Recorder) Catalog() *catalog.Catalog { return r.cat }

func (r *Recorder) count(result string) {
	if r.events != nil {
		r.events.WithLabelValues(result).Inc()
	}
}

// toRow builds a catalog row from an event and an actor.
func toRow(at time.Time, a Actor, action, outcome string, t Target, request string, details map[string]any, status int, code string) catalog.AuditEvent {
	return catalog.AuditEvent{
		At:          at.UTC(),
		ActorUserID: a.UserID,
		ActorName:   cut(orDefault(a.Name, "anonymous"), 256),
		ActorKind:   orDefault(a.Kind, KindAnonymous),
		AuthMethod:  orDefault(a.Method, MethodNone),
		TokenName:   cut(a.TokenName, 256),
		ClientIP:    cut(a.ClientIP, 64),
		Action:      cut(action, 128),
		Outcome:     outcome,
		TargetType:  cut(t.Type, 64),
		TargetID:    cut(t.ID, 256),
		TargetName:  cut(t.Name, 256),
		Request:     cut(request, 256),
		DetailsJSON: encodeDetails(details),
		Status:      status,
		ErrorCode:   cut(code, 128),
		RepeatCount: 1,
	}
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

// ActorKey tells actors apart: by user id, or without one by client
// address (its /64 for IPv6). It is the actor's part of the aggregation
// key.
func ActorKey(a Actor) string {
	if a.UserID != "" {
		return "u:" + a.UserID
	}
	if a.Key != "" {
		return "k:" + a.Key
	}
	return "ip:" + a.ClientIP
}

// Record writes an event. A failure goes through the async writer
// unless it is Unmerged.
func (r *Recorder) Record(ctx context.Context, e Event) {
	if r == nil {
		return
	}
	a := ActorFrom(ctx)
	if e.Actor != nil {
		a = *e.Actor
	}
	if e.At.IsZero() {
		e.At = r.now()
	}
	outcome := e.Outcome
	if outcome == "" {
		outcome = OutcomeSuccess
	}
	row := toRow(e.At, a, e.Action, outcome, e.Target, e.Request, e.Details, e.Status, e.Code)
	if outcome == OutcomeFailure && !e.Unmerged {
		r.enqueueFailure(row, failureKey(a, e.Pattern, e.Action, e.Target.ID, e.Status, e.Code))
		return
	}
	if e.MergeRepeats {
		q, _ := e.Details["q"].(string)
		client := a.Method + "\x00" + a.TokenID + "\x00" + a.ClientIP
		write, closed := r.repeats.add(row, ActorKey(a)+"\x00"+e.Action, client, q, r.now())
		if len(closed) > 0 {
			if err := r.cat.InsertAuditEvents(context.WithoutCancel(ctx), closed); err != nil {
				r.logger.Warn("audit: writing merged events failed", "action", row.Action, "err", err)
			}
		}
		if !write {
			r.count(row.Outcome)
			return
		}
	}
	r.write(ctx, row)
}

// write inserts row now, whether or not ctx has ended.
func (r *Recorder) write(ctx context.Context, row catalog.AuditEvent) {
	r.count(row.Outcome)
	if err := r.cat.InsertAuditEvent(context.WithoutCancel(ctx), row); err != nil {
		r.logger.Warn("audit: writing event failed", "action", row.Action, "err", err)
	}
}

// Finish writes the event for a write request after its handler
// returned. status is the response status, code the error code read
// from the response (or "").
func (r *Recorder) Finish(ctx context.Context, p *Pending, status int, code string) {
	if r == nil || p == nil {
		return
	}
	p.mu.Lock()
	if p.skip {
		p.mu.Unlock()
		return
	}
	a := p.actor
	action := p.action
	target := p.target
	details := p.details
	failed := p.failed
	request := p.request
	p.mu.Unlock()
	if action == "" {
		action = request
	}
	outcome := OutcomeSuccess
	if status >= 400 || failed != "" {
		outcome = OutcomeFailure
	}
	row := toRow(r.now(), a, action, outcome, target, request, details, status, code)
	if outcome == OutcomeFailure {
		r.enqueueFailure(row, failureKey(a, request, action, target.ID, status, code))
		return
	}
	r.write(ctx, row)
}

// failureKey builds the aggregation key: actor, route pattern, action,
// target id, status and code, each string cut to 128 bytes.
func failureKey(a Actor, pattern, action, targetID string, status int, code string) string {
	return cut(ActorKey(a), 128) + "\x00" + cut(pattern, 128) + "\x00" + cut(action, 128) + "\x00" +
		cut(targetID, 128) + "\x00" + strconv.Itoa(status) + "\x00" + cut(code, 128)
}

func (r *Recorder) enqueueFailure(row catalog.AuditEvent, key string) {
	r.count(OutcomeFailure)
	select {
	case r.queue <- queued{row: row, key: key}:
	default:
		r.dropN.Add(1)
		if r.dropped != nil {
			r.dropped.Inc()
		}
	}
}

// queued is a failure row with its aggregation key.
type queued struct {
	row catalog.AuditEvent
	key string
}

// Run starts the failure writer (one batch a second) and the hourly
// retention purge. On cancel it drains the queue and writes every open
// aggregation window before returning.
func (r *Recorder) Run(ctx context.Context) {
	if r == nil {
		return
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	purge := time.NewTicker(time.Hour)
	defer purge.Stop()
	r.purge(ctx)
	for {
		select {
		case <-ctx.Done():
			r.Flush()
			return
		case <-tick.C:
			r.process(false)
		case <-purge.C:
			r.purge(ctx)
		}
	}
}

func (r *Recorder) purge(ctx context.Context) {
	cutoff := r.now().Add(-r.Retention())
	n, err := r.cat.DeleteAuditEventsBefore(ctx, cutoff, 5000)
	if err != nil {
		if ctx.Err() == nil {
			r.logger.Warn("audit: purge failed", "err", err)
		}
		return
	}
	if n > 0 {
		r.logger.Info("audit: purged old events", "count", n)
	}
}

// Flush drains the failure queue and writes every open aggregation
// window and merged repeat now. Tests call it before reading rows.
func (r *Recorder) Flush() {
	if r == nil {
		return
	}
	r.process(true)
}

// process moves queued failures through the aggregator and writes the
// resulting rows in one transaction. closeAll also closes every open
// window.
func (r *Recorder) process(closeAll bool) {
	r.aggMu.Lock()
	defer r.aggMu.Unlock()
	now := r.now()
	var rows []catalog.AuditEvent
	for {
		select {
		case q := <-r.queue:
			rows = append(rows, r.agg.add(q.row, q.key, now)...)
			continue
		default:
		}
		break
	}
	rows = append(rows, r.agg.tick(now, closeAll)...)
	rows = append(rows, r.repeats.tick(now, closeAll)...)
	if n := r.dropN.Swap(0); n > 0 {
		rows = append(rows, catalog.AuditEvent{At: now.UTC(), ActorName: "system", ActorKind: KindSystem, AuthMethod: MethodNone,
			Action: "audit.dropped", Outcome: OutcomeFailure, DetailsJSON: encodeDetails(map[string]any{"count": n}), RepeatCount: 1})
	}
	if len(rows) == 0 {
		return
	}
	if err := r.cat.InsertAuditEvents(context.Background(), rows); err != nil {
		r.logger.Warn("audit: writing event batch failed", "rows", len(rows), "err", err)
	}
}
