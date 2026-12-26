package alerts

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
)

// Scheduling defaults (PRD §7.11.1).
const (
	DefaultInterval      = time.Minute
	DefaultMaxConcurrent = 2
	// countGuard is the count cap of POST /api/query/count (§13.5). A
	// check counts up to it, or up to threshold+2 when that is higher,
	// which is enough to decide either comparator.
	countGuard = 10001
)

// Counter is the count path the evaluator uses: query.Executor.Count.
type Counter interface {
	Count(ctx context.Context, req query.Request, limitGuard int) (int64, bool, int, int64, error)
}

// Options configures an Evaluator.
type Options struct {
	Catalog       *catalog.Catalog
	Counter       Counter
	Logger        *slog.Logger
	Interval      time.Duration // alerts.check_interval
	MaxConcurrent int           // alerts.max_concurrent_checks
	// MaxTimeRange is query.max_time_range: the longest window allowed.
	MaxTimeRange   time.Duration
	WebhookTimeout time.Duration
	ScriptTimeout  time.Duration
	BaseURL        string // alerts.base_url, for absolute search links
	// Registerer receives the alert metrics. Nil skips them.
	Registerer prometheus.Registerer

	// For tests.
	Now          func() time.Time
	HTTPClient   *http.Client
	RetryBackoff time.Duration
}

// Evaluator runs the alert checks.
type Evaluator struct {
	opts     Options
	notifier *notifier

	checks        *prometheus.CounterVec
	notifications *prometheus.CounterVec
	checkDuration prometheus.Histogram

	cycleMu sync.Mutex // one check cycle at a time
}

// New builds an Evaluator.
func New(opts Options) *Evaluator {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Interval <= 0 {
		opts.Interval = DefaultInterval
	}
	if opts.MaxConcurrent <= 0 {
		opts.MaxConcurrent = DefaultMaxConcurrent
	}
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}
	e := &Evaluator{
		opts:     opts,
		notifier: newNotifier(opts.HTTPClient, opts.WebhookTimeout, opts.ScriptTimeout, opts.RetryBackoff, opts.Logger),
		checks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_alert_checks_total",
			Help: "Saved-query alert checks by result (ok, triggered, error).",
		}, []string{"result"}),
		notifications: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "logpond_alert_notifications_total",
			Help: "Saved-query alert notifications by delivery, event and outcome.",
		}, []string{"delivery", "event", "outcome"}),
		checkDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "logpond_alert_check_duration_seconds",
			Help:    "Duration of one saved-query alert check (seconds).",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
		}),
	}
	if opts.Registerer != nil {
		opts.Registerer.MustRegister(e.checks, e.notifications, e.checkDuration)
	}
	// Create every series up front so /metrics lists the counters
	// before the first check, and rate() sees a zero to start from.
	for _, result := range []string{catalog.AlertStateOK, catalog.AlertStateTriggered, "error"} {
		e.checks.WithLabelValues(result)
	}
	for _, delivery := range []string{DeliveryWebhook, DeliveryScript} {
		for _, event := range []string{EventTriggered, EventRecovered, EventTest} {
			for _, outcome := range []string{"ok", "failed"} {
				e.notifications.WithLabelValues(delivery, event, outcome)
			}
		}
	}
	return e
}

// Interval is the time between check cycles.
func (e *Evaluator) Interval() time.Duration { return e.opts.Interval }

// MaxTimeRange is the longest window a rule may use.
func (e *Evaluator) MaxTimeRange() time.Duration { return e.opts.MaxTimeRange }

// RunLoop checks every enabled alert once per interval until ctx ends.
// A cycle that runs past the interval delays the next one instead of
// overlapping it.
func (e *Evaluator) RunLoop(ctx context.Context) {
	t := time.NewTicker(e.opts.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := e.CheckAll(ctx); err != nil && ctx.Err() == nil {
				e.opts.Logger.Warn("alerts: check cycle failed", "err", err)
			}
		}
	}
}

// CheckAll checks every enabled alert, at most MaxConcurrent at once.
func (e *Evaluator) CheckAll(ctx context.Context) error {
	e.cycleMu.Lock()
	defer e.cycleMu.Unlock()
	list, err := e.opts.Catalog.ListAlerts(ctx, true)
	if err != nil {
		return err
	}
	sem := make(chan struct{}, e.opts.MaxConcurrent)
	var wg sync.WaitGroup
	for _, a := range list {
		select {
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func(a catalog.SavedQueryAlert) {
			defer wg.Done()
			defer func() { <-sem }()
			e.check(ctx, a)
		}(a)
	}
	wg.Wait()
	return nil
}

// check runs one alert's count, stores the new state and sends a
// notification when the state differs from the last one sent.
func (e *Evaluator) check(ctx context.Context, a catalog.SavedQueryAlert) {
	start := time.Now()
	now := e.opts.Now().UTC()
	count, exact, err := e.count(ctx, a, now)
	e.checkDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		e.checks.WithLabelValues("error").Inc()
		e.opts.Logger.Warn("alerts: check failed", "saved_query_id", a.SavedQueryID, "err", err)
		if rerr := e.opts.Catalog.RecordAlertCheck(ctx, a.SavedQueryID, catalog.AlertCheck{CheckedAt: now, Err: checkMessage(err)}); rerr != nil {
			e.opts.Logger.Warn("alerts: recording check", "saved_query_id", a.SavedQueryID, "err", rerr)
		}
		return
	}

	state := catalog.AlertStateOK
	var triggeredAt sql.NullTime
	if Matches(a.Comparator, a.Threshold, count) {
		state = catalog.AlertStateTriggered
		triggeredAt = sql.NullTime{Time: now, Valid: true}
		if a.State == catalog.AlertStateTriggered && a.TriggeredAt.Valid {
			triggeredAt = a.TriggeredAt
		}
	}
	e.checks.WithLabelValues(state).Inc()
	if err := e.opts.Catalog.RecordAlertCheck(ctx, a.SavedQueryID, catalog.AlertCheck{
		CheckedAt: now, Count: count, Exact: exact, State: state, TriggeredAt: triggeredAt,
	}); err != nil {
		e.opts.Logger.Warn("alerts: recording check", "saved_query_id", a.SavedQueryID, "err", err)
		return
	}
	if state != a.State {
		e.opts.Logger.Info("alerts: state changed", "saved_query_id", a.SavedQueryID, "name", a.Name,
			"from", a.State, "to", state, "count", count)
	}
	if state == a.NotifiedState {
		return
	}

	event := EventTriggered
	at := triggeredAt.Time
	if state == catalog.AlertStateOK {
		event = EventRecovered
		at = time.Time{}
	}
	window, _ := ParseWindow(a.Window)
	p := buildPayload(a, event, state, a.NotifiedState, count, exact, now, at, window, e.opts.BaseURL)
	derr := e.notifier.send(ctx, a.Delivery, a.Target, p, webhookAttempts)
	e.countNotification(a.Delivery, event, derr)
	if derr != nil {
		e.opts.Logger.Warn("alerts: notification failed", "saved_query_id", a.SavedQueryID, "event", event, "err", derr)
	}
	if err := e.opts.Catalog.RecordAlertNotification(ctx, a.SavedQueryID, state, e.opts.Now(), derr); err != nil {
		e.opts.Logger.Warn("alerts: recording notification", "saved_query_id", a.SavedQueryID, "err", err)
	}
}

// countError is an error of the count itself, which can hold SQL and
// file paths.
type countError struct{ error }

func (e countError) Unwrap() error { return e.error }

// checkMessage is what the alert shows of a failed check: a count's error
// as a caller of the query API gets it (#416), and the evaluator's own
// errors as they are.
func checkMessage(err error) string {
	var ce countError
	if errors.As(err, &ce) {
		return query.PublicMessage(ce.error)
	}
	return err.Error()
}

func (e *Evaluator) count(ctx context.Context, a catalog.SavedQueryAlert, now time.Time) (int64, bool, error) {
	window, err := ParseWindow(a.Window)
	if err != nil || window <= 0 {
		return 0, false, errors.New("invalid window " + a.Window)
	}
	req, err := BuildRequest(a.QueryJSON, now.Add(-window), now, e.opts.MaxTimeRange)
	if err != nil {
		return 0, false, err
	}
	guard := countGuard
	if g := a.Threshold + 2; g > int64(guard) {
		guard = int(g)
	}
	ctx, cancel := context.WithTimeout(ctx, e.opts.Interval)
	defer cancel()
	// An open segment that cannot be read while the disk is full is
	// skipped by the count; a count missing it could resolve or fire the
	// alert wrongly, so the evaluation fails instead and the alert keeps
	// its state (#144).
	ctx, unavailable := query.WithUnavailable(ctx)
	n, exact, _, _, err := e.opts.Counter.Count(ctx, req, guard)
	if err != nil {
		return 0, false, countError{err}
	}
	// So does an imported one whose columns searches cannot read (#411).
	if msg := query.WrongColumnsMessage(unavailable.WrongColumns()); msg != "" {
		return 0, false, errors.New(msg)
	}
	if ids := unavailable.IDs(); len(ids) > 0 {
		return 0, false, fmt.Errorf("segments unavailable while the disk is full: %s", strings.Join(ids, ", "))
	}
	// A sealed segment too large for memory_limits.sealed_reads is
	// skipped the same way, and fails the evaluation the same way (#173).
	if tl := unavailable.TooLarge(); len(tl) > 0 {
		return 0, false, fmt.Errorf("%s", query.TooLargeMessage(tl, 0))
	}
	if !exact {
		// The count stopped at the guard: report the guard's floor, as
		// /api/query/count does.
		n = int64(guard - 1)
	}
	return n, exact, nil
}

func (e *Evaluator) countNotification(delivery, event string, err error) {
	outcome := "ok"
	if err != nil {
		outcome = "failed"
	}
	e.notifications.WithLabelValues(delivery, event, outcome).Inc()
}

// SendTest sends a test notification for a. It uses the alert's last
// check when there is one and runs no query. Webhooks get one attempt.
func (e *Evaluator) SendTest(ctx context.Context, a catalog.SavedQueryAlert) error {
	now := e.opts.Now().UTC()
	window, _ := ParseWindow(a.Window)
	state := a.State
	if state == "" {
		state = catalog.AlertStateOK
	}
	var at time.Time
	if a.TriggeredAt.Valid {
		at = a.TriggeredAt.Time
	}
	p := buildPayload(a, EventTest, state, state, a.LastCount.Int64, a.LastCountExact || !a.LastCount.Valid, now, at, window, e.opts.BaseURL)
	err := e.notifier.send(ctx, a.Delivery, a.Target, p, 1)
	e.countNotification(a.Delivery, EventTest, err)
	return err
}
