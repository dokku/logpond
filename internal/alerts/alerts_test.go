package alerts

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
)

// fakeCounter returns a settable count and records the requests.
type fakeCounter struct {
	mu    sync.Mutex
	count int64
	err   error
	reqs  []query.Request
	// unavailable, when set, is reported as an open segment the count
	// skipped (#144).
	unavailable string
	// tooLarge, when set, is reported as a sealed segment the count
	// skipped as too large to read (#173).
	tooLarge string
}

func (f *fakeCounter) set(n int64) { f.mu.Lock(); f.count = n; f.mu.Unlock() }

func (f *fakeCounter) Count(ctx context.Context, req query.Request, guard int) (int64, bool, int, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, req)
	if f.unavailable != "" {
		query.MarkUnavailable(ctx, f.unavailable)
	}
	if f.tooLarge != "" {
		query.MarkTooLarge(ctx, query.TooLargeSegment{ID: f.tooLarge, Need: 900 << 20, EventBytes: 32 << 10})
	}
	if f.err != nil {
		return 0, false, 0, 0, f.err
	}
	if f.count >= int64(guard) {
		return f.count, false, 1, 1, nil
	}
	return f.count, true, 1, 1, nil
}

// receiver is a webhook endpoint that records payloads.
type receiver struct {
	mu       sync.Mutex
	payloads []Payload
	status   atomic.Int32
	hits     atomic.Int32
	srv      *httptest.Server
}

func newReceiver(t *testing.T) *receiver {
	r := &receiver{}
	r.status.Store(200)
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.hits.Add(1)
		var p Payload
		body, _ := io.ReadAll(req.Body)
		if req.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content-type = %q", req.Header.Get("Content-Type"))
		}
		if err := json.Unmarshal(body, &p); err != nil {
			t.Errorf("payload: %v (%s)", err, body)
		}
		r.mu.Lock()
		r.payloads = append(r.payloads, p)
		r.mu.Unlock()
		w.WriteHeader(int(r.status.Load()))
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *receiver) events() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, p := range r.payloads {
		out = append(out, p.Event)
	}
	return out
}

func openCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	c, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func addAlert(t *testing.T, c *catalog.Catalog, id string, rule catalog.AlertRule) {
	t.Helper()
	ctx := context.Background()
	if err := c.InsertSavedQuery(ctx, catalog.SavedQuery{ID: id, Name: "Worker errors " + id,
		QueryJSON: `{"q":"level:error service:worker","time_range":{"from":"now-1h","to":"now"}}`}); err != nil {
		t.Fatal(err)
	}
	rule.SavedQueryID = id
	if err := c.UpsertAlert(ctx, rule, time.Now()); err != nil {
		t.Fatal(err)
	}
}

func newTestEvaluator(c *catalog.Catalog, counter Counter, now *time.Time) *Evaluator {
	return New(Options{
		Catalog: c, Counter: counter, Interval: time.Minute, MaxTimeRange: 7 * 24 * time.Hour,
		WebhookTimeout: 2 * time.Second, ScriptTimeout: 5 * time.Second, RetryBackoff: time.Millisecond,
		BaseURL: "https://logs.example.com/", Now: func() time.Time { return *now },
	})
}

func TestEvaluator_TriggerStayRecoverAndRestart(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	rcv := newReceiver(t)
	addAlert(t, c, "sq-1", catalog.AlertRule{Enabled: true, Comparator: "above", Threshold: 50, Window: "5m",
		Delivery: DeliveryWebhook, Target: rcv.srv.URL + "/hook?token=secret"})
	counter := &fakeCounter{}
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	e := newTestEvaluator(c, counter, &now)

	counter.set(10)
	if err := e.CheckAll(ctx); err != nil {
		t.Fatal(err)
	}
	if ev := rcv.events(); len(ev) != 0 {
		t.Fatalf("ok check notified: %v", ev)
	}
	req := counter.reqs[0]
	if !req.To.Equal(now) || !req.From.Equal(now.Add(-5*time.Minute)) || req.Filter == nil {
		t.Fatalf("count request = %+v, want the 5m window before now with a filter", req)
	}

	counter.set(73)
	now = now.Add(time.Minute)
	_ = e.CheckAll(ctx)
	if ev := rcv.events(); len(ev) != 1 || ev[0] != EventTriggered {
		t.Fatalf("after trigger: %v", ev)
	}
	p := rcv.payloads[0]
	if p.Count != 73 || !p.CountExact || p.State != "triggered" || p.PreviousState != "ok" ||
		p.Rule.Threshold != 50 || p.Rule.Comparator != "above" || p.Rule.Window != "5m" ||
		p.SavedQuery.Q != "level:error service:worker" || p.TriggeredAt != "2026-12-08T10:01:00Z" ||
		!strings.HasPrefix(p.Link, "https://logs.example.com/?q=level%3Aerror+service%3Aworker&range=custom&from=2026-12-08T09%3A56%3A00Z") {
		t.Fatalf("trigger payload = %+v", p)
	}

	// Stays triggered: no repeat, triggered_at kept.
	now = now.Add(time.Minute)
	_ = e.CheckAll(ctx)
	if ev := rcv.events(); len(ev) != 1 {
		t.Fatalf("repeat notification while triggered: %v", ev)
	}
	a, _ := c.GetAlert(ctx, "sq-1")
	if a.State != "triggered" || !a.TriggeredAt.Time.Equal(time.Date(2026, 12, 8, 10, 1, 0, 0, time.UTC)) {
		t.Fatalf("stay: %+v", a)
	}

	// Restart: a new evaluator on the same catalog does not notify again.
	e2 := newTestEvaluator(c, counter, &now)
	now = now.Add(time.Minute)
	_ = e2.CheckAll(ctx)
	if ev := rcv.events(); len(ev) != 1 {
		t.Fatalf("restart re-notified: %v", ev)
	}

	// Recovery.
	counter.set(3)
	now = now.Add(time.Minute)
	_ = e2.CheckAll(ctx)
	if ev := rcv.events(); len(ev) != 2 || ev[1] != EventRecovered {
		t.Fatalf("after recovery: %v", ev)
	}
	if p := rcv.payloads[1]; p.State != "ok" || p.PreviousState != "triggered" || p.TriggeredAt != "" || p.Count != 3 {
		t.Fatalf("recovery payload = %+v", p)
	}
	a, _ = c.GetAlert(ctx, "sq-1")
	if a.State != "ok" || a.NotifiedState != "ok" || a.TriggeredAt.Valid || !a.LastNotifiedAt.Valid {
		t.Fatalf("after recovery: %+v", a)
	}
}

func TestEvaluator_BelowAndLowerBound(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	rcv := newReceiver(t)
	addAlert(t, c, "sq-below", catalog.AlertRule{Enabled: true, Comparator: "below", Threshold: 1, Window: "10m",
		Delivery: DeliveryWebhook, Target: rcv.srv.URL})
	addAlert(t, c, "sq-big", catalog.AlertRule{Enabled: true, Comparator: "above", Threshold: 20000, Window: "1h",
		Delivery: DeliveryWebhook, Target: rcv.srv.URL})
	counter := &fakeCounter{}
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	e := newTestEvaluator(c, counter, &now)

	counter.set(0)
	_ = e.CheckAll(ctx)
	below, _ := c.GetAlert(ctx, "sq-below")
	big, _ := c.GetAlert(ctx, "sq-big")
	if below.State != "triggered" || big.State != "ok" {
		t.Fatalf("count 0: below=%s big=%s", below.State, big.State)
	}

	// A count past the guard is a lower bound that still decides the rule.
	counter.set(50000)
	_ = e.CheckAll(ctx)
	below, _ = c.GetAlert(ctx, "sq-below")
	big, _ = c.GetAlert(ctx, "sq-big")
	if below.State != "ok" || big.State != "triggered" || big.LastCountExact || big.LastCount.Int64 != 20001 {
		t.Fatalf("count 50000: below=%+v big=%+v", below, big)
	}
}

func TestEvaluator_FailedDeliveryRetriesAtNextCheckOnly(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	rcv := newReceiver(t)
	rcv.status.Store(503)
	addAlert(t, c, "sq-1", catalog.AlertRule{Enabled: true, Comparator: "above", Threshold: 0, Window: "5m",
		Delivery: DeliveryWebhook, Target: rcv.srv.URL})
	counter := &fakeCounter{}
	counter.set(5)
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	e := newTestEvaluator(c, counter, &now)

	_ = e.CheckAll(ctx)
	if got := rcv.hits.Load(); got != webhookAttempts {
		t.Fatalf("5xx attempts = %d, want %d", got, webhookAttempts)
	}
	a, _ := c.GetAlert(ctx, "sq-1")
	if a.State != "triggered" || a.NotifiedState != "ok" || a.LastDeliveryError != "webhook returned HTTP 503" {
		t.Fatalf("after failed delivery: %+v", a)
	}

	rcv.status.Store(200)
	now = now.Add(time.Minute)
	_ = e.CheckAll(ctx)
	a, _ = c.GetAlert(ctx, "sq-1")
	if a.NotifiedState != "triggered" || a.LastDeliveryError != "" {
		t.Fatalf("after retry: %+v", a)
	}
	now = now.Add(time.Minute)
	before := rcv.hits.Load()
	_ = e.CheckAll(ctx)
	if rcv.hits.Load() != before {
		t.Fatal("notified again after a delivered trigger")
	}
}

func TestEvaluator_CheckErrorKeepsState(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	addAlert(t, c, "sq-1", catalog.AlertRule{Enabled: true, Comparator: "above", Threshold: 0, Window: "5m",
		Delivery: DeliveryWebhook, Target: "http://127.0.0.1:1/"})
	counter := &fakeCounter{err: query.ErrTimeRangeTooLarge}
	now := time.Now()
	e := newTestEvaluator(c, counter, &now)
	_ = e.CheckAll(ctx)
	a, _ := c.GetAlert(ctx, "sq-1")
	if a.State != "ok" || a.LastError == "" || !a.LastCheckedAt.Valid {
		t.Fatalf("after failed check: %+v", a)
	}
}

func TestEvaluator_DisabledAlertsAreSkipped(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	addAlert(t, c, "sq-1", catalog.AlertRule{Enabled: false, Comparator: "above", Threshold: 0, Window: "5m",
		Delivery: DeliveryWebhook, Target: "http://127.0.0.1:1/"})
	counter := &fakeCounter{}
	now := time.Now()
	_ = newTestEvaluator(c, counter, &now).CheckAll(ctx)
	if len(counter.reqs) != 0 {
		t.Fatalf("disabled alert was counted")
	}
}

func TestEvaluator_ConcurrencyCap(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	for i := 0; i < 12; i++ {
		addAlert(t, c, "sq-"+string(rune('a'+i)), catalog.AlertRule{Enabled: true, Comparator: "above", Threshold: 1000,
			Window: "5m", Delivery: DeliveryWebhook, Target: "http://127.0.0.1:1/"})
	}
	gc := &gaugeCounter{}
	now := time.Now()
	e := New(Options{Catalog: c, Counter: gc, MaxConcurrent: 3, Now: func() time.Time { return now }})
	_ = e.CheckAll(ctx)
	if gc.max.Load() > 3 || gc.calls.Load() != 12 {
		t.Fatalf("max in flight = %d, calls = %d", gc.max.Load(), gc.calls.Load())
	}
}

type gaugeCounter struct {
	inFlight, max, calls atomic.Int32
}

func (g *gaugeCounter) Count(context.Context, query.Request, int) (int64, bool, int, int64, error) {
	n := g.inFlight.Add(1)
	for {
		m := g.max.Load()
		if n <= m || g.max.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(5 * time.Millisecond)
	g.inFlight.Add(-1)
	g.calls.Add(1)
	return 0, true, 0, 0, nil
}

func TestWebhook_NoRetryOn4xxAndTimeout(t *testing.T) {
	rcv := newReceiver(t)
	rcv.status.Store(404)
	n := newNotifier(nil, time.Second, time.Second, time.Millisecond, discardLogger())
	err := n.send(context.Background(), DeliveryWebhook, rcv.srv.URL+"/p?token=secret", Payload{Event: "test"}, webhookAttempts)
	if err == nil || rcv.hits.Load() != 1 {
		t.Fatalf("4xx: err=%v hits=%d, want one attempt", err, rcv.hits.Load())
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(500 * time.Millisecond):
		}
	}))
	defer slow.Close()
	n = newNotifier(nil, 50*time.Millisecond, time.Second, time.Millisecond, discardLogger())
	start := time.Now()
	err = n.send(context.Background(), DeliveryWebhook, slow.URL+"/hook/s3cr3t", Payload{}, 2)
	if err == nil || !strings.Contains(err.Error(), "timed out") || strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("timeout err = %v", err)
	}
	if time.Since(start) > 1500*time.Millisecond {
		t.Fatalf("timeout took %s", time.Since(start))
	}
}

func TestWebhook_RedirectIsAFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	defer srv.Close()
	n := newNotifier(nil, time.Second, time.Second, time.Millisecond, discardLogger())
	if err := n.send(context.Background(), DeliveryWebhook, srv.URL, Payload{}, 1); err == nil {
		t.Fatal("redirect counted as delivered")
	}
}

func writeScript(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "alert.sh")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestScript_ArgsEnvStdinAndExitCode(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	script := writeScript(t, `echo "$@" > `+out+`.args
env | grep -E '^LOGPOND_' | sort > `+out+`.env
cat > `+out+`.stdin
`)
	t.Setenv("LOGPOND_ARCHIVE_S3_SECRET_ACCESS_KEY", "leak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "leak")

	c := openCatalog(t)
	addAlert(t, c, "sq-1", catalog.AlertRule{Enabled: true, Comparator: "above", Threshold: 50, Window: "5m",
		Delivery: DeliveryScript, Target: script})
	counter := &fakeCounter{}
	counter.set(73)
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	e := newTestEvaluator(c, counter, &now)
	_ = e.CheckAll(context.Background())

	args, _ := os.ReadFile(out + ".args")
	if got := strings.TrimSpace(string(args)); got != "alert --event triggered --state triggered --saved-query-id sq-1 --count 73 --comparator above --threshold 50 --window 5m" {
		t.Fatalf("args = %q", got)
	}
	env, _ := os.ReadFile(out + ".env")
	for _, want := range []string{"LOGPOND_MODE=alert", "LOGPOND_ALERT_EVENT=triggered", "LOGPOND_ALERT_COUNT=73",
		"LOGPOND_ALERT_SAVED_QUERY_NAME=Worker errors sq-1", "LOGPOND_ALERT_QUERY=level:error service:worker", "LOGPOND_INVOCATION_ID="} {
		if !strings.Contains(string(env), want) {
			t.Errorf("env missing %q:\n%s", want, env)
		}
	}
	if strings.Contains(string(env), "leak") {
		t.Errorf("secret env leaked:\n%s", env)
	}
	var p Payload
	stdin, _ := os.ReadFile(out + ".stdin")
	if err := json.Unmarshal(stdin, &p); err != nil || p.Count != 73 || p.Event != EventTriggered {
		t.Fatalf("stdin payload = %s (%v)", stdin, err)
	}
	a, _ := c.GetAlert(context.Background(), "sq-1")
	if a.NotifiedState != "triggered" {
		t.Fatalf("script delivery not recorded: %+v", a)
	}
}

func TestScript_FailureAndTimeout(t *testing.T) {
	n := newNotifier(nil, time.Second, 200*time.Millisecond, time.Millisecond, discardLogger())
	n.scriptGrace = 100 * time.Millisecond
	fail := writeScript(t, "echo 'no route to pager' >&2\nexit 3\n")
	err := n.send(context.Background(), DeliveryScript, fail, Payload{Event: "test"}, 1)
	if err == nil || err.Error() != "script exited 3: no route to pager" {
		t.Fatalf("failure err = %v", err)
	}
	slow := writeScript(t, "sleep 5\n")
	start := time.Now()
	err = n.send(context.Background(), DeliveryScript, slow, Payload{Event: "test"}, 1)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("timeout err = %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("timeout took %s", time.Since(start))
	}
}

func TestSendTest_UsesLastCheckWithoutQuery(t *testing.T) {
	rcv := newReceiver(t)
	c := openCatalog(t)
	addAlert(t, c, "sq-1", catalog.AlertRule{Enabled: true, Comparator: "above", Threshold: 50, Window: "5m",
		Delivery: DeliveryWebhook, Target: rcv.srv.URL})
	counter := &fakeCounter{}
	now := time.Now()
	e := newTestEvaluator(c, counter, &now)
	a, _ := c.GetAlert(context.Background(), "sq-1")
	if err := e.SendTest(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	if len(counter.reqs) != 0 || len(rcv.payloads) != 1 || rcv.payloads[0].Event != EventTest {
		t.Fatalf("test send: reqs=%d payloads=%+v", len(counter.reqs), rcv.payloads)
	}
}

func TestNormalizeRule(t *testing.T) {
	exe := writeScript(t, "exit 0\n")
	notExe := filepath.Join(t.TempDir(), "plain.sh")
	_ = os.WriteFile(notExe, []byte("x"), 0o644)
	ok := catalog.AlertRule{Comparator: "Above", Threshold: 5, Window: " 5m ", Delivery: "webhook", Target: "https://h.example.com/x"}
	if r, err := NormalizeRule(ok, time.Hour); err != nil || r.Comparator != "above" || r.Window != "5m" {
		t.Fatalf("valid rule: %+v %v", r, err)
	}
	cases := []struct {
		mut   func(*catalog.AlertRule)
		field string
	}{
		{func(r *catalog.AlertRule) { r.Comparator = "equals" }, "comparator"},
		{func(r *catalog.AlertRule) { r.Threshold = -1 }, "threshold"},
		{func(r *catalog.AlertRule) { r.Comparator, r.Threshold = "below", 0 }, "threshold"},
		{func(r *catalog.AlertRule) { r.Window = "soon" }, "window"},
		{func(r *catalog.AlertRule) { r.Window = "30s" }, "window"},
		{func(r *catalog.AlertRule) { r.Window = "2h" }, "window"},
		{func(r *catalog.AlertRule) { r.Delivery = "email" }, "delivery"},
		{func(r *catalog.AlertRule) { r.Target = "ftp://h.example.com/" }, "target"},
		{func(r *catalog.AlertRule) { r.Target = "/relative" }, "target"},
		{func(r *catalog.AlertRule) { r.Delivery, r.Target = "script", "relative.sh" }, "target"},
		{func(r *catalog.AlertRule) { r.Delivery, r.Target = "script", "/no/such/script" }, "target"},
		{func(r *catalog.AlertRule) { r.Delivery, r.Target = "script", notExe }, "target"},
		{func(r *catalog.AlertRule) {
			r.Delivery, r.Target = "script", filepath.Dir(exe)+"/../"+filepath.Base(filepath.Dir(exe))+"/alert.sh"
		}, "target"},
	}
	for i, tc := range cases {
		r := ok
		tc.mut(&r)
		_, err := NormalizeRule(r, time.Hour)
		fe, isFE := err.(*FieldError)
		if !isFE || fe.Field != tc.field {
			t.Errorf("case %d: err = %v, want field %s", i, err, tc.field)
		}
	}
	r := ok
	r.Delivery, r.Target = "script", exe
	if _, err := NormalizeRule(r, time.Hour); err != nil {
		t.Errorf("executable script rejected: %v", err)
	}
}

func TestRedactURL(t *testing.T) {
	for in, want := range map[string]string{
		"https://hooks.slack.com/services/T0/B0/xyz": "https://hooks.slack.com/…",
		"http://user:pass@h.example.com:8080/":       "http://h.example.com:8080",
		"https://h.example.com?token=abc":            "https://h.example.com/…",
	} {
		if got := RedactURL(in); got != want {
			t.Errorf("RedactURL(%q) = %q, want %q", in, got, want)
		}
	}
}
