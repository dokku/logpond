package ui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

var contextBase = time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)

func ctxEvent(offset time.Duration, service, host, message string) ingest.Event {
	return ingest.Event{
		Timestamp:  contextBase.Add(offset),
		Service:    service,
		Host:       host,
		Level:      "info",
		Message:    message,
		Source:     "default",
		Attributes: map[string]any{},
		Raw:        `{"message":"` + message + `"}`,
	}
}

// contextHandler is a router with the UI mounted, and the executor it
// reads with.
type contextHandler struct {
	http.Handler
	exec *query.Executor
}

// newContextServer stores events in an active segment and returns a
// router with the UI mounted on an executor that reads them.
func newContextServer(t *testing.T, events []ingest.Event) *contextHandler {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mgr, err := segments.New(segments.Options{
		DataDir:     dir,
		Window:      24 * time.Hour, // one segment holds every test event
		SealGrace:   time.Second,
		MemoryLimit: "128MB",
		Catalog:     cat,
		Now:         func() time.Time { return contextBase },
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Flush(ctx, events); err != nil {
		t.Fatalf("flush: %v", err)
	}
	exec := query.NewExecutor(cat, mgr, nil)
	t.Cleanup(exec.Close)
	s, err := New(Options{Executor: exec, MaxTimeRange: 86400})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r := chi.NewRouter()
	s.Register(r)
	return &contextHandler{Handler: r, exec: exec}
}

// eventURL is the /ui/context URL the row for ev links to: the stored
// row's, with its id, or one without an id for an event not stored.
func eventURL(t *testing.T, h *contextHandler, ev ingest.Event) string {
	t.Helper()
	resp, err := h.exec.Run(context.Background(), query.Request{
		From: ev.Timestamp, To: ev.Timestamp.Add(time.Microsecond), Limit: 100,
		Form: query.FormUI, DisplayLimit: rowMessageBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, got := range resp.Events {
		if got.Message.String == ev.Message && got.Service.String == ev.Service && got.Host.String == ev.Host {
			return toEventView(got).ContextURL()
		}
	}
	ts := ev.Timestamp.UTC().Format(time.RFC3339Nano)
	return contextURL(ts, "", ev.Service, ev.Service != "", ev.Host, ev.Host != "", contextDefaultN)
}

func getContext(t *testing.T, h http.Handler, target string) (int, string) {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, target, nil))
	return rr.Code, rr.Body.String()
}

var msgRe = regexp.MustCompile(`<span class="msg">([^<]*)</span>`)

// sections splits the fragment into the messages before, of and after
// the highlighted event.
func sections(t *testing.T, body string) (before, original, after []string) {
	t.Helper()
	msgs := func(s string) []string {
		var out []string
		for _, m := range msgRe.FindAllStringSubmatch(s, -1) {
			out = append(out, m[1])
		}
		return out
	}
	parts := strings.Split(body, `<ul class="result-rows vic-rows`)
	for _, p := range parts[1:] {
		switch {
		case strings.HasPrefix(p, `" aria-label="Earlier events"`):
			before = msgs(p)
		case strings.HasPrefix(p, ` vic-original"`):
			original = msgs(p)
		case strings.HasPrefix(p, `" aria-label="Later events"`):
			after = msgs(p)
		}
	}
	return before, original, after
}

func TestViewContext_SameServiceAndHostAroundTheEvent(t *testing.T) {
	var events []ingest.Event
	for i := -12; i <= 12; i++ {
		events = append(events, ctxEvent(time.Duration(i)*time.Second, "worker", "dokku-02", "w"+strconv.Itoa(i)))
	}
	// Other streams, interleaved, must not show up.
	events = append(events,
		ctxEvent(500*time.Millisecond, "api", "dokku-02", "other-service"),
		ctxEvent(700*time.Millisecond, "worker", "dokku-01", "other-host"),
		ctxEvent(900*time.Millisecond, "Worker", "dokku-02", "other-case"),
	)
	h := newContextServer(t, events)

	code, body := getContext(t, h, eventURL(t, h, events[12])) // w0
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, body)
	}
	before, original, after := sections(t, body)
	if got := strings.Join(original, ","); got != "w0" {
		t.Errorf("original %q, want w0", got)
	}
	if got := strings.Join(before, ","); got != "w-10,w-9,w-8,w-7,w-6,w-5,w-4,w-3,w-2,w-1" {
		t.Errorf("before %q", got)
	}
	if got := strings.Join(after, ","); got != "w1,w2,w3,w4,w5,w6,w7,w8,w9,w10" {
		t.Errorf("after %q", got)
	}
	for _, other := range []string{"other-service", "other-host", "other-case"} {
		if strings.Contains(body, other) {
			t.Errorf("body contains %s", other)
		}
	}
	if !strings.Contains(body, `data-vic-title="Context · worker · dokku-02"`) {
		t.Errorf("missing drawer title")
	}
	if !strings.Contains(body, "Context: 10 before and after") {
		t.Errorf("missing banner summary")
	}
	if !strings.Contains(body, `data-ts="2026-05-12T14:00:00Z"`) {
		t.Errorf("banner time is not a data-ts time")
	}
	if !strings.Contains(body, "n=20") {
		t.Errorf("Show more around should ask for n=20")
	}
}

func TestViewContext_ShowMoreAndWindow(t *testing.T) {
	events := []ingest.Event{
		ctxEvent(-20*time.Minute, "worker", "h", "outside-before"),
		ctxEvent(-14*time.Minute, "worker", "h", "inside-before"),
		ctxEvent(0, "worker", "h", "chosen"),
		ctxEvent(14*time.Minute, "worker", "h", "inside-after"),
		ctxEvent(20*time.Minute, "worker", "h", "outside-after"),
	}
	h := newContextServer(t, events)
	code, body := getContext(t, h, eventURL(t, h, events[2])+"&n=30")
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, body)
	}
	before, original, after := sections(t, body)
	if strings.Join(before, ",") != "inside-before" || strings.Join(original, ",") != "chosen" || strings.Join(after, ",") != "inside-after" {
		t.Errorf("got %v %v %v, want the 15 minute window only", before, original, after)
	}
	if !strings.Contains(body, "Context: 1 before and 1 after") {
		t.Errorf("short sides should show both counts")
	}
	if !strings.Contains(body, "n=40") {
		t.Errorf("Show more around should ask for n=40")
	}
}

func TestViewContext_HighlightsTheEventAmongTies(t *testing.T) {
	events := []ingest.Event{
		ctxEvent(0, "worker", "h", "tie-a"),
		ctxEvent(0, "worker", "h", "tie-b"),
		ctxEvent(0, "worker", "h", "tie-c"),
	}
	h := newContextServer(t, events)
	for _, ev := range events {
		_, body := getContext(t, h, eventURL(t, h, ev))
		before, original, after := sections(t, body)
		if strings.Join(original, ",") != ev.Message {
			t.Errorf("highlighted %v, want %s", original, ev.Message)
		}
		if len(before)+len(after) != 2 {
			t.Errorf("for %s: before %v after %v, want the other two ties", ev.Message, before, after)
		}
	}
}

func TestViewContext_MissingServiceOrHost(t *testing.T) {
	events := []ingest.Event{
		ctxEvent(-2*time.Second, "", "h", "no-service-before"),
		ctxEvent(-1*time.Second, "worker", "h", "has-service"),
		ctxEvent(0, "", "h", "no-service-chosen"),
		ctxEvent(1*time.Second, "", "", "no-either"),
		ctxEvent(2*time.Second, "", "", "no-either-after"),
	}
	h := newContextServer(t, events)

	u := eventURL(t, h, events[2])
	if strings.Contains(u, "service=") {
		t.Errorf("URL %s should leave out the missing service", u)
	}
	_, body := getContext(t, h, u)
	before, original, after := sections(t, body)
	if strings.Join(before, ",") != "no-service-before" || strings.Join(original, ",") != "no-service-chosen" || len(after) != 0 {
		t.Errorf("got %v %v %v", before, original, after)
	}
	if !strings.Contains(body, "Context · (no service) · h") {
		t.Errorf("missing placeholder title")
	}

	_, body = getContext(t, h, eventURL(t, h, events[3]))
	before, original, after = sections(t, body)
	if len(before) != 0 || strings.Join(original, ",") != "no-either" || strings.Join(after, ",") != "no-either-after" {
		t.Errorf("got %v %v %v", before, original, after)
	}
}

func TestViewContext_EventGone(t *testing.T) {
	events := []ingest.Event{
		ctxEvent(-time.Second, "worker", "h", "before"),
		ctxEvent(time.Second, "worker", "h", "after"),
	}
	h := newContextServer(t, events)
	gone := ctxEvent(0, "worker", "h", "gone")
	_, body := getContext(t, h, eventURL(t, h, gone))
	before, original, after := sections(t, body)
	if len(original) != 0 || strings.Join(before, ",") != "before" || strings.Join(after, ",") != "after" {
		t.Errorf("got %v %v %v", before, original, after)
	}
	if !strings.Contains(body, "was not found") {
		t.Errorf("missing not-found note")
	}
}

func TestViewContext_BadRequests(t *testing.T) {
	h := newContextServer(t, nil)
	for _, target := range []string{
		"/ui/context",
		"/ui/context?ts=yesterday",
		"/ui/context?ts=" + url.QueryEscape(contextBase.Format(time.RFC3339Nano)) + "&n=0",
		"/ui/context?ts=" + url.QueryEscape(contextBase.Format(time.RFC3339Nano)) + "&n=x",
	} {
		if code, _ := getContext(t, h, target); code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", target, code)
		}
	}
	_, body := getContext(t, h, "/ui/context?ts="+url.QueryEscape(contextBase.Format(time.RFC3339Nano))+"&n=500&service=a&host=b")
	if !strings.Contains(body, "No events from this service and host") {
		t.Errorf("missing empty state")
	}
	if strings.Contains(body, "Show more around") {
		t.Errorf("n is capped at 100, so there should be no Show more")
	}
}

func TestViewContext_RowButtonAndDrawerRender(t *testing.T) {
	ev := toEventView(query.ResultEvent{Timestamp: contextBase, Source: "default", Raw: "{}"})
	s, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	row, err := s.tmpl.render("fragments/result_row.html", ev)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(row), `data-vic-url="/ui/context?ts=`) {
		t.Errorf("row is missing the View in context button: %s", row)
	}
	r := chi.NewRouter()
	s.Register(r)
	for path, want := range map[string]bool{"/": true, "/tail": false, "/admin": false} {
		_, body := getContext(t, r, path)
		if got := strings.Contains(body, `id="vic-drawer"`); got != want {
			t.Errorf("%s: drawer present = %v, want %v", path, got, want)
		}
	}
}
