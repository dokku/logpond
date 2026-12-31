package ui

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// largeEvent is a context event with a long message, raw line and
// attribute.
func largeEvent(offset time.Duration, message string) ingest.Event {
	ev := ctxEvent(offset, "api", "h1", message)
	ev.Rest = `{"msg":"` + message + `","pad":"` + strings.Repeat("r", 6000) + `"}`
	ev.Attributes = map[string]any{"stack": "line one\nline two", "user_id": 42}
	return ev
}

func uiSearch142(t *testing.T, h http.Handler) string {
	t.Helper()
	form := url.Values{
		"time_preset": {"custom"},
		"from":        {contextBase.Format(time.RFC3339)},
		"to":          {contextBase.Add(time.Hour).Format(time.RFC3339)},
	}
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ui/query", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("search: %d %s", rr.Code, rr.Body)
	}
	return rr.Body.String()
}

var detailURLRe = regexp.MustCompile(`hx-get="(/ui/event/[^"]+)"`)

// A Search page's rows hold the start of message and the event's id,
// not its raw line or attributes; a cut row shows its size. The detail
// loads from /ui/event/{id} with the whole event and its actions.
func TestEventDetail_LazyRows(t *testing.T) {
	long := strings.Repeat("word ", 2000) // 10,000 bytes
	h := newContextServer(t, []ingest.Event{largeEvent(time.Minute, long), ctxEvent(2*time.Minute, "api", "h1", "small")})
	page := uiSearch142(t, h)
	for _, absent := range []string{"rrrrrrrrrr", "line two", "user_id", `class="raw"`, "Copy raw JSON"} {
		if strings.Contains(page, absent) {
			t.Errorf("page holds %q, which the detail loads", absent)
		}
	}
	if !regexp.MustCompile(`<span class="lp142-size" title="[^"]*9.8 KB">9.8 KB</span>`).MatchString(page) {
		t.Errorf("page lacks the cut row's size tag")
	}
	if n := strings.Count(page, "lp142-size"); n != 1 {
		t.Errorf("%d size tags, want only the long row's", n)
	}
	if len(page) > 8000 {
		t.Errorf("page is %d bytes", len(page))
	}
	urls := detailURLRe.FindAllStringSubmatch(page, -1)
	if len(urls) != 2 {
		t.Fatalf("%d detail URLs", len(urls))
	}
	// Rows are newest first: the long event is the second.
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, html.UnescapeString(urls[1][1]), nil))
	body := rr.Body.String()
	if rr.Code != http.StatusOK || rr.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatalf("detail: %d %v", rr.Code, rr.Header())
	}
	for _, want := range []string{
		strings.TrimSpace(long), strings.Repeat("r", 6000), "line two", "user_id",
		"Show all 9.8 KB", "Show all 15.6 KB", "Copy raw JSON", "Open raw",
		`href="/api/events/ev1.`, "?part=raw", `&amp;id=ev1.`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("detail lacks %q", want)
		}
	}
}

// A detail whose event is gone, archived or busy shows a notice in the
// event's place, always with 200 so it swaps in; busy has a Retry that
// re-issues the request.
func TestEventDetail_Notices(t *testing.T) {
	h := newContextServer(t, []ingest.Event{ctxEvent(time.Minute, "api", "h1", "m")})
	page := uiSearch142(t, h)
	u := html.UnescapeString(detailURLRe.FindStringSubmatch(page)[1])

	get := func(target string) (int, string) {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, target, nil))
		return rr.Code, rr.Body.String()
	}
	// Every answer is a 200 notice, so the row swaps it in.
	if code, body := get("/ui/event/nope"); code != http.StatusOK || !strings.Contains(body, "This event&#39;s link is not valid.") || strings.Contains(body, "Retry") {
		t.Errorf("bad id: %d %s", code, body)
	}
	if code, body := get(u); code != http.StatusOK || !strings.Contains(body, `<p class="row-message">m</p>`) {
		t.Errorf("found: %d %s", code, body)
	}

	s, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	render := func(v eventDetailView) string {
		t.Helper()
		b, err := s.tmpl.render("fragments/event_detail.html", v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	if b := render(eventDetailView{Notice: "gone", Message: "This event is no longer stored."}); !strings.Contains(b, "no longer stored") || strings.Contains(b, "Retry") {
		t.Errorf("gone: %s", b)
	}
	b := render(eventDetailView{Notice: "busy", Message: "Searches are busy", RetryURL: "/ui/event/ev1.x"})
	if !strings.Contains(b, `data-url="/ui/event/ev1.x"`) || !strings.Contains(b, "htmx.ajax") || !strings.Contains(b, "Retry") {
		t.Errorf("busy: %s", b)
	}
	banner := &rehydrateBannerView{State: rehydrateStateOffer, Headline: "Today 13:00-14:00 is not in local storage.", Span: "1h", Size: "~1 GB"}
	viewer := render(eventDetailView{Notice: "archived", Message: "This event's hour is archived.", Rehydrate: banner})
	if !strings.Contains(viewer, "Ask an admin to rehydrate this range.") || strings.Contains(viewer, "Rehydrate 1h") {
		t.Errorf("viewer archived: %s", viewer)
	}
	admin := render(eventDetailView{Notice: "archived", Message: "This event's hour is archived.", Rehydrate: banner, IsAdmin: true})
	if !strings.Contains(admin, "Rehydrate 1h") || strings.Contains(admin, "Ask an admin") {
		t.Errorf("admin archived: %s", admin)
	}
	unsupported := *banner
	unsupported.State = "unsupported"
	if b := render(eventDetailView{Notice: "archived", Message: "x", Rehydrate: &unsupported}); !strings.Contains(b, "can't retrieve segments") {
		t.Errorf("unsupported: %s", b)
	}
	if b := render(eventDetailView{Found: true, Matches: 2, Event: toEventView(query.ResultEvent{Timestamp: contextBase, Source: "default"})}); !strings.Contains(b, "2 events match this link; showing the first.") {
		t.Errorf("matches: %s", b)
	}
}

// View in context highlights the chosen event by where its id resolves
// to: a link made while its hour was open still marks it once the hour
// is sealed, among events sharing its timestamp, and the drawer's rows
// load their details lazily too.
func TestViewContext_HighlightAcrossSeal(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := contextBase.Add(30 * time.Minute)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	events := []ingest.Event{ctxEvent(time.Minute, "w", "h", "tie-a"), ctxEvent(time.Minute, "w", "h", "tie-b"), ctxEvent(time.Minute, "w", "h", "tie-c")}
	if err := mgr.Flush(ctx, events); err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(cat, mgr, nil)
	t.Cleanup(exec.Close)
	s, err := New(Options{Executor: exec, MaxTimeRange: 86400})
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	s.Register(r)
	h := &contextHandler{Handler: r, exec: exec}
	link := eventURL(t, h, events[1])
	if !strings.Contains(link, "id=ev1.") {
		t.Fatalf("link %s has no id", link)
	}
	check := func(when string) {
		t.Helper()
		_, body := getContext(t, h, link)
		_, original, _ := sections(t, body)
		if strings.Join(original, ",") != "tie-b" {
			t.Errorf("%s: highlighted %v, want tie-b", when, original)
		}
		if !strings.Contains(body, `hx-get="/ui/event/ev1.`) {
			t.Errorf("%s: the drawer's rows are not lazy", when)
		}
	}
	check("open")
	clock = contextBase.Add(65 * time.Minute)
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	check("sealed")
	// A link from before ids opens with nothing marked.
	_, body := getContext(t, h, "/ui/context?ts="+url.QueryEscape(events[1].Timestamp.Format(time.RFC3339Nano))+"&key=abc&service=w&host=h")
	if _, original, _ := sections(t, body); len(original) != 0 {
		t.Errorf("legacy key link marked %v", original)
	}
}

// A lookup that can succeed later is a busy notice with Retry; an
// unknown failure says only that the event could not be read, never the
// error's text, which can name files under the data directory.
func TestEventDetail_NoticeFor(t *testing.T) {
	for _, c := range []struct {
		err          error
		notice, text string
	}{
		{query.ErrInvalidEventID, "invalid", "not valid"},
		{query.ErrEventNotFound, "gone", "no longer stored"},
		{fmt.Errorf("x: %w", query.ErrSealedReadsBusy), "busy", "Searches are busy"},
		{fmt.Errorf("segment 202605121300 is sealing: %w", query.ErrSegmentSealing), "busy", "being sealed"},
		{fmt.Errorf("segment 202605121300: %w", diskspace.ErrSegmentUnavailable), "busy", "disk is full"},
		{fmt.Errorf("x: %w", segments.ErrSegmentReopening), "busy", "being reopened"},
		{errors.New("fetching sealed rows: /data/segments/sealed/segment-202605121300.parquet: boom"), "error", "The event could not be read."},
	} {
		notice, msg := eventNotice(c.err)
		if notice != c.notice || !strings.Contains(msg, c.text) || strings.Contains(msg, "parquet") {
			t.Errorf("%v: %s %q, want %s with %q", c.err, notice, msg, c.notice, c.text)
		}
	}
}

// A row's detail request that fails (a non-2xx answer, or none) shows a
// notice with Retry, and the row is not marked loaded until one works.
func TestEventDetail_RowRetriesFailedRequest(t *testing.T) {
	h := newContextServer(t, []ingest.Event{largeEvent(time.Minute, strings.Repeat("m", 5000))})
	page := uiSearch142(t, h)
	for _, want := range []string{
		`x-on:htmx:after-request.self="loading = false; if ($event.detail.successful) { loaded = true } else {`,
		`$el.replaceChildren($refs.failed.content.cloneNode(true))`,
		`<template x-ref="failed">`,
		`<span class="lp142-notice-msg" x-text="failed"></span>`,
		`x-on:click="loading = true; htmx.trigger($refs.detail, 'lp-open')">Retry</button>`,
		`if (open && !loaded && !loading)`,
	} {
		if !strings.Contains(page, want) {
			t.Errorf("row lacks %s", want)
		}
	}
}
