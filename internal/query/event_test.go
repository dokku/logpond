package query_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// eventHour is the 13:00 hour the event tests write to.
var eventHour = query.Request{
	From:         time.Date(2026, 5, 12, 13, 0, 0, 0, time.UTC),
	To:           time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
	MaxTimeRange: 24 * time.Hour,
	Sort:         []query.SortKey{{Field: "timestamp", Order: "asc"}},
}

// bigEvent is an event at 13:30 plus offset, with a long message, raw
// and attribute.
func bigEvent(t *testing.T, offset time.Duration, message, raw string) ingest.Event {
	t.Helper()
	ev := mkEvent(t, "2026-05-12T13:30:00Z", "api", "info", message, map[string]any{"stack": strings.Repeat("s", 9000), "n": 7})
	ev.Timestamp = ev.Timestamp.Add(offset)
	ev.Rest = raw
	return ev
}

func runPage(t *testing.T, exec *query.Executor, form query.Form, limit int64) []query.ResultEvent {
	t.Helper()
	req := eventHour
	req.Form, req.DisplayLimit = form, limit
	resp, err := exec.Run(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return resp.Events
}

// sealHour seals the 13:00 segment.
func sealHour(t *testing.T, mgr interface {
	SealOnce(context.Context) ([]string, error)
}, advance func(time.Time)) {
	t.Helper()
	advance(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// A sealed page's rows carry place ids that read back the whole event,
// whatever form and display limit the page used; the page's bodies are
// cut to the limit with their full lengths, and the UI form reads no
// raw or attributes.
func TestEvent_SealedPlaceIDs(t *testing.T) {
	ctx := context.Background()
	exec, mgr, _, advance := newFixture(t)
	advance(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	long := strings.Repeat("é", 3000) // 6,000 bytes
	if err := mgr.Flush(ctx, []ingest.Event{
		bigEvent(t, 0, long, `{"msg":"`+strings.Repeat("x", 5000)+`"}`),
		bigEvent(t, time.Second, "short", `{"msg":"short"}`),
	}); err != nil {
		t.Fatal(err)
	}
	sealHour(t, mgr, advance)

	ui := runPage(t, exec, query.FormUI, 300)
	api := runPage(t, exec, query.FormAPI, 4096)
	full := runPage(t, exec, query.FormFull, 0)
	if len(ui) != 2 || len(api) != 2 || len(full) != 2 {
		t.Fatalf("pages: %d %d %d events, want 2 each", len(ui), len(api), len(full))
	}
	for i := range ui {
		if ui[i].ID == "" || ui[i].ID != api[i].ID || ui[i].ID != full[i].ID {
			t.Errorf("event %d: ids differ by form: %q %q %q", i, ui[i].ID, api[i].ID, full[i].ID)
		}
	}
	if got := ui[0]; len(got.Message.String) > 300 || got.Cut.Message != 6000 || got.MessageBytes != 6000 ||
		got.Raw != "" || got.Attributes != "" || got.RawBytes != 0 {
		t.Errorf("UI row: %d message bytes, cut %+v, %d raw bytes, attributes %q", len(got.Message.String), got.Cut, len(got.Raw), got.Attributes)
	}
	if got := api[0]; len(got.Message.String) > 4096 || len(got.Raw) > 4096 || got.Cut.Raw != 5010 || got.Attributes == "" {
		t.Errorf("API row: %d message, %d raw bytes, cut %+v", len(got.Message.String), len(got.Raw), got.Cut)
	}
	if got := api[1]; got.Cut.Any() || got.Message.String != "short" {
		t.Errorf("short API row was cut: %+v", got.Cut)
	}

	res, err := exec.Event(ctx, ui[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if res.Matches != 1 || res.Event.Message.String != long || !strings.Contains(res.Event.Attributes, strings.Repeat("s", 9000)) ||
		len(res.Event.Raw) != 5010 || res.Event.ID != ui[0].ID {
		t.Errorf("Event: matches %d, %d message bytes, %d raw bytes, id %q", res.Matches, len(res.Event.Message.String), len(res.Event.Raw), res.Event.ID)
	}
}

// An open segment's rows carry time ids. Two events alike in every
// column but raw keep their own ids across the seal, and an id minted
// while open reads its event both before and after it.
func TestEvent_OpenTimeIDsAcrossSeal(t *testing.T) {
	ctx := context.Background()
	exec, mgr, _, advance := newFixture(t)
	advance(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	a := bigEvent(t, 0, "same", `{"msg":"same","request_id":"a"}`)
	b := bigEvent(t, 0, "same", `{"msg":"same","request_id":"b"}`)
	if err := mgr.Flush(ctx, []ingest.Event{a, b}); err != nil {
		t.Fatal(err)
	}
	page := runPage(t, exec, query.FormUI, 300)
	if len(page) != 2 || page[0].ID == page[1].ID {
		t.Fatalf("open page: %d events, ids %v", len(page), ids(page))
	}
	check := func(when string) {
		t.Helper()
		for _, ev := range page {
			res, err := exec.Event(ctx, ev.ID)
			if err != nil {
				t.Fatalf("%s: %v", when, err)
			}
			if res.Matches != 1 || !strings.HasPrefix(res.Event.Raw, `{"msg":"same","request_id"`) {
				t.Errorf("%s: matches %d, raw %q", when, res.Matches, res.Event.Raw)
			}
		}
		r0, _ := exec.Event(ctx, page[0].ID)
		r1, _ := exec.Event(ctx, page[1].ID)
		if r0.Event.Raw == r1.Event.Raw {
			t.Errorf("%s: both ids read %q", when, r0.Event.Raw)
		}
	}
	check("open")
	sealHour(t, mgr, advance)
	check("sealed")
}

// Events whose raw lines are identical fit the same time id: the
// lookup returns the first and says how many fit.
func TestEvent_DuplicatesReportMatches(t *testing.T) {
	ctx := context.Background()
	exec, mgr, _, advance := newFixture(t)
	advance(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	ev := bigEvent(t, 0, "dup", `{"msg":"dup"}`)
	if err := mgr.Flush(ctx, []ingest.Event{ev, ev}); err != nil {
		t.Fatal(err)
	}
	page := runPage(t, exec, query.FormAPI, 4096)
	sealHour(t, mgr, advance)
	res, err := exec.Event(ctx, page[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if res.Matches != 2 || res.Event.Message.String != "dup" {
		t.Errorf("matches %d, message %q", res.Matches, res.Event.Message.String)
	}
}

// A place id whose segment's file is gone from the disk but archived
// answers archived at once, with the segment and its time range; one
// whose segment is gone answers not found; a malformed one is invalid.
func TestEvent_ArchivedNotFoundInvalid(t *testing.T) {
	ctx := context.Background()
	exec, mgr, cat, advance := newFixture(t)
	advance(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	if err := mgr.Flush(ctx, []ingest.Event{bigEvent(t, 0, "m", `{}`)}); err != nil {
		t.Fatal(err)
	}
	sealHour(t, mgr, advance)
	page := runPage(t, exec, query.FormUI, 300)
	if len(page) != 1 {
		t.Fatalf("%d events", len(page))
	}
	id := page[0].ID
	if err := cat.ClearLocalFile(ctx, page[0].SegmentID, catalog.StateArchived); err != nil {
		t.Fatal(err)
	}
	_, err := exec.Event(ctx, id)
	var ae *query.ArchivedError
	if !errors.As(err, &ae) || len(ae.Segments) != 1 || ae.Segments[0] != page[0].SegmentID || ae.Uncertain ||
		ae.From.IsZero() || ae.To.Before(ae.From) {
		t.Fatalf("archived: %v (%+v)", err, ae)
	}

	if err := cat.DeleteSegment(ctx, page[0].SegmentID); err != nil {
		t.Fatal(err)
	}
	if _, err := exec.Event(ctx, id); !errors.Is(err, query.ErrEventNotFound) {
		t.Errorf("deleted: %v, want not found", err)
	}
	for _, bad := range []string{"", "ev1.", "ev2.AAAA", "ev1.!!", id + "A", strings.TrimSuffix(id, id[len(id)-2:])} {
		if _, err := exec.Event(ctx, bad); !errors.Is(err, query.ErrInvalidEventID) {
			t.Errorf("Event(%q) = %v, want invalid", bad, err)
		}
	}
}

// A place id still reads its event after a rehydrate restores the
// same file at another path.
func TestEvent_PlaceIDAfterRehydrate(t *testing.T) {
	ctx := context.Background()
	exec, mgr, cat, advance := newFixture(t)
	advance(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	if err := mgr.Flush(ctx, []ingest.Event{bigEvent(t, 0, "m", `{"a":1}`)}); err != nil {
		t.Fatal(err)
	}
	sealHour(t, mgr, advance)
	page := runPage(t, exec, query.FormUI, 300)
	seg, err := cat.GetSegment(ctx, page[0].SegmentID)
	if err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(t.TempDir(), "rehydrated.parquet")
	copyTo(t, seg.LocalPath.String, moved)
	if err := cat.MarkSegmentRehydrated(ctx, seg.ID, catalog.RehydrateUpdate{LocalPath: moved, ParquetSHA256: seg.ParquetSHA256.String}); err != nil {
		t.Fatal(err)
	}
	forms := recordForms(t)
	res, err := exec.Event(ctx, page[0].ID)
	if err != nil || res.Event.Raw != `{"a":1}` {
		t.Fatalf("after rehydrate: %v, raw %q", err, res.Event.Raw)
	}
	if got := strings.Join(*forms, ","); got != "fetch" {
		t.Errorf("statements %s, want the one fetch by place", got)
	}
}

// The same rows sealed by another DuckDB make another file, so its place
// ids differ (#449). One from the file before still finds its event, by
// time and content.
func TestEvent_PlaceIDOfAnotherFile(t *testing.T) {
	ctx := context.Background()
	exec, mgr, cat, advance := newFixture(t)
	advance(time.Date(2026, 5, 12, 13, 30, 0, 0, time.UTC))
	if err := mgr.Flush(ctx, []ingest.Event{bigEvent(t, 0, "m", `{"a":1}`), bigEvent(t, 0, "n", `{"a":2}`)}); err != nil {
		t.Fatal(err)
	}
	sealHour(t, mgr, advance)
	before := runPage(t, exec, query.FormUI, 300)
	seg, err := cat.GetSegment(ctx, before[0].SegmentID)
	if err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(t.TempDir(), "other.parquet")
	db, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	// In the other order, as rows of one time may come out.
	if _, err := db.DB().ExecContext(ctx, "COPY (SELECT * EXCLUDE file_row_number FROM read_parquet('"+seg.LocalPath.String+"', file_row_number = true) ORDER BY file_row_number DESC) TO '"+other+"' (FORMAT parquet)"); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(other)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	if err := cat.MarkSegmentRehydrated(ctx, seg.ID, catalog.RehydrateUpdate{LocalPath: other, ParquetSHA256: hex.EncodeToString(sum[:])}); err != nil {
		t.Fatal(err)
	}
	after := ids(runPage(t, exec, query.FormUI, 300))
	for _, ev := range before {
		if slices.Contains(after, ev.ID) {
			t.Errorf("id of %q unchanged; the file is meant to be another", ev.Message.String)
		}
		res, err := exec.Event(ctx, ev.ID)
		if err != nil || res.Event.Message != ev.Message || res.Event.Raw == "" || res.Matches != 1 {
			t.Errorf("%q: %v, message %q, raw %q, %d matches", ev.Message.String, err, res.Event.Message.String, res.Event.Raw, res.Matches)
		}
	}
}

// recordForms collects the forms of the sealed statements run from now
// on.
func recordForms(t *testing.T) *[]string {
	t.Helper()
	var forms []string
	t.Cleanup(query.SetSealedStmtHookForTest(func(r query.StmtRecord) error {
		forms = append(forms, r.Form)
		return nil
	}))
	return &forms
}

func ids(evs []query.ResultEvent) []string {
	out := make([]string, len(evs))
	for i, ev := range evs {
		out[i] = ev.ID
	}
	return out
}

func copyTo(t *testing.T, from, to string) {
	t.Helper()
	in, err := os.Open(from)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

// An open hour the manager answers not open for (a sealing hour whose
// reader cannot open, or one closed under its lease) answers
// ErrSegmentSealing at once, with no wait (#209), so the caller can ask
// again, rather than that the event is gone; once it reads again the
// same id reads its event. One unreadable while the disk is full
// answers its own error. A sealing hour read through its seal is
// TestSealing209_ReadsDuringTheSeal.
func TestEvent_SealingUnreadable(t *testing.T) {
	ctx := context.Background()
	fx := newHourFixture(t, 0)
	fx.write(t, 13, 3, "h", map[string]any{})
	src := newSealingSource(fx.mgr)
	exec := query.NewExecutor(fx.cat, src, nil)
	t.Cleanup(exec.Close)
	req := snapshotRange
	req.Form, req.DisplayLimit, req.Limit = query.FormUI, 300, 10
	resp, err := exec.Run(ctx, req)
	if err != nil || len(resp.Events) != 3 {
		t.Fatalf("page: %v, %d events", err, len(resp.Events))
	}
	id := resp.Events[0].ID

	src.set(src.sealing, "202605121300")
	start := time.Now()
	if _, err := exec.Event(ctx, id); !errors.Is(err, query.ErrSegmentSealing) {
		t.Fatalf("Event during a long seal: %v, want ErrSegmentSealing", err)
	}
	if waited := time.Since(start); waited >= time.Second {
		t.Errorf("answered after %s, want no handoff wait", waited)
	}
	src.mu.Lock()
	delete(src.sealing, "202605121300")
	src.mu.Unlock()
	if res, err := exec.Event(ctx, id); err != nil || res.Event.Message.String != resp.Events[0].Message.String {
		t.Fatalf("Event after the seal: %v, %q", err, res.Event.Message.String)
	}

	src.set(src.unavailable, "202605121300")
	if _, err := exec.Event(ctx, id); !errors.Is(err, diskspace.ErrSegmentUnavailable) {
		t.Fatalf("Event with the disk full: %v, want ErrSegmentUnavailable", err)
	}
}

// scriptedSource answers "not open" on the open-segment reads its
// script names, counted from 1, and forwards the rest.
type scriptedSource struct {
	*sealingSource
	notOpenOn map[int]bool
	calls     int
}

func (s *scriptedSource) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	s.mu.Lock()
	s.calls++
	skip := s.notOpenOn[s.calls]
	s.mu.Unlock()
	if skip {
		return nil, false, nil
	}
	return s.sealingSource.QueryActive(ctx, id, sqlText, args...)
}

// A lookup by time whose fit is gone when its second step reads it
// starts over once.
func TestEvent_TimeLookupRetriesOnce(t *testing.T) {
	ctx := context.Background()
	fx := newHourFixture(t, 0)
	fx.write(t, 13, 3, "h", map[string]any{})
	src := &scriptedSource{sealingSource: newSealingSource(fx.mgr)}
	exec := query.NewExecutor(fx.cat, src, nil)
	t.Cleanup(exec.Close)
	req := snapshotRange
	req.Form, req.DisplayLimit, req.Limit = query.FormUI, 300, 10
	resp, err := exec.Run(ctx, req)
	if err != nil || len(resp.Events) != 3 {
		t.Fatalf("page: %v, %d events", err, len(resp.Events))
	}
	// Reads: the hint (not open), the candidates, their fetch (not
	// open), then again the candidates and their fetch.
	src.mu.Lock()
	src.calls, src.notOpenOn = 0, map[int]bool{1: true, 3: true}
	src.mu.Unlock()
	res, err := exec.Event(ctx, resp.Events[0].ID)
	if err != nil || res.Event.Message.String != resp.Events[0].Message.String {
		t.Fatalf("Event: %v, %q", err, res.Event.Message.String)
	}
	if src.calls != 5 {
		t.Errorf("%d open-segment reads, want 5", src.calls)
	}
}

// Every page path reads the fetch form the request asked for: a search
// with facets (fold), the same terms again (match cache), a body
// filter and an attribute filter, on a sealed hour and an open one.
// The UI form's rows carry an id and no raw or attributes, and the
// full form's carry both, so a path that read its rows outside the
// request's context would fail here.
func TestEvent_FetchFormOnEveryPagePath(t *testing.T) {
	e := newSealedEnv(t)
	e.tiedHour(10, 40)
	e.tiedOpen(40)
	forms := recordForms(t)
	cases := []struct {
		name, q string
		facets  bool
		want    string // a statement form the case must run on the sealed hour
	}{
		{"fold", "needle", true, "fold"},
		{"match cache", "needle", false, ""},
		{"body filter", "message:*0001*", false, ""},
		{"attribute filter", "attributes.k:v1", false, ""},
	}
	for _, from := range []int{10, 12} {
		for _, c := range cases {
			for _, form := range []query.Form{query.FormUI, query.FormFull} {
				req := sealedReq(t, c.q, hm(from, 0), hm(from+1, 0))
				req.Form, req.DisplayLimit, req.Limit = form, 300, 10
				if c.facets {
					req.Facets = foldFacets
				}
				*forms = nil
				resp, err := e.exec.Run(e.ctx, req)
				if err != nil {
					t.Fatalf("%s at %d:00: %v", c.name, from, err)
				}
				if len(resp.Events) == 0 {
					t.Fatalf("%s at %d:00: no rows", c.name, from)
				}
				seq := strings.Join(*forms, ",")
				if from == 10 && c.want != "" && form == query.FormUI && !strings.Contains(seq, c.want) {
					t.Errorf("%s: statements %q, want a %s", c.name, seq, c.want)
				}
				for _, ev := range resp.Events {
					whole := ev.Raw != "" && ev.Attributes != ""
					if ev.ID == "" || (form == query.FormUI && (ev.Raw != "" || ev.Attributes != "")) || (form == query.FormFull && !whole) {
						t.Errorf("%s at %d:00, form %v (%s): id %q, raw %q, attributes %q", c.name, from, form, seq, ev.ID, ev.Raw, ev.Attributes)
						break
					}
				}
			}
		}
	}
}
