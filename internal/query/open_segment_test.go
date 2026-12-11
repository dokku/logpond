package query_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// sealingSource answers the segments marked sealing as no longer open,
// the way the segment manager answers one whose seal has started, makes
// the ones marked unavailable unreadable while the disk is full, and
// counts each segment's keys queries.
type sealingSource struct {
	next *segments.Manager

	mu          sync.Mutex
	sealing     map[string]bool
	unavailable map[string]bool
	// gone segments are not held by the manager at all: not open and no
	// bounds, as one whose recovery waits for disk space (#230).
	gone       map[string]bool
	keyQueries map[string]int
	// notOpen, when set, runs before a sealing or gone segment answers
	// not open.
	notOpen func(id string)
}

func newSealingSource(next *segments.Manager) *sealingSource {
	return &sealingSource{next: next, sealing: map[string]bool{}, unavailable: map[string]bool{}, gone: map[string]bool{}, keyQueries: map[string]int{}}
}

func (s *sealingSource) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	s.mu.Lock()
	sealing, unavailable, gone, notOpen := s.sealing[id], s.unavailable[id], s.gone[id], s.notOpen
	if strings.Contains(sqlText, "FROM "+duckdb.KeyedEventsView) {
		s.keyQueries[id]++
	}
	s.mu.Unlock()
	if unavailable {
		return nil, true, fmt.Errorf("querying active segment %s: %w", id, diskspace.ErrSegmentUnavailable)
	}
	if sealing || gone {
		if notOpen != nil {
			notOpen(id)
		}
		return nil, false, nil
	}
	return s.next.QueryActive(ctx, id, sqlText, args...)
}

// ActiveBounds forwards to the manager, so segments are selected as in
// production (#210).
func (s *sealingSource) ActiveBounds(id string) (time.Time, time.Time, bool) {
	s.mu.Lock()
	gone := s.gone[id]
	s.mu.Unlock()
	if gone {
		return time.Time{}, time.Time{}, false
	}
	return s.next.ActiveBounds(id)
}

func (s *sealingSource) set(m map[string]bool, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m[id] = true
}

func (s *sealingSource) keys(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keyQueries[id]
}

// hourFixture is a manager whose clock the test moves, with one window
// an hour.
type hourFixture struct {
	cat   *catalog.Catalog
	mgr   *segments.Manager
	clock time.Time
}

func newHourFixture(t *testing.T, checkpointBytes int64) *hourFixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	fx := &hourFixture{cat: cat, clock: time.Date(2026, 5, 12, 13, 5, 0, 0, time.UTC)}
	fx.mgr, err = segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return fx.clock }, CheckpointBytes: checkpointBytes,
		EventSize: 2048, MaxThreads: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fx.mgr.Close() })
	return fx
}

// write writes n events named prefix-0 ... into the hour starting at
// hour, a second apart from minute 10, with attrs on each.
func (fx *hourFixture) write(t *testing.T, hour, n int, prefix string, attrs map[string]any) {
	t.Helper()
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{
			Timestamp:  time.Date(2026, 5, 12, hour, 10, i, 0, time.UTC),
			Source:     "default",
			Message:    fmt.Sprintf("%s-%d", prefix, i),
			Attributes: attrs,
			Raw:        strings.Repeat("r", 2000),
		}
	}
	if err := fx.mgr.Flush(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
}

var snapshotRange = query.Request{
	From: time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 17, 0, 0, 0, time.UTC),
	MaxTimeRange: 24 * time.Hour, Limit: query.ExportMaxRows,
}

// stream exports req and returns the messages, by prefix.
func stream(t *testing.T, exec *query.Executor, req query.Request, cols query.StreamColumns, each func(query.ResultEvent)) (map[string]int, error) {
	t.Helper()
	x, err := exec.PrepareExport(context.Background(), req)
	if err != nil {
		return nil, err
	}
	defer x.Close()
	return streamPrepared(t, x, cols, each)
}

// streamPrepared is stream for an export already prepared, which the
// CSV export's two passes share.
func streamPrepared(t *testing.T, x *query.Export, cols query.StreamColumns, each func(query.ResultEvent)) (map[string]int, error) {
	t.Helper()
	got := map[string]int{}
	_, err := x.Stream(context.Background(), cols, func(ev query.ResultEvent) error {
		if cols == query.StreamAll {
			prefix, _, _ := strings.Cut(ev.Message.String, "-")
			got[prefix]++
		} else {
			got[ev.Attributes]++
		}
		if each != nil {
			each(ev)
		}
		return nil
	})
	return got, err
}

// An export reads the rows written before it started, and no later
// ones, across open segments, with one keys query a segment however
// many fetches its rows take (#217).
func TestStream_SnapshotOfOpenSegments(t *testing.T) {
	defer query.SetActiveExportPageForTest(7)()
	fx := newHourFixture(t, 0)
	fx.write(t, 13, 40, "old13", map[string]any{})
	fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	fx.write(t, 14, 30, "old14", map[string]any{})
	src := newSealingSource(fx.mgr)
	exec := query.NewExecutor(fx.cat, src, nil)

	req := snapshotRange
	req.Sort = []query.SortKey{{Field: "timestamp", Order: "asc"}}
	var order []time.Time
	written := false
	got, err := stream(t, exec, req, query.StreamAll, func(ev query.ResultEvent) {
		order = append(order, ev.Timestamp)
		if !written {
			// The 13:00 segment is read first; these rows arrive before
			// the export reaches the 14:00 one.
			written = true
			fx.write(t, 14, 20, "new14", map[string]any{})
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "map[old13:40 old14:30]" {
		t.Errorf("exported %v, want the 70 rows written before the export", got)
	}
	if !slices.IsSortedFunc(order, func(a, b time.Time) int { return a.Compare(b) }) {
		t.Error("rows out of ascending order")
	}
	for _, id := range []string{"202605121300", "202605121400"} {
		if n := src.keys(id); n != 1 {
			t.Errorf("segment %s: %d keys queries, want 1", id, n)
		}
	}
}

// The CSV export's two passes share one snapshot (#217): rows written
// between them, with an attribute key the first pass never saw, are in
// neither; a segment that opens between them is not read; and one that
// starts sealing between them fails the second pass rather than leave
// its rows out.
func TestStream_PassesShareASnapshot(t *testing.T) {
	setup := func(t *testing.T) (*hourFixture, *sealingSource, *query.Export) {
		fx := newHourFixture(t, 0)
		fx.write(t, 13, 10, "old13", map[string]any{"k": "a"})
		fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
		fx.write(t, 14, 10, "old14", map[string]any{"k": "a"})
		src := newSealingSource(fx.mgr)
		x, err := query.NewExecutor(fx.cat, src, nil).PrepareExport(context.Background(), snapshotRange)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(x.Close)
		return fx, src, x
	}

	t.Run("rows and segments written between the passes", func(t *testing.T) {
		fx, _, x := setup(t)
		first, err := streamPrepared(t, x, query.StreamAttributes, nil)
		if err != nil {
			t.Fatal(err)
		}
		fx.write(t, 13, 5, "late13", map[string]any{"late_key": "x"})
		fx.write(t, 14, 5, "late14", map[string]any{"late_key": "x"})
		fx.clock = time.Date(2026, 5, 12, 15, 5, 0, 0, time.UTC)
		fx.write(t, 15, 5, "new15", map[string]any{"k": "a"})
		second, err := streamPrepared(t, x, query.StreamAll, nil)
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(first) != `map[{"k":"a"}:20]` {
			t.Errorf("first pass read %v", first)
		}
		if fmt.Sprint(second) != "map[old13:10 old14:10]" {
			t.Errorf("second pass read %v, want the rows the first pass read", second)
		}
	})

	t.Run("a segment that starts sealing between the passes", func(t *testing.T) {
		_, src, x := setup(t)
		if _, err := streamPrepared(t, x, query.StreamAttributes, nil); err != nil {
			t.Fatal(err)
		}
		src.set(src.sealing, "202605121300")
		_, err := streamPrepared(t, x, query.StreamAll, nil)
		if err == nil || !strings.Contains(err.Error(), "started sealing during the export") {
			t.Fatalf("second pass = %v, want the retry error", err)
		}
	})
}

// A segment already sealing when the export starts fails it with
// ErrSegmentSealing, to be retried once the seal ends, rather than
// leave its rows out without a word (#230). A search still leaves it
// out (#209).
func TestStream_SegmentSealingAtTheStartFails(t *testing.T) {
	fx := newHourFixture(t, 0)
	fx.write(t, 13, 10, "old13", map[string]any{})
	fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	fx.write(t, 14, 10, "old14", map[string]any{})
	src := newSealingSource(fx.mgr)
	src.set(src.sealing, "202605121300")
	exec := query.NewExecutor(fx.cat, src, nil)
	_, err := exec.PrepareExport(context.Background(), snapshotRange)
	if !errors.Is(err, query.ErrSegmentSealing) {
		t.Fatalf("PrepareExport = %v, want ErrSegmentSealing", err)
	}
	if exec.IsSegmentBusy("202605121400") || exec.IsSegmentBusy("202605121300") {
		t.Error("a failed PrepareExport left a segment held")
	}
}

// An open segment whose catalog row is active but which the segment
// manager does not hold (recovery waiting for disk space) is left out
// and named, as a search leaves it out, not answered as sealing; one
// whose row is gone (an empty segment's seal removes it) is left out
// (#230 review).
func TestStream_SegmentNotHeldIsSkipped(t *testing.T) {
	for _, tc := range []string{"not held", "row gone"} {
		t.Run(tc, func(t *testing.T) {
			fx := newHourFixture(t, 0)
			fx.write(t, 13, 10, "old13", map[string]any{})
			fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
			fx.write(t, 14, 10, "old14", map[string]any{})
			src := newSealingSource(fx.mgr)
			src.set(src.gone, "202605121300")
			if tc == "row gone" {
				src.notOpen = func(id string) {
					if err := fx.cat.DeleteSegment(context.Background(), id); err != nil {
						t.Error(err)
					}
				}
			}
			exec := query.NewExecutor(fx.cat, src, nil)
			x, err := exec.PrepareExport(context.Background(), snapshotRange)
			if err != nil {
				t.Fatalf("PrepareExport = %v", err)
			}
			defer x.Close()
			want := "[202605121300]"
			if tc == "row gone" {
				want = "[]"
			}
			if got := fmt.Sprint(x.Skipped()); got != want {
				t.Errorf("Skipped = %s, want %s", got, want)
			}
			got, err := streamPrepared(t, x, query.StreamAll, nil)
			if err != nil || fmt.Sprint(got) != "map[old14:10]" {
				t.Fatalf("export = %v, %v", got, err)
			}
		})
	}
}

// File B, empty when the export starts, has no rows in it however many
// are written to it afterwards (#217).
func TestStream_SnapshotOfAnEmptyFile(t *testing.T) {
	fx := newHourFixture(t, 1<<20)
	fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	// 600 rows of about 2KB pass the 1MB threshold: the next write goes
	// to file B.
	fx.write(t, 14, 600, "a", map[string]any{})
	x, err := query.NewExecutor(fx.cat, fx.mgr, nil).PrepareExport(context.Background(), snapshotRange)
	if err != nil {
		t.Fatal(err)
	}
	defer x.Close()
	if got, err := streamPrepared(t, x, query.StreamAll, nil); err != nil || fmt.Sprint(got) != "map[a:600]" {
		t.Fatalf("first pass = %v, %v", got, err)
	}
	fx.write(t, 14, 50, "b", map[string]any{})
	id := fx.mgr.CurrentSegmentID()
	rows, ok, err := fx.mgr.QueryActive(context.Background(), id, "SELECT count(*) FROM b.events")
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	var inB int
	if rows.Next() {
		_ = rows.Scan(&inB)
	}
	_ = rows.Close()
	if inB == 0 {
		t.Fatal("the later rows did not go to file B")
	}
	if got, err := streamPrepared(t, x, query.StreamAll, nil); err != nil || fmt.Sprint(got) != "map[a:600]" {
		t.Errorf("second pass = %v, %v; want the 600 rows of file A", got, err)
	}
}

// Between an open segment's keys query and its fetch the segment can
// start sealing, become unreadable or, in theory, lose a row. A search
// leaves the segment out in the first two cases and reads again once in
// the last; an export fails rather than end short (#217).
func TestOpenSegment_ChangesBetweenKeysAndFetch(t *testing.T) {
	ctx := context.Background()
	fx := newHourFixture(t, 0)
	fx.write(t, 13, 10, "sealed", map[string]any{})
	fx.clock = time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC)
	if _, err := fx.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	fx.write(t, 14, 10, "open", map[string]any{})
	const open = "202605121400"
	req := snapshotRange
	req.Limit = 1000
	run := func(t *testing.T, src query.ActiveSegmentSource) (query.Response, map[string]int, error) {
		resp, err := query.NewExecutor(fx.cat, src, nil).Run(ctx, req)
		got := map[string]int{}
		for _, ev := range resp.Events {
			prefix, _, _ := strings.Cut(ev.Message.String, "-")
			got[prefix]++
		}
		return resp, got, err
	}

	t.Run("sealing", func(t *testing.T) {
		src := newSealingSource(fx.mgr)
		defer query.SetAfterActiveKeysForTest(func(id string, _ [][]any) { src.set(src.sealing, id) })()
		if _, got, err := run(t, src); err != nil || fmt.Sprint(got) != "map[sealed:10]" {
			t.Errorf("search = %v, %v; want the sealed segment's rows", got, err)
		}
		src = newSealingSource(fx.mgr)
		_, err := stream(t, query.NewExecutor(fx.cat, src, nil), snapshotRange, query.StreamAll, nil)
		if err == nil || !strings.Contains(err.Error(), "started sealing during the export") {
			t.Errorf("export = %v, want the retry error", err)
		}
	})

	t.Run("unavailable", func(t *testing.T) {
		src := newSealingSource(fx.mgr)
		defer query.SetAfterActiveKeysForTest(func(id string, _ [][]any) { src.set(src.unavailable, id) })()
		resp, got, err := run(t, src)
		if err != nil || fmt.Sprint(got) != "map[sealed:10]" || fmt.Sprint(resp.Unavailable) != "["+open+"]" {
			t.Errorf("search = %v, unavailable %v, %v", got, resp.Unavailable, err)
		}
	})

	lose := func(times int) func(string, [][]any) {
		calls := 0
		return func(_ string, keys [][]any) {
			if calls < times {
				keys[0][len(keys[0])-1] = int64(1 << 40)
			}
			calls++
		}
	}
	t.Run("a row lost once", func(t *testing.T) {
		defer query.SetAfterActiveKeysForTest(lose(1))()
		if _, got, err := run(t, fx.mgr); err != nil || fmt.Sprint(got) != "map[open:10 sealed:10]" {
			t.Errorf("search = %v, %v; want every row after reading again", got, err)
		}
	})
	t.Run("a row lost twice", func(t *testing.T) {
		defer query.SetAfterActiveKeysForTest(lose(2))()
		if _, _, err := run(t, fx.mgr); err == nil || !strings.Contains(err.Error(), "went missing") {
			t.Errorf("search = %v, want an error", err)
		}
		defer query.SetAfterActiveKeysForTest(lose(1))()
		_, err := stream(t, query.NewExecutor(fx.cat, fx.mgr, nil), snapshotRange, query.StreamAll, nil)
		if err == nil || !strings.Contains(err.Error(), "went missing during the export") {
			t.Errorf("export = %v, want an error", err)
		}
	})
}

// runOrder is the messages of the first n rows Run returns from the
// active segment, worked out from one query: the first n+1 rows in that
// query's order for keys, sorted the way Run sorts the rows it collects
// (in Go, stable, a NULL as an empty string), less the last.
func runOrder(t *testing.T, mgr *segments.Manager, keys []query.SortKey, n int) []string {
	t.Helper()
	order := make([]string, 0, len(keys)+2)
	for _, k := range keys {
		order = append(order, fmt.Sprintf("%q %s NULLS LAST", k.Field, strings.ToUpper(k.Order)))
	}
	// Ties go by file and rowid in the first key's direction (#232).
	tie := strings.ToUpper(keys[0].Order)
	order = append(order, duckdb.KeyFileColumn+" "+tie, duckdb.KeyRowColumn+" "+tie)
	rows, ok, err := mgr.QueryActive(context.Background(), mgr.CurrentSegmentID(), fmt.Sprintf(
		`SELECT message, epoch_us("timestamp"), COALESCE(service, ''), COALESCE(level, ''), COALESCE(host, '') FROM %s ORDER BY %s LIMIT %d`,
		duckdb.KeyedEventsView, strings.Join(order, ", "), n+1))
	if err != nil || !ok {
		t.Fatalf("reference: %v %v", ok, err)
	}
	defer rows.Close()
	type row struct {
		msg    string
		fields map[string]string
	}
	var out []row
	for rows.Next() {
		var r row
		var ts int64
		var service, level, host string
		if err := rows.Scan(&r.msg, &ts, &service, &level, &host); err != nil {
			t.Fatal(err)
		}
		r.fields = map[string]string{"timestamp": fmt.Sprintf("%020d", ts), "service": service, "level": level, "host": host}
		out = append(out, r)
	}
	slices.SortStableFunc(out, func(a, b row) int {
		for _, k := range keys {
			c := strings.Compare(a.fields[k.Field], b.fields[k.Field])
			if k.Order == "desc" {
				c = -c
			}
			if c != 0 {
				return c
			}
		}
		return 0
	})
	out = out[:min(n, len(out))]
	msgs := make([]string, len(out))
	for i, r := range out {
		msgs[i] = r.msg
	}
	return msgs
}

// Run picks an open segment's rows by their keys first and still gives
// exactly the order one query gives, ties and NULLs included, across
// both files (#217).
func TestRun_KeysFirstOrder(t *testing.T) {
	ctx := context.Background()
	cat, mgr := newPagingManager(t, 1<<20)
	pad := strings.Repeat("x", 2000)
	if err := mgr.Flush(ctx, pagingEvents(0, 600, pad)); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Flush(ctx, pagingEvents(600, 100, pad)); err != nil {
		t.Fatal(err)
	}
	exec := query.NewExecutor(cat, mgr, nil)
	for _, keys := range [][]query.SortKey{
		nil,
		{{Field: "timestamp", Order: "asc"}},
		{{Field: "level", Order: "asc"}},
		{{Field: "service", Order: "desc"}, {Field: "host", Order: "asc"}},
		{{Field: "host", Order: "desc"}, {Field: "timestamp", Order: "asc"}},
	} {
		effective := keys
		if len(effective) == 0 {
			effective = []query.SortKey{{Field: "timestamp", Order: "desc"}}
		}
		want := runOrder(t, mgr, effective, 500)
		resp, err := exec.Run(ctx, query.Request{
			From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
			MaxTimeRange: 24 * time.Hour, Sort: keys, Limit: 500,
		})
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, len(resp.Events))
		for i, ev := range resp.Events {
			got[i] = ev.Message.String
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("sort %v: search order differs from one query's", keys)
		}
	}
}
