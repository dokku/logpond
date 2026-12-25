package query_test

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Segments sealed before #86 store timestamp as a plain TIMESTAMP
// (isAdjustedToUTC=false) and attributes as a String. Segments sealed
// since store a UTC-adjusted TIMESTAMPTZ and the JSON logical type. Old
// segments are never rewritten (sealed and archived files are
// immutable), so every reader must give the same answers for both, and
// for a range that spans one of each.

// rewriteLegacy rewrites the sealed Parquet file at path with the column
// types sealing wrote before #86.
func rewriteLegacy(t *testing.T, path string) {
	t.Helper()
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer conn.Close()
	tmp := path + ".legacy"
	stmt := fmt.Sprintf(`COPY (SELECT CAST("timestamp" AS TIMESTAMP) AS "timestamp", service, level, message, host, source, CAST(attributes AS VARCHAR) AS attributes, rest AS raw FROM read_parquet('%s') ORDER BY "timestamp") TO '%s' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3)`, path, tmp)
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatalf("rewrite legacy: %v", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// columnTypes returns DuckDB's view of timestamp and attributes in path.
func columnTypes(t *testing.T, path string) (string, string) {
	t.Helper()
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer conn.Close()
	var ts, attrs string
	q := fmt.Sprintf(`SELECT typeof("timestamp"), typeof(attributes) FROM read_parquet('%s') LIMIT 1`, path)
	if err := conn.DB().QueryRowContext(ctx, q).Scan(&ts, &attrs); err != nil {
		t.Fatalf("typeof: %v", err)
	}
	return ts, attrs
}

// mixedFormatEvents is two windows (12:00 and 13:00) of the same shape.
func mixedFormatEvents(t *testing.T, hour int) []ingest.Event {
	t.Helper()
	var out []ingest.Event
	for i := 0; i < 6; i++ {
		ts := time.Date(2026, 5, 12, hour, 15+i*5, i, i*1000, time.UTC).Format(time.RFC3339Nano)
		attrs := map[string]any{
			"user_id":     40 + i%3,
			"duration_ms": float64(i) * 75.5,
			"http":        map[string]any{"method": []string{"GET", "POST"}[i%2], "status": 200 + 100*(i%4)},
		}
		if i == 5 {
			delete(attrs, "http")
		}
		level := []string{"info", "error", "warn"}[i%3]
		service := []string{"api", "worker"}[i%2]
		out = append(out, mkEvent(t, ts, service, level, fmt.Sprintf("msg %d at %d", i, hour), attrs))
	}
	return out
}

// mixedFixture seals the 12:00 and 13:00 windows and rewrites the ones
// named in legacy to the pre-#86 Parquet types.
func mixedFixture(t *testing.T, legacy ...string) *query.Executor {
	t.Helper()
	ctx := context.Background()
	exec, mgr, cat, advance := newFixture(t)
	for _, hour := range []int{12, 13} {
		advance(time.Date(2026, 5, 12, hour, 10, 0, 0, time.UTC))
		if err := mgr.Flush(ctx, mixedFormatEvents(t, hour)); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}
	advance(time.Date(2026, 5, 12, 14, 5, 0, 0, time.UTC))
	if _, err := mgr.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	for _, id := range []string{"202605121200", "202605121300"} {
		seg, err := cat.GetSegment(ctx, id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if seg.State != catalog.StateSealed || !seg.LocalPath.Valid {
			t.Fatalf("segment %s state %s, want sealed with a local path", id, seg.State)
		}
		wantTS, wantAttrs := "TIMESTAMP WITH TIME ZONE", "JSON"
		for _, l := range legacy {
			if l == id {
				rewriteLegacy(t, seg.LocalPath.String)
				wantTS, wantAttrs = "TIMESTAMP", "VARCHAR"
			}
		}
		if ts, attrs := columnTypes(t, seg.LocalPath.String); ts != wantTS || attrs != wantAttrs {
			t.Fatalf("segment %s types %s/%s, want %s/%s", id, ts, attrs, wantTS, wantAttrs)
		}
	}
	return exec
}

// readerResults runs every sealed-segment reader over a range spanning
// both windows and returns the results in comparable form.
func readerResults(t *testing.T, exec *query.Executor) map[string]any {
	t.Helper()
	ctx := context.Background()
	base := query.Request{
		From:         time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC),
		To:           time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC),
		Limit:        100,
		MaxTimeRange: 24 * time.Hour,
	}
	out := map[string]any{}
	run := func(name string, mutate func(*query.Request)) {
		req := base
		if mutate != nil {
			mutate(&req)
		}
		resp, err := exec.Run(ctx, req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		out[name] = exportedFields(resp.Events)
		if len(resp.Facets) > 0 {
			out[name+"/facets"] = resp.Facets
		}
	}
	leaf := func(field string, op query.Op, value any) func(*query.Request) {
		return func(r *query.Request) { r.Filter = query.Leaf{Field: field, Op: op, Value: value} }
	}

	run("all", nil)
	run("attr-eq", leaf("attributes.user_id", query.OpEq, int64(41)))
	run("attr-range", leaf("attributes.duration_ms", query.OpGt, 100.0))
	run("attr-nested", leaf("attributes.http.method", query.OpEq, "post"))
	run("attr-exists", leaf("attributes.http", query.OpExists, nil))
	run("attr-in", leaf("attributes.http.status", query.OpIn, []any{int64(200), int64(300)}))
	// Case-insensitive eq wraps the column in LOWER(), which DuckDB
	// rejects for either timestamp type, so compare case-sensitively.
	run("ts-eq", func(r *query.Request) {
		r.Filter = query.Leaf{Field: "timestamp", Op: query.OpEq, Value: "2026-05-12T12:20:01.000001Z", CaseSensitive: true}
	})
	run("ts-range-offset", leaf("timestamp", query.OpGte, "2026-05-12T15:20:00+02:00"))
	run("ts-range-naive", leaf("timestamp", query.OpLt, "2026-05-12 13:25:00"))
	run("search", func(r *query.Request) { r.Search = `"msg 3"` })
	run("sort-level", func(r *query.Request) {
		r.Sort = []query.SortKey{{Field: "level", Order: "asc"}, {Field: "timestamp", Order: "desc"}}
	})
	run("sort-asc", func(r *query.Request) {
		r.Sort = []query.SortKey{{Field: "timestamp", Order: "asc"}}
	})
	run("facets", func(r *query.Request) {
		r.Facets = []query.FacetSpec{
			{Name: "service", Field: "service"},
			{Name: "user", Field: "attributes.user_id"},
			{Name: "method", Field: "attributes.http.method"},
		}
	})

	// Page through both segments three events at a time.
	var paged []query.ResultEvent
	cursor := ""
	for page := 0; page < 10; page++ {
		req := base
		req.Limit = 3
		req.Cursor = cursor
		resp, err := exec.Run(ctx, req)
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		paged = append(paged, resp.Events...)
		if resp.NextCursor == "" {
			break
		}
		cursor = resp.NextCursor
	}
	out["paged"] = exportedFields(paged)

	n, exact, _, _, err := exec.Count(ctx, query.Request{
		From: base.From, To: base.To, MaxTimeRange: base.MaxTimeRange,
		Filter: query.Leaf{Field: "attributes.duration_ms", Op: query.OpLte, Value: 200.0},
	}, 0)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	out["count"] = []any{n, exact}

	hist, err := exec.Histogram(ctx, base)
	if err != nil {
		t.Fatalf("histogram: %v", err)
	}
	out["histogram"] = []any{hist.Interval, hist.Buckets, hist.Total}

	for name, cols := range map[string]query.StreamColumns{"stream-all": query.StreamAll, "stream-attrs": query.StreamAttributes} {
		var streamed []query.ResultEvent
		if _, err := exec.Stream(ctx, base, cols, func(ev query.ResultEvent) error {
			streamed = append(streamed, ev)
			return nil
		}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		out[name] = exportedFields(streamed)
	}
	return out
}

func TestParquetTypes_OldAndNewSegmentsReadTheSame(t *testing.T) {
	fresh := readerResults(t, mixedFixture(t))
	mixed := readerResults(t, mixedFixture(t, "202605121200"))
	legacy := readerResults(t, mixedFixture(t, "202605121200", "202605121300"))

	for name, want := range legacy {
		if got := fresh[name]; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: new-format segments = %+v, want (old format) %+v", name, got, want)
		}
		if got := mixed[name]; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: mixed segments = %+v, want (old format) %+v", name, got, want)
		}
	}

	// The comparison only means something if the queries matched rows,
	// and the rows came back with their ingested instants and text.
	all := fresh["all"].([]query.ResultEvent)
	if len(all) != 12 {
		t.Fatalf("all: %d events, want 12", len(all))
	}
	segs := map[string]bool{}
	byTime := map[time.Time]query.ResultEvent{}
	for _, ev := range all {
		segs[ev.SegmentID] = true
		byTime[ev.Timestamp] = ev
	}
	if len(segs) != 2 {
		t.Errorf("all: events from %d segments, want 2", len(segs))
	}
	for _, hour := range []int{12, 13} {
		for _, in := range mixedFormatEvents(t, hour) {
			ev, ok := byTime[in.Timestamp]
			if !ok {
				t.Errorf("event at %s missing or shifted", in.Timestamp.Format(time.RFC3339Nano))
				continue
			}
			if ev.Timestamp.Location() != time.UTC {
				t.Errorf("timestamp %s not in UTC", ev.Timestamp)
			}
			if !strings.HasPrefix(ev.Attributes, "{") || !strings.Contains(ev.Attributes, `"user_id":`) {
				t.Errorf("attributes = %q, want the stored JSON object text", ev.Attributes)
			}
		}
	}
	for name, want := range map[string]int{
		"attr-eq": 4, "attr-range": 8, "attr-nested": 4, "attr-exists": 10, "attr-in": 6,
		"ts-eq": 1, "ts-range-offset": 5, "ts-range-naive": 8, "search": 2,
	} {
		if got := len(fresh[name].([]query.ResultEvent)); got != want {
			t.Errorf("%s: %d events, want %d", name, got, want)
		}
	}
	if got := len(fresh["paged"].([]query.ResultEvent)); got != 12 {
		t.Errorf("paged: %d events, want 12", got)
	}
}

// exportedFields copies the exported fields of evs. The rows' positions
// in their segment (#232) are left out: the old-format fixture rewrites
// a Parquet, and what is compared is what a client sees.
func exportedFields(evs []query.ResultEvent) []query.ResultEvent {
	out := make([]query.ResultEvent, len(evs))
	for i, ev := range evs {
		out[i] = query.ResultEvent{
			Timestamp: ev.Timestamp, Service: ev.Service, Level: ev.Level, Message: ev.Message,
			Host: ev.Host, Source: ev.Source, Attributes: ev.Attributes, Raw: ev.Raw, SegmentID: ev.SegmentID,
		}
	}
	return out
}
