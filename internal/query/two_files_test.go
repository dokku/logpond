package query_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// An active segment is two files (#204). Search, count, histogram,
// export and the promote sample read rows in both.
func TestExecutor_ReadsBothFilesOfAnActiveSegment(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	now := time.Date(2026, 5, 12, 14, 30, 0, 0, time.UTC)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return now }, CheckpointBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	exec := query.NewExecutor(cat, mgr, nil)

	filler := strings.Repeat("x", 2000)
	batch := func(tag string, n int, base time.Time) []ingest.Event {
		out := make([]ingest.Event, n)
		for i := range out {
			out[i] = ingest.Event{
				Timestamp:  base.Add(time.Duration(i) * time.Millisecond),
				Source:     "default",
				Level:      "info",
				Service:    "api",
				Message:    tag,
				Attributes: map[string]any{"tag": tag, "pad": filler},
				Rest:       tag,
			}
		}
		return out
	}
	// The first batch passes the 1MB threshold, so the second goes to B.
	if err := mgr.Flush(ctx, batch("first", 600, time.Date(2026, 5, 12, 14, 10, 0, 0, time.UTC))); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Flush(ctx, batch("second", 40, time.Date(2026, 5, 12, 14, 20, 0, 0, time.UTC))); err != nil {
		t.Fatal(err)
	}
	id := mgr.CurrentSegmentID()
	for cat, want := range map[string]int64{"a": 600, "b": 40} {
		rows, ok, err := mgr.QueryActive(ctx, id, "SELECT count(*) FROM "+cat+".events")
		if err != nil || !ok {
			t.Fatalf("count %s: %v %v", cat, ok, err)
		}
		var n int64
		if rows.Next() {
			_ = rows.Scan(&n)
		}
		_ = rows.Close()
		if n != want {
			t.Fatalf("file %s holds %d rows, want %d", cat, n, want)
		}
	}

	req := query.Request{
		From: time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC), To: time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC),
		MaxTimeRange: 24 * time.Hour, Limit: 1000,
	}
	second := req
	second.Search = "second"
	resp, err := exec.Run(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Events) != 40 {
		t.Errorf("search found %d events in B, want 40", len(resp.Events))
	}
	if n, _, _, _, err := exec.Count(ctx, req, 0); err != nil || n != 640 {
		t.Errorf("count = %d, %v; want 640", n, err)
	}
	h, err := exec.Histogram(ctx, req)
	if err != nil || h.Total != 640 {
		t.Errorf("histogram total = %d, %v; want 640", h.Total, err)
	}
	streamed := map[string]int{}
	if _, err := exec.Stream(ctx, req, query.StreamAll, func(ev query.ResultEvent) error {
		streamed[ev.Message.String]++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(streamed) != "map[first:600 second:40]" {
		t.Errorf("export streamed %v", streamed)
	}
	fit, err := exec.SamplePromoteFit(ctx, "attributes.tag", 1000, 10)
	if err != nil {
		t.Fatal(err)
	}
	if fit.Sampled != 640 {
		t.Errorf("promote sample read %d values, want 640", fit.Sampled)
	}

	// Export hands no row of an active segment to the client writer
	// while it still holds the segment's database: a slow download would
	// hold up a reopen, and with it ingest (#204, PR review round 2).
	rec := &rowsRecorder{next: mgr}
	held := 0
	if _, err := query.NewExecutor(cat, rec, nil).Stream(ctx, req, query.StreamAll, func(query.ResultEvent) error {
		for _, r := range rec.rows {
			if _, err := r.Columns(); err == nil {
				held++
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(rec.rows) == 0 {
		t.Fatal("export read no active segment")
	}
	if held > 0 {
		t.Errorf("export handed %d rows to the writer while the active segment's result was open", held)
	}
}

// rowsRecorder keeps every result QueryActive returns.
type rowsRecorder struct {
	next query.ActiveSegmentSource
	rows []*sql.Rows
}

func (r *rowsRecorder) QueryActive(ctx context.Context, id, sqlText string, args ...any) (*sql.Rows, bool, error) {
	rows, ok, err := r.next.QueryActive(ctx, id, sqlText, args...)
	if rows != nil {
		r.rows = append(r.rows, rows)
	}
	return rows, ok, err
}

// CountActive forwards to the source when it counts, as the manager
// does (#241).
func (r *rowsRecorder) CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error) {
	counter, ok := r.next.(interface {
		CountActive(ctx context.Context, id, sqlText string, args ...any) (int64, bool, error)
	})
	if !ok {
		return 0, false, fmt.Errorf("rowsRecorder: source %T has no CountActive", r.next)
	}
	return counter.CountActive(ctx, id, sqlText, args...)
}
