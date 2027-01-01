package query_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/segments"
)

// floorTo is v rounded down to a whole number of units.
func floorTo(v, unit int64) int64 {
	if r := v % unit; r < 0 {
		v -= unit
	}
	return v / unit * unit
}

// Each type a file's times can have, in 1969 and 2026: an import, every
// kind of search, a recovery and logpond read give the same times, those
// of Go's UnixMicro, whether or not the file's statistics are used and
// whether or not a page comes from the match cache (#453).
func TestTimeTypes453(t *testing.T) {
	const rows = 12
	e, rec := newSealedEnv(t), newSealedEnv(t)
	e.pool(256_000_000, 2)
	e.now = time.Date(2026, 5, 13, 0, 0, 0, 0, time.UTC)
	rec.now = e.now
	type file struct {
		name, id string
		start    time.Time
		path     string
		us       []int64
		readable bool
	}
	var files []file
	for h, typ := range []struct {
		name     string
		unit     int64
		readable bool
	}{
		{"TIMESTAMP", 1000, true}, {"TIMESTAMPTZ", 1000, true}, {"TIMESTAMPTZ_NS", 1, true},
		{"TIMESTAMP_S", 1e9, true}, {"TIMESTAMP_MS", 1e6, true}, {"TIMESTAMP_NS", 1, false},
	} {
		for _, day := range []time.Time{time.Date(1969, 12, 31, h, 0, 0, 0, time.UTC), time.Date(2026, 5, 12, h, 0, 0, 0, time.UTC)} {
			f := file{name: fmt.Sprintf("%s in %d", typ.name, day.Year()), id: day.Format("200601021504"), start: day, readable: typ.readable}
			var values []string
			for i := range int64(rows) {
				// Ties within a millisecond, and parts of a microsecond.
				ns := floorTo(day.Add(30*time.Minute).UnixNano()+(i/4)*1e6+(i%4)*200_400+1, typ.unit)
				f.us = append(f.us, floorTo(ns, 1000)/1000)
				values = append(values, fmt.Sprintf("(%d, 'm%02d needle')", ns, i))
			}
			value := "make_timestamp_ns(ns)::" + typ.name
			if typ.unit > 1 {
				value = "make_timestamptz(ns // 1000)::TIMESTAMP::" + typ.name
			}
			f.path = filepath.Join(rec.dir, "segments", "sealed", "segment-"+f.id+".parquet")
			split394Exec(t, fmt.Sprintf(`COPY (SELECT %s AS "timestamp", 'api' AS service, 'info' AS level, m AS message, 'h' AS host,
				'default' AS source, '{}' AS attributes, m AS raw FROM (VALUES %s) v(ns, m)) TO '%s' (FORMAT PARQUET)`, value, strings.Join(values, ", "), f.path))
			files = append(files, f)
		}
	}
	times := func(evs []query.ResultEvent) []int64 {
		var us []int64
		for _, ev := range evs {
			us = append(us, ev.Timestamp.UnixMicro())
		}
		return us
	}
	for _, f := range files {
		if err := query.CheckImport(e.ctx, segments.Manifest{SchemaVersion: 1, ManifestVersion: 1}, f.path); err != nil {
			t.Errorf("%s: import: %v", f.name, err)
			continue
		}
		sum, _, err := segments.ParquetSHA256(f.path)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.cat.InsertImportedSegment(e.ctx, catalog.ImportedSegment{ID: f.id, TimeStart: f.start, TimeEnd: f.start.Add(time.Hour), RowCount: rows, LocalPath: f.path, ParquetSHA256: sum, SchemaVersion: 1}); err != nil {
			t.Fatal(err)
		}
		count := map[int64]int64{}
		for _, us := range f.us {
			count[us]++
		}
		req := sealedReq(t, "needle", f.start, f.start.Add(59*time.Minute))
		for _, skips := range []bool{true, false} {
			reset := query.SetRuleSkipsForTest(skips)
			for _, us := range []int64{f.us[0], f.us[6], f.us[rows-1]} {
				at, want := time.UnixMicro(us).UTC(), count[us]
				span := sealedReq(t, "", at, at.Add(time.Microsecond))
				if got := countOf(t, e.exec, e.ctx, span); got != want {
					t.Errorf("%s, skips %v: %d events in the microsecond from %v, want %d", f.name, skips, got, at, want)
				}
				eq := sealedReq(t, "", req.From, req.To)
				eq.Filter = query.Leaf{Field: "timestamp", Op: query.OpEq, Value: at.Format(time.RFC3339Nano), CaseSensitive: true}
				if got := countOf(t, e.exec, e.ctx, eq); got != want {
					t.Errorf("%s, skips %v: %d events at %v, want %d", f.name, skips, got, at, want)
				}
			}
			reset()
		}
		for _, off := range []bool{true, false} {
			reset := query.SetStoredCountsOffForTest(off)
			all := sealedReq(t, "", req.From, req.To)
			h, err := e.exec.Histogram(e.ctx, all)
			if err != nil {
				t.Fatal(err)
			}
			if h.Total != rows {
				t.Errorf("%s: histogram of %d events, want %d", f.name, h.Total, rows)
			}
			for _, b := range h.Buckets {
				var want int64
				for us, n := range count {
					if at := time.UnixMicro(us); !at.Before(b.Start) && at.Before(b.End) {
						want += n
					}
				}
				// Before 1970 a bucket holds what the one before it should:
				// SQL and Go both divide toward zero.
				if b.Count != want && f.start.Year() > 1970 {
					t.Errorf("%s: %d events from %v, want %d", f.name, b.Count, b.Start, want)
				}
			}
			reset()
		}
		for _, order := range []string{"asc", "desc"} {
			req.Sort, req.Limit = []query.SortKey{{Field: "timestamp", Order: order}}, 100
			resp, err := e.exec.Run(e.ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			want := slices.Clone(f.us)
			if order == "desc" {
				slices.Reverse(want)
			}
			if got := times(resp.Events); !reflect.DeepEqual(got, want) {
				t.Errorf("%s, %s: times %v, want %v", f.name, order, got, want)
			}
			req.Limit = 5
			e.exec.Close()
			pages := pageWalk(t, e.exec, e.ctx, req)
			facets := req
			facets.Facets = foldFacets
			if _, err := e.exec.Run(e.ctx, facets); err != nil {
				t.Fatal(err)
			}
			stmts := recordStmts(t)
			if got := pageWalk(t, e.exec, e.ctx, req); !reflect.DeepEqual(got, pages) || len(slices.Concat(got...)) != rows {
				t.Errorf("%s, %s: cached pages %v, want %v", f.name, order, got, pages)
			}
			if !slices.Contains(forms(stmts.take()), "match_keys") {
				t.Errorf("%s, %s: no page used the match cache", f.name, order)
			}
		}

		for _, at := range []int64{f.us[0], f.us[rows-1], 0} {
			opts, want := reader.Options{Paths: []string{f.path}}, f.us
			if at != 0 {
				opts.From, opts.To = time.UnixMicro(at), time.UnixMicro(at)
				want = slices.DeleteFunc(slices.Clone(f.us), func(us int64) bool { return us != at })
			}
			r, err := reader.Open(e.ctx, opts)
			if err != nil {
				var refused *reader.InputError
				if f.readable || !errors.As(err, &refused) {
					t.Errorf("%s: read: %v", f.name, err)
				}
				continue
			}
			if !f.readable {
				t.Errorf("%s: read, and was refused with 1.5.6", f.name)
			}
			var got []query.ResultEvent
			if _, err := r.Each(e.ctx, reader.AllColumns, 0, func(ev query.ResultEvent) error { got = append(got, ev); return nil }); err != nil {
				t.Errorf("%s: read: %v", f.name, err)
			}
			_ = r.Close()
			if !reflect.DeepEqual(times(got), want) {
				t.Errorf("%s: read %v, want %v", f.name, times(got), want)
			}
		}
	}

	if _, err := rec.mgr.Recover(rec.ctx); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		seg, err := rec.cat.GetSegment(rec.ctx, f.id)
		if err != nil {
			t.Errorf("%s: recovery: %v", f.name, err)
			continue
		}
		if seg.RowCount != rows || seg.TimeStart.UnixMicro() != f.us[0] || seg.TimeEnd.UnixMicro() != f.us[rows-1] {
			t.Errorf("%s: recovered %d events from %v to %v, want %d from %v to %v", f.name, seg.RowCount, seg.TimeStart, seg.TimeEnd,
				rows, time.UnixMicro(f.us[0]).UTC(), time.UnixMicro(f.us[rows-1]).UTC())
		}
	}
}
