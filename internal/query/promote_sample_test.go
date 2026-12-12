package query_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

type promote154Fixture struct {
	exec  *query.Executor
	mgr   *segments.Manager
	cat   *catalog.Catalog
	set   *promote.Set
	clock *time.Time
}

func promote154NewFixture(t *testing.T) promote154Fixture {
	return promote154NewFixtureMem(t, "128MB")
}

func promote154NewFixtureMem(t *testing.T, mem string) promote154Fixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)
	set := promote.NewSet(nil)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: mem,
		Catalog: cat, Now: func() time.Time { return clock }, Promoted: set,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	f := promote154Fixture{exec: query.NewExecutor(cat, mgr, nil), mgr: mgr, cat: cat, set: set, clock: &clock}
	return f
}

// add flushes one event per value into the hour's segment, then seals
// it unless keepActive.
func (f promote154Fixture) add(t *testing.T, hour int, values []any, keepActive bool) {
	t.Helper()
	ctx := context.Background()
	*f.clock = time.Date(2026, 5, 12, hour, 30, 0, 0, time.UTC)
	var evs []ingest.Event
	for i, v := range values {
		attrs := map[string]any{"other": 1}
		if v != promote154Missing {
			attrs["f"] = v
		}
		evs = append(evs, mkEvent(t, fmt.Sprintf("2026-05-12T%02d:30:%02dZ", hour, i%60), "api", "info", "m", attrs))
	}
	if err := f.mgr.Flush(ctx, evs); err != nil {
		t.Fatal(err)
	}
	if keepActive {
		return
	}
	*f.clock = time.Date(2026, 5, 12, hour+1, 30, 0, 0, time.UTC)
	if _, err := f.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
}

var promote154Missing = struct{}{}

func TestSamplePromoteFit_CountsLikeSealing(t *testing.T) {
	f := promote154NewFixture(t)
	ctx := context.Background()
	// Sealed: 42, "17", "n/a", true, "TRUE", 1, an object, null, missing.
	f.add(t, 10, []any{42, "17", "n/a", true, "TRUE", 1, map[string]any{"a": 1}, nil, promote154Missing}, false)
	// Active: two more numbers.
	f.add(t, 12, []any{3.5, " 1e3 "}, true)

	s, err := f.exec.SamplePromoteFit(ctx, "attributes.f", 2000, 24)
	if err != nil {
		t.Fatal(err)
	}
	if s.Sampled != 9 || s.Segments != 2 || s.Partial {
		t.Fatalf("sample = %+v", s)
	}
	// Not numbers: "n/a", true, "TRUE", the object. Not bools: everything
	// but true and "TRUE".
	if s.WouldntFit[promote.TypeNumber] != 4 || s.WouldntFit[promote.TypeBool] != 7 || s.WouldntFit[promote.TypeString] != 0 {
		t.Errorf("wouldnt_fit = %v", s.WouldntFit)
	}
	if got := query.SuggestType(s); got != promote.TypeString {
		t.Errorf("suggest = %s", got)
	}

	// maxValues and maxSegments.
	s, _ = f.exec.SamplePromoteFit(ctx, "attributes.f", 3, 24)
	if s.Sampled != 3 || s.Segments != 2 {
		t.Errorf("maxValues 3: %+v", s)
	}
	s, _ = f.exec.SamplePromoteFit(ctx, "attributes.f", 2000, 1)
	if s.Sampled != 2 || s.Segments != 1 || s.WouldntFit[promote.TypeNumber] != 0 {
		t.Errorf("maxSegments 1 (active only): %+v", s)
	}
	if query.SuggestType(s) != promote.TypeNumber {
		t.Errorf("all numbers suggest %s", query.SuggestType(s))
	}

	if _, err := f.exec.SamplePromoteFit(ctx, "status", 10, 1); err == nil {
		t.Error("invalid field accepted")
	}
}

func TestSuggestType(t *testing.T) {
	mk := func(n, num, b int) query.FitSample {
		return query.FitSample{Sampled: n, WouldntFit: map[promote.Type]int{promote.TypeNumber: num, promote.TypeBool: b}}
	}
	cases := []struct {
		s    query.FitSample
		want promote.Type
	}{
		{mk(0, 0, 0), promote.TypeString},
		{mk(5, 5, 0), promote.TypeBool},
		{mk(5, 0, 5), promote.TypeNumber},
		{mk(5, 1, 5), promote.TypeString},
	}
	for _, c := range cases {
		if got := query.SuggestType(c.s); got != c.want {
			t.Errorf("%+v: %s, want %s", c.s, got, c.want)
		}
	}
}

func TestSamplePromoteFit_SkipsUnreadableSegments(t *testing.T) {
	f := promote154NewFixture(t)
	ctx := context.Background()
	f.add(t, 8, []any{1}, false)
	f.add(t, 9, []any{2}, false)
	f.add(t, 10, []any{3}, false)
	f.add(t, 11, []any{4}, false)
	segs, err := f.cat.ListSegments(ctx)
	if err != nil || len(segs) != 4 {
		t.Fatalf("segments %d %v", len(segs), err)
	}
	byHour := map[int]catalog.Segment{}
	for _, s := range segs {
		byHour[s.TimeStart.Hour()] = s
	}
	db := f.cat.DB()
	// 08: lost (with its path kept), 09: archived with no local file,
	// 10: a corrupt file.
	if _, err := db.Exec(`UPDATE segments SET state = 'lost' WHERE id = ?`, byHour[8].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE segments SET state = 'archived', local_path = NULL WHERE id = ?`, byHour[9].ID); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(byHour[10].LocalPath.String, []byte("not parquet"), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := f.exec.SamplePromoteFit(ctx, "attributes.f", 2000, 24)
	if err != nil {
		t.Fatal(err)
	}
	if s.Sampled != 1 || s.Segments != 1 || !s.Partial {
		t.Errorf("sample = %+v, want only hour 11 with partial", s)
	}
}

// The "wouldn't fit" count equals the NULLs sealing writes into the
// promoted column where the attribute has a value.
func TestSamplePromoteFit_MatchesSealedColumns(t *testing.T) {
	ctx := context.Background()
	values := []any{42, "17", "n/a", true, "FALSE", "yes", 0, nil, promote154Missing, map[string]any{"x": 1}, "  2.5e2 "}
	for _, typ := range []promote.Type{promote.TypeNumber, promote.TypeBool} {
		f := promote154NewFixture(t)
		f.set.Store([]promote.Field{{Name: "attributes.f", Type: typ}})
		f.add(t, 10, values, false)
		segs, _ := f.cat.ListSegments(ctx)
		conn, err := duckdb.Open(ctx, "", "")
		if err != nil {
			t.Fatal(err)
		}
		var nulls int
		err = conn.DB().QueryRowContext(ctx, fmt.Sprintf(
			`SELECT count(*) FROM read_parquet('%s') WHERE "attributes.f" IS NULL AND json_extract_string(attributes, '$.f') IS NOT NULL`,
			segs[0].LocalPath.String)).Scan(&nulls)
		_ = conn.Close()
		if err != nil {
			t.Fatal(err)
		}
		s, err := f.exec.SamplePromoteFit(ctx, "attributes.f", 2000, 24)
		if err != nil {
			t.Fatal(err)
		}
		if s.WouldntFit[typ] != nulls {
			t.Errorf("%s: wouldnt_fit %d, sealed NULLs %d", typ, s.WouldntFit[typ], nulls)
		}
	}
}

// A sealed 32KB-event segment needs more than a 64MB sealed-read pool
// to sample: it is skipped from its footer (no out of memory error) and
// the sample is partial; the active segment still counts (#173). (The
// seal itself needs more than the fixture's usual 128MB.)
func TestSamplePromoteFit_LargeEventsSkipped(t *testing.T) {
	f := promote154NewFixtureMem(t, "2GB")
	ctx := context.Background()
	if err := f.exec.SetSealedReads(query.SealedReadOptions{Limit: 64_000_000, TempDir: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("x", 32*1024)
	flush := func(hour, n int) {
		*f.clock = time.Date(2026, 5, 12, hour, 30, 0, 0, time.UTC)
		var evs []ingest.Event
		for i := 0; i < n; i++ {
			evs = append(evs, mkEvent(t, fmt.Sprintf("2026-05-12T%02d:%02d:%02dZ", hour, (i/60)%60, i%60), "api", "info", "m",
				map[string]any{"f": i, "pad": pad}))
		}
		if err := f.mgr.Flush(ctx, evs); err != nil {
			t.Fatal(err)
		}
	}
	flush(10, 2100) // over one 2,048-row vector: a 67MB attributes chunk
	*f.clock = time.Date(2026, 5, 12, 11, 30, 0, 0, time.UTC)
	if _, err := f.mgr.SealOnce(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := f.exec.SamplePromoteFit(ctx, "attributes.f", 2000, 24)
	if err != nil {
		t.Fatal(err)
	}
	if s.Sampled != 0 || s.Segments != 0 || !s.Partial {
		t.Errorf("sealed only: %+v, want an empty partial sample", s)
	}
	flush(12, 50)
	s, err = f.exec.SamplePromoteFit(ctx, "attributes.f", 2000, 24)
	if err != nil {
		t.Fatal(err)
	}
	if s.Sampled != 50 || s.Segments != 1 || !s.Partial || s.WouldntFit[promote.TypeNumber] != 0 {
		t.Errorf("with active: %+v", s)
	}
}

// Two promoted fields whose names differ only in case: DuckDB column
// names are case-insensitive, so the seal COPY renames the second
// ("attributes.A_1") and queries for it would read the JSON instead. The
// registry and config validation refuse that state (#154); this pins
// what DuckDB does.
func TestPromote154_CaseVariantColumnsClash(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	out := filepath.Join(t.TempDir(), "x.parquet")
	_, err = conn.DB().ExecContext(ctx, fmt.Sprintf(`COPY (SELECT 1 AS "attributes.a", 2 AS "attributes.A") TO '%s' (FORMAT parquet)`, out))
	if err == nil {
		var names []string
		rows, qerr := conn.DB().QueryContext(ctx, fmt.Sprintf(`SELECT name FROM parquet_schema('%s')`, out))
		if qerr != nil {
			t.Fatal(qerr)
		}
		defer rows.Close()
		for rows.Next() {
			var n sql.NullString
			_ = rows.Scan(&n)
			names = append(names, n.String)
		}
		if strings.Join(names, ",") != "duckdb_schema,attributes.a,attributes.A_1" {
			t.Errorf("DuckDB wrote case-variant columns as %v", names)
		}
		return
	}
	t.Logf("DuckDB refused case-variant columns: %v", err)
}
