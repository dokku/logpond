package query_test

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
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

// Search and the contains filter match with DuckDB's contains instead of
// LIKE '%x%' (#217). These tests pin that they match exactly the rows
// the LIKE forms did, for LIKE's own wildcards and escape character, and
// for letters whose lower case is not one to one.

var containsValues = []string{
	"50% off", "a_b", `back\slash`, `two\\slashes`, "İstanbul", "istanbul", "ISTANBUL",
	"STRASSE", "straße", "σοφός", "ΣΟΦΟΣ", "plain text", "1e+06", "",
}

var containsNeedles = []string{
	"%", "_", `\`, `\\`, "50%", "a_b", `\s`, "İ", "i̇", "ß", "ss", "SS", "σ", "ς", "Σ", "str", "STR", "e+0", "1e+06", "",
}

// likeEscape is the escaping the LIKE forms used.
func likeEscape(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	return strings.ReplaceAll(s, `_`, `\_`)
}

// asLike turns a compiled contains leaf back into the LIKE form it
// replaced, with that form's argument.
func asLike(t *testing.T, c query.Compiled, needle string) (string, []any) {
	t.Helper()
	if col, ok := strings.CutPrefix(c.SQL, "contains(LOWER("); ok {
		if col, ok = strings.CutSuffix(col, "), LOWER(?))"); ok {
			return "LOWER(" + col + `) LIKE LOWER(?) ESCAPE '\'`, []any{strings.ToLower("%" + likeEscape(needle) + "%")}
		}
	}
	if col, ok := strings.CutPrefix(c.SQL, "contains("); ok {
		if col, ok = strings.CutSuffix(col, ", ?)"); ok {
			return col + ` LIKE ? ESCAPE '\'`, []any{"%" + likeEscape(needle) + "%"}
		}
	}
	t.Fatalf("not a contains leaf: %s", c.SQL)
	return "", nil
}

func matchingIDs(t *testing.T, c *duckdb.Connection, where string, args []any) []int {
	t.Helper()
	rows, err := c.DB().QueryContext(context.Background(), "SELECT id FROM t WHERE "+where+" ORDER BY id", args...)
	if err != nil {
		t.Fatalf("%s: %v", where, err)
	}
	defer rows.Close()
	ids := []int{}
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

func TestContains_MatchesLike(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.DB().ExecContext(ctx, `CREATE TABLE t (id INTEGER, message VARCHAR, raw VARCHAR, attributes VARCHAR, "attributes.s" VARCHAR)`); err != nil {
		t.Fatal(err)
	}
	for i, v := range containsValues {
		attrs := fmt.Sprintf(`{"k": %q, "s": %q, "n": 1000000.0}`, v, v)
		if _, err := c.DB().ExecContext(ctx, `INSERT INTO t VALUES (?, ?, ?, ?, ?)`, i, v, "raw "+v, attrs, v); err != nil {
			t.Fatal(err)
		}
	}
	// One more row whose fields are all missing.
	if _, err := c.DB().ExecContext(ctx, `INSERT INTO t VALUES (?, NULL, NULL, '{}', NULL)`, len(containsValues)); err != nil {
		t.Fatal(err)
	}
	promoted := promote.NewSet([]promote.Field{
		{Name: "attributes.s", Type: promote.TypeString},
		{Name: "attributes.n", Type: promote.TypeNumber},
	}).Snapshot()
	layouts := map[string]query.Layout{
		"column": {"attributes.s": "VARCHAR"},
		"json":   {},
	}

	matched := 0
	for _, needle := range containsNeedles {
		if s := query.CompileSearch(needle); s.SQL != "" {
			// The search reads the needle in the search syntax, where `\\`
			// is one backslash (#321).
			terms := query.SearchTerms(needle)
			if len(terms) != 1 || terms[0].Wildcard {
				t.Fatalf("search %q: terms %+v, want one plain term", needle, terms)
			}
			pattern := strings.ToLower("%" + likeEscape(terms[0].Text) + "%")
			got := matchingIDs(t, c, s.SQL, s.Args)
			want := matchingIDs(t, c, `(LOWER(message) LIKE ? ESCAPE '\' OR LOWER(raw) LIKE ? ESCAPE '\')`, []any{pattern, pattern})
			if !reflect.DeepEqual(got, want) {
				t.Errorf("search %q: contains matched %v, LIKE %v", needle, got, want)
			}
			matched += len(got)
		}
		for _, field := range []string{"message", "attributes.k", "attributes.s", "attributes.n"} {
			for _, sensitive := range []bool{false, true} {
				for name, layout := range layouts {
					leaf := query.Leaf{Field: field, Op: query.OpContains, Value: needle, CaseSensitive: sensitive}
					text := needle
					if field == "attributes.n" && needle == "1e+06" {
						// A number value, which both forms format as an
						// integer when it is one.
						leaf.Value, text = 1e6, "1000000"
					}
					compiled, err := query.CompileWith(leaf, promoted, layout)
					if err != nil {
						t.Fatal(err)
					}
					likeSQL, likeArgs := asLike(t, compiled, text)
					got := matchingIDs(t, c, compiled.SQL, compiled.Args)
					want := matchingIDs(t, c, likeSQL, likeArgs)
					if !reflect.DeepEqual(got, want) {
						t.Errorf("%s:*%s* (case-sensitive %v, %s): contains matched %v, LIKE %v", field, needle, sensitive, name, got, want)
					}
					matched += len(got)
				}
			}
		}
	}
	if matched == 0 {
		t.Fatal("no needle matched any row")
	}
}

// containsEvents are containsValues as messages and attributes, in the
// hour given.
func containsEvents(hour int) []ingest.Event {
	out := make([]ingest.Event, 0, len(containsValues))
	for i, v := range containsValues {
		out = append(out, ingest.Event{
			Timestamp:  time.Date(2026, 5, 12, hour, 10+i, 0, 0, time.UTC),
			Message:    fmt.Sprintf("row %d %s", i, v),
			Source:     "default",
			Attributes: map[string]any{"k": v, "s": v, "n": 1e6},
			Raw:        fmt.Sprintf(`{"v":%q}`, v),
		})
	}
	return out
}

// Search and contains filters match the same rows in a segment sealed
// before promotion, one sealed with promoted columns and the active
// one (#217).
func TestContains_SegmentsAgree(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Open(ctx, filepath.Join(dir, "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	clock := time.Date(2026, 5, 12, 11, 5, 0, 0, time.UTC)
	set := promote.NewSet(nil)
	mgr, err := segments.New(segments.Options{
		DataDir: dir, Window: time.Hour, SealGrace: time.Second, MemoryLimit: "128MB",
		Catalog: cat, Now: func() time.Time { return clock }, Promoted: set,
		EventSize: 1024, MaxThreads: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	promoted := []promote.Field{{Name: "attributes.s", Type: promote.TypeString}, {Name: "attributes.n", Type: promote.TypeNumber}}
	for _, hour := range []int{11, 12, 13} {
		clock = time.Date(2026, 5, 12, hour, 5, 0, 0, time.UTC)
		if hour == 13 {
			set.Store(promoted)
		}
		if _, err := mgr.SealOnce(ctx); err != nil {
			t.Fatal(err)
		}
		if err := mgr.Flush(ctx, containsEvents(hour)); err != nil {
			t.Fatal(err)
		}
	}
	exec := query.NewExecutor(cat, mgr, nil)
	exec.SetPromoted(set)

	run := func(req query.Request) map[string][]int {
		resp, err := exec.Run(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string][]int{"202605121100": {}, "202605121200": {}, "202605121300": {}}
		for _, ev := range resp.Events {
			var i int
			if _, err := fmt.Sscanf(ev.Message.String, "row %d", &i); err != nil {
				t.Fatal(err)
			}
			out[ev.SegmentID] = append(out[ev.SegmentID], i)
		}
		for k := range out {
			sort.Ints(out[k])
		}
		return out
	}
	agree := func(what string, got map[string][]int) int {
		t.Helper()
		want := got["202605121300"]
		for seg, rows := range got {
			if !reflect.DeepEqual(rows, want) {
				t.Errorf("%s: segment %s matched %v, the active segment %v", what, seg, rows, want)
			}
		}
		return len(want)
	}
	matched := 0
	for _, needle := range containsNeedles {
		if strings.TrimSpace(needle) != "" {
			req := allWindows
			req.Search = needle
			matched += agree(fmt.Sprintf("search %q", needle), run(req))
		}
		for _, field := range []string{"message", "attributes.k", "attributes.s", "attributes.n"} {
			for _, sensitive := range []bool{false, true} {
				req := allWindows
				req.Filter = query.Leaf{Field: field, Op: query.OpContains, Value: needle, CaseSensitive: sensitive}
				matched += agree(fmt.Sprintf("%s:*%s* case-sensitive %v", field, needle, sensitive), run(req))
			}
		}
	}
	if matched == 0 {
		t.Fatal("no needle matched any row")
	}
}
