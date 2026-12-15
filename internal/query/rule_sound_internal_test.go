package query

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// soundTexts are the text values the random files and filters draw
// from: case variants, the two codepoints that lower into ASCII, and
// number-like strings.
var soundTexts = []string{"api", "Api", "API", "web", "worker", "k", "K", "K", "ki", "KI", "İ", "i", "info", "warn",
	"error", "8", "9", "10", "1e3", "-0", "", "zzz", "a"}

// soundFile writes a random file of 1 to 3 row groups whose columns are
// all NULL in some groups, and returns it with its footer.
func soundFile(t *testing.T, db *duckdb.Connection, r *rand.Rand, dir string, n int) (string, *footer) {
	t.Helper()
	ctx := context.Background()
	groups := 1 + r.IntN(3)
	rows := groups*2048 - r.IntN(2000)
	base := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC).Add(time.Duration(r.IntN(3600)) * time.Second)
	cols := []string{"service", "level", "host", "attributes.s", "attributes.n", "attributes.b"}
	allNull := map[string][]bool{}
	for _, c := range cols {
		allNull[c] = make([]bool, groups)
		for g := range allNull[c] {
			allNull[c][g] = r.IntN(5) == 0
		}
	}
	text := func(c string, i int) string {
		if allNull[c][i/2048] || r.IntN(6) == 0 {
			return "NULL"
		}
		return "'" + escapeSingleQuotes(soundTexts[r.IntN(len(soundTexts))]) + "'"
	}
	var vals []string
	for i := 0; i < rows; i++ {
		ts := base.Add(time.Duration(i)*time.Second + time.Duration(r.IntN(1_000_000))*time.Microsecond)
		num := "NULL"
		if !allNull["attributes.n"][i/2048] && r.IntN(4) != 0 {
			num = fmt.Sprintf("%g", float64(r.IntN(2000)-1000)/4)
		}
		b := "NULL"
		if !allNull["attributes.b"][i/2048] && r.IntN(4) != 0 {
			b = fmt.Sprint(r.IntN(2) == 0)
		}
		vals = append(vals, fmt.Sprintf("(TIMESTAMPTZ '%s', %s, %s, %s, 'default', 'm', '{}', 'm', %s, %s, %s)",
			ts.Format("2006-01-02 15:04:05.000000+00"), text("service", i), text("level", i), text("host", i),
			text("attributes.s", i), num, b))
	}
	tbl := fmt.Sprintf("sound%d", n)
	if _, err := db.DB().ExecContext(ctx, `CREATE TABLE `+tbl+` ("timestamp" TIMESTAMPTZ, service VARCHAR, level VARCHAR, host VARCHAR,
		source VARCHAR, message VARCHAR, attributes VARCHAR, raw VARCHAR, "attributes.s" VARCHAR, "attributes.n" DOUBLE, "attributes.b" BOOLEAN)`); err != nil {
		t.Fatal(err)
	}
	for s := 0; s < len(vals); s += 500 {
		if _, err := db.DB().ExecContext(ctx, "INSERT INTO "+tbl+" VALUES "+strings.Join(vals[s:min(s+500, len(vals))], ", ")); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, tbl+".parquet")
	if _, err := db.DB().ExecContext(ctx, "COPY (SELECT * FROM "+tbl+` ORDER BY "timestamp") TO '`+path+"' (FORMAT parquet, ROW_GROUP_SIZE 2048)"); err != nil {
		t.Fatal(err)
	}
	f, err := readFooter(ctx, db.DB(), path)
	if err != nil {
		t.Fatal(err)
	}
	return path, f
}

// soundTime is a random bound around base: sub-microsecond fractions
// and non-UTC offsets, as a string.
func soundTime(r *rand.Rand, base time.Time) string {
	t := base.Add(time.Duration(r.IntN(7200)-1800)*time.Second + time.Duration(r.IntN(1_000_000_000)))
	zones := []*time.Location{time.UTC, time.FixedZone("", 5*3600+1800), time.FixedZone("", -8*3600)}
	t = t.In(zones[r.IntN(len(zones))])
	if r.IntN(2) == 0 {
		return t.Format("2006-01-02T15:04:05.999999999Z07:00")
	}
	return t.Format(time.RFC3339)
}

// soundNode is a random filter tree of at most depth levels.
func soundNode(r *rand.Rand, depth int, base time.Time) Node {
	if depth > 0 && r.IntN(3) == 0 {
		g := Group{Op: OpAnd, Not: r.IntN(6) == 0}
		if r.IntN(2) == 0 {
			g.Op = OpOr
		}
		for i := 0; i < 1+r.IntN(3); i++ {
			g.Children = append(g.Children, soundNode(r, depth-1, base))
		}
		return g
	}
	fields := []string{"service", "level", "host", "timestamp", "attributes.s", "attributes.n", "attributes.b", "message", "attributes.k"}
	ops := []Op{OpEq, OpNeq, OpIn, OpNotIn, OpExists, OpGt, OpGte, OpLt, OpLte, OpContains}
	l := Leaf{Field: fields[r.IntN(len(fields))], Op: ops[r.IntN(len(ops))], CaseSensitive: r.IntN(2) == 0}
	value := func() any {
		switch {
		case l.Field == "timestamp":
			return soundTime(r, base)
		case r.IntN(8) == 0:
			return nil
		case l.Field == "attributes.n" && r.IntN(2) == 0:
			return float64(r.IntN(3000)-1500) / 4
		case l.Field == "attributes.b" && r.IntN(2) == 0:
			return r.IntN(2) == 0
		case l.Field == "attributes.s" && r.IntN(3) == 0:
			return []any{int64(8), 9.5, "10", "1e3"}[r.IntN(4)]
		}
		return soundTexts[r.IntN(len(soundTexts))]
	}
	switch l.Op {
	case OpIn, OpNotIn:
		var arr []any
		for i := 0; i < 1+r.IntN(3); i++ {
			arr = append(arr, value())
		}
		l.Value = arr
	case OpExists:
	case OpGt, OpGte, OpLt, OpLte, OpContains:
		for l.Value == nil {
			l.Value = value()
		}
	default:
		l.Value = value()
	}
	return l
}

// Whenever a rule rules a random file out, DuckDB finds no row with the
// statement's exact WHERE, and the statement does not fail: each case
// runs the clause of the statement it models (#305 R2.6).
func TestRule_Soundness(t *testing.T) {
	iters := 400
	if testing.Short() {
		iters = 60
	}
	ctx := context.Background()
	db, err := duckdb.Open(ctx, "", "2GB")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r := rand.New(rand.NewPCG(305, 2026))
	dir := t.TempDir()
	type file struct {
		path string
		f    *footer
	}
	var files []file
	for i := 0; i < 6; i++ {
		p, f := soundFile(t, db, r, dir, i)
		files = append(files, file{p, f})
	}
	base := time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)
	out, checked := 0, 0
	for i := 0; i < iters; i++ {
		node := soundNode(r, 3, base)
		from := base.Add(time.Duration(r.IntN(10800)-5400)*time.Second + time.Duration(r.IntN(1000))*time.Nanosecond)
		to := from.Add(time.Duration(1+r.IntN(5400)) * time.Second)
		keys := []SortKey{{Field: "timestamp", Order: []string{"asc", "desc"}[r.IntN(2)]}}
		cur := &cursorState{keys: keys, vals: []any{base.Add(time.Duration(r.IntN(7200)-3600) * time.Second)}, seg: "s", kind: rowParquet, row: int64(r.IntN(4000))}
		bound := timeCmp([]Op{OpGte, OpLte}[r.IntN(2)], base.Add(time.Duration(r.IntN(7200)-3600)*time.Second))
		for _, fl := range files {
			filter, err := CompileWith(node, rulePromoted, fl.f.layout)
			if err != nil {
				continue
			}
			w := CombineAnd(timeSpan(from, to), filter)
			for _, st := range []struct {
				name string
				c    Compiled
			}{
				{"keys", andCompiled(w, cur.clause("s", rowParquet))},
				{"keys other segment", andCompiled(w, cur.clause("t", rowParquet))},
				{"facets", w},
				{"match keys", andCompiled(timeSpan(from, to), cur.clause("s", rowParquet))},
				{"export keys", andCompiled(w, bound)},
				{"before", andCompiled(w, cur.beforeClause("s", rowParquet))},
			} {
				if !st.c.RuledOut(fl.f.stats) {
					continue
				}
				out++
				q := "SELECT count(*) FROM read_parquet('" + fl.path + "', file_row_number = true) WHERE " + st.c.SQL
				var n int64
				if err := db.DB().QueryRowContext(ctx, q, st.c.Args...).Scan(&n); err != nil {
					t.Errorf("%s ruled out a file DuckDB fails on: %v\n%s %v", st.name, err, st.c.SQL, st.c.Args)
					continue
				}
				checked++
				if n != 0 {
					t.Errorf("%s ruled out a file with %d matching rows:\n%s %v", st.name, n, st.c.SQL, st.c.Args)
				}
			}
		}
	}
	if out < iters/4 {
		t.Errorf("only %d statements ruled out in %d iterations: the test decides too little", out, iters)
	}
	t.Logf("%d statements ruled out, %d checked", out, checked)
}

// Bounds at a group's first and last row, as time.Time and as strings
// with Z and offsets, a nanosecond to a microsecond either side: the
// rule and DuckDB agree whether the row can match (#305 R2.2).
func TestRule_TimeBoundary(t *testing.T) {
	x := newRuleFixture(t)
	edges := []time.Time{tm(10, 0, 0), tm(10, 34, 7), tm(10, 34, 8), tm(11, 42, 23)} // min, a group's last and next first, max
	offsets := []time.Duration{0, 1, 500, 999, 1000, -1, -500, -999, -1000}
	zones := []*time.Location{time.UTC, time.FixedZone("", 5*3600+1800), time.FixedZone("", -8*3600)}
	for _, e := range edges {
		for _, d := range offsets {
			at := e.Add(d)
			for _, op := range []Op{OpGt, OpGte, OpLt, OpLte} {
				cs := []Compiled{timeCmp(op, at)}
				for _, z := range zones {
					c, err := Compile(Leaf{Field: "timestamp", Op: op, Value: at.In(z).Format("2006-01-02T15:04:05.999999999Z07:00")})
					if err != nil {
						t.Fatal(err)
					}
					cs = append(cs, c)
				}
				eq, err := Compile(csLeaf("timestamp", OpEq, at.Format("2006-01-02T15:04:05.999999999Z07:00")))
				if err != nil {
					t.Fatal(err)
				}
				cs = append(cs, eq)
				for _, c := range cs {
					// The file alone, and its rows near the edge: the
					// rule against those rows' statistics is the file's
					// own, so check against the whole file.
					if c.RuledOut(x.f.stats) && x.count(c) != 0 {
						t.Errorf("%s %v ruled out, but rows match", c.SQL, c.Args)
					}
				}
			}
		}
	}
	// The rule rules out exactly up to the edges: a bound a microsecond
	// past the last row does, one at it doesn't.
	if !timeCmp(OpGt, tm(11, 42, 23)).RuledOut(x.f.stats) || timeCmp(OpGte, tm(11, 42, 23)).RuledOut(x.f.stats) {
		t.Errorf("the bounds at the last row decided wrongly")
	}
	if timeCmp(OpGt, tm(11, 42, 23).Add(-time.Microsecond)).RuledOut(x.f.stats) {
		t.Errorf("a bound a microsecond before the last row ruled the file out")
	}
	c, _ := Compile(leaf("timestamp", OpGt, "2026-05-12T11:42:23.0000009Z"))
	if !c.RuledOut(x.f.stats) || x.count(c) != 0 {
		t.Errorf("a string bound under a microsecond past the last row: ruled out %v, %d rows", c.RuledOut(x.f.stats), x.count(c))
	}
}
