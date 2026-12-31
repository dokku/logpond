package query_test

import (
	"bytes"
	"encoding/binary"
	"os"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
)

// allNull394 writes the file's footer again with statistics that say
// every row of the column is NULL in every row group, and leaves its
// rows as they are.
func allNull394(t *testing.T, path, column string) {
	t.Helper()
	stats394(t, path, column, func(_ int, rows int64) ([]byte, []byte, int64) { return nil, nil, rows })
}

// stats394 writes the file's footer again with the least and greatest
// value and the null count that say gives for each row group of the
// column, and leaves its rows as they are.
func stats394(t *testing.T, path, column string, say func(group int, rows int64) (least, most []byte, nulls int64)) {
	t.Helper()
	footer394(t, path, func(m *metadata.FileMetaData) {
		changed := 0
		for g, rg := range m.RowGroups {
			for _, c := range rg.Columns {
				if c.MetaData.PathInSchema[0] == column {
					s := c.MetaData.Statistics
					least, most, nulls := say(g, rg.NumRows)
					s.Min, s.Max, s.MinValue, s.MaxValue = nil, nil, least, most
					s.NullCount = &nulls
					changed++
				}
			}
		}
		if changed == 0 {
			t.Fatalf("no column %s", column)
		}
	})
}

// footer394 writes the file's footer again as change leaves it, and
// leaves its rows as they are.
func footer394(t *testing.T, path string, change func(*metadata.FileMetaData)) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	end := len(b) - 8
	start := end - int(binary.LittleEndian.Uint32(b[end:]))
	m, err := metadata.NewFileMetaData(b[start:end], nil)
	if err != nil {
		t.Fatal(err)
	}
	change(m)
	footer, err := m.Serialize(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	out.Write(b[:start])
	out.Write(footer)
	binary.Write(&out, binary.LittleEndian, uint32(len(footer)))
	out.WriteString("PAR1")
	if err := os.WriteFile(path, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

// falseImport394 adds hour to as an import of hour 10's file with its
// times moved, whose footer then says that no row has an offset.
func falseImport394(t *testing.T, e *sealedEnv, to int) string {
	t.Helper()
	src, err := e.cat.GetSegment(e.ctx, "202605121000")
	if err != nil {
		t.Fatal(err)
	}
	path := copy394(t, src.LocalPath.String, "* REPLACE ("+moved394(to)+")")
	allNull394(t, path, "message_at")
	return insert394(t, e, to, 600, path, true)
}

// A file from elsewhere whose footer says that no row is split, and
// whose rows are: every kind of request gives the rows the hour gives
// as Logpond sealed it, the one that meets the split row and the one
// after it. The statistics that make the claim also held the file's
// lines to a byte, so the statement that was run again failed on its
// first split row and every search left the hour out for an hour (#394
// review). TestRawForeign394_OffsetTypes has the other integer types.
func TestRawForeign394_FooterOnDiskThatSaysWholeLines(t *testing.T) {
	e := maskEnv394(t)
	filters := map[string]query.Node{
		"contains":    query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle"},
		"eq":          query.Leaf{Field: "raw", Op: query.OpEq, Value: maskLine394(1), CaseSensitive: true},
		"starts with": query.Leaf{Field: "raw", Op: query.OpStartsWith, Value: maskLine394(1)[:30], CaseSensitive: true},
	}
	want := map[string]map[string]string{}
	for name, filter := range filters {
		want[name] = answers394(t, e, 10, filter)
	}
	check := func(what string, h int) {
		t.Helper()
		for name, filter := range filters {
			for _, try := range []string{"first", "second"} {
				got := answers394(t, e, h, filter)
				for kind, w := range want[name] {
					if got[kind] != w {
						t.Errorf("%s, %s, %s, %s search: %s, and %s on the hour Logpond sealed", what, name, kind, try, got[kind], w)
					}
				}
			}
		}
	}
	id := falseImport394(t, e, 8)
	if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || !claimed {
		t.Fatalf("the imported file is not read as whole lines (%v): %v", claimed, err)
	}
	check("imported", 8)
	if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, id); err != nil || claimed {
		t.Errorf("the imported file is still read as whole lines: %v", err)
	}

	seg, err := e.cat.GetSegment(e.ctx, "202605121100")
	if err != nil {
		t.Fatal(err)
	}
	allNull394(t, seg.LocalPath.String, "message_at")
	rehydrate394(t, e, 11)
	if claimed, err := e.exec.WholeLinesClaimedForTest(e.ctx, "202605121100"); err != nil || !claimed {
		t.Fatalf("the rehydrated file is not read as whole lines (%v): %v", claimed, err)
	}
	check("rehydrated", 11)
}

// A filter that holds a condition on raw more than once is counted as
// the condition alone is: the leaves read one column of the function.
// Counted by its leaves against its distinct conditions, the repeated
// one fell back to the older estimate, and a mixed hour of 8KB events
// was left out at the default limits for A OR A where A is answered
// (#394 review).
func TestRawNeed394_RepeatedConditions(t *testing.T) {
	e := newSealedEnv(t)
	mixedHour394(t, e, 10, 2048, 8192, 0.67)
	e.pool(limits.DeriveSealedReads(1024), 1)
	a := query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle7 ", CaseSensitive: true}
	b := query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle3 ", CaseSensitive: true}
	or := func(n ...query.Node) query.Node { return query.Group{Op: query.OpOr, Children: n} }
	and := func(n ...query.Node) query.Node { return query.Group{Op: query.OpAnd, Children: n} }
	not := func(n query.Node) query.Node {
		return query.Group{Op: query.OpAnd, Not: true, Children: []query.Node{n}}
	}
	for _, c := range []struct {
		name   string
		filter query.Node
		want   string
	}{
		{"A", a, "205"},
		{"A OR A", or(a, a), "205"},
		{"A AND (A OR (A AND A))", and(a, or(a, and(a, a))), "205"},
		{"A AND NOT A", and(a, not(a)), "0"},
		{"NOT A OR NOT (NOT A)", or(not(a), not(not(a))), "2048"},
		{"(A OR B) AND (B OR A)", and(or(a, b), or(b, a)), "410"},
	} {
		got := answers394(t, e, 10, c.filter, "count", "histogram")
		for kind, g := range got {
			if g != c.want {
				t.Errorf("%s, %s: %s, want %s", c.name, kind, g, c.want)
			}
		}
	}
}
