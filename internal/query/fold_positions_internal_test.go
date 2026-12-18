package query

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// The keys branch (#331): the clause wrapped, the bitmap's rows in its
// form, the arguments in text order (the clause's in the clause form,
// then the places'), and a literal % kept as it is.
func TestFoldKeysSQL(t *testing.T) {
	clause := Compiled{SQL: "message LIKE '%x%' OR level = ?", Args: []any{"info"}}
	keys := &foldKeys{names: []string{`"timestamp"`, "file_row_number"}, order: `"timestamp" DESC, file_row_number DESC`, needed: 41, pos: "file_row_number"}
	for _, c := range []struct {
		name   string
		bitmap bool
		places Compiled
		args   []any
		text   []string
	}{
		{"bitmap", true, Compiled{}, nil, []string{"FROM src SEMI JOIN lp_bm ON get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1 ORDER BY"}},
		// The places filter the joined rows: a WHERE after the ON.
		{"bitmap with places", true, Compiled{SQL: "file_row_number < ?", Args: []any{int64(7)}}, []any{int64(7)},
			[]string{"SEMI JOIN lp_bm ON get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1 WHERE (file_row_number < ?) ORDER BY"}},
		{"clause", false, Compiled{}, []any{"info"}, []string{"src WHERE (message LIKE '%x%' OR level = ?) ORDER BY"}},
		{"clause with places", false, Compiled{SQL: "file_row_number < ?", Args: []any{int64(7)}}, []any{"info", int64(7)},
			[]string{"WHERE (message LIKE '%x%' OR level = ?) AND (file_row_number < ?) ORDER BY"}},
	} {
		k := *keys
		k.places = c.places
		sqlText, args := foldKeysSQL("src", clause, c.bitmap, &k)
		if !reflect.DeepEqual(args, c.args) {
			t.Errorf("%s: arguments %v, want %v", c.name, args, c.args)
		}
		for _, want := range c.text {
			if !strings.Contains(sqlText, want) {
				t.Errorf("%s: %s\nwant it to hold %s", c.name, sqlText, want)
			}
		}
		if strings.Contains(sqlText, "lp_bm") != c.bitmap {
			t.Errorf("%s: %s names lp_bm %v, want %v", c.name, sqlText, !c.bitmap, c.bitmap)
		}
		if !strings.HasPrefix(sqlText, " UNION ALL SELECT 5, k, NULL, file_row_number, NULL, NULL FROM (SELECT row_number() OVER (ORDER BY \"timestamp\" DESC, file_row_number DESC) AS k") ||
			!strings.HasSuffix(sqlText, " LIMIT 41))") {
			t.Errorf("%s: %s", c.name, sqlText)
		}
	}
}

// #340: every pass over the bitmap's rows reads them through a SEMI
// JOIN, never a cross join with lp_bm, whose nested loop join copies the
// bitmap once a matching row when few rows match.
func TestPositionsRows_NoCrossJoin(t *testing.T) {
	col := func(v string) scanCol { return scanCol{value: v, render: func(s string) string { return s }, k: 7} }
	clause := Compiled{SQL: "message LIKE ?", Args: []any{"%x%"}}
	keys := &foldKeys{names: []string{`"timestamp"`, "file_row_number"}, order: `"timestamp" DESC, file_row_number DESC`, needed: 41, pos: "file_row_number"}
	for _, approx := range [][]scanCol{{col("host")}, nil} {
		for _, match := range []int64{0, 131072} {
			for _, places := range []Compiled{{}, {SQL: "file_row_number < ?", Args: []any{int64(7)}}} {
				sqlText, _ := facetPositionsSQL("src", " WHERE message LIKE ?", []any{"%x%"}, true, 100, []scanCol{col("service")}, approx, match)
				k := *keys
				k.places = places
				branch, _ := foldKeysSQL("src", clause, true, &k)
				sqlText += branch
				label := fmt.Sprintf("%d approximate, match %d, places %q", len(approx), match, places.SQL)
				if strings.Contains(sqlText, ", lp_bm") || strings.Contains(sqlText, "lp_bm WHERE get_bit") || strings.Contains(sqlText, "CROSS JOIN lp_bm") {
					t.Errorf("%s: a cross join with lp_bm:\n%s", label, sqlText)
				}
				// One a pass: gs, the keys, ag with an approximate facet
				// and t 6 with match.
				want := 2 + len(approx)
				if match > 0 {
					want++
				}
				if n := strings.Count(sqlText, "src SEMI JOIN lp_bm ON get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1"); n != want {
					t.Errorf("%s: %d SEMI JOINs, want %d:\n%s", label, n, want, sqlText)
				}
			}
		}
	}
}
