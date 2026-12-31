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
		{"bitmap", true, Compiled{}, nil, []string{"FROM src JOIN lp_k ON lp_k.lp_k = file_row_number >> 17 WHERE get_bit(lp_k.lp_b, (file_row_number & 131071)::INTEGER) = 1 ORDER BY"}},
		// The places filter the joined rows: ANDed onto get_bit's WHERE.
		{"bitmap with places", true, Compiled{SQL: "file_row_number < ?", Args: []any{int64(7)}}, []any{int64(7)},
			[]string{"src JOIN lp_k ON lp_k.lp_k = file_row_number >> 17 WHERE get_bit(lp_k.lp_b, (file_row_number & 131071)::INTEGER) = 1 AND (file_row_number < ?) ORDER BY"}},
		{"clause", false, Compiled{}, []any{"info"}, []string{"src WHERE (message LIKE '%x%' OR level = ?) ORDER BY"}},
		{"clause with places", false, Compiled{SQL: "file_row_number < ?", Args: []any{int64(7)}}, []any{"info", int64(7)},
			[]string{"WHERE (message LIKE '%x%' OR level = ?) AND (file_row_number < ?) ORDER BY"}},
	} {
		k := *keys
		k.places = c.places
		sqlText, args := foldKeysSQL("src", nil, clause, c.bitmap, &k)
		if !reflect.DeepEqual(args, c.args) {
			t.Errorf("%s: arguments %v, want %v", c.name, args, c.args)
		}
		for _, want := range c.text {
			if !strings.Contains(sqlText, want) {
				t.Errorf("%s: %s\nwant it to hold %s", c.name, sqlText, want)
			}
		}
		if strings.Contains(sqlText, "lp_k") != c.bitmap {
			t.Errorf("%s: %s names lp_k %v, want %v", c.name, sqlText, !c.bitmap, c.bitmap)
		}
		if !strings.HasPrefix(sqlText, " UNION ALL SELECT 5, k, NULL, file_row_number, NULL, NULL FROM (SELECT row_number() OVER (ORDER BY \"timestamp\" DESC, file_row_number DESC) AS k") ||
			!strings.HasSuffix(sqlText, " LIMIT 41))") {
			t.Errorf("%s: %s", c.name, sqlText)
		}
	}
}

// #340, #360: every pass over the bitmap's rows reads them through an
// equality join on the block, never a cross join with the bitmap side or
// get_bit in an ON, which DuckDB plans as nested loop joins that copy the
// bitmap into every chunk. lp_bm, which holds no bitmap, is read only in
// scalar subqueries and as ag's one-row lp_g.
func TestPositionsRows_BlockJoin(t *testing.T) {
	col := func(v string) scanCol { return scanCol{value: v, render: func(s string) string { return s }, k: 7} }
	clause := Compiled{SQL: "message LIKE ?", Args: []any{"%x%"}}
	keys := &foldKeys{names: []string{`"timestamp"`, "file_row_number"}, order: `"timestamp" DESC, file_row_number DESC`, needed: 41, pos: "file_row_number"}
	for _, approx := range [][]scanCol{{col("host")}, nil} {
		for _, match := range []int64{0, 131072} {
			for _, places := range []Compiled{{}, {SQL: "file_row_number < ?", Args: []any{int64(7)}}} {
				sqlText, _ := facetPositionsSQL("src", " WHERE message LIKE ?", []any{"%x%"}, true, []scanCol{col("service")}, approx, match)
				k := *keys
				k.places = places
				branch, _ := foldKeysSQL("src", nil, clause, true, &k)
				sqlText += branch
				label := fmt.Sprintf("%d approximate, match %d, places %q", len(approx), match, places.SQL)
				for _, bad := range []string{", lp_k", "CROSS JOIN lp_k", "CROSS JOIN lp_bm", "JOIN lp_bm", "lp_bm.lp_b", "ON get_bit", "= 1 AND get_bit", "SEMI JOIN"} {
					if strings.Contains(sqlText, bad) {
						t.Errorf("%s: holds %q:\n%s", label, bad, sqlText)
					}
				}
				// lp_bm is read in scalar subqueries, and as lp_g when t 6
				// is in ag.
				reads := strings.Count(sqlText, "FROM lp_bm")
				scalar := strings.Count(sqlText, "(SELECT lp_n FROM lp_bm)") + strings.Count(sqlText, "(SELECT lp_t0 FROM lp_bm)")
				g := strings.Count(sqlText, ", (SELECT lp_n AS lp_gn, lp_t0 AS lp_gt0 FROM lp_bm) lp_g")
				if reads != scalar+g {
					t.Errorf("%s: lp_bm read %d times, %d in scalar subqueries and %d as lp_g:\n%s", label, reads, scalar, g, sqlText)
				}
				if wantG := match > 0 && len(approx) > 0; (g == 1) != wantG {
					t.Errorf("%s: lp_g %d times, want it %v:\n%s", label, g, wantG, sqlText)
				}
				// One a pass: gs, the keys, ag with an approximate facet,
				// and t 6 with match and no approximate facet (in ag
				// otherwise), its build side gated.
				want := 2 + len(approx)
				if match > 0 && len(approx) == 0 {
					want++
				}
				n := strings.Count(sqlText, "src JOIN lp_k ON lp_k.lp_k = file_row_number >> 17 WHERE get_bit(lp_k.lp_b, (file_row_number & 131071)::INTEGER) = 1")
				n += strings.Count(sqlText, "src JOIN (SELECT lp_k, lp_b FROM lp_k WHERE (SELECT lp_n FROM lp_bm) <= 131072) lp_k ON lp_k.lp_k = file_row_number >> 17 WHERE get_bit(lp_k.lp_b, (file_row_number & 131071)::INTEGER) = 1")
				if n != want {
					t.Errorf("%s: %d block joins, want %d:\n%s", label, n, want, sqlText)
				}
			}
		}
	}
}
