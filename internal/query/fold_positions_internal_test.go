package query

import (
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
		{"bitmap", true, Compiled{}, nil, []string{"lp_bm WHERE get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1 ORDER BY"}},
		{"bitmap with places", true, Compiled{SQL: "file_row_number < ?", Args: []any{int64(7)}}, []any{int64(7)},
			[]string{"= 1 AND (file_row_number < ?) ORDER BY"}},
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
