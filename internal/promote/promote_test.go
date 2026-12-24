package promote_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The live-tail matcher coerces with CoerceText and search with
// ValueSQL; both must give the same typed value for every input.
func TestCoerceTextMatchesValueSQL(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	values := []string{
		`200`, `-12`, `0`, `-0`, `200.0`, `1.5`, `1e3`, `1E-2`, `2.5e+10`, `12345678901234567890`,
		`1e999`, `-1e999`, `"404"`, `" 503 "`, `"+7"`, `".5"`, `"5."`, `"1_000"`, `"0x10"`,
		`"inf"`, `"NaN"`, `"abc"`, `""`, `" "`, `"1 2"`, `"12abc"`, `true`, `false`, `"true"`,
		`"TRUE"`, `"False"`, `"yes"`, `"t"`, `"1"`, `1`, `null`, `{"a":1}`, `[1]`, `"\t42\n"`,
	}
	for _, typ := range []promote.Type{promote.TypeString, promote.TypeNumber, promote.TypeBool} {
		f := promote.Field{Name: "attributes.v", Type: typ}
		for _, v := range values {
			attrs := `{"v":` + v + `}`
			var text sql.NullString
			if err := conn.DB().QueryRowContext(ctx, "SELECT json_extract_string(?, '$.v')", attrs).Scan(&text); err != nil {
				t.Fatal(err)
			}
			q := strings.ReplaceAll(promote.ValueSQL(f), "attributes", "?::VARCHAR")
			var got any
			if err := conn.DB().QueryRowContext(ctx, "SELECT "+q, attrs).Scan(&got); err != nil {
				t.Fatalf("%s %s: %v", typ, v, err)
			}
			// The matcher reads the value from the decoded event, as
			// json.Number for numbers.
			dec := json.NewDecoder(strings.NewReader(attrs))
			dec.UseNumber()
			var m map[string]any
			if err := dec.Decode(&m); err != nil {
				t.Fatal(err)
			}
			var want any
			if goText, ok := goString(m["v"]); ok {
				if tv, ok := promote.CoerceText(goText, typ); ok {
					want = tv
				}
			}
			if typ == promote.TypeString {
				// Text forms differ only where Go and DuckDB print
				// JSON differently; string fields compare text the
				// way unpromoted fields always have.
				if (got == nil) != (want == nil) {
					t.Errorf("string %s: sql %v, go %v", v, got, want)
				}
				continue
			}
			if !sameValue(got, want) {
				t.Errorf("%s %s: sql %#v, go %#v (sql text %v)", typ, v, got, want, text)
			}
		}
	}
}

// sameValue compares typed values; numbers compare as numbers, so -0
// (which DuckDB's JSON reader prints as 0) equals 0.
func sameValue(a, b any) bool {
	fa, aok := a.(float64)
	fb, bok := b.(float64)
	if aok && bok {
		return fa == fb
	}
	return a == b
}

// goString mirrors query.scalarToString for the values json decoding
// produces.
func goString(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", false
	case string:
		return x, true
	case bool:
		return fmt.Sprint(x), true
	case json.Number:
		return x.String(), true
	default:
		b, _ := json.Marshal(x)
		return string(b), true
	}
}

func TestFormatSQL(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cases := []struct {
		expr string
		typ  promote.Type
		want string
	}{
		{"200.0::DOUBLE", promote.TypeNumber, "200"},
		{"-3.0::DOUBLE", promote.TypeNumber, "-3"},
		{"1.5::DOUBLE", promote.TypeNumber, "1.5"},
		{"1e20::DOUBLE", promote.TypeNumber, "1e+20"},
		{"true", promote.TypeBool, "true"},
		{"'GET'", promote.TypeString, "GET"},
	}
	for _, tc := range cases {
		var got string
		if err := conn.DB().QueryRowContext(ctx, "SELECT "+promote.FormatSQL(tc.expr, tc.typ)).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		if got != tc.want {
			t.Errorf("FormatSQL(%s) = %q, want %q", tc.expr, got, tc.want)
		}
	}
}

func TestCoerceValue(t *testing.T) {
	cases := []struct {
		v      any
		typ    promote.Type
		want   any
		wantOK bool
	}{
		{int64(42), promote.TypeNumber, 42.0, true},
		{1.5, promote.TypeNumber, 1.5, true},
		{"42", promote.TypeNumber, 42.0, true},
		{" 4e1 ", promote.TypeNumber, 40.0, true},
		{"abc", promote.TypeNumber, nil, false},
		{true, promote.TypeNumber, nil, false},
		{true, promote.TypeBool, true, true},
		{"FALSE", promote.TypeBool, false, true},
		{"yes", promote.TypeBool, nil, false},
		{int64(1), promote.TypeBool, nil, false},
		{"GET", promote.TypeString, "GET", true},
	}
	for _, tc := range cases {
		got, ok := promote.CoerceValue(tc.v, tc.typ)
		if ok != tc.wantOK || got != tc.want {
			t.Errorf("CoerceValue(%#v, %s) = %#v, %v; want %#v, %v", tc.v, tc.typ, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestValidateName(t *testing.T) {
	for _, ok := range []string{"attributes.status", "attributes.http.status_code", "attributes.x-request-id", "attributes.2fa",
		// #224: any key the query engine can read, quoted when it holds dots.
		`attributes.label."com.dokku.process-type"`, `attributes.label."app.kubernetes.io/name"`, "attributes.a b", "attributes.a'b", `attributes."**"`, `attributes."x[0]"`} {
		if err := promote.ValidateName(ok); err != nil {
			t.Errorf("ValidateName(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{"status", "level", "attributes.", "attributes.a..b", `attributes.a"b`, "attributes.a.*", `attributes.a.""`, "attributes.a[0]", "attributes.a\x00b"} {
		if err := promote.ValidateName(bad); err == nil {
			t.Errorf("ValidateName(%q) = nil, want an error", bad)
		}
	}
}

func TestCanonicalName(t *testing.T) {
	for in, want := range map[string]string{
		"attributes.http.status_code":               "attributes.http.status_code",
		`attributes."http".status_code`:             "attributes.http.status_code",
		`attributes.label."com.dokku.process-type"`: `attributes.label."com.dokku.process-type"`,
		`attributes.label."app.kubernetes.io/name"`: `attributes.label."app.kubernetes.io/name"`,
		"attributes.a b":                            `attributes."a b"`,
	} {
		got, err := promote.CanonicalName(in)
		if err != nil || got != want {
			t.Errorf("CanonicalName(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

func TestValueSQLQuotedPath(t *testing.T) {
	f := promote.Field{Name: `attributes.label."it's.a/key"`, Type: promote.TypeString}
	want := `json_extract_string(attributes, '$.label."it''s.a/key"')`
	if got := promote.ValueSQL(f); got != want {
		t.Errorf("ValueSQL = %s; want %s", got, want)
	}
	if got := promote.ValueSQL(promote.Field{Name: "attributes.http.status", Type: promote.TypeString}); got != "json_extract_string(attributes, '$.http.status')" {
		t.Errorf("bare ValueSQL changed: %s", got)
	}
	if got := promote.ValueSQL(promote.Field{Name: "attributes.a.*", Type: promote.TypeString}); got != "CAST(NULL AS VARCHAR)" {
		t.Errorf("invalid ValueSQL = %s", got)
	}
}

func TestSetSnapshot(t *testing.T) {
	var nilSet *promote.Set
	if nilSet.Snapshot().Len() != 0 {
		t.Fatal("nil set promotes fields")
	}
	s := promote.NewSet([]promote.Field{{Name: "attributes.b", Type: promote.TypeBool}, {Name: "attributes.a", Type: promote.TypeNumber}})
	snap := s.Snapshot()
	s.Store(nil)
	if snap.Len() != 2 || s.Snapshot().Len() != 0 {
		t.Fatalf("snapshot not isolated from Store: %d, %d", snap.Len(), s.Snapshot().Len())
	}
	if f := snap.Fields(); f[0].Name != "attributes.a" || f[1].Name != "attributes.b" {
		t.Errorf("Fields not sorted: %v", f)
	}
	if f, ok := snap.Lookup("attributes.a"); !ok || f.Type != promote.TypeNumber || f.Path() != "a" {
		t.Errorf("Lookup = %v, %v", f, ok)
	}
}
