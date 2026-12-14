package query

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// The open segment's limit is read from current_setting('memory_limit')
// (#240); a size that does not parse, or is 0, gives today's statements.
func TestParseDuckDBSize(t *testing.T) {
	for _, c := range []struct {
		in   string
		want int64
	}{
		{"122.0 MiB", 122 << 20},
		{"1.0 GiB", 1 << 30},
		{"64.0 MiB", 64 << 20},
		{"976.5 KiB", 999936},
		{"512 bytes", 512},
		{"0 bytes", -1},
		{"", -1},
		{"lots", -1},
		{"12 parsecs", -1},
		{"NaN MiB", -1},
	} {
		got, err := parseDuckDBSize(c.in)
		if c.want < 0 {
			if err == nil {
				t.Errorf("%q = %d, want an error", c.in, got)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%q = %d, %v; want %d", c.in, got, err, c.want)
		}
	}
}

// Each facet's estimated width a row, for each field kind, on the open
// segment and from a sealed footer.
func TestFacetScanWidths(t *testing.T) {
	promoted := promote.NewSnapshot([]promote.Field{
		{Name: "attributes.status", Type: promote.TypeNumber},
		{Name: "attributes.ok", Type: promote.TypeBool},
		{Name: "attributes.user", Type: promote.TypeString},
	})
	for _, c := range []struct {
		field string
		want  int64
	}{
		{"host", 16 + 32},
		{"service", 16 + 32},
		{"attributes.request_id", 16 + 4*1024},
		{"attributes.status", 16},
		{"attributes.ok", 16},
		{"attributes.user", 16 + 4*1024},
	} {
		if got := openFacetWidth(c.field, promoted, 1024); got != c.want {
			t.Errorf("open %s: %d, want %d", c.field, got, c.want)
		}
	}
	f := &footer{
		layout: Layout{"attributes.status": "DOUBLE", "attributes.user": "VARCHAR"},
		perRow: map[string]int64{"host": 7, "service": 40, "attributes": 120, "attributes.user": 9, "attributes.status": 8},
	}
	for _, c := range []struct {
		field string
		want  int64
	}{
		// A dictionary-encoded figure under 32 reads as 32.
		{"host", 16 + 32},
		{"service", 16 + 40},
		{"source", 16 + 32}, // not in the footer
		{"attributes.request_id", 16 + 120},
		{"attributes.status", 16},
		{"attributes.user", 16 + 32},
		// Promoted, but this file stores it in the attributes text.
		{"attributes.ok", 16 + 120},
	} {
		if got := sealedFacetWidth(c.field, promoted, f); got != c.want {
			t.Errorf("sealed %s: %d, want %d", c.field, got, c.want)
		}
	}
}

// B = floor(L / share / w).
func TestFacetScanRows(t *testing.T) {
	defer func(old int64) { facetScanShare = old }(facetScanShare)
	facetScanShare = 8
	for _, c := range []struct {
		limit, width, want int64
	}{
		{128 << 20, 192, (128 << 20) / 8 / 192},
		{122 << 20, 4*48 + 16 + 4096, (122 << 20) / 8 / (4*48 + 16 + 4096)},
		{64_000_000, 1040, 64_000_000 / 8 / 1040},
		{100, 192, 0},
		{0, 192, 0},
		{128 << 20, 0, 0},
	} {
		if got := facetScanRows(c.limit, c.width); got != c.want {
			t.Errorf("L %d, w %d: B %d, want %d", c.limit, c.width, got, c.want)
		}
	}
}

// A filter on time alone runs today's statements; any other filter or
// a search runs facet_scan.
func TestFacetScan_TimeOnlyRouting(t *testing.T) {
	for _, c := range []struct {
		name   string
		filter Node
		search string
		want   bool
	}{
		{"none", nil, "", true},
		{"service:api", Leaf{Field: "service", Op: OpEq, Value: "api"}, "", false},
		{"source:x", Leaf{Field: "source", Op: OpEq, Value: "x"}, "", false},
		{"term", nil, "needle", false},
		{"@attr:x", Leaf{Field: "attributes.attr", Op: OpEq, Value: "x"}, "", false},
	} {
		w, err := newSegmentWhere(c.filter, promote.Snapshot{}, nil, CompileSearch(c.search))
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := timeOnly(w); got != c.want {
			t.Errorf("%s: time-only %v, want %v", c.name, got, c.want)
		}
	}
}

// facet_scan scans its source once, materializes m and each first pass
// as CTEs, and with insertion order off its LIMIT is the streaming one
// that runs on every thread, on a sealed file and on a table alike.
func TestFacetScan_Explain(t *testing.T) {
	ctx := context.Background()
	conn, err := duckdb.OpenWith(ctx, "", duckdb.OpenOptions{MemoryLimit: "256MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := conn.Conn()
	path := filepath.Join(t.TempDir(), "seg.parquet")
	if _, err := db.ExecContext(ctx, `CREATE TABLE ev AS SELECT 'api' AS service, 'info' AS level, 'default' AS source, 'h-' || (i % 5000) AS host,
		'{"k":"v' || (i % 7) || '"}' AS attributes, 'needle ' || i AS message, 'needle ' || i AS raw FROM range(100000) r(i)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "COPY ev TO '"+path+"' (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, facetUnorderedSQL); err != nil {
		t.Fatal(err)
	}
	w, err := newSegmentWhere(nil, promote.Snapshot{}, nil, CompileSearch("needle"))
	if err != nil {
		t.Fatal(err)
	}
	exact := []*facetJob{{spec: FacetSpec{Field: "service"}, exact: true}, {spec: FacetSpec{Field: "level"}, exact: true}}
	approx := []*facetJob{{spec: FacetSpec{Field: "host"}, k: 200}, {spec: FacetSpec{Field: "attributes.k"}, k: 200}}
	for _, src := range []string{"ev", "read_parquet('" + path + "')"} {
		sqlText, args, err := buildFacetScan(src, nil, exact, approx, promote.Snapshot{}, w, 1001, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := db.QueryContext(ctx, "EXPLAIN (FORMAT json) "+sqlText, args...)
		if err != nil {
			t.Fatalf("EXPLAIN: %v", err)
		}
		var plan strings.Builder
		for rows.Next() {
			var k, v string
			if err := rows.Scan(&k, &v); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(v)
		}
		rows.Close()
		var tree []planNode
		if err := json.Unmarshal([]byte(plan.String()), &tree); err != nil {
			t.Fatalf("%s: plan: %v\n%s", src, err, plan.String())
		}
		ops := map[string]int{}
		var ctes []string
		var walk func(n planNode)
		walk = func(n planNode) {
			ops[strings.TrimSpace(n.Name)]++
			if strings.TrimSpace(n.Name) == "CTE" {
				ctes = append(ctes, fmt.Sprint(n.Extra["CTE Name"]))
			}
			for _, c := range n.Children {
				walk(c)
			}
		}
		for _, n := range tree {
			walk(n)
		}
		if ops["STREAMING_LIMIT"] != 1 || ops["LIMIT"] != 0 {
			t.Errorf("%s: limits %d streaming, %d ordered; want the streaming one: %v", src, ops["STREAMING_LIMIT"], ops["LIMIT"], ops)
		}
		if scans := ops["READ_PARQUET"] + ops["SEQ_SCAN"] + ops["TABLE_SCAN"]; scans != 1 {
			t.Errorf("%s: %d scans of the source, want 1: %v", src, scans, ops)
		}
		sort.Strings(ctes)
		if !reflect.DeepEqual(ctes, []string{"a0", "a1", "m"}) {
			t.Errorf("%s: CTEs %v, want m and each first pass", src, ctes)
		}
	}
}

// planNode is a node of EXPLAIN (FORMAT json).
type planNode struct {
	Name     string         `json:"name"`
	Children []planNode     `json:"children"`
	Extra    map[string]any `json:"extra_info"`
}
