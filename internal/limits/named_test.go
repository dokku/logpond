package limits

import (
	"reflect"
	"strings"
	"testing"
)

// TestNamed_CoversEveryLimit gives every Limit field of a Result, and
// every signed integer field counting rows or threads, a distinct sentinel and
// checks each appears exactly once in Named(). A new limit fails here
// until Named() lists it, and then GET /api/admin/config shows it with
// no change of its own (#202).
func TestNamed_CoversEveryLimit(t *testing.T) {
	var r Result
	r.GoMem = GoMem{Mode: GoMemUnset}
	v := reflect.ValueOf(&r).Elem()
	limitType := reflect.TypeOf(Limit{})
	sentinels := map[int64]string{}
	next := int64(1_000_003)
	for i := 0; i < v.NumField(); i++ {
		f := v.Type().Field(i)
		if !f.IsExported() {
			continue
		}
		switch {
		case f.Type == limitType:
			v.Field(i).Set(reflect.ValueOf(Limit{Bytes: next, Source: Derived}))
		case isSignedInt(f.Type.Kind()) && (strings.HasSuffix(f.Name, "Rows") || strings.Contains(f.Name, "Threads")):
			v.Field(i).SetInt(next)
		default:
			continue
		}
		sentinels[next] = f.Name
		next += 7919
	}
	if len(sentinels) == 0 {
		t.Fatal("no limits found in Result")
	}
	seen := map[int64]int{}
	for _, n := range r.Named() {
		seen[n.Value]++
	}
	for s, name := range sentinels {
		if seen[s] != 1 {
			t.Errorf("Result.%s appears %d times in Named(), want once", name, seen[s])
		}
	}
}

func TestNamed_Sources(t *testing.T) {
	o := Overrides{Inflight: 64 << 20}
	// A host too small for the derived ring buffer at 1KB and 10,000/s,
	// with one CPU where the open limit holds 7 reader threads.
	r := Derive(Load{kb, 10000}, o, GoMem{}, Host{MemoryBytes: 1 << 30, CPUs: 1}, Stopgap)
	got := map[string]Named{}
	for _, n := range r.Named() {
		if _, dup := got[n.Name]; dup {
			t.Errorf("duplicate name %s", n.Name)
		}
		got[n.Name] = n
	}
	for name, want := range map[string]Source{
		"memory_limits.duckdb":          Derived,
		"memory_limits.ingest_requests": Explicit,
		"memory_limits.ring_buffer":     Capped,
		"storage.active_row_group_rows": Derived,
		"duckdb.open_threads":           Capped,
	} {
		if got[name].Source != want {
			t.Errorf("%s source = %q, want %q (%+v)", name, got[name].Source, want, got[name])
		}
	}
	if n := got["memory_limits.duckdb"]; n.Setting != r.OpenLimit || n.Unit != UnitBytes || n.Value != r.Open.Bytes {
		t.Errorf("duckdb = %+v", n)
	}
	if n := got["storage.active_row_group_rows"]; n.Unit != UnitRows || n.Value != int64(r.RowGroupRows) {
		t.Errorf("rows = %+v", n)
	}
	if n := got["duckdb.open_threads"]; n.Unit != UnitThreads || n.Value != 1 {
		t.Errorf("threads = %+v", n)
	}
}

func TestNamed_ThreadsDerivedWhenCPUsSuffice(t *testing.T) {
	// 1KB at the defaults: 128MB holds 7 reader threads of 16MiB.
	r := Derive(Load{kb, 1000}, Overrides{}, GoMem{}, Host{CPUs: 16}, Stopgap)
	for _, n := range r.Named() {
		if n.Name == "duckdb.open_threads" {
			if n.Value != 7 || n.Source != Derived {
				t.Errorf("threads = %+v, want 7 derived", n)
			}
			return
		}
	}
	t.Fatal("no duckdb.open_threads")
}

func TestNamed_GoMemOff(t *testing.T) {
	r := Derive(Load{kb, 1000}, Overrides{}, GoMem{Mode: GoMemOff}, Host{}, Stopgap)
	for _, n := range r.Named() {
		if n.Name == "GOMEMLIMIT" {
			if n.Value != 0 || n.Source != Explicit || n.Setting != "off" {
				t.Errorf("GOMEMLIMIT = %+v", n)
			}
			return
		}
	}
	t.Fatal("no GOMEMLIMIT")
}

func isSignedInt(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return true
	}
	return false
}
