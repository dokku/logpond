package metrics

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/limits"
)

// series gathers the registry's #192 series as "name{labels} value".
func series(t *testing.T, m *Metrics) []string {
	t.Helper()
	mfs, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, mf := range mfs {
		name := mf.GetName()
		if name != "logpond_limit_bytes" && name != "logpond_active_row_group_rows" && name != "logpond_host_memory_bytes" && name != "logpond_host_cpus" {
			continue
		}
		for _, mt := range mf.GetMetric() {
			var labels []string
			for _, l := range mt.GetLabel() {
				labels = append(labels, fmt.Sprintf("%s=%q", l.GetName(), l.GetValue()))
			}
			out = append(out, fmt.Sprintf("%s{%s} %v", name, strings.Join(labels, ","), mt.GetGauge().GetValue()))
		}
	}
	sort.Strings(out)
	return out
}

func TestSetLimits(t *testing.T) {
	m := New(Options{})
	r := limits.Derive(limits.Load{EventSize: 1024, Rate: 1000}, limits.Overrides{RingBuffer: 10 << 20}, limits.GoMem{}, limits.Host{MemoryBytes: 4 << 30, CPUs: 2}, limits.Stopgap)
	m.SetLimits(r)
	want := []string{
		`logpond_active_row_group_rows{source="derived"} 16384`,
		`logpond_host_cpus{} 2`,
		`logpond_host_memory_bytes{} 4.294967296e+09`,
		`logpond_limit_bytes{limit="checkpoint",source="derived"} 1.6777216e+07`,
		`logpond_limit_bytes{limit="checkpoint_during_seal",source="derived"} 3.3554432e+07`,
		`logpond_limit_bytes{limit="duckdb_open",source="derived"} 1.28e+08`,
		`logpond_limit_bytes{limit="duckdb_seal",source="derived"} 6.4e+07`,
		`logpond_limit_bytes{limit="go_memory",source="derived"} 2.5165824e+08`,
		`logpond_limit_bytes{limit="ingest_requests",source="derived"} 3.3554432e+07`,
		`logpond_limit_bytes{limit="ring_buffer",source="explicit"} 1.048576e+07`,
		`logpond_limit_bytes{limit="sealed_reads",source="derived"} 1.09051904e+08`,
	}
	if got := series(t, m); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	// Unknown host and GOMEMLIMIT=off: those series are absent.
	r = limits.Derive(limits.Load{EventSize: 1024, Rate: 1000}, limits.Overrides{}, limits.GoMem{Mode: limits.GoMemOff}, limits.Host{}, limits.Stopgap)
	m.SetLimits(r)
	for _, s := range series(t, m) {
		if strings.HasPrefix(s, "logpond_host_") || strings.Contains(s, "go_memory") {
			t.Errorf("unexpected series %s", s)
		}
	}
}
