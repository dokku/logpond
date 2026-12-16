package limits

import "testing"

func sealThreadsNamed(t *testing.T, r Result) Named {
	t.Helper()
	for _, n := range r.Named() {
		if n.Name == "duckdb.seal_threads" {
			return n
		}
	}
	t.Fatal("no duckdb.seal_threads")
	return Named{}
}

func TestDerive_SealThreads(t *testing.T) {
	// Derived, it is 1 at every size and seal limit (#141): several
	// threads are an opt-in.
	for _, tc := range []struct {
		load Load
		cpus float64
	}{
		{Load{kb, 1000}, 16}, {Load{8 * kb, 1000}, 4}, {Load{16 * kb, 100}, 16}, {Load{32 * kb, 100}, 4}, {Load{32 * kb, 1000}, 16},
	} {
		r := Derive(tc.load, Overrides{}, GoMem{}, Host{CPUs: tc.cpus}, Stopgap)
		if r.SealThreads != 1 || r.SealThreadsSource != Derived {
			t.Errorf("%v on %g CPUs: %d %s, want 1 derived", tc.load, tc.cpus, r.SealThreads, r.SealThreadsSource)
		}
		if n := sealThreadsNamed(t, r); n.Value != 1 || n.Unit != UnitThreads || n.Source != Derived {
			t.Errorf("named = %+v", n)
		}
	}
	// An explicit seal limit of 1GB or 1GiB derives 1 as well.
	for _, seal := range []string{"1GB", "1GiB"} {
		r := Derive(Load{8 * kb, 1000}, Overrides{SealLimit: seal}, GoMem{}, Host{CPUs: 4}, Stopgap)
		if r.SealThreads != 1 || r.SealThreadsSource != Derived {
			t.Errorf("memory_limits.seal %s: %d %s, want 1 derived", seal, r.SealThreads, r.SealThreadsSource)
		}
	}
}

func TestDerive_SealThreadsOverride(t *testing.T) {
	// Above 4, or above the host's CPUs, is capped, with an info line.
	r := Derive(Load{32 * kb, 100}, Overrides{SealThreads: 16}, GoMem{}, Host{CPUs: 8}, Stopgap)
	if r.SealThreads != 4 || r.SealThreadsSource != Capped || !containsAny(r.Infos, "duckdb.seal_threads=16 is capped to 4") {
		t.Errorf("16 on 8 CPUs: %d %s %v", r.SealThreads, r.SealThreadsSource, r.Infos)
	}
	r = Derive(Load{32 * kb, 100}, Overrides{SealThreads: 3}, GoMem{}, Host{CPUs: 1.5}, Stopgap)
	if r.SealThreads != 2 || r.SealThreadsSource != Capped {
		t.Errorf("3 on 1.5 CPUs: %d %s, want 2 capped", r.SealThreads, r.SealThreadsSource)
	}
	// Within the cap it is explicit, and the memory and ingest terms
	// don't apply, but a seal limit under 128MB a thread warns.
	r = Derive(Load{kb, 1000}, Overrides{SealThreads: 2}, GoMem{}, Host{CPUs: 8}, Stopgap)
	if r.SealThreads != 2 || r.SealThreadsSource != Explicit {
		t.Errorf("2 at 1KB: %d %s, want 2 explicit", r.SealThreads, r.SealThreadsSource)
	}
	if !containsAny(r.Warnings, "may run out of memory and fall back to one thread") {
		t.Errorf("no warning for 2 threads in 64MB: %v", r.Warnings)
	}
	if n := sealThreadsNamed(t, r); n.Source != Explicit || n.Value != 2 {
		t.Errorf("named = %+v", n)
	}
	// With CPUs unknown only the cap of 4 applies.
	r = Derive(Load{32 * kb, 100}, Overrides{SealThreads: 3}, GoMem{}, Host{}, Stopgap)
	if r.SealThreads != 3 || r.SealThreadsSource != Explicit {
		t.Errorf("3 with CPUs unknown: %d %s, want 3 explicit", r.SealThreads, r.SealThreadsSource)
	}
}

func TestRecheck_SealThreads(t *testing.T) {
	prev := Derive(Load{32 * kb, 100}, Overrides{SealThreads: 4}, GoMem{}, Host{CPUs: 4}, Stopgap)
	_, infos := Recheck(prev, Host{CPUs: 2})
	if !containsAny(infos, "host has 2 CPUs now; restart to apply duckdb.seal_threads 2 (now 4)") {
		t.Errorf("infos = %v", infos)
	}
	_, infos = Recheck(prev, Host{CPUs: 4})
	if containsAny(infos, "duckdb.seal_threads") {
		t.Errorf("unchanged host infos = %v", infos)
	}
	// Derived, it is 1 on any host.
	prev = Derive(Load{32 * kb, 100}, Overrides{}, GoMem{}, Host{CPUs: 4}, Stopgap)
	if _, infos = Recheck(prev, Host{CPUs: 2}); containsAny(infos, "duckdb.seal_threads") {
		t.Errorf("derived infos = %v", infos)
	}
}
