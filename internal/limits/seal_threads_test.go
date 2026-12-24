package limits

import (
	"testing"
	"time"
)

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
	// Derived, it is 2 only where it was measured (#322): 32KB events or
	// more, a window of at most SealThreadsWindowBytes, a seal limit of
	// 1GB or more and floor(c - u_i) at least 2. Never 4.
	l32 := Load{32 * kb, 100}
	for _, tc := range []struct {
		name   string
		load   Load
		window time.Duration
		cpus   float64
		want   int
	}{
		{"32KB at 100/s on 4 CPUs", l32, 0, 4, 2},
		{"32KB at 100/s on 16 CPUs", l32, 0, 16, 2},
		{"32KB at 100/s, an explicit 1h window", l32, time.Hour, 4, 2},
		{"64KB at 50/s", Load{64 * kb, 50}, 0, 4, 2},
		{"32KB at 100/s, a 30m window", l32, 30 * time.Minute, 4, 2},
		{"32KB at 1,000/s, a 6m window, 16 CPUs", Load{32 * kb, 1000}, 6 * time.Minute, 16, 2},
		{"31KB", Load{31 * kb, 100}, 0, 4, 1},
		{"8KB", Load{8 * kb, 1000}, 0, 4, 1},
		{"1KB", Load{kb, 1000}, 0, 16, 1},
		{"32KB at 1,000/s", Load{32 * kb, 1000}, 0, 16, 1},
		{"32KB at 101/s", Load{32 * kb, 101}, 0, 4, 1},
		{"32KB at 100/s, a 2h window", l32, 2 * time.Hour, 4, 1},
		{"32KB at 100/s, a 1h1s window", l32, time.Hour + time.Second, 4, 1},
		{"32,769B at 100/s, 360,000 bytes over", Load{32*kb + 1, 100}, 0, 4, 1},
		{"32KB at 1,000/s, a 7m window, 16 CPUs", Load{32 * kb, 1000}, 7 * time.Minute, 16, 1},
		{"32KB at 1,000/s, a 6m window, 4 CPUs (floor(4 - 1.49) = 2)", Load{32 * kb, 1000}, 6 * time.Minute, 4, 2},
		{"32KB at 1,000/s, a 6m window, 3 CPUs (floor(3 - 1.49) = 1)", Load{32 * kb, 1000}, 6 * time.Minute, 3, 1},
		{"1 CPU", l32, 0, 1, 1},
		{"2 CPUs (floor(2 - 0.15) = 1)", l32, 0, 2, 1},
		{"2.2 CPUs (floor(2.2 - 0.15) = 2)", l32, 0, 2.2, 2},
		{"2.1 CPUs (floor(2.1 - 0.15) = 1)", l32, 0, 2.1, 1},
		{"CPUs unknown", l32, 0, 0, 1},
	} {
		r := Derive(tc.load, Overrides{SegmentWindow: tc.window}, GoMem{}, Host{CPUs: tc.cpus}, PRD86)
		if r.SealThreads != tc.want || r.SealThreadsSource != Derived {
			t.Errorf("%s: %d %s, want %d derived", tc.name, r.SealThreads, r.SealThreadsSource, tc.want)
		}
		if n := sealThreadsNamed(t, r); n.Value != int64(tc.want) || n.Unit != UnitThreads || n.Source != Derived {
			t.Errorf("%s: named = %+v", tc.name, n)
		}
		if len(r.Warnings) > 0 && containsAny(r.Warnings, "duckdb.seal_threads") {
			t.Errorf("%s: a derived count warns: %v", tc.name, r.Warnings)
		}
		// Slices of L_s / 16 go with derived threads, 8MB slices (0)
		// otherwise.
		want := int64(0)
		if tc.want > 1 {
			want = r.Seal.Bytes / SealThreadsSliceDiv
		}
		if r.SealSliceBytes != want {
			t.Errorf("%s: slices %d, want %d", tc.name, r.SealSliceBytes, want)
		}
	}
	// The bound is 32KB at 100/s for an hour, exactly.
	if SealThreadsWindowBytes != 32*kb*100*3600 {
		t.Errorf("SealThreadsWindowBytes = %d", SealThreadsWindowBytes)
	}
	// At 32KB and 100/s the seal limit is 1GiB: slices of 64MiB.
	if r := Derive(l32, Overrides{}, GoMem{}, Host{CPUs: 4}, PRD86); r.Seal.Bytes != 1<<30 || r.SealSliceBytes != 64<<20 {
		t.Errorf("32KB: seal limit %d, slices %d", r.Seal.Bytes, r.SealSliceBytes)
	}
	// Keyed on the event size, not the seal limit: an explicit seal
	// limit of 1GB or 1GiB at 8KB derives 1.
	for _, seal := range []string{"1GB", "1GiB"} {
		r := Derive(Load{8 * kb, 100}, Overrides{SealLimit: seal}, GoMem{}, Host{CPUs: 4}, PRD86)
		if r.SealThreads != 1 || r.SealThreadsSource != Derived || r.SealSliceBytes != 0 {
			t.Errorf("memory_limits.seal %s at 8KB: %d %s, slices %d, want 1 derived", seal, r.SealThreads, r.SealThreadsSource, r.SealSliceBytes)
		}
	}
	// An explicit seal limit at 32KB under 1GB derives 1 (the user's
	// "Require L_s >= 1GB"), so derived threads never get 8MB slices.
	for _, tc := range []struct {
		seal   string
		want   int
		slices int64
	}{
		{"256MB", 1, 0}, {"999MB", 1, 0}, {"1GB", 2, 62_500_000}, {"2GiB", 2, 134_217_728},
	} {
		r := Derive(l32, Overrides{SealLimit: tc.seal}, GoMem{}, Host{CPUs: 4}, PRD86)
		if r.SealThreads != tc.want || r.SealThreadsSource != Derived || r.SealSliceBytes != tc.slices || containsAny(r.Warnings, "duckdb.seal_threads") {
			t.Errorf("memory_limits.seal %s at 32KB: %d %s, slices %d, warnings %v; want %d, slices %d", tc.seal, r.SealThreads, r.SealThreadsSource, r.SealSliceBytes, r.Warnings, tc.want, tc.slices)
		}
	}
	// An explicit duckdb.seal_threads keeps 8MB slices: 1 stays 1, 3 is 3.
	for _, n := range []int{1, 3} {
		r := Derive(l32, Overrides{SealThreads: n}, GoMem{}, Host{CPUs: 4}, PRD86)
		if r.SealThreads != n || r.SealThreadsSource != Explicit || r.SealSliceBytes != 0 {
			t.Errorf("seal_threads %d: %d %s, slices %d, want %d explicit and 8MB slices", n, r.SealThreads, r.SealThreadsSource, r.SealSliceBytes, n)
		}
	}
}

func TestDerive_SealThreadsOverride(t *testing.T) {
	// Above 4, or above the host's CPUs, is capped, with an info line.
	r := Derive(Load{32 * kb, 100}, Overrides{SealThreads: 16}, GoMem{}, Host{CPUs: 8}, PRD86)
	if r.SealThreads != 4 || r.SealThreadsSource != Capped || !containsAny(r.Infos, "duckdb.seal_threads=16 is capped to 4") {
		t.Errorf("16 on 8 CPUs: %d %s %v", r.SealThreads, r.SealThreadsSource, r.Infos)
	}
	r = Derive(Load{32 * kb, 100}, Overrides{SealThreads: 3}, GoMem{}, Host{CPUs: 1.5}, PRD86)
	if r.SealThreads != 2 || r.SealThreadsSource != Capped {
		t.Errorf("3 on 1.5 CPUs: %d %s, want 2 capped", r.SealThreads, r.SealThreadsSource)
	}
	// Within the cap it is explicit, and the memory and ingest terms
	// don't apply, but a seal limit under 128MB a thread warns.
	r = Derive(Load{kb, 1000}, Overrides{SealThreads: 2}, GoMem{}, Host{CPUs: 8}, PRD86)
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
	r = Derive(Load{32 * kb, 100}, Overrides{SealThreads: 3}, GoMem{}, Host{}, PRD86)
	if r.SealThreads != 3 || r.SealThreadsSource != Explicit {
		t.Errorf("3 with CPUs unknown: %d %s, want 3 explicit", r.SealThreads, r.SealThreadsSource)
	}
}

func TestRecheck_SealThreads(t *testing.T) {
	prev := Derive(Load{32 * kb, 100}, Overrides{SealThreads: 4}, GoMem{}, Host{CPUs: 4}, PRD86)
	_, infos := Recheck(prev, Host{CPUs: 2})
	if !containsAny(infos, "host has 2 CPUs now; restart to apply duckdb.seal_threads 2 (now 4)") {
		t.Errorf("infos = %v", infos)
	}
	_, infos = Recheck(prev, Host{CPUs: 4})
	if containsAny(infos, "duckdb.seal_threads") {
		t.Errorf("unchanged host infos = %v", infos)
	}
	// Derived at 32KB it follows the host's CPUs too (#322).
	prev = Derive(Load{32 * kb, 100}, Overrides{}, GoMem{}, Host{CPUs: 4}, PRD86)
	if _, infos = Recheck(prev, Host{CPUs: 2}); !containsAny(infos, "host has 2 CPUs now; restart to apply duckdb.seal_threads 1 (now 2)") {
		t.Errorf("derived infos = %v", infos)
	}
	// Derived at 8KB, it is 1 on any host.
	prev = Derive(Load{8 * kb, 1000}, Overrides{}, GoMem{}, Host{CPUs: 4}, PRD86)
	if _, infos = Recheck(prev, Host{CPUs: 2}); containsAny(infos, "duckdb.seal_threads") {
		t.Errorf("derived 8KB infos = %v", infos)
	}
}
