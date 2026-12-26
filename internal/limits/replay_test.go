package limits

import "testing"

// #443: what a raised replay may use on small and large hosts, at the
// default settings.
func TestReplayCeiling443(t *testing.T) {
	host := func(mib int64) Host { return Host{MemoryBytes: mib * mi, CPUs: 2} }
	normal := derive(1*kb, 1000).Open.Bytes
	for _, tc := range []struct {
		name     string
		host     Host
		use      ReplayUse
		min, max int64
	}{
		{"unknown memory", Host{}, ReplayUse{}, 4 * normal, 4 * normal},
		// The model's worst case (711MiB) is over what 512MB holds, so a
		// replay gets the normal limit and no more.
		{"512MB, a start", host(512), ReplayUse{Startup: true}, normal, normal},
		{"512MB, running", host(512), ReplayUse{SealShare: true}, normal, normal},
		{"1GB, a start", host(1024), ReplayUse{Startup: true}, 400 * mi, 480 * mi},
		{"1GB, a start with a segment open", host(1024), ReplayUse{Startup: true, Open: 1}, 280 * mi, 360 * mi},
		{"1GB, the seal loop", host(1024), ReplayUse{SealShare: true}, 180 * mi, 250 * mi},
		{"1GB, the open segment", host(1024), ReplayUse{OpenShare: true}, 180 * mi, 250 * mi},
		{"1GB, neither", host(1024), ReplayUse{}, normal, normal},
		{"2GB, a start", host(2048), ReplayUse{Startup: true}, 1200 * mi, 1300 * mi},
		{"2GB, the seal loop", host(2048), ReplayUse{SealShare: true}, 1000 * mi, 1100 * mi},
	} {
		r := Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{}, tc.host, PRD86)
		got := ReplayCeiling(r, tc.host, tc.use)
		if got < tc.min || got > tc.max {
			t.Errorf("%s: %d MiB, want %d to %d", tc.name, got/mi, tc.min/mi, tc.max/mi)
		}
		if h := float64(tc.host.MemoryBytes); h > 0 && got > normal && float64(got)*Headroom > h {
			t.Errorf("%s: %d MiB does not fit the host with its headroom", tc.name, got/mi)
		}
	}
	// Raising the setting raises the least a replay gets.
	up := Derive(Load{1 * kb, 1000}, Overrides{OpenLimit: "512MB"}, GoMem{}, host(512), PRD86)
	if got := ReplayCeiling(up, host(512), ReplayUse{}); got < 512*mb {
		t.Errorf("with memory_limits.duckdb at 512MB: %d", got)
	}
}

// #443: how many segments beside one per window may be open.
func TestSpareOpen443(t *testing.T) {
	for _, tc := range []struct{ mib, want int64 }{{0, 1}, {512, 1}, {1024, 1}, {2048, 7}, {4096, 21}} {
		h := Host{MemoryBytes: tc.mib * mi, CPUs: 2}
		r := Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{}, h, PRD86)
		if got := SpareOpen(r, h); int64(got) != tc.want {
			t.Errorf("%dMiB: %d, want %d", tc.mib, got, tc.want)
		}
	}
	// The figures in docs/troubleshooting.md: a raised limit leaves room
	// for fewer.
	h := Host{MemoryBytes: 2048 * mi, CPUs: 2}
	for limit, want := range map[string]int{"128MB": 7, "256MB": 3, "512MB": 1} {
		if got := SpareOpen(Derive(Load{1 * kb, 1000}, Overrides{OpenLimit: limit}, GoMem{}, h, PRD86), h); got != want {
			t.Errorf("2GB with memory_limits.duckdb at %s: %d, want %d", limit, got, want)
		}
	}
}

// #443: at the default settings a full flush can be replayed under the
// limit a segment has while it seals, the lowest it is reopened under.
func TestFlushBatch443_ReplaysUnderTheSealLimit(t *testing.T) {
	for _, size := range []int64{500, 1 * kb, 2 * kb, 4 * kb, 8 * kb, 32 * kb} {
		r := derive(size, 1000)
		low := min(r.Open.Bytes, r.Seal.Bytes)
		if need := ReplayNeed(FlushBatchFor(r).Bytes); need > low {
			t.Errorf("%dB: a full flush needs %d to replay, over the limit of %d", size, need, low)
		}
	}
	for _, limit := range []int64{16 * mi, 64 * mb, 128 * mb, 1 << 30} {
		if ReplayNeed(ReplayFits(limit)) > limit {
			t.Errorf("ReplayFits(%d) does not fit", limit)
		}
	}
}
