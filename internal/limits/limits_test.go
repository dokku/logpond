package limits

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/config"
)

const kb = 1024

// noHost derives without a host cap.
var noHost = Host{}

func derive(size, rate int64) Result {
	return Derive(Load{size, rate}, Overrides{}, GoMem{}, noHost, PRD86)
}

// TestFormulas checks every limit at the 24 sizes and rates of PRD
// §8.6 in exact bytes. The 1,000/s rows are §8.6.3's table.
func TestFormulas(t *testing.T) {
	cases := []struct {
		size, rate                               int64
		rows                                     int
		open, seal, ring, inflight, c, cs, gomem int64
	}{
		{500, 1000, 16384, 128000000, 64000000, 52428800, 33554432, 64000000, 33554432, 251658240},
		{500, 2000, 16384, 128000000, 64000000, 52428800, 33554432, 64000000, 33554432, 251658240},
		{500, 5000, 16384, 128000000, 64000000, 52428800, 33554432, 64000000, 33554432, 251658240},
		{500, 10000, 16384, 128000000, 64000000, 100000000, 33554432, 64000000, 33554432, 332120576},
		{1024, 1000, 16384, 128000000, 64000000, 52428800, 33554432, 64000000, 33554432, 251658240},
		{1024, 2000, 16384, 128000000, 64000000, 52428800, 33554432, 64000000, 33554432, 251658240},
		{1024, 5000, 16384, 128000000, 64000000, 102400000, 33554432, 64000000, 33554432, 336920576},
		{1024, 10000, 16384, 128000000, 64000000, 204800000, 33554432, 64000000, 33554432, 541720576},
		{2048, 1000, 8192, 128000000, 67108864, 52428800, 33554432, 64000000, 33554432, 251658240},
		{2048, 2000, 8192, 128000000, 67108864, 81920000, 33554432, 64000000, 33554432, 295960576},
		{2048, 5000, 8192, 128000000, 67108864, 204800000, 33554432, 64000000, 33554432, 541720576},
		{2048, 10000, 8192, 128000000, 67108864, 409600000, 33554432, 64000000, 33554432, 951320576},
		{4096, 1000, 4096, 128000000, 134217728, 81920000, 33554432, 64000000, 64000000, 295960576},
		{4096, 2000, 4096, 128000000, 134217728, 163840000, 33554432, 64000000, 64000000, 459800576},
		{4096, 5000, 4096, 128000000, 134217728, 409600000, 33554432, 64000000, 64000000, 951320576},
		{4096, 10000, 4096, 128000000, 134217728, 819200000, 40960000, 64000000, 64000000, 1792737280},
		{8192, 1000, 2048, 134217728, 268435456, 163840000, 33554432, 64000000, 64000000, 459800576},
		{8192, 2000, 2048, 134217728, 268435456, 327680000, 33554432, 64000000, 64000000, 787480576},
		{8192, 5000, 2048, 134217728, 268435456, 819200000, 40960000, 64000000, 64000000, 1792737280},
		{8192, 10000, 2048, 134217728, 268435456, 1638400000, 81920000, 64000000, 64000000, 3554017280},
		{32768, 1000, 2048, 536870912, 1073741824, 655360000, 33554432, 134217728, 134217728, 1442840576},
		{32768, 2000, 2048, 536870912, 1073741824, 1310720000, 65536000, 134217728, 134217728, 2849505280},
		{32768, 5000, 2048, 536870912, 1073741824, 3276800000, 163840000, 134217728, 134217728, 7076577280},
		{32768, 10000, 2048, 536870912, 1073741824, 6553600000, 327680000, 134217728, 134217728, 14121697280},
	}
	for _, c := range cases {
		r := derive(c.size, c.rate)
		got := []int64{int64(r.RowGroupRows), r.Open.Bytes, r.Seal.Bytes, r.RingBuffer.Bytes, r.Inflight.Bytes, r.Checkpoint.Bytes, r.SealCheckpoint.Bytes, r.GoMemory.Bytes}
		want := []int64{int64(c.rows), c.open, c.seal, c.ring, c.inflight, c.c, c.cs, c.gomem}
		names := []string{"rows", "open", "seal", "ring", "inflight", "checkpoint", "seal checkpoint", "GOMEMLIMIT"}
		for i := range got {
			if got[i] != want[i] {
				t.Errorf("%dB at %d/s: %s = %d, want %d", c.size, c.rate, names[i], got[i], want[i])
			}
		}
	}
}

// TestDefaultsReproduceToday checks that the default config derives
// the values Logpond used before #192, except the checkpoint threshold,
// which #193 raised from 16MiB to 64MB.
func TestDefaultsReproduceToday(t *testing.T) {
	load, o, err := FromConfig(config.Defaults())
	if err != nil {
		t.Fatal(err)
	}
	r := Derive(load, o, GoMem{}, noHost, PRD86)
	if r.OpenLimit != "128MB" || r.SealLimit != "64MB" {
		t.Errorf("DuckDB limits = %q, %q; want 128MB, 64MB", r.OpenLimit, r.SealLimit)
	}
	for _, c := range []struct {
		name      string
		got, want int64
	}{
		{"rows", int64(r.RowGroupRows), 16384},                // duckdb.ActiveRowGroupSize
		{"ring", r.RingBuffer.Bytes, 50 << 20},                // ParseSize("50MB")
		{"inflight", r.Inflight.Bytes, 32 << 20},              // ParseSize("32MB")
		{"checkpoint", r.Checkpoint.Bytes, 64000000},          // CheckpointFloorBytes since #193
		{"seal checkpoint", r.SealCheckpoint.Bytes, 32 << 20}, // ParseSize("32MB")
		{"GOMEMLIMIT", r.GoMemory.Bytes, 240 << 20},
	} {
		if c.got != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}
	if len(r.Warnings) != 0 || len(r.Short) != 0 {
		t.Errorf("defaults warn: %v %v", r.Short, r.Warnings)
	}
}

func TestRowGroupRows(t *testing.T) {
	for size, want := range map[int64]int{
		1: 16384, 500: 16384, 1024: 16384, 1536: 10240, 2048: 8192, 3072: 4096, 4096: 4096, 8192: 2048, 32768: 2048, 1 << 20: 2048,
	} {
		if got := RowGroupRows(size); got != want {
			t.Errorf("RowGroupRows(%d) = %d, want %d", size, got, want)
		}
	}
}

func TestOverridesWin(t *testing.T) {
	o := Overrides{
		OpenLimit: "128MB", SealLimit: "256MB", RingBuffer: 10 << 20, Inflight: 8 << 20,
		Checkpoint: 20 << 20, SealCheckpoint: 24 << 20, RowGroupRows: 4096,
	}
	r := Derive(Load{32 * kb, 1000}, o, GoMem{}, noHost, PRD86)
	if r.OpenLimit != "128MB" || r.Open.Bytes != 128e6 || r.Open.Source != Explicit {
		t.Errorf("open = %q %+v", r.OpenLimit, r.Open)
	}
	if r.SealLimit != "256MB" || r.Seal.Bytes != 256e6 {
		t.Errorf("seal = %q %+v", r.SealLimit, r.Seal)
	}
	if r.RowGroupRows != 4096 || r.RowGroupSource != Explicit {
		t.Errorf("rows = %d %s", r.RowGroupRows, r.RowGroupSource)
	}
	for name, l := range map[string]Limit{"ring": r.RingBuffer, "inflight": r.Inflight, "checkpoint": r.Checkpoint, "seal checkpoint": r.SealCheckpoint} {
		if l.Source != Explicit {
			t.Errorf("%s source = %s", name, l.Source)
		}
	}
	if r.RingBuffer.Bytes != 10<<20 || r.Inflight.Bytes != 8<<20 || r.Checkpoint.Bytes != 20<<20 || r.SealCheckpoint.Bytes != 24<<20 {
		t.Errorf("explicit sizes not kept: %+v", r)
	}
}

// TestEffectiveRowsDrive checks that an explicit row count feeds the
// open limit and the checkpoint caps.
func TestEffectiveRowsDrive(t *testing.T) {
	r := Derive(Load{4 * kb, 1000}, Overrides{RowGroupRows: 65536}, GoMem{}, noHost, PRD86)
	if r.Open.Bytes != 2*65536*2*4096 || r.OpenLimit != "1073742KB" {
		t.Errorf("open = %d %q", r.Open.Bytes, r.OpenLimit)
	}
	// C = min(max(16 × S × R, 64MB), max(16MiB, L_open / 2)) = 65,536,000.
	if r.Checkpoint.Bytes != 65536000 {
		t.Errorf("checkpoint = %d", r.Checkpoint.Bytes)
	}
}

// TestSealFloorFollowsSmallOpenLimit keeps today's rule: an open limit
// under 64MB lowers the seal floor.
func TestSealFloorFollowsSmallOpenLimit(t *testing.T) {
	r := Derive(Load{1 * kb, 1000}, Overrides{OpenLimit: "32MB"}, GoMem{}, noHost, PRD86)
	if r.Seal.Bytes != 32768*1024 {
		t.Errorf("seal = %d, want %d", r.Seal.Bytes, 32768*1024)
	}
	if r.Checkpoint.Bytes != 16<<20 {
		t.Errorf("checkpoint = %d, want 16MiB (floored cap)", r.Checkpoint.Bytes)
	}
	// Between the two floors, half the open limit wins over the 64MB one.
	r = Derive(Load{1 * kb, 1000}, Overrides{OpenLimit: "96MB"}, GoMem{}, noHost, PRD86)
	if r.Checkpoint.Bytes != 48_000_000 {
		t.Errorf("checkpoint = %d, want 48000000 (half of 96MB)", r.Checkpoint.Bytes)
	}
	r = Derive(Load{500, 1000}, Overrides{OpenLimit: "32MB"}, GoMem{}, noHost, PRD86)
	if r.SealLimit != "32MB" {
		t.Errorf("seal = %q, want 32MB", r.SealLimit)
	}
}

func TestFormatDuckDB(t *testing.T) {
	for n, want := range map[int64]string{128e6: "128MB", 64e6: "64MB", 268435456: "268436KB", 134217728: "134218KB", 1073741824: "1073742KB"} {
		if got := FormatDuckDB(n); got != want {
			t.Errorf("FormatDuckDB(%d) = %q, want %q", n, got, want)
		}
	}
}

// table86 is PRD §8.6.4's table: the 1-CPU, 2GB verdict and the Needs
// column (CPUs, GiB, GB of disk) where it prints one. The worst case
// includes the sealed-read pool (#173), which flips RAM to "no" at 4KB
// and 5,000/s and 8KB and 2,000/s (and did at 2KB and 10,000/s until
// #370's k). #205's refit of N raised the RAM needed at 2KB and 5,000/s
// and 8KB and 1,000/s to 4GB. #200's refit of u_i moved 4KB at 1,000/s to
// fitting, and halved the cores needed at 4KB and 2,000/s, 8KB at 1,000
// and 2,000/s and every 32KB rate.
var table86 = []struct {
	size, rate      int64
	cpuOK, ramOK    bool
	cpus, ram, disk int64
}{
	{500, 1000, true, true, 0, 0, 0},
	{500, 2000, true, true, 0, 0, 0},
	{500, 5000, false, true, 2, 2, 188},
	{500, 10000, false, true, 4, 2, 375},
	{1024, 1000, true, true, 0, 0, 0},
	{1024, 2000, true, true, 0, 0, 0},
	{1024, 5000, false, true, 2, 2, 384},
	{1024, 10000, false, true, 4, 2, 769},
	{2048, 1000, true, true, 0, 0, 0}, // "fits on CPU, but 429s during seals": the 429s are #204
	{2048, 2000, false, true, 2, 2, 313},
	{2048, 5000, false, true, 4, 2, 782},
	{2048, 10000, false, true, 8, 4, 1563},
	{4096, 1000, true, true, 0, 0, 0}, // #205 and #200 carried it on 1 CPU
	{4096, 2000, false, true, 2, 2, 639},
	{4096, 5000, false, false, 8, 4, 1597},
	{4096, 10000, false, false, 16, 8, 3193},
	{8192, 1000, false, true, 2, 4, 656},
	{8192, 2000, false, false, 4, 4, 1312},
	{8192, 5000, false, false, 16, 8, 3281},
	{8192, 10000, false, false, 32, 16, 6562},
	{32768, 1000, false, false, 8, 8, 2831},
	{32768, 2000, false, false, 16, 16, 5662},
	{32768, 5000, false, false, 32, 32, 14156},
	{32768, 10000, false, false, 64, 64, 28312},
}

// TestTable86 ties the model to PRD §8.6.4 as printed, with the PRD's
// fit terms: the verdicts by the table's own criteria (CPU: ingest at
// most 0.7 of a core and a seal within 30 minutes beside it; memory:
// the uncapped worst case at most 2GiB, no headroom), and the Needs.
func TestTable86(t *testing.T) {
	for _, c := range table86 {
		load := Load{c.size, c.rate}
		r := Derive(load, Overrides{}, GoMem{}, noHost, PRD86)
		u := PRD86.IngestCores(load)
		cpuOK := u <= IngestCoreLimit && u+PRD86.SealSeconds(load)/SealWindowSeconds <= 1
		if cpuOK != c.cpuOK {
			t.Errorf("%dB at %d/s: CPU fits = %v, table says %v (u_i %.2f)", c.size, c.rate, cpuOK, c.cpuOK, u)
		}
		uncapped := PRD86.WorstMiB(load, 0, r.Open.Bytes, r.Seal.Bytes, r.SealedReads.Bytes, mib(r.GoMemory.Bytes))
		if ramOK := uncapped <= ReferenceHostMiB; ramOK != c.ramOK {
			t.Errorf("%dB at %d/s: RAM fits = %v (worst %.0fMiB), table says %v", c.size, c.rate, ramOK, uncapped, c.ramOK)
		}
		if c.cpus == 0 {
			continue
		}
		if int64(r.Needs.CPUs) != c.cpus {
			t.Errorf("%dB at %d/s: need %v CPUs, table says %d", c.size, c.rate, r.Needs.CPUs, c.cpus)
		}
		if r.Needs.MemoryBytes != c.ram<<30 {
			t.Errorf("%dB at %d/s: need %s, table says %dGB", c.size, c.rate, FormatBytes(r.Needs.MemoryBytes), c.ram)
		}
		if got := int64(math.Round(float64(r.Needs.DiskDay) / 1e9)); got != c.disk {
			t.Errorf("%dB at %d/s: need %dGB of disk, table says %d", c.size, c.rate, got, c.disk)
		}
	}
}

// TestCapAt2GiBMatchesTable: with the PRD's terms, what the host cap
// does on a 2GiB, 1-CPU host for each row of §8.6.4. "short" is a
// memory warning, with the buffers lowered as far as they go;
// "lowered" lowers them with no warning; "ok" is neither. The RAM
// column has no headroom and the cap budgets host / 1.25, so the two
// can disagree for a row between 1,638 and 2,048MiB: such a row is
// listed in gap (#173). #205's refit took 2KB at 10,000/s out of the
// gap; #362's lower k put it back (its worst case was 2,168MiB, and a
// lowered ring buffer fit it in 1,638MiB), and 2KB at 5,000/s now fits
// as derived. #367's lower k at 4KB puts 4KB at 5,000/s in the gap (its
// worst case is 2,285MiB). #370's lower k at 2KB takes 2KB at 10,000/s
// out of it again: its worst case, 1,962MiB, fits the RAM column, and
// it still starts on a lowered ring buffer.
func TestCapAt2GiBMatchesTable(t *testing.T) {
	outcome := map[[2]int64]string{
		{2048, 10000}: "lowered",
		{4096, 5000}:  "lowered", {4096, 10000}: "short",
		{8192, 1000}: "lowered",
		{8192, 2000}: "short", {8192, 5000}: "short", {8192, 10000}: "short",
		{32768, 1000}: "short", {32768, 2000}: "short", {32768, 5000}: "short", {32768, 10000}: "short",
	}
	// gap: RAM does not fit by the column, yet the cap lowers the
	// buffers enough to start without a warning.
	gap := map[[2]int64]bool{{4096, 5000}: true}
	for _, c := range table86 {
		key := [2]int64{c.size, c.rate}
		r := Derive(Load{c.size, c.rate}, Overrides{}, GoMem{}, Host{MemoryBytes: 2 << 30, CPUs: 1}, PRD86)
		short, lowered := hasShort(r.Short, ShortMemory), len(r.Lowered) > 0
		got := "ok"
		switch {
		case short && lowered:
			got = "short"
		case short:
			got = "short, nothing lowered"
		case lowered:
			got = "lowered"
		}
		want := outcome[key]
		if want == "" {
			want = "ok"
		}
		if got != want {
			t.Errorf("%dB at %d/s: cap = %s, want %s", c.size, c.rate, got, want)
		}
		if short && c.ramOK && !gap[key] {
			t.Errorf("%dB at %d/s: memory short, but the table says RAM fits and it is not a gap row", c.size, c.rate)
		}
		if !c.ramOK && !short && !gap[key] {
			t.Errorf("%dB at %d/s: RAM does not fit, but no memory warning and not a gap row", c.size, c.rate)
		}
	}
}

// TestN checks N = 113 + k(S) × E_w against hand-computed values
// (§8.6.2, #205, #362, #367, #370): k is 6.9MiB per GB at 1KB, 7.1 at 2KB,
// 7.8 at 4KB and 8.9 at 8KB, interpolated on log size and flat outside,
// so 8KB and up keep #205's 8.9; E_w is the window's event bytes in GB,
// with 0 meaning a 1h window.
func TestN(t *testing.T) {
	for _, c := range []struct {
		load   Load
		window time.Duration
		want   float64
	}{
		{Load{1 * kb, 1000}, 0, 113 + 6.9*3.6864},                             // 138.4
		{Load{1 * kb, 1000}, time.Hour, 113 + 6.9*3.6864},                     // 0 is 1h
		{Load{1 * kb, 1000}, 5 * time.Minute, 113 + 6.9*3.6864/12},            // 115.1
		{Load{1 * kb, 1000}, 24 * time.Hour, 113 + 6.9*3.6864*24},             // 723.5
		{Load{2 * kb, 1000}, 0, 113 + 7.1*7.3728},                             // 165.3
		{Load{4 * kb, 1000}, 0, 113 + 7.8*14.7456},                            // 228.0
		{Load{8 * kb, 1000}, 0, 113 + 8.9*29.4912},                            // 375.5
		{Load{500, 1000}, 0, 113 + 6.9*1.8},                                   // flat below 1KB
		{Load{32 * kb, 1000}, 0, 113 + 8.9*117.9648},                          // flat above 8KB
		{Load{3 * kb, 1000}, 0, 113 + (7.1+(7.8-7.1)*math.Log2(1.5))*11.0592}, // between 2KB and 4KB
		{Load{6 * kb, 1000}, 0, 113 + (7.8+(8.9-7.8)*math.Log2(1.5))*22.1184}, // between 4KB and 8KB
	} {
		if got := PRD86.N(c.load, c.window); math.Abs(got-c.want) > 1e-6 {
			t.Errorf("N(%dB at %d/s, %v) = %.3f, want %.3f", c.load.EventSize, c.load.Rate, c.window, got, c.want)
		}
	}
}

// TestSegmentWindowFromConfig: segment_window reaches the model through
// FromConfig, and a longer window raises the worst case by N's growth.
func TestSegmentWindowFromConfig(t *testing.T) {
	cfg := config.Defaults()
	cfg.SegmentWindow = "24h"
	load, o, err := FromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if o.SegmentWindow != 24*time.Hour {
		t.Fatalf("SegmentWindow = %v", o.SegmentWindow)
	}
	day := Derive(load, o, GoMem{}, noHost, PRD86)
	hour := Derive(load, Overrides{}, GoMem{}, noHost, PRD86)
	// 1KB at 1,000/s: 3.6864GB a window, 23 more hours at 6.9MiB per GB.
	if d, want := day.WorstMiB-hour.WorstMiB, 6.9*3.6864*23; math.Abs(d-want) > 1e-6 {
		t.Errorf("24h window adds %.1fMiB, want %.1f", d, want)
	}
	// A reload rechecks the host with the window the limits were derived
	// with: on 1.5GiB, 24h windows need more memory than the host has
	// (1,296.3MiB, 1,620.4MiB with headroom) and 1h windows don't.
	host := Host{MemoryBytes: 1536 << 20, CPUs: 2}
	fits := func(r Result) bool {
		warnings, _ := Recheck(r, host)
		for _, w := range warnings {
			if strings.Contains(w, "does not fit this host") {
				return false
			}
		}
		return true
	}
	if fits(day) {
		t.Errorf("reload with 24h windows on 1.5GiB: no memory warning")
	}
	if !fits(hour) {
		t.Errorf("reload with 1h windows on 1.5GiB: memory warning")
	}
}

// TestHostCapExamples are the plan's examples on a 2GiB host, with the
// PRD's terms.
func TestHostCapExamples(t *testing.T) {
	host := Host{MemoryBytes: 2 << 30, CPUs: 1}

	r := Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{}, host, PRD86)
	if len(r.Lowered) != 0 || len(r.Short) != 0 || len(r.Warnings) != 0 || len(r.Infos) != 0 {
		t.Errorf("1KB at 1,000/s on 2GiB: %+v %v %v %v", r.Lowered, r.Short, r.Warnings, r.Infos)
	}
	// N 138.4MiB (#205's refit with #362's k), the DuckDB limits, the
	// sealed-read pool's 104MiB (#173) and GOMEMLIMIT 240MiB.
	if math.Abs(r.WorstMiB-711.3) > 0.1 {
		t.Errorf("1KB worst = %.1f, want 711.3", r.WorstMiB)
	}

	// 2KB at 10,000/s: the cap lowers the ring buffer to fit, with no
	// memory warning (2KB at 5,000/s did this between #205's refit and
	// #362's). Since #370's k its uncapped worst case (1,962MiB) fits
	// 2GiB, but not with the headroom.
	r = Derive(Load{2 * kb, 10000}, Overrides{}, GoMem{}, host, PRD86)
	if hasShort(r.Short, ShortMemory) {
		t.Errorf("2KB at 10,000/s: memory short")
	}
	if len(r.Lowered) != 1 || r.Lowered[0].Name != "memory_limits.ring_buffer" {
		t.Fatalf("2KB at 10,000/s lowered %+v", r.Lowered)
	}
	if got := mib(r.RingBuffer.Bytes); math.Abs(got-228.9) > 0.5 || r.RingBuffer.Source != Capped {
		t.Errorf("2KB ring = %.1fMiB %s, want about 228.9 capped", got, r.RingBuffer.Source)
	}
	if r.Inflight.Bytes != 32<<20 {
		t.Errorf("2KB inflight = %d", r.Inflight.Bytes)
	}
	if Headroom*r.WorstMiB > 2048+0.01 {
		t.Errorf("2KB worst %.1f doesn't fit", r.WorstMiB)
	}
	if r.GoMemory.Bytes != goFormula(r.RingBuffer.Bytes, r.Inflight.Bytes) || r.GoMemory.Source != Capped {
		t.Errorf("2KB GOMEMLIMIT = %+v", r.GoMemory)
	}
	if len(r.Infos) != 1 || !strings.Contains(r.Infos[0], "limits lowered to fit host memory") {
		t.Errorf("2KB infos = %v", r.Infos)
	}
	for _, w := range r.Warnings {
		if strings.Contains(w, "may be killed") {
			t.Errorf("2KB warns about memory: %s", w)
		}
	}

	r = Derive(Load{32 * kb, 1000}, Overrides{}, GoMem{}, host, PRD86)
	if !hasShort(r.Short, ShortMemory) {
		t.Errorf("32KB at 1,000/s: memory not short")
	}
	if r.RingBuffer.Bytes != 50<<20 || r.Inflight.Bytes != 32<<20 || r.GoMemory.Bytes != 240<<20 {
		t.Errorf("32KB capped limits = %d %d %d", r.RingBuffer.Bytes, r.Inflight.Bytes, r.GoMemory.Bytes)
	}
	if r.Open.Bytes != 536870912 || r.Seal.Bytes != 1073741824 {
		t.Errorf("32KB DuckDB limits lowered: %d %d", r.Open.Bytes, r.Seal.Bytes)
	}
}

func TestSmallHostsAtDefaults(t *testing.T) {
	for _, c := range []struct {
		mib  int64
		warn bool
	}{{512, true}, {889, true}, {890, false}, {1024, false}} {
		r := Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{}, Host{MemoryBytes: c.mib << 20, CPUs: 2}, PRD86)
		if got := hasShort(r.Short, ShortMemory); got != c.warn {
			t.Errorf("%dMiB: memory short = %v, want %v", c.mib, got, c.warn)
		}
		if len(r.Lowered) != 0 {
			t.Errorf("%dMiB: lowered %+v at the defaults", c.mib, r.Lowered)
		}
	}
	r := Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{}, Host{MemoryBytes: 256 << 20, CPUs: 1}, PRD86)
	hostBytes := int64(256 << 20)
	if want := int64(GoMemoryShare * float64(hostBytes)); r.GoMemory.Bytes != want || r.GoMemory.Source != Capped {
		t.Errorf("256MiB host: GOMEMLIMIT = %+v, want %d", r.GoMemory, want)
	}
}

func TestUnknownHostNoCap(t *testing.T) {
	r := Derive(Load{32 * kb, 1000}, Overrides{}, GoMem{}, noHost, PRD86)
	if len(r.Lowered) != 0 || hasShort(r.Short, ShortMemory) {
		t.Errorf("capped without a host: %+v %v", r.Lowered, r.Short)
	}
	if len(r.Infos) != 1 || !strings.Contains(r.Infos[0], "host memory unknown") {
		t.Errorf("infos = %v", r.Infos)
	}
}

func TestExplicitRingNotLowered(t *testing.T) {
	r := Derive(Load{4 * kb, 5000}, Overrides{RingBuffer: 400 << 20}, GoMem{}, Host{MemoryBytes: 2 << 30, CPUs: 1}, PRD86)
	if r.RingBuffer.Bytes != 400<<20 || r.RingBuffer.Source != Explicit {
		t.Errorf("explicit ring changed: %+v", r.RingBuffer)
	}
}

func TestExplicitGoMemLimit(t *testing.T) {
	host := Host{MemoryBytes: 2 << 30, CPUs: 8}

	// Below what 4KB at 5,000/s needs: the ring buffer shrinks to fit.
	r := Derive(Load{4 * kb, 5000}, Overrides{}, GoMem{GoMemExplicit, 240 << 20}, host, PRD86)
	if r.GoMemory.Bytes != 240<<20 || r.GoMemory.Source != Explicit {
		t.Errorf("GOMEMLIMIT = %+v", r.GoMemory)
	}
	if goNeed(r.RingBuffer.Bytes, r.Inflight.Bytes) > 240<<20 {
		t.Errorf("buffers don't fit inside GOMEMLIMIT: ring %d inflight %d", r.RingBuffer.Bytes, r.Inflight.Bytes)
	}
	if !hasShort(r.Short, ShortGoMemory) || !containsAny(r.Warnings, "GOMEMLIMIT=240MiB is below") {
		t.Errorf("no go_memory warning: %v %v", r.Short, r.Warnings)
	}

	// 200MiB: even the floors don't fit.
	r = Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{GoMemExplicit, 200 << 20}, host, PRD86)
	if !containsAny(r.Warnings, "neither can be lowered") {
		t.Errorf("warnings = %v", r.Warnings)
	}

	// Over 90% of the host.
	r = Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{GoMemExplicit, 1900 << 20}, host, PRD86)
	if !hasShort(r.Short, ShortGoMemory) || !containsAny(r.Warnings, "over 90%") {
		t.Errorf("over 90%%: %v %v", r.Short, r.Warnings)
	}
}

func TestGoMemOff(t *testing.T) {
	r := Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{GoMemOff, math.MaxInt64}, Host{MemoryBytes: 2 << 30, CPUs: 2}, PRD86)
	if r.GoMemory.Bytes != 0 {
		t.Errorf("GOMEMLIMIT = %d, want 0 (off)", r.GoMemory.Bytes)
	}
	if !hasShort(r.Short, ShortWatchdogOff) || !containsAny(r.Warnings, "watchdog is off") {
		t.Errorf("off: %v %v", r.Short, r.Warnings)
	}
	if r.WorstMiB <= 0 || r.WorstMiB > 1000 || hasShort(r.Short, ShortMemory) {
		t.Errorf("worst = %v, short %v", r.WorstMiB, r.Short)
	}
}

// TestFlushCapacity: the flusher's capacity at its duty limit, from
// #200's droplet sweep on a DigitalOcean block volume, and the writer
// check that uses it (§8.6.4).
func TestFlushCapacity(t *testing.T) {
	for _, c := range []struct {
		size     int64
		cpus     float64
		min, max float64
	}{
		{kb, 4, 15000, 17000},   // 1KB carried 10,000/s at 0.40 duty
		{4 * kb, 4, 5300, 5900}, // 4KB carried 6,000/s at 0.76 duty
		{4 * kb, 2, 4500, 5000}, // 6,000/s at 0.87 duty
		{4 * kb, 1, 3900, 4300}, // 2,000/s at 0.34 duty
		{4 * kb, 16, 5300, 5900},
		{32 * kb, 4, 750, 850}, // 32KB carried 1,000/s at 0.87 duty
	} {
		if got := PRD86.FlushCapacity(c.size, c.cpus); got < c.min || got > c.max {
			t.Errorf("%s on %v CPUs: %.0f/s, want %.0f-%.0f", FormatEventSize(c.size), c.cpus, got, c.min, c.max)
		}
	}
	// Unknown CPUs take the fewest measured; 3 CPUs lies between 2 and 4.
	if u, one := PRD86.FlushCapacity(4*kb, 0), PRD86.FlushCapacity(4*kb, 1); u != one {
		t.Errorf("unknown CPUs: %.0f, 1 CPU %.0f", u, one)
	}
	if two, three, four := PRD86.FlushCapacity(4*kb, 2), PRD86.FlushCapacity(4*kb, 3), PRD86.FlushCapacity(4*kb, 4); three <= two || three >= four {
		t.Errorf("3 CPUs: %.0f, not between %.0f and %.0f", three, two, four)
	}
	// The writer check warns only above the capacity.
	for _, c := range []struct {
		size, rate int64
		cpus       float64
		short      bool
	}{
		{kb, 10000, 4, false},
		{kb, 20000, 4, true},
		{4 * kb, 5000, 4, false},
		{4 * kb, 6000, 4, true},
		{32 * kb, 700, 4, false},
		{32 * kb, 1000, 4, true},
	} {
		r := Derive(Load{c.size, c.rate}, Overrides{}, GoMem{}, Host{MemoryBytes: 64 << 30, CPUs: c.cpus}, PRD86)
		if got := hasShort(r.Short, ShortWriter); got != c.short {
			t.Errorf("%s at %d/s on %v CPUs: writer short %v, want %v (capacity %.0f)", FormatEventSize(c.size), c.rate, c.cpus, got, c.short, r.FlushCapacity)
		}
	}
}

func TestRoundRate(t *testing.T) {
	for v, want := range map[float64]int64{5600.4: 5600, 794.6: 800, 150: 200, 149: 100, 99.6: 100, 50: 50, 47.2: 47, 0.3: 1, 0: 1} {
		if got := roundRate(v); got != want {
			t.Errorf("roundRate(%v) = %d, want %d", v, got, want)
		}
	}
}

func TestWarnings(t *testing.T) {
	// 4KB at 1,000/s fits the standard container, as #205 and #200
	// measured.
	r := Derive(Load{4 * kb, 1000}, Overrides{}, GoMem{}, Host{MemoryBytes: 2 << 30, CPUs: 1}, PRD86)
	if len(r.Short) != 0 || len(r.Warnings) != 0 {
		t.Errorf("4KB at 1,000/s: %v %v", r.Short, r.Warnings)
	}
	// CPU and writer, memory fine.
	r = Derive(Load{4 * kb, 5000}, Overrides{}, GoMem{}, Host{MemoryBytes: 2 << 30, CPUs: 1}, PRD86)
	if !hasShort(r.Short, ShortCPU) || !hasShort(r.Short, ShortWriter) || hasShort(r.Short, ShortMemory) {
		t.Errorf("4KB at 5,000/s short = %v", r.Short)
	}
	// CPU and writer on more than one CPU: the writer sentence stays.
	r = Derive(Load{4 * kb, 6000}, Overrides{}, GoMem{}, Host{MemoryBytes: 64 << 30, CPUs: 4}, PRD86)
	if !hasShort(r.Short, ShortCPU) || !hasShort(r.Short, ShortWriter) || !containsAny(r.Warnings, "The writer's one flusher thread is busy more than 0.7 of the time above about 5,600 of these events a second on 4 CPUs (#200).") {
		t.Errorf("4KB at 6,000/s on 4 CPUs: %v %v", r.Short, r.Warnings)
	}
	// Writer only: enough CPUs and memory, but over the flusher's
	// capacity.
	r = Derive(Load{32 * kb, 1000}, Overrides{}, GoMem{}, Host{MemoryBytes: 32 << 30, CPUs: 8}, PRD86)
	if len(r.Short) != 1 || r.Short[0] != ShortWriter || !containsAny(r.Warnings, "The writer's one flusher thread is busy more than 0.7 of the time above about 800 of these events a second on 8 CPUs (#200).") {
		t.Errorf("writer only: %v %v", r.Short, r.Warnings)
	}
	// Everything, with the full text.
	r = Derive(Load{32 * kb, 1000}, Overrides{}, GoMem{}, Host{MemoryBytes: 2 << 30, CPUs: 1}, PRD86)
	want := "expected load does not fit this host: 32KB events at 1,000/s need about 8 CPUs, 8GiB of memory and 2,831GB of disk for a day of sealed segments (PRD §8.6); this host has 1 CPU and 2GiB. Even with the ring buffer at 50MiB and in-flight requests at 32MiB, the DuckDB limits exceed the memory, so Logpond may be killed for memory. Expect 429s when the writer stalls."
	if len(r.Warnings) != 1 || r.Warnings[0] != want {
		t.Errorf("warning =\n%q\nwant\n%q", r.Warnings, want)
	}
	// Out of the model's range.
	r = derive(64*kb, 1000)
	if !containsAny(r.Warnings, "outside the model's range") {
		t.Errorf("no range warning: %v", r.Warnings)
	}
}

func TestRecheck(t *testing.T) {
	big := Host{MemoryBytes: 8 << 30, CPUs: 8}
	prev := Derive(Load{4 * kb, 5000}, Overrides{}, GoMem{}, big, PRD86)

	// The host shrank: memory is short now, and the buffers would be
	// lowered, so restart to apply is a warning.
	w, _ := Recheck(prev, Host{MemoryBytes: 1 << 30, CPUs: 8})
	if !containsAny(w, "restart to apply") || !containsAny(w, "may be killed") {
		t.Errorf("shrunk host warnings = %v", w)
	}

	// The host grew after a startup that lowered limits: no warning,
	// and an info line to restart. Every load that the cap lowers on a
	// 2GiB host also needs more than one writer core, so these terms
	// make ingest free to leave nothing short.
	free := PRD86
	free.IngestPerEventMs, free.IngestPerKiBMs, free.SealPerKiBMs = 0, 0, 0
	small := Host{MemoryBytes: 2 << 30, CPUs: 8}
	prev = Derive(Load{4 * kb, 5000}, Overrides{}, GoMem{}, small, free)
	w, infos := Recheck(prev, big)
	if len(w) != 0 {
		t.Errorf("grown host warns: %v", w)
	}
	if !containsAny(infos, "restart to apply") {
		t.Errorf("grown host infos = %v", infos)
	}
	for _, s := range append(w, infos...) {
		if strings.Contains(s, "limits lowered") {
			t.Errorf("recheck claims a lowering: %s", s)
		}
	}

	// GOMEMLIMIT=off repeats on reload.
	prev = Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{GoMemOff, 0}, big, PRD86)
	if w, _ := Recheck(prev, big); !containsAny(w, "watchdog is off") {
		t.Errorf("off not repeated on reload: %v", w)
	}
}

func TestFromConfig(t *testing.T) {
	cfg := config.Defaults()
	cfg.ExpectedLoad = config.ExpectedLoad{EventSize: "4KB", EventsPerSecond: 2000}
	cfg.MemoryLimits.DuckDB = "0"
	cfg.MemoryLimits.RingBuffer = "0"
	cfg.MemoryLimits.Seal = "512MB"
	cfg.Storage.CheckpointThreshold = "20MB"
	load, o, err := FromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if load != (Load{4096, 2000}) {
		t.Errorf("load = %+v", load)
	}
	if o.OpenLimit != "" || o.RingBuffer != 0 || o.SealLimit != "512MB" || o.Checkpoint != 20<<20 {
		t.Errorf("overrides = %+v", o)
	}
}

func containsAny(list []string, sub string) bool {
	for _, s := range list {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

// Review of #206: an explicit GOMEMLIMIT is named as the cause, the
// needs don't grow with it, and explicit buffers are not "limited".
func TestExplicitGoMemLimitWording(t *testing.T) {
	host := Host{MemoryBytes: 2 << 30, CPUs: 8}
	r := Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{GoMemExplicit, 1900 << 20}, host, PRD86)
	if !hasShort(r.Short, ShortMemory) {
		t.Fatalf("short = %v", r.Short)
	}
	if !containsAny(r.Warnings, "The DuckDB limits and GOMEMLIMIT=1.9GiB exceed the memory") || containsAny(r.Warnings, "Even with the ring buffer") {
		t.Errorf("warnings = %v", r.Warnings)
	}
	if d := Derive(Load{1 * kb, 1000}, Overrides{}, GoMem{}, host, PRD86); r.Needs != d.Needs {
		t.Errorf("needs with GOMEMLIMIT %+v, without %+v", r.Needs, d.Needs)
	}

	r = Derive(Load{4 * kb, 5000}, Overrides{RingBuffer: 400 << 20, Inflight: 64 << 20}, GoMem{GoMemExplicit, 300 << 20}, host, PRD86)
	if len(r.Lowered) != 0 || !containsAny(r.Warnings, "the ring buffer (400MiB) and in-flight requests (64MiB) need, and neither can be lowered") || containsAny(r.Warnings, "limited to") {
		t.Errorf("explicit buffers: lowered %v warnings %v", r.Lowered, r.Warnings)
	}
}

// TestRecheckRestartOnlyWarnsWhenShort: with GOMEMLIMIT=off nothing
// fits-related is short, so a grown host's "restart to apply" is info.
func TestRecheckRestartOnlyWarnsWhenShort(t *testing.T) {
	free := PRD86
	free.IngestPerEventMs, free.IngestPerKiBMs, free.SealPerKiBMs = 0, 0, 0
	prev := Derive(Load{4 * kb, 5000}, Overrides{}, GoMem{GoMemOff, 0}, Host{MemoryBytes: 2 << 30, CPUs: 8}, free)
	if len(prev.Lowered) == 0 {
		t.Fatal("nothing lowered at startup")
	}
	w, infos := Recheck(prev, Host{MemoryBytes: 8 << 30, CPUs: 8})
	if containsAny(w, "restart to apply") || !containsAny(infos, "restart to apply") {
		t.Errorf("warnings %v infos %v", w, infos)
	}
	if !containsAny(w, "watchdog is off") {
		t.Errorf("off not repeated: %v", w)
	}
}
