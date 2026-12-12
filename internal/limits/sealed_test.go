package limits

import (
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/config"
)

// TestDeriveSealedReads pins L_read = max(64MB, 32,768 × S, F(E_S)) from
// 500B to 32KB (#173, plan section 2's table).
func TestDeriveSealedReads(t *testing.T) {
	for _, c := range []struct {
		size    int64
		fetch   int64 // F(E_S), MiB
		lread   int64 // bytes
		setting string
	}{
		{500, 64, 64 << 20, "67109KB"},
		{1 * kb, 104, 104 << 20, "109052KB"},
		{2 * kb, 184, 184 << 20, "192938KB"},
		{4 * kb, 344, 344 << 20, "360711KB"},
		{8 * kb, 280, 280 << 20, "293602KB"},
		{16 * kb, 472, 512 << 20, "536871KB"},
		{32 * kb, 792, 1024 << 20, "1073742KB"},
	} {
		if got := SealedFetchNeed(SealedFetchEventSize(c.size)) >> 20; got != c.fetch {
			t.Errorf("%dB: F(E_S) = %dMiB, want %d", c.size, got, c.fetch)
		}
		r := Derive(Load{c.size, 1000}, Overrides{}, GoMem{}, noHost, PRD86)
		if r.SealedReads.Bytes != c.lread || r.SealedReads.Source != Derived || r.SealedReadLimit != c.setting {
			t.Errorf("%dB: L_read = %d %s %q, want %d derived %q", c.size, r.SealedReads.Bytes, r.SealedReads.Source, r.SealedReadLimit, c.lread, c.setting)
		}
		// The fetch of a segment of the expected size and of E_S fits.
		if F := SealedFetchNeed(c.size); F > r.SealedReads.Bytes {
			t.Errorf("%dB: F(S) = %d over L_read %d", c.size, F, r.SealedReads.Bytes)
		}
		if c.size <= 4*kb {
			if F := SealedFetchNeed(2 * c.size); F > r.SealedReads.Bytes {
				t.Errorf("%dB: F(2S) = %d over L_read %d", c.size, F, r.SealedReads.Bytes)
			}
		}
		// An aggregation's grant, max(64MB, n) clamped to the pool, fits.
		if a := min(r.SealedReads.Bytes, max(SealedReadFloor, 16*mi)); a > r.SealedReads.Bytes || a < SealedReadFloor {
			t.Errorf("%dB: aggregation grant %d", c.size, a)
		}
	}
	if SealedFetchEventSize(4*kb) != 16*kb || SealedFetchEventSize(8*kb) != 12*kb {
		t.Errorf("E_S: %d %d", SealedFetchEventSize(4*kb), SealedFetchEventSize(8*kb))
	}
}

// TestSealedReadsExplicit: an explicit value is used as given, never
// lowered by the cap, and warns below what one search statement on a
// segment of the expected size needs (#173).
func TestSealedReadsExplicit(t *testing.T) {
	for _, c := range []struct {
		value string
		warn  bool
	}{
		{"600MB", true},  // 572MiB, under F(32KB) = 664MiB
		{"700MB", false}, // 668MiB
		{"64MB", true},
	} {
		r := Derive(Load{32 * kb, 1000}, Overrides{SealedReadLimit: c.value}, GoMem{}, Host{MemoryBytes: 2 << 30, CPUs: 1}, PRD86)
		n, _ := config.ParseDuckDBSize(c.value)
		if r.SealedReads.Bytes != n || r.SealedReads.Source != Explicit || r.SealedReadLimit != c.value {
			t.Errorf("%s: %+v %q", c.value, r.SealedReads, r.SealedReadLimit)
		}
		warned := false
		for _, w := range r.Warnings {
			if strings.Contains(w, "memory_limits.sealed_reads="+c.value) {
				warned = true
				if !strings.Contains(w, "skipped as too large") {
					t.Errorf("%s: warning %q", c.value, w)
				}
			}
		}
		if warned != c.warn {
			t.Errorf("%s at 32KB: warned = %v, want %v (%v)", c.value, warned, c.warn, r.Warnings)
		}
	}
	// At 1KB the explicit minimum is above the fit need: no warning.
	r := Derive(Load{1 * kb, 1000}, Overrides{SealedReadLimit: "64MB"}, GoMem{}, noHost, PRD86)
	for _, w := range r.Warnings {
		if strings.Contains(w, "sealed_reads") {
			t.Errorf("64MB at 1KB warns: %s", w)
		}
	}
	// The warning names the size the limit fits.
	r = Derive(Load{32 * kb, 1000}, Overrides{SealedReadLimit: "600MB"}, GoMem{}, noHost, PRD86)
	found := false
	for _, w := range r.Warnings {
		if strings.Contains(w, "sealed segments of events up to about 2") {
			found = true
		}
	}
	if !found {
		t.Errorf("600MB at 32KB: no fitting size named: %v", r.Warnings)
	}
}

// TestSealedFetchNeed_Footers: F covers every footer measured on the
// keys-first fetch (plan section 2).
func TestSealedFetchNeed_Footers(t *testing.T) {
	for _, c := range []struct {
		e        int64
		measured int64 // MiB
	}{
		{4 * kb, 96},   // part f's 4KB hour
		{8 * kb, 176},  // the repro's 8KB msg shape
		{32 * kb, 656}, // step 0 (a), 12 row groups
	} {
		if F := SealedFetchNeed(c.e) >> 20; F < c.measured {
			t.Errorf("F(%d) = %dMiB under the measured %d", c.e, F, c.measured)
		}
	}
	if F := SealedFetchNeed(500) >> 20; F != 52 {
		t.Errorf("F(500) = %d, want 52", F)
	}
	if F := SealedFetchNeed(1*kb) >> 20; F != 56 {
		t.Errorf("F(1KB) = %d, want 56", F)
	}
}

func TestSealedReaderThreads(t *testing.T) {
	if got := SealedReaderThreads(64e6, 1*kb, 4); got != 1 {
		t.Errorf("64MB at 1KB = %d", got)
	}
	if got := SealedReaderThreads(1<<30, 1*kb, 4); got != 4 {
		t.Errorf("1GiB at 1KB on 4 = %d", got)
	}
	if got := SealedReaderThreadBytes(32 * kb); got != 1<<30 {
		t.Errorf("P_s(32KB) = %d", got)
	}
}
