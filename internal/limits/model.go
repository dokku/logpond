package limits

import (
	"math"
)

// The memory and CPU model behind the host cap and the needs Logpond
// names when the expected load does not fit (PRD §8.6.2, §8.6.4). The
// constants fall in two groups: fit terms, fitted on soaks, which #205
// refits; and policy, which only a PRD decision changes.

// FitTerms are the model's fitted terms (PRD §8.6.2). A refit (#205)
// changes these, and nothing else.
type FitTerms struct {
	// N is resident memory outside DuckDB's and Go's accounting, in MiB:
	// max(NFloor, NConst + NSlope × B), with B the incoming MB/s.
	NConst, NSlope, NFloor float64
	// SealFactor is how many times its limit a sealing database uses
	// (§8.6.2, #161, #171).
	SealFactor float64
	// IngestPerEventMs and IngestPerKiBMs are u_i's terms: CPU ms per
	// event and per KiB of event (§8.6.2, c_e and 0.18ms).
	IngestPerEventMs, IngestPerKiBMs float64
	// SealPerKiBMs is the seal's CPU ms per KiB of event, random filler
	// (§8.6.2, s_b).
	SealPerKiBMs float64
	// SealedBytesPerByte is ψ / S, a sealed event's bytes per incoming
	// byte with random filler (§8.6.2).
	SealedBytesPerByte float64
	// DataDirFactor is the data directory's peak besides sealed
	// segments, in hours of active segment (§8.6.2).
	DataDirFactor float64
	// Alpha is the active file's bytes per incoming byte by event size,
	// random filler (§8.6.2), interpolated on log size between points.
	Alpha []AlphaPoint
}

// AlphaPoint is one α anchor of §8.6.2.
type AlphaPoint struct {
	Size  float64 // bytes
	Alpha float64
}

// PRD86 are the fit terms as PRD §8.6.2 prints them. Tests use them to
// tie this code to §8.6.4's table.
var PRD86 = FitTerms{
	NConst:             43,
	NSlope:             34,
	SealFactor:         1.75,
	IngestPerEventMs:   0.055,
	IngestPerKiBMs:     0.18,
	SealPerKiBMs:       0.07,
	SealedBytesPerByte: 0.65,
	DataDirFactor:      3.5,
	Alpha: []AlphaPoint{
		{500, 1.5}, {1024, 1.5}, {2048, 1.6}, {4096, 1.73}, {8192, 1.9}, {32768, 2.4},
	},
}

// Stopgap are the fit terms Logpond uses until #205 refits the memory
// model: §8.6.2's terms with N at least 230MiB. #170 measured N at
// 224-236MiB at 2KB, about what #171 measured at 4KB, while §8.6.2's
// line gives 112MiB there. The floor keeps N at or above the PRD's
// line, so Logpond never warns less than the PRD's model (#192).
var Stopgap = func() FitTerms {
	t := PRD86
	t.NFloor = 230
	return t
}()

// Policy (PRD §8.6.3, §8.6.4). These are decisions, not fits.
const (
	// Headroom is the factor the model's worst case must fit under the
	// memory available, times (§8.6.3's host cap, §8.6.4's Needs).
	Headroom = 1.25
	// GoMemoryShare caps a derived GOMEMLIMIT at this share of the
	// memory available, so the watchdog (95% of GOMEMLIMIT) acts before
	// the kernel does (§8.6.3).
	GoMemoryShare = 0.9
	// IngestCoreLimit is the most of a core ingest may take (§8.6.4).
	IngestCoreLimit = 0.7
	// SealWindowSeconds is the time a full window must seal in (§8.6.4).
	SealWindowSeconds = 1800
	// MinNeedMemoryGiB is the smallest memory Needs names (§8.6.4).
	MinNeedMemoryGiB = 2
	// ReferenceHostMiB is §8.6.4's reference host's memory; its memory
	// test is a worst case at most this, without Headroom.
	ReferenceHostMiB = 2048
)

// N returns the memory outside DuckDB's and Go's accounting, in MiB,
// at incoming MB/s b.
func (t FitTerms) N(b float64) float64 {
	return math.Max(t.NFloor, t.NConst+t.NSlope*b)
}

// ActiveBytesPerByte is α at event size size: the active file's bytes
// per incoming byte (§8.6.2). The disk reserve and the seal's projected
// need use it (#144).
func (t FitTerms) ActiveBytesPerByte(size float64) float64 { return t.alpha(size) }

// alpha interpolates α on log size, held flat outside the points.
func (t FitTerms) alpha(size float64) float64 {
	pts := t.Alpha
	if len(pts) == 0 {
		return 0
	}
	if size <= pts[0].Size {
		return pts[0].Alpha
	}
	for i := 1; i < len(pts); i++ {
		if size <= pts[i].Size {
			a, b := pts[i-1], pts[i]
			f := (math.Log(size) - math.Log(a.Size)) / (math.Log(b.Size) - math.Log(a.Size))
			return a.Alpha + f*(b.Alpha-a.Alpha)
		}
	}
	return pts[len(pts)-1].Alpha
}

// mib converts bytes to MiB.
func mib(n int64) float64 { return float64(n) / (1 << 20) }

// incomingMB is B, incoming MB/s (10^6 bytes).
func incomingMB(load Load) float64 {
	return float64(load.EventSize) * float64(load.Rate) / 1e6
}

// IngestCores is u_i, the cores ingest takes (§8.6.2).
func (t FitTerms) IngestCores(load Load) float64 {
	kib := float64(load.EventSize) / 1024
	return float64(load.Rate) * (t.IngestPerEventMs + t.IngestPerKiBMs*kib) / 1000
}

// SealSeconds is W_s, a full hour's seal in CPU-seconds (§8.6.2).
func (t FitTerms) SealSeconds(load Load) float64 {
	kib := float64(load.EventSize) / 1024
	return 3600 * float64(load.Rate) * kib * t.SealPerKiBMs / 1000
}

// NeedCPUs is the cores the load needs, unrounded:
// max(u_i / 0.7, u_i + W_s / 1,800) (§8.6.4).
func (t FitTerms) NeedCPUs(load Load) float64 {
	u := t.IngestCores(load)
	return math.Max(u/IngestCoreLimit, u+t.SealSeconds(load)/SealWindowSeconds)
}

// WorstMiB is the model's worst case, every limit full at once:
// N + L_open + SealFactor × L_seal + L_read + the Go term, all in MiB
// (§8.6.2; L_read is the sealed-read pool, #173).
func (t FitTerms) WorstMiB(load Load, openBytes, sealBytes, readBytes int64, goMiB float64) float64 {
	return t.N(incomingMB(load)) + mib(openBytes) + t.SealFactor*mib(sealBytes) + mib(readBytes) + goMiB
}

// DiskDayBytes is a day of sealed segments plus the data directory's
// other peak, with random filler (§8.6.4's Needs).
func (t FitTerms) DiskDayBytes(load Load) float64 {
	s, r := float64(load.EventSize), float64(load.Rate)
	sealed := 24 * 3600 * r * t.SealedBytesPerByte * s
	active := 3600 * r * t.alpha(s) * s
	return sealed + t.DataDirFactor*active
}

// pow2Ceil is the smallest power of two at least x (1 for x <= 1).
func pow2Ceil(x float64) float64 {
	p := 1.0
	for p < x-1e-9 {
		p *= 2
	}
	return p
}

// Needs is what a load needs, as §8.6.4's Needs column gives it.
type Needs struct {
	CPUs        float64 // a power of two
	MemoryBytes int64   // a power of two in GiB, at least 2GiB
	DiskDay     int64   // bytes
	IngestCores float64 // u_i
}

// needs computes Needs from the uncapped worst case in MiB.
func (t FitTerms) needs(load Load, worstMiB float64) Needs {
	memGiB := pow2Ceil(math.Max(MinNeedMemoryGiB, Headroom*worstMiB/1024))
	return Needs{
		CPUs:        pow2Ceil(t.NeedCPUs(load)),
		MemoryBytes: int64(memGiB) << 30,
		DiskDay:     int64(t.DiskDayBytes(load)),
		IngestCores: t.IngestCores(load),
	}
}
