package limits

import (
	"math"
	"time"
)

// The memory and CPU model behind the host cap and the needs Logpond
// names when the expected load does not fit (PRD §8.6.2, §8.6.4). The
// constants fall in two groups: fit terms, fitted on soaks, which #205
// refits; and policy, which only a PRD decision changes.

// FitTerms are the model's fitted terms (PRD §8.6.2). A refit (#205)
// changes these, and nothing else.
type FitTerms struct {
	// N is resident memory outside DuckDB's and Go's accounting, in MiB:
	// NConst + k(S) × E_w, with E_w a segment window's event bytes in GB
	// (10^9) and k(S) from NPerGB (§8.6.2, #205).
	NConst float64
	// NPerGB is k, N's MiB per GB of a window's event bytes, by event
	// size, interpolated on log size between points like Alpha.
	NPerGB []KPoint
	// SealFactor is how many times its limit a sealing database uses
	// (§8.6.2, #161, #171).
	SealFactor float64
	// IngestPerEventMs and IngestPerKiBMs are u_i's terms: CPU ms per
	// event and per KiB of event (§8.6.2, c_e and c_k).
	IngestPerEventMs, IngestPerKiBMs float64
	// FlushPerEventMs and FlushPerKiBMs are the flusher's wall ms per
	// event and per KiB of event on 4 CPUs and the reference disk, a
	// DigitalOcean block volume (§8.6.2, f_e and f_k, #200).
	FlushPerEventMs, FlushPerKiBMs float64
	// FlushCPUFactor scales the flusher's cost by the host's CPUs,
	// interpolated linearly between points and held flat outside them
	// (§8.6.2, #200).
	FlushCPUFactor []CPUPoint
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

// CPUPoint is one flusher cost factor of §8.6.2, by host CPUs.
type CPUPoint struct {
	CPUs   float64
	Factor float64
}

// KPoint is one k anchor of §8.6.2's N term.
type KPoint struct {
	Size     float64 // bytes
	MiBPerGB float64
}

// PRD86 are the fit terms as PRD §8.6.2 prints them, which Logpond
// uses. Tests use them to tie this code to §8.6.4's table. N's terms
// are #205's refit on the default glibc allocator, with k at 1KB and
// 2KB lowered by what #362's fixed mmap threshold took off N in pairs
// run side by side, and k at 2KB lowered again by what #370's cap of 2
// arenas took off it in two runs with the CPUs swapped. k at 1KB keeps
// #362's value until a second 1KB arena run, by the user's decision
// (#370), since one unswapped pair cut 1KB by 11.7MiB; k at 4KB is
// from #367's 3-hour pair with the threshold
// but no cap, and from 8KB up k is held at #205's 8.9, unmeasured there
// (#193), so at 1KB and from 4KB up the cap is over-estimated. At 2KB a
// larger MALLOC_ARENA_MAX (or glibc.malloc.arena_max), or
// MALLOC_ARENA_MAX= for glibc's own cap, is under-estimated, as is a
// larger MALLOC_MMAP_THRESHOLD_ (or glibc.malloc.mmap_threshold) set by
// the operator, or a C library other than glibc, at any size. u_i's
// terms are #200's refit from droplet medians outside seals, and the
// flusher's are #200's fit from the 4-CPU steps nearest its saturation,
// on a DigitalOcean block volume.
var PRD86 = FitTerms{
	NConst:             113,
	NPerGB:             []KPoint{{1024, 6.9}, {2048, 7.1}, {4096, 7.8}, {8192, 8.9}},
	SealFactor:         1.75,
	IngestPerEventMs:   0.15,
	IngestPerKiBMs:     0.042,
	FlushPerEventMs:    0.017,
	FlushPerKiBMs:      0.027,
	FlushCPUFactor:     []CPUPoint{{1, 1.38}, {2, 1.18}, {4, 1}},
	SealPerKiBMs:       0.07,
	SealedBytesPerByte: 0.65,
	DataDirFactor:      3.5,
	Alpha: []AlphaPoint{
		{500, 1.5}, {1024, 1.5}, {2048, 1.6}, {4096, 1.73}, {8192, 1.9}, {32768, 2.4},
	},
}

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
	// FlushDutyLimit is the most of its one thread the flusher may be
	// busy at the expected load (§8.6.2, §8.6.4, #200).
	FlushDutyLimit = 0.7
	// SealWindowSeconds is the time a full window must seal in (§8.6.4).
	SealWindowSeconds = 1800
	// MinNeedMemoryGiB is the smallest memory Needs names (§8.6.4).
	MinNeedMemoryGiB = 2
	// ReferenceHostMiB is §8.6.4's reference host's memory; its memory
	// test is a worst case at most this, without Headroom.
	ReferenceHostMiB = 2048
)

// DefaultWindow is the segment window N assumes when none is given.
const DefaultWindow = time.Hour

// N returns the memory outside DuckDB's and Go's accounting, in MiB,
// for load with segments of window (0 is DefaultWindow).
func (t FitTerms) N(load Load, window time.Duration) float64 {
	if window <= 0 {
		window = DefaultWindow
	}
	gb := incomingMB(load) * window.Seconds() / 1000
	k := interpLog(len(t.NPerGB), func(i int) (float64, float64) { return t.NPerGB[i].Size, t.NPerGB[i].MiBPerGB }, float64(load.EventSize))
	return t.NConst + k*gb
}

// ActiveBytesPerByte is α at event size size: the active file's bytes
// per incoming byte (§8.6.2). The disk reserve and the seal's projected
// need use it (#144).
func (t FitTerms) ActiveBytesPerByte(size float64) float64 { return t.alpha(size) }

// alpha interpolates α on log size, held flat outside the points.
func (t FitTerms) alpha(size float64) float64 {
	return interpLog(len(t.Alpha), func(i int) (float64, float64) { return t.Alpha[i].Size, t.Alpha[i].Alpha }, size)
}

// interpLog interpolates n points, given by pt in increasing size, on
// log size at size, held flat outside them; 0 with no points.
func interpLog(n int, pt func(int) (float64, float64), size float64) float64 {
	if n == 0 {
		return 0
	}
	s0, v0 := pt(0)
	if size <= s0 {
		return v0
	}
	for i := 1; i < n; i++ {
		s1, v1 := pt(i)
		if size <= s1 {
			f := (math.Log(size) - math.Log(s0)) / (math.Log(s1) - math.Log(s0))
			return v0 + f*(v1-v0)
		}
		s0, v0 = s1, v1
	}
	return v0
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

// FlushCapacity is the events a second above which the flusher, at
// event size size on a host with cpus CPUs (0: unknown, taken as the
// fewest measured), is busy more than FlushDutyLimit of the time
// (§8.6.2, #200).
func (t FitTerms) FlushCapacity(size int64, cpus float64) float64 {
	kib := float64(size) / 1024
	ms := (t.FlushPerEventMs + t.FlushPerKiBMs*kib) * t.flushCPUFactor(cpus)
	if ms <= 0 {
		return math.Inf(1)
	}
	return FlushDutyLimit * 1000 / ms
}

// flushCPUFactor interpolates FlushCPUFactor linearly at cpus, held
// flat outside the points; 1 with no points.
func (t FitTerms) flushCPUFactor(cpus float64) float64 {
	pts := t.FlushCPUFactor
	if len(pts) == 0 {
		return 1
	}
	if cpus <= pts[0].CPUs {
		return pts[0].Factor
	}
	for i := 1; i < len(pts); i++ {
		if cpus <= pts[i].CPUs {
			a, b := pts[i-1], pts[i]
			return a.Factor + (cpus-a.CPUs)/(b.CPUs-a.CPUs)*(b.Factor-a.Factor)
		}
	}
	return pts[len(pts)-1].Factor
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
func (t FitTerms) WorstMiB(load Load, window time.Duration, openBytes, sealBytes, readBytes int64, goMiB float64) float64 {
	return t.N(load, window) + mib(openBytes) + t.SealFactor*mib(sealBytes) + mib(readBytes) + goMiB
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
