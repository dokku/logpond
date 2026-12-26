package duckdb

// AllocatorConfEnv is the environment variable DuckDB's jemalloc reads
// its options from (the equivalent of jemalloc's MALLOC_CONF). DuckDB
// uses jemalloc on 64-bit Linux; on macOS and Windows it uses the
// system allocator and ignores the variable.
const AllocatorConfEnv = "DUCKDB_JE_MALLOC_CONF"

// DefaultAllocatorConf makes jemalloc return pages to the kernel as soon
// as they are freed (#104). DuckDB's build keeps freed pages for reuse
// (dirty_decay_ms and muzzy_decay_ms of 1000, no background threads),
// and without background threads they are only purged when the same
// arena allocates again, gradually. Under steady ingest the active
// segment allocates and frees buffers for every batch and checkpoint,
// so the kept pages added 200-450MiB of resident memory on top of the
// 50-75MiB DuckDB was using. Purging at once costs no measurable CPU at
// 1,000 events a second.
//
// On Linux a C constructor in this package sets AllocatorConfEnv to
// this value when the process starts, unless the environment already
// sets it, so an operator can still tune jemalloc. It has to be a C
// constructor: jemalloc reads the variable once, when it initializes,
// and that happens before any Go code runs, so os.Setenv from Go is
// too late.
const DefaultAllocatorConf = "dirty_decay_ms:0,muzzy_decay_ms:0"

// MmapThresholdEnv is glibc's environment variable for malloc's mmap
// threshold; GLIBC_TUNABLES's glibc.malloc.mmap_threshold sets the same.
const MmapThresholdEnv = "MALLOC_MMAP_THRESHOLD_"

// DefaultMmapThreshold is the mmap threshold, in bytes, Logpond fixes
// for glibc malloc at startup (#362): a block of at least this size is
// served with its own mmap, when no free arena chunk fits it, and
// returned to the kernel when freed.
//
// Only DuckDB's buffer-managed memory goes through its jemalloc (its
// Allocator, including Allocator::DefaultAllocator()). Everything else
// in the process that calls malloc goes through glibc: DuckDB's C++
// operator new (catalog and table metadata, row group and column
// segment objects, statistics, std:: containers and buffers), the C
// libraries DuckDB vendors, and the driver's copies of appended strings.
// At 1KB and 1,000 events a second about 23 of those allocations a
// second are 128KB to 10MB (about 15MB/s): the buffers a checkpoint's
// FSST string compression uses (FSSTStorage's analyze and compress
// steps and the vendored fsst library's encoder), sized by the data. glibc
// starts with a 128KiB threshold but raises it to the size of every
// mmapped block that is freed, up to 32MiB, so after the first
// multi-megabyte block it serves all of them from its per-thread
// arenas, where, freed between longer-lived small blocks, they leave
// free space glibc returns to the kernel only from an arena's top. In
// pairs on the reference droplets, fixing the threshold took 27-29MiB
// off resident memory at 1KB, 49MiB at 2KB and 52MiB at 4KB (medians
// outside seals, #367 at 4KB), and a 3-hour 1KB soak met its budget: a 223MiB median
// and full-hour seal peaks of 272 and 278MiB (#362). Fixing it with mallopt
// also stops glibc raising its trim threshold, which stays at 128KiB.
// The fix bounds the arenas' growth from large blocks rather than
// removing it: a large block still reuses a free arena chunk that fits.
//
// On Linux with glibc a C constructor in this package calls
// mallopt(M_MMAP_THRESHOLD, DefaultMmapThreshold) when the process
// starts, unless the environment sets MmapThresholdEnv (with any value)
// or GLIBC_TUNABLES names glibc.malloc.mmap_threshold, which glibc has
// already applied. Every binary that links this package gets it, test
// binaries included. Other C libraries are left alone.
const DefaultMmapThreshold = 131072

// ArenaMaxEnv is glibc's environment variable for the most arenas
// malloc creates; GLIBC_TUNABLES's glibc.malloc.arena_max sets the same.
const ArenaMaxEnv = "MALLOC_ARENA_MAX"

// DefaultArenaMax is the arena cap Logpond sets for glibc malloc at
// startup (#370). glibc gives each thread that needs one an arena of
// its own, up to 8 per CPU, and each keeps the memory freed in it, so
// DuckDB's threads, the Go runtime's threads calling into C and
// the driver's appends spread what DefaultMmapThreshold leaves to the
// arenas over 8-11 of them. Two arenas reuse each other's freed space.
// On the 2KB soak droplets, at 1,000 events a second in a 1-CPU
// container, it took 19-20MiB off resident memory (medians outside
// seals), 20-22MiB off the memory outside DuckDB's and Go's accounting
// in the second full hour and 13-27MiB off the full-hour seal peaks, in
// two 3-hour runs side by side with the CPUs swapped between them; at
// 1KB it took 11MiB off the median. Neither CPU, seal time nor ingest
// p99 was worse in both runs (#205's rule). Every run was on one CPU,
// so contention for two arenas on hosts with more CPUs is not measured.
//
// On Linux with glibc the C constructor that fixes the mmap threshold
// also calls mallopt(M_ARENA_MAX, DefaultArenaMax), unless the
// environment sets ArenaMaxEnv (with any value) or GLIBC_TUNABLES names
// glibc.malloc.arena_max, which glibc has already applied. Every binary
// that links this package gets it, test binaries included. Other C
// libraries are left alone.
const DefaultArenaMax = 2
