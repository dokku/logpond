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
