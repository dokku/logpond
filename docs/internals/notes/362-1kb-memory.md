# #362 fix: bring 1KB memory under its 256MiB budget

## What the memory is

#205 measured Logpond at 1KB and 1,000 events a second at a 266MiB median and a 336MiB peak, over §8.2's 256MiB budget, with about 167MiB of it outside DuckDB's and Go's accounting (`N`). Most of `N` is memory glibc malloc keeps in its per-thread arenas after it is freed.

Only DuckDB's buffer-managed memory goes through its jemalloc: in duckdb-go-bindings v0.1.21's `libduckdb_static.a`, `Allocator::DefaultAllocate` calls `JemallocExtension::Allocate`, so DuckDB's per-database allocator and `Allocator::DefaultAllocator()` both use it. Everything else that calls `malloc` reaches glibc: DuckDB's C++ `operator new` (catalog and table metadata, row group and column segment objects, statistics, `std::` containers and buffers), the C libraries it vendors, and go-duckdb's `C.CString`/`C.CBytes` copy of every appended string. DuckDB's jemalloc is prefixed (`duckdb_je_*`) and doesn't take over `malloc`; Go's heap uses `mmap` directly.

On a droplet arm at 1KB and 1,000/s, bpftrace on `libc.so.6:malloc` counted about 30,000 calls a second, 60% of them 32-64 bytes. About 23 a second were 128KB or more, about 15MB/s, and none of them was mmapped. An `LD_PRELOAD` shim that took a backtrace (unwound from `.eh_frame`) of 600 such calls on an unstripped build named every one: they are the buffers a checkpoint's FSST string compression uses. `FSSTStorage::Compress` took 392 of them (138-508KiB, 190MB), the vendored fsst library's `duckdb_fsst_create` 56 encoders of 1.5MiB and 112 symbol tables of 152KiB, and `FSSTStorage::StringFinalAnalyze` 25 of 138KiB-10MiB, all under `ColumnDataCheckpointer::WriteToDisk`; a handful were `std::vector` growth in `FSSTStorage::StringAnalyze`.

glibc starts with a 128KiB mmap threshold and raises it to the size of every mmapped block that is freed, up to 32MiB. After a checkpoint's first multi-megabyte block, every one of these buffers comes from an arena, and freed between longer-lived small blocks it leaves free space there, which an arena returns to the kernel only from its top.

## The fix

The C constructor that sets jemalloc's options (#104) now also calls `mallopt(M_MMAP_THRESHOLD, 131072)`, glibc's own starting value, which also turns off the raise (and the matching trim-threshold raise). An operator's `MALLOC_MMAP_THRESHOLD_` (any value) or `glibc.malloc.mmap_threshold` in `GLIBC_TUNABLES` is left alone, and builds on other C libraries are untouched. It is set in code rather than in the image's environment so every Linux build gets it, as #104's jemalloc options are. `MALLOC_ARENA_MAX` stays out of it: the user decides that after #362, from the arena runs below.

Not chosen: `malloc_trim(0)`. On the idle diag arms after two seals it freed 9.3MiB (base) and 8.4MiB (threshold), and #205 found a trim every minute freed less than the allocator settings for about the same CPU.

## The diag run

Two containers side by side on `logpond-1kb-a`, each `--memory 2g --cpus 1` pinned to its own CPU, default config, each with its own loadgen on the same host (so its CPU and latency figures are not used), 13:32-16:02 UTC on 2026-12-18, main c4306e1 plus a sampler logging glibc's `mallinfo2` and `malloc_info`, jemalloc's statistics and `smaps_rollup` every 5s. A first arm with go-duckdb's string copies removed matched main at 8-13 minutes (glibc from the OS 74.8 against 73.6MiB), so the copies were not a measurable share then; it ran 9 minutes before it was replaced by an arm with `MALLOC_MMAP_THRESHOLD_=131072`.

Medians over 10 minutes (MiB); the 14:00 seal sealed partial windows, the 15:00 seal the full 14:00 hour:

| | main RSS | main peak | main N | main glibc from the OS | threshold RSS | threshold peak | threshold N | threshold glibc from the OS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| first window, last 10 min | 223.3 | 278.0 | 113.4 | 99.3 | 182.7 | 235.7 | 71.8 | 16.7 |
| after seal 1 | 240.0 | 286.6 | 125.6 | 114.4 | 197.2 | 246.8 | 85.4 | 30.5 |
| end of the first full hour | 237.9 | 285.4 | 125.8 | 125.2 | 201.3 | 250.2 | 86.7 | 45.0 |
| full-hour seal | 239.8 | 316.4 | 155.2 | 146.7 | 199.9 | 279.7 | 118.2 | 51.4 |
| after seal 2 | 255.6 | 305.6 | 144.0 | 160.6 | 219.5 | 265.2 | 105.1 | 63.9 |
| end of the second full hour | 266.6 | 311.6 | 152.0 | 167.8 | 226.0 | 274.6 | 111.9 | 68.7 |

The threshold took 38-40MiB off `N` and resident memory at every stage, but `N` still rose about 20MiB from one seal to the next in both arms: what a seal leaves behind under 128KiB.

## Runs

### The done-criteria soak

On `logpond-1kb-a`, the branch image (with the `soaksample` tag) ran in the standard container: `--memory 2g --cpus 1`, not pinned, default config, nothing else on the host but `soak-monitor.sh`. One loadgen on `logpond-loadgen-a` sent 1KB events at 1,000/s to the private address from 21:33 to 00:35 UTC on 2026-12-18. That run held 1,000/s throughout, and loadgen-a's CPU peaked at 20%. Resident memory was sampled every second.

| | Result | Done line |
| --- | --- | --- |
| Median outside seals | 222.7MiB (p95 257.9) | 256MiB |
| Full-hour seal at 23:00 (3,599,950 rows, 319s) | peak 271.9MiB (255.9MiB in 1s samples) | 280.1MiB |
| Full-hour seal at 00:00 (3,600,000 rows, 343s) | peak 277.6MiB (265.2MiB in 1s samples) | 280.1MiB |
| `429`s | 0 | 0 |
| Stored after a graceful restart | 10,919,950 | accepted 10,919,900 |

A seal's peak here is the highest of the 1s samples and the sampler's VmHWM, which it resets after each sample, so it catches spikes between samples, as #162's 280.1MiB ceiling is defined; the 1s samples alone are given in brackets. The full-hour seals pass by 8.2 and 2.5MiB. The 22:00 seal sealed a 28-minute window and peaked at 241.5MiB (235.1MiB). The 50 extra stored events are loadgen's last request: it was cut off at the run's end and counted as an error, but Logpond stored it. Ingest p99 at loadgen was 56.4ms during the full-hour seals and 19.0ms outside them.

Two caveats:

1. **N still ratchets.** N was about 92MiB after the first seal, 117-126MiB after the second and 129-131MiB after the third. Outside seals, 6.3% of the samples were over 256MiB, all late in the run. The highest 1s sample was 281.9MiB (00:15:34), and VmHWM reached 293.8MiB after the third seal. The 280.1MiB ceiling covers only full-hour seals, so this is outside the done line, but it is over §8.2's peak of about 256MiB.
2. **The margin is thin.** The same image ran at the same time on `logpond-4kb-a`, pinned to one CPU beside the arena arm below (`t1k`). There the full-hour seals peaked at 312.2 and 326.7MiB (284.8 and 306.3MiB in 1s samples), over the ceiling.

### The 1KB arena pair

On `logpond-4kb-a`, two arms ran at the same time as the soak above, each `--memory 2g --cpus 1` pinned to its own CPU, with data under `/mnt/logpond-4kb-a-data/d362`. Both used the branch image; `ta1k` added `MALLOC_ARENA_MAX=2`. Each had its own loadgen on loadgen-a.

| | `ta1k` (threshold + `MALLOC_ARENA_MAX=2`) | `t1k` (threshold) |
| --- | --- | --- |
| Median / p95 outside seals | 212.3 / 244.7MiB | 223.0 / 256.0MiB |
| Highest sample outside seals | 271.4MiB | 277.1MiB |
| Samples outside seals over 256MiB | 0.5% | 5.0% |
| Full-hour seal peaks, with VmHWM (1s samples) | 288.5, 298.0MiB (266.6, 278.5) | 312.2, 326.7MiB (284.8, 306.3) |
| Ingest p99 during full-hour seals | 43.3ms | 49.0ms |
| Ingest p99 outside seals | 15.6ms | 19.5ms |
| Stored after a graceful restart | = accepted (10,919,850) | = accepted (10,919,700) |

The user chose to decide on `MALLOC_ARENA_MAX` after the runs, so the branch does not change it.

### The cost pairs

Each pair ran on one `s-2vcpu-4gb` droplet: `T` is the branch image, `N` the control, main plus the sampler commit (c9e13dc). Each arm ran in a `--memory 2g --cpus 1` container pinned to its own CPU, with the default config except `expected_load.event_size` at 2KB and 4KB. Its loadgen ran on `logpond-loadgen-a` against the droplet's private address, at 1,000 events a second with random filler. All three pairs ran at the same time, from 00:43-00:49 UTC on 2026-12-19. loadgen-a's CPU stayed under 37%, and every loadgen held 1,000/s. No pair had a `429`. After a graceful restart, every arm had stored every accepted event; where loadgen counted one error in its last request, cut off at the run's end, that request was stored too.

| | 1KB `T` | 1KB `N` | 2KB `T` | 2KB `N` | 4KB `T` | 4KB `N` |
| --- | --- | --- | --- | --- | --- | --- |
| Run | 00:46-03:00 | | 00:43-03:45 | | 00:49-03:04 | |
| Median / p95 RSS outside seals (MiB) | 213.0 / 242.0 | 240.0 / 269.4 | 243.5 / 290.0 | 292.0 / 344.4 | 274.2 / 353.8 | 309.2 / 365.4 |
| Median `N` outside seals (MiB) | 93.5 | 123.4 | 126.5 | 169.9 | 151.1 | 190.7 |
| `N`, second full hour (MiB) | 102.7 | 131.4 | 131.6 | 192.7 | 205.2 | 222.1 |
| Full-hour seal peaks with VmHWM (MiB) | 270.3 | 306.0 | 351.8, 349.2 | 358.6, 387.4 | 504.7 | 529.0 |
| Full-hour seal peaks in 1s samples (MiB) | 251.0 | 282.1 | 333.6, 326.8 | 347.1, 383.9 | 476.3 | 507.4 |
| Full-hour seal times | 362s | 356s | 980s, 1,038s | 926s, 987s | 1,557s | 1,521s |
| CPU outside seals, mean (cores) | 0.210 | 0.202 | 0.342 | 0.318 | 0.301 | 0.292 |
| CPU during seals, mean (cores) | 0.866 | 0.862 | 0.877 | 0.867 | 0.872 | 0.866 |
| Ingest p99 at loadgen, full-hour seals / outside | 29.7 / 24.3ms | 36.1 / 28.8ms | 112.2 / 41.0ms | 130.6 / 49.2ms | 60.2 / 32.9ms | 76.6 / 32.2ms |
| `mmap` + `munmap` a second (60s bpftrace samples) | 30 + 30 | 0 | 10-62 each | 0 | 16-17 each | 0 |

At 1KB the figures are from before querybench started (00:50-02:12) or up to 03:00, as the table's run row says. `madvise` ran at 230-390 a second in every arm, about the same with and without the threshold.

Every CPU and latency difference is under #205's 10%, so no run with the CPUs swapped was needed. The largest is the 2KB `T` arm's CPU outside seals, 7.5% over its control, with seals 5-6% longer. The threshold lowered ingest p99 during full-hour seals at every size.

The 1KB pair's second full-hour seal never ran. With both arms' data on the droplet's 77GB root disk, the 03:00 seal of each needed 18.3GB free and found about 16GB, so Logpond delayed it (`sealing delayed: not enough free disk`) until the run ended. The pair therefore has one full-hour seal, and its figures stop at 03:00, except querybench's second round.

Querybench ran ABAB against the 1KB pair after the 02:00 seal (02:20-03:12) and again from 03:12, at 5 iterations a case. A first try at 20 iterations ran only against `T` from 02:12 to 02:20 and was stopped; its CPU is left out of the figures above. Its passes took 8-15 minutes each, and several cases timed out at 30s in both arms. The sum of medians over the two passes was 140.9s for `T` against 159.2s for `N` in the first round, and 121.9s against 140.5s in the second, so the threshold made queries no slower. Passes of the same arm differed by up to 2.7 times, so no single case is a finding. Querybench ran at 1.0 core on whichever arm it hit, and the 1KB loadgens were topped up for 9 minutes so that the last pass ran with ingest.

At 32KB no run was made. The cost scales with the transient blocks' bytes, and 4KB showed no CPU difference beyond noise (3%), so the plan's condition for a 32KB run is not met.

### The refit

#205's `k` passes through each soak's `N` in the second full hour outside seals (167, 247 and 245MiB) with `N_0` = 113. #362 lowered those points by what the threshold took off `N` in the same hour of its pairs. At 1KB that was 131.4 - 102.7 = 28.7MiB, matching the 29.5MiB of the first full hour, which gives 138.3MiB and `k` = 6.9. At 2KB it was 192.7 - 131.6 = 61.1MiB, giving 185.9MiB and `k` = 9.9.

The controls here read lower than #205's soaks: 131 against 167MiB at 1KB, and 193 against 247MiB at 2KB. Their first window was shorter (14-17 minutes against about 40) and they ran pinned, so only the difference is carried over, not the level.

The 4KB pair is not comparable. It ran 2h15m through one full-hour seal, its second full hour holds most of a 26-minute seal, and its control read 191MiB over the run against #205's 245MiB. So 4KB keeps #205's 8.9 as an upper bound, as the user decided for that case, and a 3-hour 4KB soak is left for #367.

With the new `k`, the model gives 253MiB at 1KB against the 3-hour soak's 234MiB in the second full hour, and 303MiB at 2KB against the pair's 257MiB. Both still overstate. The model's 2KB `N` is 186.0MiB; the arena period's threshold-only arm `t2ka`, a second 2KB run on the same code, had 168.0MiB in its second full hour and 174.9MiB in its last, so the 2KB term stays above both 2KB runs, by 11-18MiB on `t2ka`.

The refit changes no verdict in §8.6.4:

- 2KB at 5,000/s needs 2GB again (4GB since #205).
- 2KB at 10,000/s starts on a 2GiB host with its ring buffer lowered to 125.7MiB and no memory warning, back in `TestCapAt2GiBMatchesTable`'s gap.
- At the defaults, the memory warning now starts below about 890MiB with 1h windows (925MiB before), 985MiB with 4h windows (1,127MiB) and 1,621MiB with 24h windows (2,472MiB).

### The 2KB arena period

On `logpond-2kb-a`, after the 2KB pair, two branch-image arms ran 3h02m from 03:47 UTC, pinned as before: `t2ka` on CPU 0 and `ta2k` on CPU 1 (the control's CPU in the pair) with `MALLOC_ARENA_MAX=2`, both at `expected_load.event_size` 2KB. No `429`s. After a graceful restart, stored matched accepted in both. `t2ka` lost one request to an `EOF` at 06:39:57: loadgen reused a connection that had been idle for 10.1s, and Logpond logged nothing, so this was a keep-alive race in the client, not a refusal.

| | `ta2k` (threshold + `MALLOC_ARENA_MAX=2`, CPU 1) | `t2ka` (threshold, CPU 0) |
| --- | --- | --- |
| Median / p95 RSS outside seals | 247.8 / 291.4MiB | 266.8 / 312.3MiB |
| `N`, second full hour | 148.3MiB | 168.0MiB |
| Full-hour seal peaks, with VmHWM (1s samples) | 307.9, 320.7MiB (297.1, 307.4) | 331.7, 338.3MiB (318.4, 330.7) |
| Full-hour seal times | 1,004s, 1,048s | 1,031s, 1,060s |
| CPU outside / during seals | 0.331 / 0.868 | 0.339 / 0.870 |
| Ingest p99 at loadgen, full-hour seals / outside | 130.1 / 43.7ms | 93.3 / 32.7ms |

The arena setting took 19MiB off the median and 18-24MiB off the seal peaks. Its ingest p99 was 39% higher during full-hour seals and 34% higher outside them. That is over #205's 10%, but the arms were not swapped: in all three pinned runs, the arm on CPU 1 had the higher p99. The 2KB pair's control on CPU 1 had 131ms against 112ms, and the 1KB arena pair, where the arena arm was on CPU 0, had 43ms for the arena arm against 49ms. One 3-hour run with the CPUs swapped would settle it.

The user chose to ship #362 with the threshold and the refit, and to defer `MALLOC_ARENA_MAX=2` and its swapped run to a follow-up issue. The figures that follow-up starts from:

| Size | Median RSS | Full-hour seal peaks with VmHWM (1s samples) | p99 during seals |
| --- | --- | --- | --- |
| 1KB | 212.3MiB against 223.0MiB | 288.5 and 298.0MiB against 312.2 and 326.7MiB (266.6 and 278.5 against 284.8 and 306.3) | 43.3ms against 49.0ms |
| 2KB | 247.8MiB against 266.8MiB | 307.9 and 320.7MiB against 331.7 and 338.3MiB (297.1 and 307.4 against 318.4 and 330.7) | 130.1ms against 93.3ms |

Each pair is the arena arm against the threshold alone. The p99 column is confounded with the CPU each arm was pinned to: the arena arm ran on CPU 0 at 1KB and on CPU 1 at 2KB.

`T` ran on CPU 0 in both 2KB runs: its median was 243.5MiB in the pair and 266.8MiB here, and its seal p99 112 and 93ms. Comparing `T` across the two runs needs a caveat, since they started at different minutes of the hour (17 and 13 minutes before the first seal) and ran at different times.

### Note from #360

#360 measured on `logpond-4kb-a` that its old fold statement took 63s with Logpond's `DUCKDB_JE_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0` (#104), against 26-29s with jemalloc's defaults. Statements that allocate and free a lot through jemalloc pay for returning memory at once. #360's fix removes most of those copies. The setting stays as #104 set it, and #362 does not change it.
