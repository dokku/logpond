# #370 perf: decide on MALLOC_ARENA_MAX=2 after a swapped run

#362 fixed glibc's mmap threshold at 128KiB and measured `MALLOC_ARENA_MAX=2` on top of it, side by side on the same droplet. At 2KB it took about 20MiB off the median and the full-hour seal peaks, with CPU within 3%, but ingest p99 was 39% higher during full-hour seals and 34% higher outside them. The arena arm ran on CPU 1, and in every pinned run so far the arm on CPU 1 had the higher seal p99. #205's rule decides: a run with the arms swapped, and the effect is the mean of the two runs' relative differences, a cost only if that mean is over 10% worse and both runs agree in sign (`205-memory-refit.md`). This issue also settles #205's arena decision.

## The swapped run

On `logpond-2kb-a`, 13:47:00-16:49:03 UTC on 2026-12-23, main 5e8a57c built with `-tags soaksample`. Two arms side by side, each `--memory 2g --cpus 1` pinned to its own CPU, `LOGPOND_SOAK_SAMPLE=1s`, `expected_load` 2KB at 1,000/s, otherwise the default config, data on the volume: `ta2s` with `MALLOC_ARENA_MAX=2` on CPU 0 and `t2s` with the threshold alone on CPU 1, the reverse of #362's `ta2k` (CPU 1) and `t2ka` (CPU 0). Each had its own loadgen on `logpond-loadgen-a` sending 2KB events with random filler at 1,000/s for 3h2m to the private address, from #362's loadgen binary (80b56c8). loadgen-a's CPU peaked at 15.5%. The first window was 13 minutes, as in #362's period, so two full hours sealed beside ingest.

Before the first seal, both arms logged `glibc_mmap_threshold_defaulted: true`, `MALLOC_ARENA_MAX=2` was in `ta2s`'s environment only, `glibc_heaps` was 2 in `ta2s` and 8 in `t2s`, and both `limits` lines matched `ta2k`'s in #362's period field for field: 5e8a57c's refit of the memory terms (#362) did not change the derived limits on a 2GiB, 1-CPU host.

| | `ta2s` (threshold + `MALLOC_ARENA_MAX=2`, CPU 0) | `t2s` (threshold, CPU 1) |
| --- | --- | --- |
| Median / p95 RSS outside seals | 240.3 / 287.9MiB | 260.7 / 305.5MiB |
| `N`, second full hour | 136.0MiB | 157.8MiB |
| Full-hour seal peaks, with VmHWM (1s samples) | 298.7, 324.8MiB (288.8, 308.5) | 325.3, 338.1MiB (320.1, 326.3) |
| Full-hour seal times | 943s, 1,007s | 929s, 984s |
| CPU outside / during seals | 0.326 / 0.886 | 0.328 / 0.886 |
| Ingest p99 at loadgen, full-hour seals / outside | 62.9 / 30.9ms | 69.5 / 34.2ms |
| Ingest p99, each full-hour seal | 71.0, 55.6ms | 79.7, 60.7ms |

No `429`s. After a graceful restart, each arm had stored every accepted event (10,919,850 and 10,919,400; `t2s`'s loadgen sent 9 fewer requests, at 999.9/s, with no errors). CFS throttling was 0ms/s in both arms, and host steal averaged 1.25% in both (1.95% in #362's period).

## #205's rule

Arena against threshold, in #362's period and in this run:

| Cost | #362's period (arena on CPU 1) | This run (arena on CPU 0) | Mean | Signs |
| --- | --- | --- | --- | --- |
| Ingest p99, full-hour seals | +39.4% | -9.5% | +15.0% | disagree |
| Ingest p99, outside seals | +33.6% | -9.6% | +12.0% | disagree |
| CPU outside seals | -2.4% | -0.6% | -1.5% | both lower |
| CPU during seals | -0.2% | 0.0% | -0.1% | |
| Full-hour seal time | -1.9% | +1.9% | 0.0% | disagree |

No cost counts. The two p99 means are over 10%, but the signs disagree. The memory gain holds in both runs on the median (-19.0 and -20.4MiB), `N` in the second full hour (-19.7 and -21.8MiB) and both full-hour seal peaks with VmHWM (-23.8 and -17.6MiB, then -26.6 and -13.3MiB).

Paired by CPU slot instead, across the two days, the arena arm's seal p99 was 32.6% lower on CPU 0 (62.9 against `t2ka`'s 93.3ms) and 87.2% higher on CPU 1 (`ta2k`'s 130.1 against 69.5ms). The slot pairs disagree too, so the condition set before the run for offering an ABBA run like #205's run 3 (both slot pairs showing a seal p99 cost over 10%) was not met. Split additively, the two runs give the arena about +15% on seal p99 and CPU 1 about +24%, but the CPU 1 arms differed by almost twice between the two days, so that split is weak. #205's ABBA run measured +8.8% for the arena on seal p99, and #362's 1KB arena pair had the arena arm 12% lower (43.3 against 49.0ms, on CPU 0).

## Scope

Every arena run (#205's three, #362's pairs and this one) was on a 1-CPU cpuset at 1-2KB events. With more CPUs, more of DuckDB's threads (queries, and seals copying on 2 threads at 32KB, #322) share the two arenas, and that contention was not measured; #205's querybench figures were on 1 CPU. 4KB and larger events have no arena run.

## Decision

The user chose to ship `MALLOC_ARENA_MAX=2` by default, as an allocator change now and the memory terms after #367. This settles #205's arena item.

The C constructor that sets jemalloc's options (#104) and the mmap threshold (#362) now also calls `mallopt(M_ARENA_MAX, 2)`, unless `MALLOC_ARENA_MAX` is set (any value) or `glibc.malloc.arena_max` is in `GLIBC_TUNABLES`. At constructor time only the main arena exists, and glibc reads the cap when a thread first needs an arena of its own, so it covers every later arena. The startup log's `allocators` line has `glibc_arena_max_defaulted`.

The tests start 6 threads in a child process that each allocate and then wait on a barrier, so all are alive while the main thread counts `<heap nr=` in `malloc_info` (a thread that exits hands its arena to the next). In a Linux container (glibc 2.36, 10 CPUs): 2 arenas with nothing set, more than 2 with `MALLOC_ARENA_MAX=8` or `glibc.malloc.arena_max=8`, 1 with `MALLOC_ARENA_MAX=1`, and more than 2 with an empty `MALLOC_ARENA_MAX`, `0`, or `glibc.malloc.arena_max=0`, which glibc ignores (the tunable's minimum is 1). So `MALLOC_ARENA_MAX=` is the documented way back to glibc's own cap.

`internal/limits`' memory terms and PRD §8.6.2 still assume no cap, so the startup memory warning overestimates by about 10MiB at 1KB and 20MiB at 2KB until the follow-up after #367 refits them. 4KB and larger keep #367's threshold-only terms, which overestimate.
