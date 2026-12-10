# #205 docs: refit the scaling model's memory terms (first part: where the unaccounted memory goes)

This records the ticket's first part only: what the memory outside DuckDB's and Go's accounting is. #170 measured it at 224-236MiB at 2KB, against §8.6.2's `N = 43 + 34 × B` (113MiB), about the same as #171 at 4KB, rising through the first hour and not falling when ingest stopped. The refit of §8.6.2's memory terms and §8.6.4's cells waits for #204's 2KB soak, since #204 changes the memory picture (a second file and WAL per open segment, a checkpointer connection). No product code changed, and §8.6 is unchanged.

**Setup.** A throwaway build of main at cd15e64 with `-tags soaksample` and an extra, uncommitted sampler that added to every `soak sample` line jemalloc's own statistics (`duckdb_je_mallctl`: `stats.allocated`, `active`, `resident`, `metadata`, `mapped`, `retained`), glibc malloc's (`mallinfo2()` over all arenas, and the arena count and bytes from the OS from `malloc_info()`), and on demand a `malloc_trim(0)` with the resident memory before and after. Logpond ran in the standard soak container (`--memory 2g --cpus 1`, `GOMEMLIMIT=240MiB`, `LOGPOND_SOAK_SAMPLE=5s`, no config file, so the default expected load of 1KB at 1,000/s and its 16,384-row row groups), pinned to two CPUs with `--cpuset-cpus` as on the 2-vCPU droplets, with `loadgen -rate 1000` and its random filler in a second container. Every 1KB and 2KB run took 1,000 events/s with no `429`s; the 4KB run refused 145 requests, as #171's did. The host was an Apple-silicon Mac running OrbStack's Linux VM (arm64, Debian bookworm's glibc 2.36, transparent huge pages `madvise`, as on the droplets), not a droplet. The droplets are amd64, but the same DuckDB v1.4.1 build with jemalloc is linked on both, and the effect below is glibc's, whose allocator works the same way on both; the figures still want a droplet run to confirm them (below). Every run used cd15e64, before #204 (PR #215, 79e2f74) gave each open segment a second DuckDB file and a checkpointer connection. The local disk had about 16-25GB free, so no 2KB or 4KB run could seal a full hour (a 2KB full-hour seal needs about 30GB); the hour-long runs used a 12h `segment_window` so the open segment grew for the whole run without sealing. "N" below is the soak's figure, resident memory less the open segments' `duckdb_memory()` less Go's `Sys` less `HeapReleased`.

## What the memory is

Resident memory by owner, at the start and at the end of 60 minutes of 2KB at 1,000/s (3,598,550 events in one open segment), medians over 5 minutes:

| | First 5 minutes | Minutes 55-60 |
| --- | --- | --- |
| Resident memory | 208MiB | 327MiB |
| File-backed (the binary and libraries) | 28MiB | 27MiB |
| jemalloc resident (`stats.resident`) | 114MiB | 119MiB |
| of which the open segment's `duckdb_memory()` | 103MiB | 107MiB |
| Go (`Sys` less `HeapReleased`) | 20MiB | 21MiB |
| The rest of the anonymous memory: glibc malloc, thread stacks | 44MiB | 160MiB |
| glibc malloc in use (`uordblks`) | 7MiB | 38MiB |
| glibc malloc held from the OS (`arena` + `hblkhd`) | 102MiB | 235MiB |
| N, the soak's figure | 84MiB | 197MiB |

So the memory outside DuckDB's and Go's accounting is not DuckDB's jemalloc: jemalloc's resident memory stayed within 6-14MiB of `duckdb_memory()` (its metadata was 5-6MiB), as #104's fix intended. It is glibc's malloc, which DuckDB uses for everything that does not go through its own `Allocator` (catalog and table metadata, row group and column segment objects, statistics, `std::` containers), and which go-duckdb uses for every string it appends: `duckdb-go-bindings`' `VectorAssignStringElement` copies each `raw` and `message` into a `C.CString` and frees it after the append, so at 2KB and 1,000/s about 2,000 allocations of 2KB a second pass through glibc from whichever Go thread runs the cgo call. Thread stacks are small: the process has 9-10 threads.

Two things grow in glibc while the open segment grows. The memory in use, from 7 to 38MiB over the hour, is the open segment's metadata, about 3MiB per GB of the active file; it is freed only when the segment closes. The memory glibc holds from the OS grows four times faster, from 102 to 235MiB: the per-string copies and DuckDB's transient buffers are freed between long-lived metadata allocations, in up to 10 glibc arenas (`malloc_info()` counted 9-10, one per thread that allocated; glibc allows 8 per CPU it sees), and a glibc arena returns memory to the OS only from its top, so the freed space between them stays mapped and much of it resident. That is fragmentation, not a leak: `malloc_trim(0)` after the run freed 46MiB of resident memory (305 to 258MiB anonymous) in 3ms, the free pages that happened to be whole, and the rest is free space on pages shared with live allocations.

## How it grows

N rose by about 1.9MiB a minute at 2KB, steadily for the whole hour, and by about 1.0MiB a minute at 1KB:

| Run, 60 minutes at 1,000/s | N, first 5 minutes | N, minutes 55-60 | glibc in use, start / end | glibc from the OS, start / end | `malloc_trim(0)` at the end freed |
| --- | --- | --- | --- | --- | --- |
| 1KB | 72MiB | 130-132MiB | 7 / 24MiB | 72 / 139MiB | 27MiB |
| 2KB | 84MiB | 197MiB | 7 / 38MiB | 102 / 235MiB | 46MiB |
| 2KB, `MALLOC_ARENA_MAX=2` | 64MiB | 111-115MiB | 9 / 39MiB | 58 / 108MiB | 28MiB |
| 4KB, 20 minutes only (disk) | 107MiB | 156-161MiB at 15-20 minutes | 6 / 22MiB | 146 / 246MiB | 19MiB |

Per GB of event bytes written to the open segment, N grew by about 16MiB at 1KB and 2KB (60MiB for 3.7GB at 1KB, 113MiB for 7.4GB at 2KB) and about 11MiB at 4KB (53MiB for about 4.9GB in 20 minutes, from a higher start). With the random filler the active file is about 1.5 times the event bytes at 1-2KB (§8.6.2's `α`), so this is about 11MiB per GiB of active file there. The growth follows the bytes, not the rows: the 1KB and 2KB runs wrote the same 3.6M rows. It fits #145's 1KB N of 66MiB too, whose fixed filler wrote 3.25GB of active file an hour instead of random filler's 5.4GB. It does not follow time either: when ingest stopped after the 2KB hour, N held at 195-197MiB for the 10 idle minutes, since the segment and its metadata stay open and the fragmented arenas keep their pages; it falls only when something frees whole pages (`malloc_trim`, or the segment closing, below).

This matches #170. At the end of the local 2KB hour the anonymous part of N was about 170MiB (197MiB less 27MiB file-backed); #170's droplets had 224-236MiB of N with 51MiB file-backed, so 173-185MiB anonymous, measured over the hours after the first, when a full hour's segment and its seal had run. File-backed memory was 23-31MiB here against the droplets' 47-53MiB, so N on a droplet is about 25MiB higher than the same run here.

**After a seal.** Two 2KB runs with a 5-minute `segment_window` (4 seals in 22 minutes, about 150,000 rows each) showed what happens when a segment closes. glibc's memory in use fell back at every seal (14 to 8MiB), so the metadata is freed, but the memory glibc holds from the OS did not: it rose to 145-160MiB in the first window and stayed there, and N held at 105-121MiB through every later window instead of returning to its start. After the last seal, with no segment open (`duckdb_memory()` and jemalloc near 0), N was still 91MiB, 83MiB of it anonymous with 160MiB held by glibc, and `malloc_trim(0)` freed only 6.5MiB of it. So the gap is set by the largest open segment so far, plus the one sealing beside it, and stays at that high-water mark; it is bounded by the window, not by time. That is #170's shape: N rose through the first hour, while the first full segment grew, and then held at 359-385MiB of resident memory per hour, with the 10-minute pause in ingest changing nothing. A slow rise over days, for example from hours with more bytes than the first, is still possible; a 7-day run would show it.

## Settings that bound it

Three 2KB runs of 20 minutes side by side, each on its own two CPUs, against the first 20 minutes of the 60-minute run:

| 2KB, after 20 minutes | N | glibc from the OS | CPU over the first 15 minutes |
| --- | --- | --- | --- |
| Default (the 60-minute run's first 20 minutes) | 130-139MiB | 170-174MiB | not run side by side |
| `malloc_trim(0)` every minute (sampler) | 101-110MiB | 144-147MiB | 189 CPU-seconds |
| `MALLOC_ARENA_MAX=2` | 75-76MiB | 67-70MiB | 195 CPU-seconds |
| `MALLOC_MMAP_THRESHOLD_=131072` | 66-67MiB | 33-38MiB | 198 CPU-seconds |

`MALLOC_ARENA_MAX=2` limits glibc to two arenas, so the transient copies reuse the same free space instead of spreading over ten arenas. `MALLOC_MMAP_THRESHOLD_` fixes the size above which glibc serves an allocation with its own `mmap`, which `munmap` returns at once; by default glibc raises that threshold, up to 32MiB, each time a large mapped block is freed, so DuckDB's large transient buffers end up inside the arenas and fragment them. Setting the variable also turns off that dynamic raise and the matching trim threshold (mallopt(3)). Both are glibc environment variables read at startup, like `GLIBC_TUNABLES=glibc.malloc.arena_max=2`. Neither changed the CPU used, within the runs' noise, and every run took 1,000 events/s with an ingest p99 of 15-19ms.

Over a full hour `MALLOC_ARENA_MAX=2` kept N at 111-115MiB against 197MiB, but N still grew, by about 0.85MiB a minute against 1.9: the metadata in use (39MiB, the same as the default) grows with the segment whatever the allocator does, and some fragmentation remains. With 5-minute windows and seals, `MALLOC_ARENA_MAX=2` held N at 69-78MiB against 105-121MiB, and after the last seal at 53MiB against 91MiB (47MiB anonymous against 83MiB, glibc holding 44MiB from the OS against 160MiB). `MALLOC_MMAP_THRESHOLD_=131072` was not run for an hour or with seals. No default changed; that is a decision for the user (below).

## A term for the model

For the refit after #204's soak, N is better modelled by the bytes one window holds than by a line in `B`: `N ≈ N_0 + k × E_w`, where `E_w` is a window's event bytes in GB (`3.6 × B` for the default 1h window), `k` is about 16MiB per GB at 1-2KB and about 11 at 4KB, and `N_0` is 60-85MiB here, about 85-110MiB on the droplets with their larger file-backed share. Because glibc keeps its high-water mark, this is the steady value after the first window rather than a median over a sawtooth, and it changes with `segment_window` as well as with `B`. With the default 1h window and droplet constants that gives `N ≈ 95 + 58 × B`: 154MiB at 1KB and 214MiB at 2KB, against #170's 224-236MiB (5-9% under; the seal's closed segment beside the new one is not in the local figures). At 4KB with `k` = 11 it gives about 255MiB, above #171's 150-200MiB, whose writer ran at 820-900 events/s and whose Go share was put at 140-150MiB, so 4KB needs a droplet run before it is fitted. With `MALLOC_ARENA_MAX=2`, `k` falls to about 7MiB per GB and `N_0` by about 20MiB.

#204 (79e2f74) gives each open segment a second DuckDB file and a checkpointer connection, so the metadata per window and the number of glibc arenas may both change; the constants should come from #204's 2KB validation soak, with the extra sampler above, rather than from these cd15e64 runs.

## Open questions for the user

- Should Logpond bound glibc's fragmentation by default, and how? `MALLOC_ARENA_MAX=2` roughly halved N at 2KB with no CPU cost measured; `MALLOC_MMAP_THRESHOLD_=131072` did slightly better over 20 minutes but was not run for an hour or with seals. Either could be set in the Docker image's environment, or, like the jemalloc options (#104), from a C constructor with `mallopt` so every build gets it. Whichever is chosen wants a droplet soak at 2KB before it becomes the default, and the model's constants would then come from that run.
- Should #204's 2KB validation soak carry the extra allocator sampler (jemalloc and glibc statistics), so the refit's `N_0` and `k` come from the droplets and the current code? It is about 300 lines in `cmd/logpond`, behind the `soaksample` tag.
- Every appended `raw` and `message` passes through glibc as a `C.CString` copy in `duckdb-go-bindings`. How much of the fragmentation those copies cause, against DuckDB's own transient buffers, was not separated here; an append path that does not copy each string would be a change to ingest, outside this ticket.
