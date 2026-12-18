# #141 Seal segments on several threads

## Only the final copy runs on several threads

The issue asked for seals on several threads. The parts (sorting each slice) stay on one thread, and only the final copy of the parts into the sealed Parquet runs on `t_s` threads. Sorting the slices on several connections at once was measured, and gained less per byte of memory than threading the copy. The user chose the copy alone, with parallel slices as a follow-up only if the 30-minute target is missed.

## The sealed layout changes on several threads

With insertion order kept, DuckDB 1.4.1 copies on more than one thread with its batch copy (`BATCH_COPY_TO_FILE`). That copy writes one row group for each of the parts' row groups and ignores `ROW_GROUP_SIZE`, and no COPY option changes this while order is kept. So a file sealed on several threads has one row group a slice, about 8MB of events (194 groups for 100,000 8KB rows against 44 on one thread). `TestExportParquetWith_CopyThreads` fails if a future DuckDB merges them. Narrow rows (600 bytes in the tests) are merged up to `ROW_GROUP_SIZE` on several threads too; wide ones (8KB and up) are not.

Locally at 194 groups, on main with #269, the heavy reads were 2-20 times faster, and light reads were 0.01-0.02s slower. At 1,620 groups the light reads were 0.2-0.3s slower and exports 1.45 times slower than on one thread, because every statement parsed the footer again (about 2.8KB a group).

On main with #304's footer cache and #305's planner change, the same files read again (3 runs each, 10 CPUs): at 1,620 groups light reads are 0.11-0.19s slower than on one thread instead of 0.13-0.30s, exports take 2.0s against 2.9s on one thread instead of 4.2s, and page_term's RSS is 17MiB above one thread's instead of 123MiB. The one-thread and 194-group files read as before. Scaled from this, a full 8KB hour (about 7,300 groups against about 1,760) would cost light reads about 0.4-0.7s and exports about 3.7s. The droplet check below found more than that.

## Slices of `L_s / 16` are a soak knob only

Slices of a sixteenth of the seal limit would halve the groups. At 8KB under 268MB, the copy on 2 threads ran out of memory in 2 of 3 local seals with them, as round 1's 16MB slices did once, so production keeps 8MB slices. `LOGPOND_SOAK_SEAL_SLICE_DIV` sets the divisor in soak builds for seals that copy on several threads.

## The droplet check of a full 8KB hour

On `logpond-32kb-a` (container `--cpus 4 --memory 8g`, 8KB at 1,000/s, where the rule as first written gave 2 threads), a full 8KB hour (3.6M rows from `soakseg -filler words`) sealed beside live 8KB ingest at 1,000/s from `logpond-32kb-b`, once on main and once on two threads. One run each, so small differences may be noise.

| | main (one thread) | two threads |
| --- | --- | --- |
| Seal | 2,692s | 2,148s |
| Parts / copy / hash | 1,306 / 1,212 / 167s | 1,307 / 667 / 165s |
| Peak RSS in the seal | 798MiB | 801MiB |
| Container CPU in the copy, median | 1.30 | 2.00 |
| Ingest client p99 in the seal (in the copy) | 165.5ms (41.2ms) | 141.3ms (57.7ms) |
| Ingest handler p99 in the seal (in the copy) | 38.8ms (26.3ms) | 37.8ms (30.9ms) |

No request was refused and the container was never throttled. Most of the in-seal tail is in the parts step, which #141 doesn't change; during the copy, two threads added about 16ms to the client p99 and 5ms to the handler's. A seal of the same hour on main with no ingest took 2,171s.

The two sealed files were then read, each alone in a fresh catalog, in a `--cpus 4 --memory 8g` container under the derived 293MB pool:

| Path | main (one thread) | two threads |
| --- | --- | --- |
| search_all | 3.3s, 102MiB | 9.8s, 178MiB |
| search_attr | 5.6s, 106MiB | 9.9s, 208MiB |
| facet_request_id | 4.7s, 109MiB | 7.1s, 275MiB |
| sampler | 3.9s, 104MiB | 5.8s, 218MiB |

The threaded file has about four times the row groups (one a slice, about 7,000 against about 1,760), and every light read was 1.9-6.5s slower and used 72-166MiB more, against a gate of 0.5s and 64MiB. Main's heavy paths took 420-475s each on that file, bound by reading 24GB from the network volume; the heavy paths of the threaded file were not measured, to free the droplets.

## Memory

The droplet found no extra memory on two threads: the seal's peak RSS was 798MiB on one thread and 801MiB on two, beside ingest. Synthetic parts locally had suggested about +200MiB at 7,300 parts, outside `memory_limit`; that did not show on real data. So `limits` has no memory term for `t_s > 1`, as agreed.

The copy of a full 8KB hour on one thread already runs at the 256MiB `memory_limit` (7,300 synthetic parts on one thread peaked at the limit). Locally, one-thread seals at 8KB already used about 2.0 × `L_seal` resident (533-557MiB minus a 31MiB base, against 256MiB), above `SealFactor` 1.75.

## Fallback

A copy that runs out of memory on several threads is copied again on one from the same parts, with a warning and `logpond_segment_seal_copy_fallbacks_total`. A temp-space error, which `IsOutOfMemory` also matches, is checked first and not retried this way. The plan, the parts and the open-limit retry are unchanged. The open-limit retry runs on one thread whatever `duckdb.seal_threads` says. With an explicit setting it can happen: at 1KB the seal limit (64MB) is below the open limit (128MB), so a seal that runs out of memory there is retried at the open limit, on one thread.

## Off by default

`t_s` is 1 for every seal unless `duckdb.seal_threads` is set; the set value is clamped to `min(ceil(CPUs), 4)`, with an info line, and warned about when it leaves a thread under 128MB of the seal limit. The first version derived `clamp(min(floor(L / 128MB), floor(CPUs − u_i), 4), 1, 4)`; that gave 2 threads at 8KB on 4 CPUs, which the droplet check above failed on reads.

After the droplet check the user first chose "threads only for big seals", and the derived rule got a floor at a 1GiB seal limit, the 32KB class. Review found that a floor on the seal limit had no read evidence behind it at 32KB and would make reads worse there, not better: a slice is about 8MB at every event size while a one-thread row group is 2,048 rows, so rows a group drop to about 512 at 8KB (four times the groups, measured) and about 128 at 32KB (sixteen times; measured locally at 83-152 rows a group). Applying the droplet's cost per extra row group on light paths (about 0.36-1.24ms and 14-32KiB) to a full 32KB hour gives about +0.9-3.3s and +37-83MiB per light search at 100/s (about 2,600 extra groups) and about +9-32s at 1,000/s (about 26,000), with a footer of about 8MB and 80MB; parsed at about 3.4 times that, the latter is over the footer cache's cap, so every statement would parse it again. A floor on the seal limit would also have turned threads on at 8KB whenever `memory_limits.seal` was set to 1GiB or more. The seal-time gain is small where 32KB is realistic: at 100/s a one-thread seal is about 806-1,152s, inside the 30-minute budget, and at 1,000/s four threads still need about 4,930s. The user then decided "Off by default, opt-in": derived `t_s` is 1, and turning it on by default waits for the follow-up below.

On a host Logpond sees as one CPU, such as #228's `--cpus 1 --cpuset-cpus 0,1` container, `t_s` is 1 and an explicit `duckdb.seal_threads` is capped to 1 (both confirmed from the startup `limits` line on `logpond-32kb-b`), so the seal path there is main's and adds no CPU demand under the quota.

## Follow-up: derive seal threads at 32KB after a full-hour read check

Filed as #322 and run there: on a full 32KB hour 8MB slices failed the gate, and slices of `L_s / 16` passed it under the gate rules the user settled, so `t_s` is now derived as 2, with those slices, where it was measured. See [322-seal-threads-32kb.md](322-seal-threads-32kb.md).

Issue text for the lead to file (part of #137, after #141):

> **perf: derive seal threads at 32KB after a full-hour read check**
>
> #141 added `duckdb.seal_threads`, which runs a seal's final copy on several threads, and left it off by default. A file sealed on several threads has one row group a slice, about 8MB of events, so about 128 rows a group at 32KB against 2,048 on one thread: sixteen times the row groups. On a full 8KB hour (four times the groups) the light searches were 1.9-6.5s slower and used 72-166MiB more than main's file, which is why it is off. No full-hour 32KB file sealed on several threads has been read.
>
> Seal a full 32KB hour at 100/s (and, if it fits on the volume, a 1,000/s window of the same bytes) on the 32KB droplets, once on one thread and once with `duckdb.seal_threads` 2 and 4, in the `--cpus 4 --memory 8g` container. Read each file alone in a fresh catalog under the derived `memory_limits.sealed_reads`, every path including page_term, and record row groups, footer size and the footer cache's hits. The gate is #141's: no failure, light paths no more than 0.5s slower than the one-thread file, exports no more than 1.5 times its time, and RSS no more than 64MiB above it. If it passes, derive threads for seal limits where it passed; if it doesn't, try slices of `L_s / 16` (the soak knob `LOGPOND_SOAK_SEAL_SLICE_DIV`), which cut the groups to about twice one thread's and passed locally at 32KB, and check reads again.

## `duckdb.seal_threads`

This is a new `duckdb` config section, unrelated to `memory_limits.duckdb`. `seal_threads` is the section's only setting; `duckdb.open_threads` and `duckdb.sealed_read_threads` stay reported, not set, and a key for them under `duckdb:` is ignored (the loader is not strict). Validation accepts 0-64, and `limits` clamps the value to `min(ceil(CPUs), 4)` with an info line. With 0-64, a config written for a host's CPUs stays valid when the cap of 4 is raised.

## Metrics

The issue asked for a `logpond_seal_threads` gauge; it is `logpond_segment_seal_threads`, like the other segment metrics. `logpond_segment_seals_pending` and `logpond_segment_seal_lag_seconds` are GaugeFuncs that read the manager under `m.mu` at scrape time. The other segment gauges are pushed (`ObserveRemovalsPending`), but these change with the clock. Only map and slice copies run under the lock. A queued late seal's lag runs from when it was first queued (`leftoverJob.queuedAt`, carried to the `jobSealReserved` it spawns), so a restart that finds an old window's leftovers does not report hours of lag at once. A running job is held in `Manager.running`, so it still counts while it is off the queue.

## soakseg `-filler words`

The droplet fixture uses loadgen's random words, the filler `s_b` = 0.07ms per KiB was fitted on. loadgen's vocabulary and word writer moved to `internal/fillerwords`, which both commands use. loadgen's output for a given seed is unchanged.
