# #200 Let the ingest writer use several cores

## What the ticket asked, and what was decided

#200 asked for a writer that uses several cores, so ingest carries more than one core's worth of events. Before writing any code the user decided to measure first and to fix whichever thread saturates first, the writer (the flusher) or the background checkpoints, accepting that there might be no writer change at all. Done-when #1 was amended to: ingest carries the measured rates with no `429`s at each core count, the thread that saturates first is fixed, and 1 CPU is unchanged. The core counts gated over two seals are 1 and 4 CPUs; 2 CPUs comes from the sweep alone. #200 also reworks the `ShortWriter` warning and PRD §8.6.4's 4KB verdict, and refits `u_i`, after #367.

## Designs compared

Four designs were measured or reasoned about locally, with a harness behind the `measure200` build tag (`internal/storage/duckdb/writer_measure200_test.go`) that stores loadgen-shaped events through the real `InsertBatch` path, times its phases, and measures the commit thread's own CPU with `RUSAGE_THREAD` on Linux:

- **A, parallel row preparation:** rejected. Preparing rows is under 5% of a store.
- **B, parallel appends in separate transactions with ordered commits:** at most about 1.3x. The commit and its WAL write are 75-80% of a store and serial; the commit thread used 54-73% of its wall time on CPU, so it is part CPU and part I/O. On Linux at 4 CPUs, 4KB, two appenders stored 34-36k events/s against 23-28k for one, and four 30-32k. It would also change `InsertBatch`'s contract to prefix-stored.
- **C, pipelining across batches:** rejected, about 1.25x and an asynchronous `FlushFunc`.
- **D, background checkpoints on more DuckDB threads:** about 2x faster checkpoints (1.5-1.7s against about 3.0s at 4 threads), with no ordering change, but it needs the open instance's thread count raised only while no read runs (decision 3).

Each had a gate on the droplet sweep. B: a row inside §8.6.4's range, with seals, that a 1.3x flusher ceiling brings under the no-`429` budget on the hardware that row names. D: WAL-cap waits above 0, or a checkpoint duty cycle above 0.8, at a row the sweep needs, taking the larger of the sweep's figure and the gating runs' late-hour figure.

## The sweep (no seals)

On `logpond-32kb-a` (`s-4vcpu-8gb`, a DigitalOcean block volume), from 19:18 UTC on 2026-12-23 to 00:12 the next day, on the image `logpond:d200`, built on the droplet from bb8da95 (main at f70adbc plus this ticket's harness and pprof commits) with `-tags soaksample`. That image predates #370's 2-arena cap, which changes memory, not the CPU or duty figures. loadgen ran on `logpond-loadgen-a` against the droplet's private address, at its default batch of 50 lines, with random filler. Each step started on an empty data directory, at :00, :15, :30 or :45 past the hour so no seal ran, set `expected_load` to its own size and rate, and ran 12 minutes: 2 minutes of warm-up, then 10 measured. Containers were `--cpus 1 --memory 2g`, `--cpus 2 --memory 4g` and `--cpus 4 --memory 8g`. A series stopped at its first step with `429`s or with sent under 97% of offered.

Duty cycles are the flusher's and the checkpointer's busy time over wall time (`logpond_segment_flush_duration_seconds_sum` and `logpond_segment_checkpoint_duration_seconds_sum`); cores are the container's cgroup `usage_usec`.

| Size | CPUs | Offered/s | Accepted/s | `429`s | Flusher duty | Checkpoint duty | Cores |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 4KB | 1 | 1,000 | 995 | 0 | 0.14 | 0.09 | 0.28 |
| 4KB | 1 | 1,300 | 1,295 | 0 | 0.21 | 0.26 | 0.44 |
| 4KB | 1 | 2,000 | 1,991 | 0 | 0.34 | 0.27 | 0.61 |
| 4KB | 1 | 4,000 | 3,320 | 8,120 | 0.98 | 0.48 | 0.99 |
| 4KB | 2 | 1,000 | 996 | 0 | 0.15 | 0.10 | 0.33 |
| 4KB | 2 | 2,000 | 1,994 | 0 | 0.23 | 0.18 | 0.52 |
| 4KB | 2 | 4,000 | 3,980 | 0 | 0.56 | 0.48 | 1.25 |
| 4KB | 2 | 6,000 | 5,974 | 0 | 0.87 | 0.09 | 1.36 |
| 4KB | 2 | 8,000 | 2,296 | 68,101 | 1.00 | 0 | 1.96 |
| 4KB | 4 | 1,000 | 996 | 0 | 0.14 | 0.09 | 0.32 |
| 4KB | 4 | 2,000 | 1,994 | 0 | 0.23 | 0.18 | 0.55 |
| 4KB | 4 | 4,000 | 3,974 | 0 | 0.52 | 0.44 | 1.25 |
| 4KB | 4 | 6,000 | 5,958 | 0 | 0.76 | 0 | 1.17 |
| 4KB | 4 | 8,000 | 5,050 | 37,450 | 0.97 | 0 | 3.54 |
| 1KB | 4 | 5,000 | 4,969 | 0 | 0.25 | 0.28 | 1.17 |
| 1KB | 4 | 10,000 | 9,914 | 0 | 0.40 | 0.36 | 1.62 |
| 1KB | 4 | 20,000 | 8,557 | 157,238 | 0.96 | 0 | 3.72 |
| 32KB | 4 | 1,000 | 995 | 0 | 0.87 | 0.63 | 1.49 |
| 32KB | 4 | 2,000 | 1,905 | 1,333 | 1.00 | 0 | 1.48 |

Accepted is Logpond's own count over the 10 measured minutes; `429`s are loadgen's requests over the whole 12. The 6,000/s steps were added after the planned sweep to narrow the gap between the clean 4,000/s and the collapsed 8,000/s. No step had a WAL-cap wait or an over-cap write.

What it shows:

- On 1 CPU the core runs out first: 4KB at 4,000/s used 0.99 cores and accepted 3,320/s.
- On 2 and 4 CPUs the flusher is the thread that saturates first. The checkpointer stayed at or under 0.63, and the flusher's duty rose with the rate at every size. At 32KB and 2,000/s on 4 CPUs the flusher was busy all the time while the container used 1.48 of its 4 cores: the one row where the flusher alone set the limit.
- **Overload collapse (#381).** Past saturation, accepted fell below what a lower rate had carried: 2,296/s at 8,000/s on 2 CPUs against 5,974/s at 6,000/s, and 5,050/s on 4 CPUs. The flusher drains the whole ring buffer in one batch (`NewFlusher`'s batch of 0), so under a backlog one store took up to 655MB of events into one appender transaction against a 128MB open limit, about 30s each, and the memory watchdog kept reporting pressure. The user filed the cap on a flush's batch as #381, separate from #200, and #381 fixed it: capped at about two row groups, it accepted 7,000-7,600/s at 4KB and 8,000/s on 2 CPUs, against about 5,700/s uncapped in its own runs. The sweep ran before #381, and the capacity fit below uses only the clean steps.
- In the collapsed steps, and at 6,000/s on 4 CPUs, no checkpoint ran at all, with no waits and no over-cap writes. #381 confirmed why: DuckDB 1.4.1 writes a transaction of more than a row group straight into the file, without the WAL, so no checkpoint is due. It also explains why the 4-CPU step used fewer cores at 6,000/s than at 4,000/s.

## Gates

**B is not met.** The only row a 1.3x flusher ceiling would bring under the no-`429` budget is 32KB at 2,000/s on 4 CPUs, far outside what 4 CPUs carry with seals: 32KB reaches the seal limit at about 155-225/s (from #141's one-thread 32KB seals, 68-98s per GB), and 4KB at about 1,340-1,490/s (below). Every row inside the model's range with seals was clean without B. So there is no B.

**D is not met.** No step had a WAL-cap wait, and the checkpoint duty cycle peaked at 0.63 (32KB at 1,000/s). The gating runs' late-hour figures were no higher: at most 0.28 of a minute on 1 CPU and 0.39 on 4, in any 10 minutes of the hour, with the WAL at most 111MiB against a 256MiB cap and no wait.

So #200 makes no writer change. It delivers the measured throughput against cores, the reworked writer check and the `u_i` refit.

## Gating runs (two full-hour seals)

Two 3-hour runs on `logpond-32kb-a`, each over two full-hour seals and starting on the hour, on the image `logpond:d200g`, built on the droplet from 731f33c (main at 81507e2, with #370's 2-arena cap, plus this ticket's harness and pprof commits; before #381's flush batch, which no in-model rate hits) with `-tags soaksample`. Each set `expected_load` to its size and rate and `retention.max_size` to 150GB, on an empty data directory. A sampler on the droplet read `/metrics`, the cgroup's `cpu.stat` and the WAL files every minute. loadgen ran on `logpond-loadgen-a` at 16 connections; #381's runs shared that droplet during these hours, and loadgen sent 1,000.0/s and 1,299.9/s, the offered rates.

| | 1 CPU, 4KB at 1,000/s | 4 CPUs, 4KB at 1,300/s |
| --- | --- | --- |
| Time (UTC, 2026-12-24) | 00:59 to 04:05 | 04:59 to 08:05 |
| Container | `--cpus 1 --memory 2g` | `--cpus 4 --memory 8g` |
| Accepted, `429`s, errors | 10,979,750, 0, 0 | 14,272,700, 0, 0 |
| Ingest p99 at loadgen, whole run | 72.4ms | 25.3ms |
| Full-hour seals | 1,470s, 1,511s | 1,589s, 1,518s |
| Cores, median outside / during seals | 0.29 / 0.98 | 0.45 / 1.43 |
| Flusher duty, highest minute | 0.37 | 0.30 |
| Checkpoint duty by 10 minutes of the hour, mean | 0.10-0.18 | 0.21-0.25 |
| Checkpoint duty, highest minute | 0.28 | 0.39 |
| WAL-cap waits, over-cap writes | 0, 0 | 0, 0 |

The 1-CPU run is the "1 CPU unchanged" check: with no writer change it is the same code path, and it carried 1,000/s through both seals as #205 and #367 did, with seals 4-6 minutes faster than #367's pinned pair. The 4-CPU run shows what 4 CPUs carry with seals at 4KB at 1,300/s, the conservative end of the seal's limit, with the seals inside 1,800s at 79-83s per GB. The checkpointer did not get busier late in the hour on a larger file; its duty was flat across the hour. The 1-CPU run's WAL sizes were not recorded (the sampler's pattern missed the files); the 4-CPU run's were.

### The seal cap on the 4-CPU rate

Each gating rate was the lowest of three caps: the sweep's highest no-`429` rate at that CPU count times 0.7; the seal limit; and what two seals fit on the volume. A full-hour seal must finish within 1,800s. The measured seal rates are 82s per GB (#205, 4KB, 1 CPU) and 91s per GB (#141, on `logpond-32kb-a` in `--cpus 4`, the seal on its own core), so a core of its own does not make the seal faster per byte, and seal threads are derived as 1 below 32KB. 4KB at 1,000/s is about 14.7GB an hour of event text, so an hour seals in 1,800s at about 1,340/s at 91s per GB and about 1,490/s at 82s per GB. The run used 1,300/s, just under the slower anchor: about 19.2GB an hour, so an expected seal of 1,570-1,750s. The sweep's cap (0.7 × 6,000/s on 4 CPUs) and the volume (about 98GiB of data directory at 1,300/s, 40GB sealed over 3h, and the seal's own check of about 120GB free, on 326GB free) do not bind.

## The writer check (`ShortWriter`)

Before, `ShortWriter` fired whenever `u_i` passed 0.7 of a core, with "today's writer uses about one (#200)", so every 4KB host warned that the load did not fit, although #205 carried 4KB at 1,000/s on 1 CPU with no `429`s. By decision 8 it is now a check of the flusher's measured capacity: it fires only when the expected rate would keep the flusher busy more than 0.7 of the time at the expected size on the host's CPUs (`FlushDutyLimit`, the same share as `IngestCoreLimit`).

The flusher's wall time per event is `(f_e + f_k × S_KB) × φ(c)` ms, fitted by least squares on the 4-CPU steps nearest the flusher's saturation that stayed clean: 1KB at 10,000/s (0.040ms), 4KB at 6,000/s (0.127ms) and 32KB at 1,000/s (0.870ms). That gives `f_e` = 0.017ms and `f_k` = 0.027ms per KiB (the rounded terms pass within 10% of each point). `φ(c)` scales it by the host's CPUs, from the 4KB steps at those counts against the 4-CPU fit at 4KB: 1.38 on 1 CPU (2,000/s at 0.34 duty, the highest clean 1-CPU step) and 1.18 on 2 (6,000/s at 0.87), 1 on 4, interpolated linearly between and held flat outside, and the 1-CPU value when the CPUs are unknown, so a host whose CPUs Logpond cannot read gets the cautious, lowest capacity. On 1 CPU the flusher shares the core with request handling, which is why it is slower there. Capacities at 0.7: on 4 CPUs about 16,000/s at 1KB, 5,600/s at 4KB and 800/s at 32KB. The 1-CPU figures (about 11,500, 4,100 and 600/s) are above anything 1 CPU carried, so neither the PRD nor the user docs name them. Flush time includes the commit's I/O, so these are for the reference disk, a DigitalOcean block volume.

On 1 CPU the core runs out before the flusher (4KB carried 3,320/s at 0.99 cores), so there the CPU check binds first; the writer check matters on hosts with more cores.

The warning now reads, for example: "The writer's one flusher thread is busy more than 0.7 of the time above about 800 of these events a second on 8 CPUs (#200)." `Result.FlushCapacity` carries the figure, rounded to the hundred (to the event under 100). The sentence is left out on 1 CPU when the CPU check already fires, since there the core runs out first.

Two things about the fit's reach. The 4KB anchor, at 6,000/s, flushed more than a 4,096-row row group each time and so wrote straight into the file with no checkpoints, while the 1KB and 32KB anchors went through the WAL; the line spans both. And `φ` compares the 1- and 2-CPU steps with the 4-CPU line, not with 4-CPU steps at the same rate (1 CPU against 4 at 2,000/s is 1.48; 2 against 4 at 6,000/s is 1.14). On current main the model is conservative: the 32KB step at 2,000/s accepted 1,905/s and #381's capped 2-CPU runs accepted 7,000-7,600/s at 4KB, both above its full-duty rate, so a later refit on code after #381 may raise it.

## The `u_i` refit

`u_i = R × (c_e + c_k × S_KB)` was 0.055ms + 0.18ms per KiB, from #171's 0.68-0.71 cores at 885-903 4KB events/s on code before #192's derived limits and #204's two-file segments. It gave 0.78 cores at 4KB and 1,000/s against #205's 0.26. Refitted by least squares on the medians, per size, of the container's cores per event outside seals at every clean droplet step: #205's 1KB, 2KB and 4KB points (0.14, 0.28 and 0.26 cores at 1,000/s) and this sweep's clean steps. The medians are 0.162ms at 1KB, 0.280ms at 2KB, 0.292ms at 4KB (twelve points over 1, 2 and 4 CPUs) and 1.49ms at 32KB, which gives `c_e` = 0.15ms and `c_k` = 0.042ms per KiB. At 1,000/s that is 0.19 cores at 1KB (0.24 before), 0.23 at 2KB (0.41), 0.32 at 4KB (0.78), 0.49 at 8KB (1.49) and 1.49 at 32KB (5.82). The cores include the checkpointer and request handling, as `u_i` always did. The 8KB value is interpolated; no 8KB step ran.

What it changes in §8.6.4: 4KB at 1,000/s now fits the 1-CPU, 2GB host (ingest 0.32, ingest plus a seal beside it 0.88 of the core), as #205 and #367 measured; the model's seal is about 25 minutes at `s_b` 0.07ms, but one of #367's seals took 1,879s, past 30 minutes, so the verdict is close. The cores needed halve for 4KB at 2,000/s (4 to 2), 8KB at 1,000 and 2,000/s (4 to 2, 8 to 4) and every 32KB row (16 to 8 up to 128 to 64). No other verdict changes. `derivedSealThreads` subtracts `u_i` from the host's CPUs, so at 32KB and 1,000/s with a 6-minute window on 4 CPUs it now derives 2 threads (floor(4 − 1.49)), where it derived 1 with `u_i` at 5.8; at #322's point, 32KB at 100/s on 4 CPUs, it still derives 2. The test's CPU-clamp cases moved to 2.1 and 2.2 CPUs and 3 CPUs to keep testing the clamp.

`NeedCPUs` still assumes the seal's work spreads across cores (`u_i + W_s / 1,800`), but below 32KB a seal runs on one thread, so at 4KB no core count seals a full hour faster than about 82-91s per GB. That is the seal's limit (#141), not #200's, and the PRD now says so.

## Soak pprof listener

The soak build's pprof listener (`cmd/logpond/soak_pprof.go`, `soaksample` only) now serves its own mux, logs the address it listens on, and logs an error if it cannot listen or stops. `docs/soak-test.md` documents reaching it through an SSH tunnel. The plan's test that `http.DefaultServeMux` has no `/debug/pprof/` handler in normal builds was dropped: chi's middleware imports `net/http/pprof`, which registers on `DefaultServeMux` in every build. Nothing serves that mux, and the main port returns 404 for `/debug/pprof/`. CI now vets the `soaksample` and `measure200` tags.

## Divergences from the plan

- Neither gate was met, so no write-path code changed. The plan's tests for ordering, crash replay and backpressure across parallel chunks reduce, without B, to today's journal and buffer tests, which pass unchanged. "1 CPU unchanged" is the 1-CPU gating run above, and the derived limits at 1 CPU are unchanged but for the writer check and `u_i`.
- The droplet runs read the duty cycles, cores and WAL files from a per-minute or per-step sampler of `/metrics` and the cgroup rather than `soak-monitor.sh`, and took no CPU profiles: the duty cycles answered which thread saturates first. The WAL at each checkpoint's start has no log line in today's code, so the 4-CPU run records the WAL each minute instead.
- Two 6,000/s steps were added to the sweep, and the 4-CPU gating run started at 05:00 rather than straight after the 1-CPU run, since its launcher hung.
