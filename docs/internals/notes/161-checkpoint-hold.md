# #161 fix: bound the checkpoint hold during seals

**What was wrong.** #116 (PR #128) made the open segments hold their checkpoints for the whole of another segment's seal, at a WAL threshold of 256MB, sized for a 20s seal. An open segment keeps its un-checkpointed rows in memory (`IN_MEMORY_TABLE` in `duckdb_memory()`), so over a 75s seal of ~470-byte events it grew by about 1MB a second, to about 90MB, and resident memory with it. With 1KB events a second cause showed up: the open segment's cached blocks (`BASE_TABLE`) fill its 128MB limit within minutes of the hour starting, and the seal's 64MB limit comes on top of that, so every hold option stayed well over 256MB.

**What changed.** While a segment seals, the open segments now checkpoint once their WAL passes 32MB (`sealCheckpointThreshold`, twice the usual 16MB) instead of 256MB, and run under the seal memory limit (64MB, or the configured limit when that is lower), which evicts the blocks they cache beyond it. Both go back when the seal ends. A segment whose window closed during the seal keeps the seal limit `shrinkClosed` gave it. Soak builds can change both through `LOGPOND_SOAK_HOLD_THRESHOLD` and `LOGPOND_SOAK_HOLD_MEMORY` (`docs/soak-test.md`). The issue suggested a 32MB threshold or a time limit; a 30s limit was measured and did no better than the threshold, and the memory cap was added because neither hold option alone moved the 1KB peaks much.

**Setup.** The `logpond-1kb-a` and `logpond-1kb-b` droplets as in #129: Logpond in `docker run --memory 2g --cpus 1 --cpuset-cpus 0`, `GOMEMLIMIT=240MiB`, `LOGPOND_SOAK_SAMPLE=1s`, default config, and `loadgen -rate 1000` on the same droplet pinned to the other CPU. Each run copies a prebuilt full hour into `segments/active/` as the window two hours back, starts Logpond, so the first seal pass seals it beside live ingest into a fresh current window, and keeps ingesting for 150s after the seal. The prebuilt hours were written by main with `loadgen -rate 6000 -duration 10m -seed 1`: ~470-byte lines (`-message-bytes 300 -fixed-filler`, 3,589,100 rows, an 867MB file) and ~1,000-byte lines with fixed filler (`-message-bytes 830 -fixed-filler`, 3,583,000 rows, 3.0GB), both on `-a`, as in #129, and loadgen's default 1KB lines with random filler (`-event-bytes 1024`, 3,573,550 rows, 5.4GB) on `-b`. Live ingest used the same flags as each prebuilt hour. Main is 3ddd5cb; the options ran on this branch with the soak overrides, the final build with none. "Peak" is the highest resident memory between 1s samples (`rss_hwm_kib`) from the start of the seal to 2s after it. Runs were kept inside one clock hour so the live window never closed during a seal, except main's first 1KB random-filler run (360MiB), which is left out below.

| Option | ~470B, 1kb-a | 1KB fixed filler, 1kb-a | 1KB random filler, 1kb-b |
| ------ | ------------ | ----------------------- | ------------------------ |
| main: hold at 256MB | 240, 242, 240 | 340, 311, 302 | 368 |
| hold at 32MB | 216, 215, 216 | 308, 301 | 351, 353, 354 |
| hold at 64MB | 246 | - | - |
| no hold (16MB) | 238, 229, 234 | 326, 321 | 322, 322, 353 |
| hold at 256MB for at most 30s | 220, 216, 218 | - | 344 |
| no hold, 64MB memory cap | 215 | 279, 253 | 301, 284 |
| hold at 32MB, 64MB memory cap | 210 | 242 | 310, 292 |
| final build (hold at 32MB, 64MB memory cap) | 223, 211, 215 | 273, 271, 246 | 296, 303, 286 |

Peak resident memory during the seal, MiB, one figure per run.

**Final build against main.**

| Events | Build | Seal peak | Seal time | RSS median after the seal | No 429s or errors |
| ------ | ----- | --------- | --------- | ------------------------- | ----------------- |
| ~470B | main | 240-242MiB | 72.8-75.5s | 154-162MiB | yes |
| | fix | 211-223MiB | 76.7-81.6s | 145-154MiB | yes |
| ~1KB, fixed filler | main | 302-340MiB | 166-178s | 151-174MiB | yes |
| | fix | 246-273MiB | 178-197s | 153-183MiB | yes |
| ~1KB, random filler | main | 368MiB | 380-390s | 223MiB | yes |
| | fix | 286-303MiB | 405-425s | 194-222MiB | yes |

"After the seal" is the 150s of ingest that followed it, so it covers the first minutes of the window only; outside seals nothing changed. Seals took 5-8% longer, from the checkpoints that now run during them on the same CPU (2-3 at 470B, about 10 at 1KB fixed and 24 at 1KB random, of 1-5s each). Under main the held WAL also passed 256MB in the 1KB seals, so main checkpointed mid-seal anyway, once or twice for 6-10s each, at the highest peaks of those runs.

**Where the 1KB peaks still come from.** With the fix, ~470B events stay under 256MiB through a full-hour seal; 1KB events do not, at 246-273MiB with fixed filler and 286-303MiB with random filler, so the issue's 1KB criterion is not met. During those seals the open segments held 40-60MB of `duckdb_memory()` and Go about 10MB, while anonymous memory was 175-200MB, so the sealing database used about 110-130MB, roughly twice its 64MB `memory_limit`, in memory DuckDB's limit does not cover (the Parquet writer and compression buffers, sort state, allocator slack). The checkpoints of 1KB rows add 20-40MB for a few seconds on top. Outside seals the 1KB runs' checkpoints also peaked at 245-280MiB in the minutes after the seal. Bringing 1KB under budget needs the seal's memory outside DuckDB's limit cut, or the seal made cheaper (#129's suggestions), which is left for a follow-up.

**Random filler is much larger.** loadgen's default random filler (#145) made a full hour of 1KB events a 5.4GB active segment and a 2.3GB Parquet file (about 650 bytes an event), against 3.0GB and 107MB with fixed filler, and its seal took over twice as long (405-425s on `-b` against 178-197s on `-a` with the same build; #129 found `-b` about 30% slower than `-a`). PRD §8.2's disk figures and `docs/soak-test.md`'s 50GB prerequisite still come from fixed filler.
