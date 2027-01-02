# Perf history of read actions

This page records how long each read action takes as changes merge, so a change that moves a timing can be compared with what came before. Timings used to live in each ticket's notes file, measured at different times on different hosts and setups, and #173's before/after droplet runs existed only outside the repo.

There is one table per read action. Each row is one measurement of one action on one shape of data, with the date, the commit, the change, the host and setup, the time, the peak resident memory and whether it passed.

## How to read the tables

Rows are comparable only within the same shape and the same setup. A row measured on a droplet with a 2 CPU container says nothing about a laptop run, and a row measured with one pool size says nothing about another. Compare a row with the rows that share its shape, droplet, container and harness.

Within a table, rows are grouped by shape. The shapes are:

- 1KB hour, 3.6M rows: one sealed hour of 1KB events.
- 24h demodata: 24 sealed hours from `demodata seed -per-minute 1000`.
- Full 1KB hour page: a page load over the full 1KB hour (`1h-full` in the harness output), in the harness's full tier.
- Sampled 1KB hour page, about 360k rows: a page load over a 1-in-10 sample of the 1KB hour (`1h-sample` in the harness output), in the harness's quick tier (#278). It has about a tenth of the hour's row groups, so its rows say nothing about the full hour's pages.
- 4KB hour, 614k rows, 300 row groups: one sealed hour of about 4KB events.
- 8KB in message, 12 row groups: 8KB events with the size in `message`.
- 32KB in message, 12 row groups: 32KB events with the size in `message`.
- 32KB in attributes, 12 row groups: 32KB events with the size in `attributes`.
- 32KB full hour, sealed on one thread: #322's hour of 32KB events at 100/s (360,000 rows), 174 row groups, 71MB chunks (t1).
- 32KB full hour, sealed in slices of `L_s / 16`: the same hour sealed on two threads in slices of `L_s / 16`, 352 row groups of about 1,000 rows (d2a).
- 32KB full hour, four-thread seal fallen back to one thread: the same hour from a four-thread seal that fell back to one thread, 129 row groups, 100MB chunks (d4c).
- 300B hour, 36M rows: #349's sealed hour of about 300-byte lines at 10,000 events/s (`soakseg -method sql -message-bytes 32 -filler repeat`), 813MB, 1,353 row groups. 300B hour, 10.8M rows and 300B hour, 3.6M rows: the same lines at 3,000 and 1,000 events/s.
- Shapes from older notes files are written as the note gave them.

Columns:

- Date (UTC): the day and the time window of the run. Rows from notes files that do not give a date say "not recorded" and the day the note was committed.
- Commit: the commit measured. "Not recorded" means the note does not give one.
- Change: the PR or issue, or "main baseline" for a run of main before a change.
- Droplet and setup: the droplet and its size, the container's CPUs and memory, the sealed-read pool where there was one, and for the step 0 rows the `memory_limit` and thread count set per statement.
- Time (s): the time in seconds. For a page load with two pages at once, the slower page, except in the step 0 part c rows, which give the p50 of 10 runs. Rows from notes files give the figure as the note stated it.
- Peak RSS (MiB): the peak resident memory of the process that ran the action. "Not recorded" means the note does not give one.
- Result: `ok`, or `FAIL` with the reason, for example `sealed_reads_busy`. A tag in brackets, such as `host:approx`, is carried over from the harness line. A case stopped early at the gate (#278) is `FAIL gate: stopped at <t>s, main <t>s`; its time is when it was stopped and its peak RSS the peak up to then, both lower bounds.

Rows labelled "PR #268 (#173)" were measured on that PR's branch before it merged at f99bec2; the commit column gives the branch commit measured.

## Sources

- #173 droplet runs, on logpond-1kb-a (s-2vcpu-4gb) and logpond-32kb-a (s-4vcpu-8gb), with `internal/query/measure173_test.go` (`M173` lines), on 2026-12-12: a first run of main 90ff37f against the PR branch at 0d667c6 (08:16-09:21 UTC at 1KB, 08:34-08:57 UTC at 8KB and 32KB), and a second run of main a191c08 against the PR branch at b87f5f6 plus the retry `memory_limit` fix (1KB, 15:58-17:02 UTC), at b87f5f6 (32KB, 15:53-16:04 UTC) and at 2eaccbe (32KB, 16:13-16:25 UTC). The 1KB container had 2 CPUs and 3g and the 32KB container had 4 CPUs and 7g. A first pass of the 32KB runs (08:09-08:27 UTC) is not included; its rerun is. Each case ran once.
- #173 step 0, on the same two droplets, on 2026-12-12: parts a (32KB droplet, container 4 CPUs and 6g), b, c, e and f (1KB droplet, container 1 CPU and 2g). The harness ran main's SQL (main 9db60dc plus the step 0 harness on a local ref) with a `memory_limit` and thread count set per statement, so these rows show what a statement needs, not the timing of a merged change. For each case the row is the smallest `memory_limit` that passed, or the largest one tried when none did. Source: the result files copied from the droplets and the #173 plan, from the orchestration session log.
- #269 droplet runs, on logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs and 7g, on 2026-12-14: the quick tier of `measure173.sh` with main a3f8676 and the branch at 5f5849c back to back (08:42-08:54 UTC), and the page rows from #269's scan-count probe (`page_term`, a test kept out of the repo that reuses the #173 harness's fixtures) (main 08:21-08:24 UTC, branch 08:26-08:28 UTC). Each case ran once. The same runs on logpond-32kb-b are in `docs/internals/notes/269-facets-large-scans.md`.
- #360 droplet runs, on logpond-4kb-a (s-2vcpu-4gb), container 1 CPU and 2g, sealed-read pool 109MB, on 2026-12-19: a search (limit 50, six facets) then its histogram, warm-up plus 3 each, main 507497e then the branch at 7fece7e (code identical to the merged 98317fe) for each case, each with the soak sampler and a scratch statement log (03:28-06:24 UTC; each window includes the warm-up), then the branch at 98317fe with the three exact facets (service, level, source) at 06:45-06:54. Each row gives the range of the 3 runs after the warm-up. See `docs/internals/notes/360-fold-linear.md`.
- Notes files: `docs/internals/notes/217-filtered-query-memory.md`, `230-export-merge-order.md`, `93-sealing-memory.md`, `116-seal-peaks.md` and `77-attribute-promotion.md`. Only numbers for the same read actions are taken.

Part c's page is a search with a term and the four built-in facets, a histogram, a count and two `host` suggests, started together. The #173 plan describes it as run over a 24-segment sample; the harness output labels the shape `1h-full`.

## Adding a row

In the PR that changes the speed of a read action, run the measurement harness (`internal/query/measure173_test.go`, build tag `measure173`, run on a droplet with `deploy/soak/measure173.sh`; see [Measuring sealed reads](../soak-test.md#measuring-sealed-reads)) or the soak on the droplet or host you used for the earlier rows, on the same shape and setup, once for main and once for the change if main has no recent row. Say in the setup column which tier the row comes from, and when main's time came from a stored baseline or the other droplet of a pair, name it ("main from the stored baseline of <date>", "pair with logpond-1kb-b"). Then add one row to each action's table with the fields above: the date and time window in UTC, the commit, the PR or issue, the droplet and setup, the time in seconds, the peak RSS in MiB, and `ok` or `FAIL` with the reason. Put the row with the other rows of the same shape. If the setup differs from every earlier row, say so in the setup column rather than comparing it with them.

## Tables

### Search with a term

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 32.46 | 151 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 62.19 | 114 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 39.05 | 154 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 32.47 | 137 | ok |
| 8KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 256MB (smallest passing), 1 thread | 2.91 | 154 | ok |
| 8KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 4 threads | 0.89 | 433 | ok |
| 8KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 256MB (smallest passing), 1 thread | 3.86 | 153 | ok |
| 8KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 4 threads | 1.08 | 429 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.08 | 425 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 3.69 | 161 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.89 | 459 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 3.32 | 162 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.06 | 452 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 1.96 | 262 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, quick tier, main and the branch back to back on one droplet | 1.84 | 257 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, quick tier, main and the branch back to back on one droplet | 1.77 | 270 | ok |
| 32KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 1 thread | 11.89 | 488 | ok |
| 32KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 2GB (smallest passing), 4 threads | 4.88 | 1717 | ok |
| 32KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 1 thread | 17.52 | 487 | ok |
| 32KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 2GB (smallest passing), 4 threads | 4.90 | 1719 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 4.21 | 1745 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 13.49 | 495 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.23 | 1708 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 11.55 | 496 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.51 | 1656 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 6.80 | 898 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 7.21 | 918 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 6.23 | 920 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 1 thread | 10.09 | 347 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 2GB (smallest passing), 4 threads | 3.10 | 1209 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 1 thread | 6.56 | 282 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 2GB (smallest passing), 4 threads | 1.89 | 942 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.00 | 1244 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 9.30 | 354 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.70 | 1118 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 10.13 | 355 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.87 | 1238 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 9.18 | 355 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 10.02 | 359 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 8.54 | 358 | ok |
| 600,000 events of 2KB, search alone, filter not stated | not recorded (note committed 2026-12-10) | not recorded | #217 (follow-up measurement) | host not stated | 0.84 | not recorded | ok |
| 600,000 events of 500B, 3 facets, derived 7 threads | not recorded (note committed 2026-12-10) | not recorded | #217 | host not stated; the note names a Linux container (golang:1.27-bookworm, --cpus 2, jemalloc) for its pass-or-fail runs | 1.06 | not recorded | ok |
| 300B hour, 36M rows, `"123 filler"` (36,000 matches) | 2026-12-19 03:28-04:06 | 507497e | main baseline | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 547.1-575.5 | 148-160 | ok |
| 300B hour, 36M rows, `"123 filler"` (36,000 matches) | 2026-12-19 04:06-04:14 | 7fece7e | #360 | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 97.8-105.1 | 151-154 | ok |
| 300B hour, 36M rows, `"seq=123"` (111,111 matches) | 2026-12-19 04:15-04:52 | 507497e | main baseline | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 532.4-560.9 | 160-162 | ok |
| 300B hour, 36M rows, `"seq=123"` (111,111 matches) | 2026-12-19 04:52-04:59 | 7fece7e | #360 | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 86.5-94.0 | 118-120 | ok |
| 300B hour, 36M rows, `"seq=12"` (1,111,111 matches) | 2026-12-19 05:00-05:31 | 507497e | main baseline | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 407.1-417.4 | 149-155 | ok |
| 300B hour, 36M rows, `"seq=12"` (1,111,111 matches) | 2026-12-19 05:32-05:40 | 7fece7e | #360 | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 72.4-74.6 | 127-130 | ok |
| 300B hour, 10.8M rows, `"seq=12"` (111,111 matches) | 2026-12-19 06:05-06:10 | 507497e | main baseline | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 64.6-70.3 | 115-121 | ok |
| 300B hour, 10.8M rows, `"seq=12"` (111,111 matches) | 2026-12-19 06:11-06:13 | 7fece7e | #360 | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 22.3-23.6 | 106-115 | ok |
| 300B hour, 3.6M rows, `"seq=12"` (111,111 matches) | 2026-12-19 06:21-06:22 | 507497e | main baseline | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 12.7-13.4 | 105-113 | ok |
| 300B hour, 3.6M rows, `"seq=12"` (111,111 matches) | 2026-12-19 06:23-06:24 | 7fece7e | #360 | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, six facets | 8.9-9.8 | 106-111 | ok |
| 300B hour, 36M rows, `"123 filler"` (36,000 matches) | 2026-12-19 06:45-06:54 | 98317fe | #360, exact facets only | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, three exact facets | 37.2-40.5 | 103-105 | ok |
| 300B hour, 36M rows, `"seq=123"` (111,111 matches) | 2026-12-19 06:45-06:54 | 98317fe | #360, exact facets only | logpond-4kb-a (s-2vcpu-4gb), container 1 CPU, 2g, sealed-read pool 109MB, three exact facets | 59.2-61.6 | 107-113 | ok |

### Unfiltered search

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, full-row form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 128MB (smallest passing), 1 thread | 45.26 | 142 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, full-row form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (smallest passing), 4 threads | 50.55 | 246 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, keys-first form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 1 thread | 2.13 | 73 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, keys-first form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 4 threads | 1.34 | 74 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 16.65 | 194 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 0.95 | 80 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 19.88 | 178 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 0.93 | 80 | ok |
| 4KB hour, 614k rows, 300 row groups | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, full-row form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (smallest passing), 1 thread | 25.02 | 170 | ok |
| 4KB hour, 614k rows, 300 row groups | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, full-row form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 1GB (smallest passing), 4 threads | 34.77 | 423 | ok |
| 4KB hour, 614k rows, 300 row groups | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, keys-first form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 134MB (smallest passing), 1 thread | 0.87 | 71 | ok |
| 4KB hour, 614k rows, 300 row groups | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, keys-first form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 134MB (smallest passing), 4 threads | 0.86 | 75 | ok |
| 8KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 1 thread | 1.71 | 249 | ok |
| 8KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 1GB (smallest passing), 4 threads | 0.51 | 595 | ok |
| 8KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 256MB (smallest passing), 1 thread | 0.16 | 86 | ok |
| 8KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 256MB (smallest passing), 4 threads | 0.15 | 87 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.57 | 343 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.27 | 94 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.42 | 324 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.17 | 95 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.55 | 328 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.22 | 95 | ok |
| 32KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 2GB (smallest passing), 1 thread | 8.37 | 867 | ok |
| 32KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 2GB (largest tried), 4 threads | 1.30 | 1476 | FAIL: Out of Memory Error: failed to allocate data of size 128.0 MiB |
| 32KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 1 thread | 0.57 | 218 | ok |
| 32KB in message, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 4 threads | 0.57 | 219 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.87 | 1236 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.67 | 226 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.68 | 1121 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.52 | 227 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.61 | 1251 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.56 | 227 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 2GB (smallest passing), 1 thread | 8.83 | 867 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, full-row form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 2GB (largest tried), 4 threads | 1.59 | 1511 | FAIL: Out of Memory Error: failed to allocate data of size 128.0 MiB |
| 32KB in attributes, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 1 thread | 0.71 | 218 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 00:28-00:33 | 7aff5f9a1d66 | #173 step 0 part a, keys-first form (main 9db60dc plus harness) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 6g, memory_limit 512MB (smallest passing), 4 threads | 0.67 | 219 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.04 | 1204 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.53 | 226 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.57 | 1241 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.68 | 228 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.99 | 1259 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.54 | 227 | ok |
| 600,000 events of 500B, 3 facets, derived 7 threads | not recorded (note committed 2026-12-10) | not recorded | #217 | host not stated; the note names a Linux container (golang:1.27-bookworm, --cpus 2, jemalloc) for its pass-or-fail runs | 0.11 | not recorded | ok |

### Attribute-only search

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, full-row form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 1 thread | 35.55 | 102 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, full-row form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (smallest passing), 4 threads | 42.77 | 188 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, keys-first form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 1 thread | 4.76 | 88 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, keys-first form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (smallest passing), 4 threads | 4.40 | 140 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 18.18 | 195 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 4.27 | 85 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 19.59 | 186 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 2.01 | 84 | ok |
| 4KB hour, 614k rows, 300 row groups | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, full-row form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 134MB (smallest passing), 1 thread | 24.55 | 105 | ok |
| 4KB hour, 614k rows, 300 row groups | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, full-row form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 512MB (smallest passing), 4 threads | 26.86 | 201 | ok |
| 4KB hour, 614k rows, 300 row groups | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, keys-first form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 134MB (smallest passing), 1 thread | 3.74 | 90 | ok |
| 4KB hour, 614k rows, 300 row groups | 2026-12-12 05:54-06:08 | 5aa82655ec56 | #173 step 0 part f, keys-first form (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 512MB (smallest passing), 4 threads | 4.57 | 195 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.50 | 336 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.27 | 95 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.44 | 326 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.18 | 96 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.54 | 323 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.25 | 96 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.86 | 1188 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.70 | 227 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.81 | 1187 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.50 | 228 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.67 | 1165 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.60 | 228 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.48 | 1444 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 5.44 | 226 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.18 | 1445 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 5.89 | 228 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.17 | 1481 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 5.43 | 227 | ok |

### Core facets

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 00:21-00:25 | 0972e338b650 | #173 step 0 part b, host facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (smallest passing), 1 thread | 6.39 | 324 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 00:21-00:25 | 0972e338b650 | #173 step 0 part b, host facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (largest tried), 4 threads | 1.78 | 216 | FAIL: Out of Memory Error: could not allocate block of size 4.0 KiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:21-00:25 | 0972e338b650 | #173 step 0 part b, service facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 1 thread | 0.37 | 74 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 00:21-00:25 | 0972e338b650 | #173 step 0 part b, service facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 4 threads | 0.38 | 82 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, host facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 128MB (largest tried), 1 thread | 1.81 | 183 | FAIL: Out of Memory Error: could not allocate block of size 256.0 KiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, host facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 128MB (largest tried), 4 threads | 0.74 | 157 | FAIL: Out of Memory Error: failed to pin block of size 256.0 KiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, host facet, approx_top_k path (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 1 thread | 2.04 | 70 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, host facet, approx_top_k path (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 4 threads | 2.16 | 69 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 160.70 | 162 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 332.79 | 124 | ok (host:approx) |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 193.56 | 161 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 110.97 | 157 | ok (host:approx) |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 4.95 | 476 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 23.31 | 234 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 4.02 | 464 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 7.52 | 270 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 4.84 | 471 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 6.53 | 264 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, quick tier, main and the branch back to back on one droplet | 3.42 | 271 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, quick tier, main and the branch back to back on one droplet | 2.02 | 248 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 23.72 | 1769 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 88.59 | 1154 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 15.09 | 1772 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 29.79 | 919 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 17.27 | 1745 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 25.32 | 926 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 12.89 | 923 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 7.65 | 910 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 10.96 | 1233 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 44.27 | 577 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 10.04 | 1111 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 35.83 | 530 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 10.28 | 1164 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 29.16 | 535 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 32.54 | 550 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 2.21 | 768 | ok |
| 600,000 events of 2KB, search with four facets | not recorded (note committed 2026-12-10) | not recorded | #217 (follow-up measurement) | host not stated | 4.8 | not recorded | ok |
| 32KB full hour, sealed on one thread | 2026-12-18 22:15-22:57 | 28bb852 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, 3 retries | 592.34 | 741 | ok |
| 32KB full hour, sealed on one thread | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, time and RSS medians of 3 taken separately (63.15-216.62), no retry | 74.21 | 608 | ok |
| 32KB full hour, sealed in slices of `L_s / 16` | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, no retry | 45.12 | 558 | ok |

### High-cardinality facet (request_id)

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 00:21-00:25 | 0972e338b650 | #173 step 0 part b, request_id facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (smallest passing), 1 thread | 10.51 | 320 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 00:21-00:25 | 0972e338b650 | #173 step 0 part b, request_id facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (largest tried), 4 threads | 4.92 | 223 | FAIL: Out of Memory Error: failed to allocate data of size 1.0 MiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:21-00:25 | 0972e338b650 | #173 step 0 part b, message facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (largest tried), 1 thread | 2.51 | 293 | FAIL: Out of Memory Error: could not allocate block of size 256.0 KiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:21-00:25 | 0972e338b650 | #173 step 0 part b, message facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 256MB (largest tried), 4 threads | 5.11 | 303 | FAIL: Out of Memory Error: failed to pin block of size 256.0 KiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, request_id facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 128MB (largest tried), 1 thread | 2.22 | 177 | FAIL: Out of Memory Error: could not allocate block of size 256.0 KiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, request_id facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 128MB (largest tried), 4 threads | 1.11 | 145 | FAIL: Out of Memory Error: failed to allocate data of size 512.0 KiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, request_id facet, approx_top_k path (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 1 thread | 10.07 | 71 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, request_id facet, approx_top_k path (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 4 threads | 11.47 | 76 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, message facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 128MB (largest tried), 1 thread | 0.63 | 171 | FAIL: Out of Memory Error: failed to allocate data of size 8.0 MiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, message facet, exact top-N (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 128MB (largest tried), 4 threads | 0.48 | 139 | FAIL: Out of Memory Error: failed to allocate data of size 8.0 MiB |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, message facet, approx_top_k path (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 64MB (smallest passing), 1 thread | 19.16 | 80 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 00:25-00:27 | 0972e338b650 | #173 step 0 part e, message facet, approx_top_k path (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, memory_limit 128MB (smallest passing), 4 threads | 21.97 | 112 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 34.89 | 546 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 9.92 | 80 | ok (r:approx) |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 36.94 | 544 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 6.17 | 83 | ok (r:approx) |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.57 | 347 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.27 | 95 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.44 | 326 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.21 | 95 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.56 | 332 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.20 | 95 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.77 | 1093 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.68 | 226 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.66 | 1252 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.55 | 227 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.85 | 1203 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.52 | 227 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.51 | 1228 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 9.58 | 226 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.11 | 1189 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 10.09 | 309 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.37 | 1204 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 9.26 | 309 | ok |

### Histogram

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 30.68 | 133 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 68.59 | 107 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 35.19 | 130 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 33.23 | 134 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.09 | 452 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 3.98 | 231 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.83 | 439 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 1.68 | 264 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.01 | 468 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 1.87 | 264 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, quick tier, main and the branch back to back on one droplet | 1.74 | 269 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, quick tier, main and the branch back to back on one droplet | 1.78 | 254 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 4.64 | 1624 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 15.13 | 1129 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.16 | 1712 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 6.30 | 895 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.55 | 1748 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 6.00 | 911 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 6.27 | 926 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 5.50 | 918 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.06 | 969 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 6.90 | 560 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.59 | 947 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 7.14 | 541 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 1.95 | 929 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 6.27 | 522 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 7.44 | 521 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 1.95 | 746 | ok |
| 32KB full hour, sealed on one thread | 2026-12-18 22:15-22:57 | 28bb852 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, 1 retry | 157.56 | 762 | ok |
| 32KB full hour, sealed on one thread | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, time and RSS medians of 3 taken separately (56.55-72.86), no retry | 62.41 | 778 | ok |
| 32KB full hour, sealed in slices of `L_s / 16` | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, no retry | 44.85 | 755 | ok |
| 32KB full hour, four-thread seal fallen back to one thread | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, one thread, no retry | 125.51 | 611 | ok |

### Count

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 16.97 | 90 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 17.73 | 92 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 19.58 | 89 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 15.93 | 92 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.48 | 155 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 3.86 | 158 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 2.69 | 155 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 2.89 | 158 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 3.32 | 155 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 3.42 | 157 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, quick tier, main and the branch back to back on one droplet | 3.50 | 161 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, quick tier, main and the branch back to back on one droplet | 2.70 | 160 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 14.37 | 479 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 14.32 | 482 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 12.16 | 479 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 10.60 | 481 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 14.09 | 479 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 12.59 | 481 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 11.77 | 485 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 10.33 | 484 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 7.51 | 288 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 6.54 | 291 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 5.82 | 288 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 7.18 | 293 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 6.27 | 288 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 6.07 | 293 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:42-08:48 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 6.20 | 296 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:48-08:54 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, quick tier, main and the branch back to back on one droplet | 5.89 | 294 | ok |
| 200,000 events of 2KB | not recorded (note committed 2026-12-10) | not recorded | #217 (follow-up measurement), Count with SELECT 1 ... LIMIT n | host not stated, any thread count | 1.3 | not recorded | ok |
| 32KB full hour, sealed on one thread | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, no retry | 128.96 | 365 | ok |
| 32KB full hour, sealed in slices of `L_s / 16` | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, no retry | 132.58 | 213 | ok |
| 32KB full hour, four-thread seal fallen back to one thread | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, no retry | 119.69 | 488 | ok |

### NDJSON export

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 2.48 | 161 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 7.55 | 108 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 2.73 | 157 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 3.10 | 143 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 6.90 | 154 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 19.03 | 143 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 5.00 | 148 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 6.07 | 170 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 5.79 | 146 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 9.08 | 170 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 63.14 | 257 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 201.10 | 248 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 46.85 | 243 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 52.29 | 270 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 62.50 | 261 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 49.85 | 267 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 59.20 | 245 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 174.35 | 247 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 48.91 | 254 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 56.51 | 269 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 57.94 | 246 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 51.16 | 266 | ok |
| 32KB events, 1,000 rows an hour, unfiltered | not recorded (note committed 2026-12-11) | not recorded | main baseline (before #230) | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, 6 sealed hours plus an open hour | 0.402 | not recorded | ok |
| 32KB events, 1,000 rows an hour, unfiltered | not recorded (note committed 2026-12-11) | 5eb7595 | #230, first version | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, 6 sealed hours plus an open hour | 0.340 | not recorded | ok |
| 32KB events, 1,000 rows an hour, unfiltered, newest first | not recorded (note committed 2026-12-11) | not recorded | main baseline (before #230) | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, busier machine, back to back with the branch, 6 sealed hours plus an open hour | 0.718 | not recorded | ok |
| 32KB events, 1,000 rows an hour, unfiltered, newest first | not recorded (note committed 2026-12-11) | 5eb7595 | #230, after the review split into runs of about 16MB | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, busier machine, back to back with main, 6 sealed hours plus an open hour | 0.754 | not recorded | ok |
| filtered export, level:error (1% of rows), size and format not stated | not recorded (note committed 2026-12-11) | not recorded | main baseline (before #230) | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, 6 sealed hours plus an open hour, figure stated as about | 0.095 | not recorded | ok |
| filtered export, level:error (1% of rows), size and format not stated | not recorded (note committed 2026-12-11) | 5eb7595 | #230, first version | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, 6 sealed hours plus an open hour, figure stated as about | 0.038 | not recorded | ok |

### CSV export

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 2.67 | 162 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 13.68 | 108 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 3.07 | 164 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 3.87 | 152 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 7.82 | 160 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 18.11 | 146 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 5.14 | 146 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 6.35 | 168 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 6.04 | 146 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 8.02 | 169 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 61.22 | 245 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 192.50 | 249 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 51.31 | 244 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 61.02 | 275 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 58.43 | 262 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 48.94 | 268 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 63.94 | 1216 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 190.05 | 293 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 50.29 | 1225 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 71.71 | 315 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 60.96 | 1245 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 68.30 | 307 | ok |
| 2KB events, 10,000 rows an hour, unfiltered, newest first | not recorded (note committed 2026-12-11) | not recorded | main baseline (before #230) | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, 6 sealed hours plus an open hour | 0.236 | not recorded | ok |
| 2KB events, 10,000 rows an hour, unfiltered, newest first | not recorded (note committed 2026-12-11) | 5eb7595 | #230, first version | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, 6 sealed hours plus an open hour | 0.257 | not recorded | ok |
| 32KB events, 1,000 rows an hour, unfiltered, oldest first | not recorded (note committed 2026-12-11) | not recorded | main baseline (before #230) | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, busier machine, back to back with the branch, 6 sealed hours plus an open hour | 0.679 | not recorded | ok |
| 32KB events, 1,000 rows an hour, unfiltered, oldest first | not recorded (note committed 2026-12-11) | 5eb7595 | #230, after the review split into runs of about 16MB | local laptop: Apple Silicon Mac, DuckDB 1.4.1, through /api/query/export, median of 5, busier machine, back to back with main, 6 sealed hours plus an open hour | 0.732 | not recorded | ok |

### Sampler

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB hour, 3.6M rows | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 0.28 | 74 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 0.37 | 76 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool | 0.33 | 73 | ok |
| 1KB hour, 3.6M rows | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB | 0.33 | 76 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.07 | 51 | ok |
| 8KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.12 | 51 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.05 | 51 | ok |
| 8KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.07 | 52 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.05 | 51 | ok |
| 8KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB | 0.12 | 52 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.06 | 52 | ok |
| 32KB in message, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.09 | 52 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.05 | 51 | ok |
| 32KB in message, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.09 | 52 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.06 | 51 | ok |
| 32KB in message, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 0.08 | 52 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 08:34-08:40 | 90ff37f | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.06 | 47 | ok (partial) |
| 32KB in attributes, 12 row groups | 2026-12-12 08:40-08:57 | 0d667c6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 1.30 | 185 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 15:53-15:57 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.03 | 47 | ok (partial) |
| 32KB in attributes, 12 row groups | 2026-12-12 15:57-16:04 | b87f5f6 | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 1.33 | 187 | ok |
| 32KB in attributes, 12 row groups | 2026-12-12 16:13-16:19 | a191c08 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, no sealed-read pool | 0.04 | 47 | ok (partial) |
| 32KB in attributes, 12 row groups | 2026-12-12 16:19-16:25 | 2eaccbe | PR #268 (#173) | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB | 1.17 | 187 | ok |

### Page load with a term

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 24h demodata | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 110.44 | 284 | ok |
| 24h demodata | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 225.25 | 481 | ok |
| 24h demodata | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 274.35 | 117 | ok |
| 24h demodata | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 539.54 | 161 | ok |
| 24h demodata | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 125.13 | 267 | ok |
| 24h demodata | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 255.04 | 500 | ok |
| 24h demodata | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 120.02 | 150 | ok |
| 24h demodata | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 254.92 | 199 | ok |
| Full 1KB hour page | 2026-12-12 00:29-03:54 | 0972e338b650 | #173 step 0 part c (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, main code, no pool, 1 page at once, time is p50 of 10 runs | 463.22 | 1341 | ok |
| Full 1KB hour page | 2026-12-12 00:29-03:54 | 0972e338b650 | #173 step 0 part c (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, main code, no pool, 2 pages at once, time is p50 of 10 runs | - | 2044 | FAIL: child crashed (the 2g container killed it, per the #173 plan) |
| Full 1KB hour page | 2026-12-12 00:29-03:54 | 0972e338b650 | #173 step 0 part c (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, emulated FIFO pool 64MB, 1 page at once, time is p50 of 10 runs | 87.89 | 170 | FAIL: 10 of 10 pages failed (first: suggest out of memory), busy_503=26/50 |
| Full 1KB hour page | 2026-12-12 00:29-03:54 | 0972e338b650 | #173 step 0 part c (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, emulated FIFO pool 64MB, 2 pages at once, time is p50 of 10 runs | 183.49 | 233 | FAIL: 20 of 20 pages failed (first: suggest out of memory), busy_503=68/100 |
| Full 1KB hour page | 2026-12-12 00:29-03:54 | 0972e338b650 | #173 step 0 part c (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, emulated FIFO pool 128MB, 1 page at once, time is p50 of 10 runs | 100.77 | 188 | FAIL: 10 of 10 pages failed (first: histogram out of memory), busy_503=11/50 |
| Full 1KB hour page | 2026-12-12 00:29-03:54 | 0972e338b650 | #173 step 0 part c (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, emulated FIFO pool 128MB, 2 pages at once, time is p50 of 10 runs | 214.31 | 284 | FAIL: 20 of 20 pages failed (first: suggest out of memory), busy_503=49/100 |
| Full 1KB hour page | 2026-12-12 00:29-03:54 | 0972e338b650 | #173 step 0 part c (main 9db60dc plus harness) | logpond-1kb-a (s-2vcpu-4gb), container 1 CPU, 2g, emulated FIFO pool 256MB, 1 page at once, time is p50 of 10 runs | 108.43 | 238 | FAIL: 10 of 10 pages failed (first: suggest out of memory), busy_503=0/50 |
| Full 1KB hour page | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 378.88 | 403 | ok |
| Full 1KB hour page | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 734.74 | 764 | ok |
| Full 1KB hour page | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 63.56 | 132 | FAIL: sealed_reads_busy |
| Full 1KB hour page | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 145.29 | 123 | FAIL: sealed_reads_busy |
| Full 1KB hour page | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 450.07 | 412 | ok |
| Full 1KB hour page | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 783.74 | 748 | ok |
| Full 1KB hour page | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 311.31 | 202 | ok |
| Full 1KB hour page | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 444.05 | 257 | FAIL: sealed_reads_busy |
| 8KB in message, 12 row groups | 2026-12-14 08:21-08:24 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, measure269 probe page (count, search with the four built-in facets, histogram, one Load more, one after another), one run | 8.65 | 277 | ok |
| 8KB in message, 12 row groups | 2026-12-14 08:26-08:28 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 293MB, measure269 probe page as above, one run | 4.64 | 268 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:21-08:24 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, measure269 probe page as above, one run | 33.24 | 922 | ok |
| 32KB in message, 12 row groups | 2026-12-14 08:26-08:28 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, measure269 probe page as above, one run | 18.79 | 887 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:21-08:24 | a3f8676 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, measure269 probe page as above (the term matches no row), one run | 41.23 | 631 | ok |
| 32KB in attributes, 12 row groups | 2026-12-14 08:26-08:28 | 5f5849c | #269 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 7g, sealed-read pool 1073MB, measure269 probe page as above (the term matches no row), one run | 7.93 | 761 | ok |
| 32KB full hour, sealed on one thread | 2026-12-18 22:15-22:57 | 28bb852 | main baseline | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, 9 retries | 1731.77 | 746 | ok |
| 32KB full hour, sealed on one thread | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, no retry | 592.60 | 793 | ok |
| 32KB full hour, sealed in slices of `L_s / 16` | 2026-12-18 21:41-22:14 | 1afce62 | #359 | logpond-32kb-a (s-4vcpu-8gb), container 4 CPUs, 8g, sealed-read pool 1073MB, cold, one run a container, no retry | 253.67 | 687 | ok |

### Page load, unfiltered search

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 24h demodata | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 10.77 | 124 | ok |
| 24h demodata | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 19.05 | 179 | ok |
| 24h demodata | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 5.07 | 87 | ok |
| 24h demodata | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 10.77 | 116 | ok |
| 24h demodata | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 12.74 | 127 | ok |
| 24h demodata | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 23.58 | 180 | ok |
| 24h demodata | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 5.14 | 118 | ok |
| 24h demodata | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 9.46 | 171 | ok |
| Full 1KB hour page | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 57.97 | 1353 | ok |
| Full 1KB hour page | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 112.73 | 2649 | ok |
| Full 1KB hour page | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 9.12 | 130 | ok |
| Full 1KB hour page | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 17.14 | 154 | ok |
| Full 1KB hour page | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 59.31 | 1372 | ok |
| Full 1KB hour page | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 117.70 | 2735 | ok |
| Full 1KB hour page | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 6.45 | 136 | ok |
| Full 1KB hour page | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 10.97 | 160 | ok |

### Page load, attribute-only search

| Shape | Date (UTC) | Commit | Change | Droplet and setup | Time (s) | Peak RSS (MiB) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 24h demodata | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 10.32 | 123 | ok |
| 24h demodata | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 18.89 | 197 | ok |
| 24h demodata | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 19.58 | 93 | ok |
| 24h demodata | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 35.55 | 127 | ok |
| 24h demodata | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 13.53 | 118 | ok |
| 24h demodata | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 25.38 | 191 | ok |
| 24h demodata | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 11.36 | 112 | ok |
| 24h demodata | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 20.23 | 155 | ok |
| Full 1KB hour page | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 40.79 | 318 | ok |
| Full 1KB hour page | 2026-12-12 08:16-08:52 | 90ff37f | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 87.35 | 598 | ok |
| Full 1KB hour page | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 42.38 | 123 | ok |
| Full 1KB hour page | 2026-12-12 08:52-09:21 | 0d667c6 | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 77.88 | 179 | ok |
| Full 1KB hour page | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 1 page at once | 37.90 | 331 | ok |
| Full 1KB hour page | 2026-12-12 15:58-16:37 | a191c08 | main baseline | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, no sealed-read pool, 2 pages at once | 77.09 | 616 | ok |
| Full 1KB hour page | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 1 page at once | 16.93 | 148 | ok |
| Full 1KB hour page | 2026-12-12 16:37-17:02 | b87f5f6 plus the retry memory_limit fix | PR #268 (#173) | logpond-1kb-a (s-2vcpu-4gb), container 2 CPUs, 3g, sealed-read pool 109MB, 2 pages at once | 32.66 | 224 | ok |

## Querybench, a seeded 1KB day under ingest (#130)

`querybench` on logpond-1kb-a and -b (`s-2vcpu-4gb`), Logpond in a container pinned to one CPU with 2g, default config, on 22 hours written by `soakseg -message-bytes 856` (1,024-byte lines; the oldest hour random filler, the rest repeat filler) plus about 3 hours from `loadgen -rate 1000 -event-bytes 1024` on the other CPU, which kept running. Main (dc506fe) and the branch (5b09ee2, the code of the PR's first head 2af94fe; the review fixes after it change only how a count of a file is refused and waits, not these paths) ran back to back on the same data: the branch, main, the branch after deleting every stored count, and the branch again. 20 iterations; p50 / p95 in seconds, 2026-12-14 23:51 to 2026-12-15 02:07. The 1h searches varied by up to ten times between runs of the same build, so their rows say little; the 24h searches timed out at 30s in every run.

| Case | Droplet | Main | Branch | Branch, counts cleared | Branch, warm |
| --- | --- | --- | --- | --- | --- |
| histogram_24h | logpond-1kb-a | 14.08 / 27.31 | 0.314 / 0.678 | 0.309 / 0.520 | 0.255 / 0.482 |
| histogram_24h | logpond-1kb-b | 16.85 / 20.73 | 0.328 / 0.615 | 0.197 / 0.288 | 0.300 / 0.564 |
| histogram_24h_all | logpond-1kb-a | 10.83 / 13.06 | 0.268 / 0.322 | 0.278 / 0.318 | 0.241 / 0.324 |
| histogram_24h_all | logpond-1kb-b | 12.99 / 15.81 | 0.306 / 0.394 | 0.158 / 0.242 | 0.259 / 0.343 |
| histogram_1h | logpond-1kb-a | 0.431 / 0.845 | 0.231 / 0.417 | 0.346 / 0.459 | 0.189 / 0.240 |
| histogram_1h | logpond-1kb-b | 0.438 / 0.909 | 0.256 / 0.309 | 0.183 / 0.295 | 0.246 / 0.312 |
| query_1h_core | logpond-1kb-a | 5.96 / 8.57 | 17.34 / 22.97 | 1.07 / 20.29 | 8.90 / 10.75 |
| query_1h_core | logpond-1kb-b | 8.30 / 12.28 | 21.13 / 23.47 | 5.13 / 7.14 | 14.97 / 19.27 |
| query_1h_core_with_histogram | logpond-1kb-a | 10.42 / 17.66 | 3.43 / 24.37 | 1.33 / 1.90 | 9.78 / 13.06 |
| query_1h_core_with_histogram | logpond-1kb-b | 14.60 / 20.88 | 3.53 / 25.26 | 5.94 / 7.77 | 19.38 / 24.21 |
| query_24h_core_with_histogram, _all | both | 30 (timeout) | 30 (timeout) | 30 (timeout) | 30 (timeout) |

The first histogram after the counts were cleared counted the 24 sealed hours from their files: 22.0s on logpond-1kb-a and 23.1s on logpond-1kb-b for `level:(error OR warn)`, then 0.42s and 0.27s unfiltered. `query_24h_core` timed out on 5 of 5 iterations on main and on the branch, back to back on each droplet, and `query_1h_attribute` took 22.80s on main and 22.06s on the branch on logpond-1kb-b (2 of 5 ok on both on logpond-1kb-a).

## Querybench cases from notes

These rows come from `querybench` runs in older notes files. The cases are named as in the notes, and the action column says which read action each one measures. Time is the p95 in seconds. The notes do not give peak RSS for these cases. Rows with two times are two runs of the same case.

| Case | Action | Date (UTC) | Commit | Change | Setup | p95 (s) |
| --- | --- | --- | --- | --- | --- | --- |
| query_1h_core | search, core filters, 1h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.0659 |
| query_1h_core | search, core filters, 1h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.0657 |
| query_24h_core | search, core filters, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 1.108 |
| query_24h_core | search, core filters, 24h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 1.070 |
| query_1h_core_with_histogram | search with histogram, 1h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.0625 |
| query_1h_core_with_histogram | search with histogram, 1h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.0607 |
| query_24h_core_with_histogram | search with histogram, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 1.161 |
| query_24h_core_with_histogram | search with histogram, 24h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.948 |
| histogram_24h | histogram, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.151 |
| histogram_24h | histogram, 24h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.157 |
| query_24h_attr_eq | attribute-only search, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 3.089 |
| query_24h_attr_eq | attribute-only search, 24h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 1.805 |
| query_24h_attr_string | attribute-only search, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 3.180 |
| query_24h_attr_string | attribute-only search, 24h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 1.907 |
| query_count_24h_attr | count, attribute filter, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.454 |
| query_count_24h_attr | count, attribute filter, 24h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.303 |
| query_24h_attr_facets | attribute facets, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline (before #93) | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.755 |
| query_24h_attr_facets | attribute facets, 24h | not recorded (note committed 2026-12-08) | ba9582b | #93 | 24h of `demodata seed -per-minute 1000` (about 950,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.463 |
| query_1h_core | search, core filters, 1h | not recorded (note committed 2026-12-09) | 2b45f4c | main baseline (before #116) | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.229 and 0.238 |
| query_1h_core | search, core filters, 1h | not recorded (note committed 2026-12-09) | 7558e7f | #116 | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.223 and 0.190 |
| query_24h_core | search, core filters, 24h | not recorded (note committed 2026-12-09) | 2b45f4c | main baseline (before #116) | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 1.566 and 1.537 |
| query_24h_core | search, core filters, 24h | not recorded (note committed 2026-12-09) | 7558e7f | #116 | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 1.644 and 1.761 |
| query_24h_core_with_histogram | search with histogram, 24h | not recorded (note committed 2026-12-09) | 2b45f4c | main baseline (before #116) | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 2.057 and 1.877 |
| query_24h_core_with_histogram | search with histogram, 24h | not recorded (note committed 2026-12-09) | 7558e7f | #116 | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 2.068 and 2.137 |
| histogram_1h | histogram, 1h | not recorded (note committed 2026-12-09) | 2b45f4c | main baseline (before #116) | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.0147 and 0.0141 |
| histogram_1h | histogram, 1h | not recorded (note committed 2026-12-09) | 7558e7f | #116 | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.0125 and 0.0160 |
| histogram_24h | histogram, 24h | not recorded (note committed 2026-12-09) | 2b45f4c | main baseline (before #116) | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.208 and 0.200 |
| histogram_24h | histogram, 24h | not recorded (note committed 2026-12-09) | 7558e7f | #116 | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.210 and 0.261 |
| query_count_24h_attr | count, attribute filter, 24h | not recorded (note committed 2026-12-09) | 2b45f4c | main baseline (before #116) | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.559 and 0.547 |
| query_count_24h_attr | count, attribute filter, 24h | not recorded (note committed 2026-12-09) | 7558e7f | #116 | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.685 and 0.566 |
| query_24h_attr_facets | attribute facets, 24h | not recorded (note committed 2026-12-09) | 2b45f4c | main baseline (before #116) | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.954 and 0.866 |
| query_24h_attr_facets | attribute facets, 24h | not recorded (note committed 2026-12-09) | 7558e7f | #116 | Linux container, 1 CPU, 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations, 24h seeded at 1,000 events/s with loadgen running, host not stated | 0.955 and 0.878 |
| `@http.status_code:503`, 1h | attribute-only search, 1h | not recorded (note committed 2026-12-08) | not recorded | main baseline, sealed without promoted columns (before #77) | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.162 |
| `@http.status_code:503`, 1h | attribute-only search, 1h | not recorded (note committed 2026-12-08) | 70d9799 | #77, sealed with `http.status_code`, `http.endpoint` and `duration_ms` promoted | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.126 |
| `@http.status_code:503`, 24h | attribute-only search, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline, sealed without promoted columns (before #77) | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 2.981 |
| `@http.status_code:503`, 24h | attribute-only search, 24h | not recorded (note committed 2026-12-08) | 70d9799 | #77, sealed with `http.status_code`, `http.endpoint` and `duration_ms` promoted | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.933 |
| `@duration_ms:>20000`, 24h | attribute-only search, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline, sealed without promoted columns (before #77) | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 2.969 |
| `@duration_ms:>20000`, 24h | attribute-only search, 24h | not recorded (note committed 2026-12-08) | 70d9799 | #77, sealed with `http.status_code`, `http.endpoint` and `duration_ms` promoted | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 1.039 |
| `@http.endpoint:"/api/payments" @http.status_code:>=500`, 24h | attribute-only search, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline, sealed without promoted columns (before #77) | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 3.135 |
| `@http.endpoint:"/api/payments" @http.status_code:>=500`, 24h | attribute-only search, 24h | not recorded (note committed 2026-12-08) | 70d9799 | #77, sealed with `http.status_code`, `http.endpoint` and `duration_ms` promoted | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 1.073 |
| count of `@http.status_code:[500 TO 599]`, 24h | count, attribute filter, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline, sealed without promoted columns (before #77) | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.458 |
| count of `@http.status_code:[500 TO 599]`, 24h | count, attribute filter, 24h | not recorded (note committed 2026-12-08) | 70d9799 | #77, sealed with `http.status_code`, `http.endpoint` and `duration_ms` promoted | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.182 |
| two attribute facets (`status_code`, `endpoint`), 24h | attribute facets, 24h | not recorded (note committed 2026-12-08) | not recorded | main baseline, sealed without promoted columns (before #77) | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.714 |
| two attribute facets (`status_code`, `endpoint`), 24h | attribute facets, 24h | not recorded (note committed 2026-12-08) | 70d9799 | #77, sealed with `http.status_code`, `http.endpoint` and `duration_ms` promoted | 24h of `demodata seed -per-minute 1000` (about 956,000 events), default 128MB DuckDB limit, 20 iterations, host not stated | 0.332 |

## Narrow reads of the open hour, 32KB events

Slower since DuckDB 1.5.6, for rows that the running server has checkpointed; the cause is in `notes/449-duckdb-1.5.6.md`. Through the server, 260MB of checkpointed 32KB events, `s-2vcpu-4gb` droplet, 3GB container, derived limits, medians of 3 rounds in seconds.

| Date (UTC) | Commit | Change | 10 single events | Page of a 5-second range |
| --- | --- | --- | --- | --- |
| 2026-12-27 | fe03044 | main, DuckDB 1.4.1 | 0.056 | 0.055 |
| 2026-12-27 | f804742 | #449, DuckDB 1.5.6 | 1.677 | 0.224 |

## Checkpoints of the open hour

Not a read action, but recorded here because DuckDB 1.5.6 made it slower (#449). 1KB events sent as fast as the server takes them, no searches, 12 rounds of 40 seconds for each version in turn, `s-2vcpu-4gb` droplet, 3GB container, default limits. Medians, and the longest in brackets.

| Date (UTC) | Commit | Change | Events stored a second | Checkpoint | Longest store beside a checkpoint | Events refused with 429 |
| --- | --- | --- | --- | --- | --- | --- |
| 2026-12-27, 07:12-07:36 | fe03044 | main, DuckDB 1.4.1 | 14,847 | 4.0s (13.9s) | 1.4s | 0 |
| 2026-12-27, 07:12-07:36 | 9d47d32 | #449, DuckDB 1.5.6 | 14,279 | 7.1s (14.0s) | 2.7s | 0 |
| 2026-12-27, 07:12-07:36 | 2b147af | #449, checkpoints on one thread | 15,285 | 7.2s (15.6s) | 3.2s | 493 in 2 rounds |

## Event bodies stored once (#394)

Main 3d9022e against #394's branch (PR #422) on DuckDB 1.5.6, on 2026-12-28, 02:21-04:47 UTC. `bench-a` (`s-2vcpu-4gb`), a scratch harness on the executor (not in the repo), limits and sealed read pool as a server derives them at 1,000 events a second (open 128MB, sealed reads 109MB at 1KB and 361MB at 4KB). One sealed hour and one open hour of 300,000 events of 1KB (85 row groups on main, 89 on the branch) and of 100,000 events of 4KB (34 and 34). Medians in seconds of 4 rounds of 2 timed passes; for the rows that give two figures, the second is the median of 9 rounds of 7 timed passes. Peak RSS of the process: main 142-159MiB and the branch 126-138MiB at 1KB, 339-342MiB and 258-266MiB at 4KB. The two lists disagree on the UI page and the attribute count at 1KB; `notes/143-body-storage.md` has the rounds' ranges, every action, and the branch on main's own files.

| Action | 1KB main | 1KB #394 | 4KB main | 4KB #394 |
| --- | --- | --- | --- | --- |
| UI page | 0.105 / 0.112 | 0.118 / 0.111 | 0.100 / 0.096 | 0.101 / 0.101 |
| API page | 0.118 / 0.122 | 0.120 / 0.118 | 0.124 / 0.123 | 0.099 / 0.105 |
| Full page | 0.123 / 0.122 | 0.123 / 0.119 | 0.123 / 0.126 | 0.101 / 0.103 |
| Page with a term | 1.762 | 1.053 | 1.995 | 1.053 |
| Page with an attribute filter | 0.284 / 0.277 | 0.289 / 0.267 | 0.159 / 0.150 | 0.158 / 0.158 |
| Count with a term | 3.470 | 2.036 | 3.865 | 2.077 |
| Count with an attribute filter | 0.094 / 0.101 | 0.105 / 0.097 | 0.095 / 0.091 | 0.100 / 0.095 |
| Histogram with a term | 1.740 | 1.044 | 2.185 | 1.095 |
| Facets with a term | 1.919 | 1.257 | 2.309 | 1.264 |
| Export with a term | 5.219 | 2.260 | 4.190 | 2.298 |
| Export of everything | 0.461 / 0.485 | 0.387 / 0.360 | 1.142 / 1.064 | 0.768 / 0.790 |
| Count, `raw` contains | 2.836 | 4.162 | 3.180 | 4.968 |
| Count, `raw` equals | 2.515 | 2.743 | 2.968 | 3.284 |
| Count, `raw` starts with | 1.352 | 0.906 | 1.809 | 1.007 |
| Count, `raw` gte, short value | 0.106 | 0.845 | 0.272 | 0.964 |
| Count, `raw` gte that rebuilds every line | 0.113 | 2.168 | 0.264 | 2.605 |
| Count, `raw` contains `"level":"info"` | 0.220 | 0.548 | 0.647 | 1.582 |
| 8 UI pages at once | 0.914 / 0.868 | 0.931 / 0.876 | 0.653 / 0.659 | 0.659 / 0.686 |
| 8 pages with a term at once | 13.415 | 8.282 | 16.365 | 8.973 |
| UI page of the open hour | 0.014 / 0.016 | 0.014 / 0.015 | 0.012 / 0.010 | 0.012 / 0.012 |
| API page of the open hour | 0.015 / 0.015 | 0.015 / 0.014 | 0.014 / 0.013 | 0.014 / 0.014 |
| Count with a term, open hour | 0.026 / 0.024 | 0.019 / 0.018 | 0.028 / 0.025 | 0.017 / 0.016 |

## DuckDB 2.0.1 against 1.5.6 (#453)

adbc679 (1.5.6) against 77eaaa1 (2.0.1), on 2027-01-01, 05:12-09:00 UTC. `bench-a` (`s-2vcpu-4gb`), a scratch harness on the executor (not in the repo), limits as a server derives them at 1,000 events a second, words drawn at random as text. One sealed hour of 400,000 events of 1KB, 100,000 of 4KB, 50,000 of 8KB or 16,000 of 32KB, and an open hour of a quarter as many (6,000 at 32KB) that was closed and opened again. Medians in seconds of 4 rounds, 1.5.6 / 2.0.1. "(noise)" marks a pair whose rounds overlap. The open hour at 32KB is from 3 later rounds with ZSTD turned off, as Logpond now sets it; with ZSTD it was up to about 80 times slower. `notes/453-duckdb-2.0.1.md` has the causes, ZSTD, prefetching, async threads, ingest, seals and memory.

| Sealed hour | 1KB | 4KB | 8KB | 32KB |
| --- | --- | --- | --- | --- |
| UI page | 0.123 / 0.170 | 0.107 / 0.139 | 0.082 / 0.121 | 0.180 / 0.212 |
| Page with a term | 1.12 / 1.21 (noise) | 1.03 / 1.00 (noise) | 0.947 / 0.940 (noise) | 2.63 / 1.16 |
| Page of a 5-second range | 0.069 / 0.113 | 0.094 / 0.126 | 0.119 / 0.149 | 0.260 / 0.307 (noise) |
| 10 single events | 0.616 / 0.866 | 0.785 / 1.15 | 1.00 / 1.30 | 2.51 / 2.75 (noise) |
| Count | 0.048 / 0.081 | 0.041 / 0.069 | 0.042 / 0.070 | 0.038 / 0.074 |
| Count with a term | 2.14 / 2.12 (noise) | 1.80 / 1.70 (noise) | 1.82 / 1.66 | 2.26 / 2.03 (noise) |
| Histogram | 0.050 / 0.082 | 0.044 / 0.072 | 0.043 / 0.071 | 0.040 / 0.071 |
| Facets | 0.633 / 0.677 (noise) | 0.281 / 0.334 | 0.193 / 0.227 | 0.245 / 0.306 |
| Facets with a term | 1.29 / 1.28 (noise) | 1.15 / 1.19 (noise) | 5.50 / 1.14 | 12.1 / 1.89 |
| Export with a term | 2.71 / 2.37 (noise) | 2.24 / 2.02 (noise) | 2.13 / 1.97 (noise) | 2.58 / 3.31 |
| Export of everything | 0.433 / 0.446 | 0.953 / 1.07 (noise) | 1.94 / 1.98 (noise) | 12.6 / 12.7 (noise) |

| Open hour | 1KB | 4KB | 8KB | 32KB |
| --- | --- | --- | --- | --- |
| UI page | 0.018 / 0.027 | 0.018 / 0.027 | 0.016 / 0.025 | 0.017 / 0.026 |
| Page with a term | 0.273 / 0.236 (noise) | 0.440 / 0.300 | 0.683 / 0.340 | 0.619 / 0.582 (noise) |
| Page of a 5-second range | 0.017 / 0.022 (noise) | 0.013 / 0.022 | 0.012 / 0.021 | 0.010 / 0.019 |
| 10 single events | 0.074 / 0.052 | 0.027 / 0.053 | 0.029 / 0.049 | 0.032 / 0.055 |
| Count | 0.004 / 0.008 | 0.004 / 0.009 | 0.003 / 0.009 | - |
| Count with a term | 0.229 / 0.216 (noise) | 0.321 / 0.245 | 0.369 / 0.225 | 0.359 / 0.334 |
| Histogram | 0.014 / 0.011 | 0.012 / 0.009 (noise) | 0.011 / 0.008 (noise) | - |
| Facets | 0.138 / 0.143 (noise) | 0.104 / 0.120 (noise) | 0.083 / 0.096 | 0.063 / 0.075 |
| Facets with a term | 0.365 / 0.302 (noise) | 0.467 / 0.354 | 0.673 / 0.365 | - |
| Export with a term | 0.695 / 0.572 (noise) | 0.772 / 0.518 | 0.686 / 0.440 | - |
| Export of everything | 0.812 / 0.849 (noise) | 1.02 / 1.29 | 1.49 / 1.66 (noise) | 2.35 / 2.56 |

In an open hour that was not closed first, so that its events were checkpointed since it was opened (4 rounds; at 32KB 4 of 1.5.6 and 2 of 2.0.1 with ZSTD turned off):

| Hour that stayed open | 1KB | 4KB | 8KB | 32KB |
| --- | --- | --- | --- | --- |
| Page with a term | 0.275 / 0.225 | 0.330 / 0.219 | 0.472 / 0.228 | 0.508 / 0.448 |
| Page of a 5-second range | 0.018 / 0.027 | 0.024 / 0.035 | 0.035 / 0.044 | 0.102 / 0.102 (noise) |
| 10 single events | 0.079 / 0.107 | 0.170 / 0.196 | 0.268 / 0.357 | 0.980 / 0.883 |

The page and the facets with a term at 32KB, and the facets with a term at 8KB, are faster in sealed hours because the first statement no longer runs out of memory and has to run again. That depends on the memory limit of sealed reads.
