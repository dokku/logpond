# #205 Refit the scaling model's memory terms

## The soak

The user's decision was to refit §8.6.2 on #204's 2KB validation soak without another soak. That soak's sampler logged RSS but not the Go and DuckDB shares on every line, and #204's droplets were gone, so the refit used the allocator soak the user had also asked for, run on four droplets at once instead: two 2KB arms (one with `MALLOC_ARENA_MAX=2`, one on glibc's default), plus 1KB and 4KB arms the user added so the fit has more than one event size. The 2KB default-allocator arm stands in for #204's figures and was checked against them: its median, p95 and peak outside seals (343, 404 and 461MiB) are within 1% of #204's 342-346, 401-402 and 462-466MiB.

All four ran f1e1b85 built with `-tags soaksample` (`LOGPOND_SOAK_SAMPLE=1s`), in the standard container (`--cpus 1`, `--memory 2g`) on `s-2vcpu-4gb` droplets, with loadgen's random filler at 1,000/s. The 2KB and 4KB arms kept their data on volumes and 1KB on the root disk. The 4KB arm ran `expected_load.event_size: 4096` with no `GOMEMLIMIT` set, so it had the derived 4KB limits (80MiB ring buffer, 134MB seal limit, 4,096-row row groups).

Loadgen's launcher passed its arguments shifted by one (a `bash -c` without `$0`), so the 23:17 start failed and load ran 23:23-02:29 UTC instead, 3h06m, which still spans two full-hour seals beside ingest. The 4KB arm's second steady window is the half hour 02:00-02:29, since its 02:00 seal ran to 02:21.

Each arm accepted 11,159,900 events (4KB 11,160,000, with one request that errored at the client but whose 50 events were stored) with no `429`s, stored every one through a graceful restart, never waited on a checkpoint and dropped nothing. The droplet `logpond-1kb-a` had another ticket's `logpond:soak` tag; the arm used its own `logpond:f1e1b85be751` tag and left the other alone.

## What N is

`N` is RSS less `duckdb_memory()` less Go's memory not yet returned (`go_sys - go_heap_released`). File-backed pages were 54-57MiB on every arm; the rest is anonymous memory outside both accounts. It rose through the first window and the seal beside the second, then held: per hour outside seals, the 2KB default arm had 151, 208, 247 and 254MiB, 1KB 124, 149, 167 and 172MiB, and 4KB 133, 199, 245 and 232MiB. The 2KB arm with `MALLOC_ARENA_MAX=2` had 30% less (173MiB in the second full hour against 247), so most of `N` is glibc's arenas keeping a high-water mark: DuckDB's metadata and go-duckdb's per-string copies go through glibc. The high-water mark follows the bytes the largest open segment holds and the seal beside the next window, so the refit models `N` against a window's event bytes, not time.

## The fit

`N = 113 + k(S) × E_w`, with `E_w` a window's event bytes in GB (`3.6 × B` for 1h). The plan was to fit `N_0` and `k` on each arm's growth within the first window, but the 2KB default arm's line had an R² of 0.55 (1KB 0.79, 4KB 0.98), under the 0.8 the plan set, so `N_0` used the plan's fallback: the file-backed 57MiB plus the 56MiB of anonymous memory at the start of the first 2KB part of #205 (before this soak, on the same code). Each `k` then passes through its arm's steady `N` (the second full hour outside seals): 14.6MiB per GB at 1KB, 18.2 at 2KB and 8.9 at 4KB. They are not within 15% of their mean, so `k` is by size, interpolated on log `S` as `α` is and held flat outside. The growth within the first window (5-7MiB per GB) is less than `k`, since part of `N` comes with the seal beside the next window.

`D = 0.79 × L_open`: 94, 98 and 97MiB at 1KB, 2KB and 4KB under the 128MB limit, against the old 0.55. `G = 14 + 3.3 × B`, a least-squares line through 18, 20 and 28MiB; the old `26 + 8 × B` was 47-53% over. The p95 factor stays at 1.15 (1.13-1.19 measured). The seal term stays at `1.75 × L_seal`: it overstates the seal peaks by 13-19% at 2KB and 4KB and 28-36% at 1KB, past the plan's "change it if over 25% off" at 1KB, but any smaller factor that fits 1KB under-predicts the 4KB peak, and over-stating is the safe direction for the host cap.

Checked against the older soaks, all of them overstated: 139MiB at ~480B against #116's 57MiB, about 145MiB at #145's 1KB active bytes against 66MiB (about 91MiB with the droplets' file-backed share), about 222MiB at #171's accepted 4KB rate against 150-200MiB, and about 283MiB at #138's 32KB against about 200MiB.

## The window

`N` grows with a window's bytes, so the model now takes `segment_window`: `limits.Overrides.SegmentWindow`, read at startup (0 means 1h). A reload keeps the window the limits were derived with, as it does the other overrides. Only windows up to 1h were measured; #205's first part saw 5-minute windows hold `N` lower. At the defaults the memory warning starts under about 925MiB with 1h windows, 1,127MiB with 4h and 2,472MiB with 24h windows.

## The stopgap

#192's stopgap `N = max(230MiB, 43 + 34 × B)` is gone; the host cap and the warning use §8.6.2's terms. The refit changes no §8.6.4 verdict, but 2KB at 5,000/s and 8KB at 1,000/s now need 4GB, and on a 2GiB host the cap lowers their ring buffer. 2KB at 10,000/s, which started on a 2GiB host with a lowered ring buffer before, now warns. The terms are fitted on glibc's default allocator, so with `MALLOC_ARENA_MAX` lower they overestimate.

## The allocator

The user's rule: after the validation soak, a 2KB soak with `MALLOC_ARENA_MAX=2`, set in the image by default if it holds with no CPU or latency cost, with the decision going back to the user. The lead set the test: arena against control on the same code side by side, and if CPU or latency differ by more than 10%, a second run with the arms swapped between the droplets. The effect is the mean of the two runs' relative differences, and it is a cost only if that mean is over 10% worse and both runs agree in sign.

Run 1 (23:23-02:29 UTC) had the arena on `logpond-2kb-a`, run 2 (04:17-07:32 UTC) on `logpond-2kb-b`. Both arms of both runs accepted every event with no `429`s and stored all of them (11,159,900 in run 1, 11,699,850 in run 2), and stopped and restarted cleanly. Arena against control:

| | Run 1 | Run 2 | Mean |
| --- | --- | --- | --- |
| CPU median outside seals | 0.34 / 0.28, +21% | 0.29 / 0.35, -17% | +2% |
| CPU mean outside seals | +17% | -13% | +2% |
| Throttled ms/s during seals | 460 / 399, +15% | 361 / 517, -30% | -8% |
| Full-hour seals | 864 / 812s, +6%; 900 / 707s, +27% | 767 / 931s, -18%; 723 / 929s, -22% | -6%, +3% |
| Per-minute p99 median during seals | 68.7 / 39.6ms, +73% | 62.1 / 62.8ms, -1% | +36% |
| Per-minute p99 median outside seals | 53.5 / 30.4ms, +76% | 22.8 / 45.2ms, -50% | +13% |
| Querybench, sum of case medians | 198.3 / 149.2s, +33% | 176.8 / 243.6s, -27% | +3% |
| RSS median / peak outside seals | 279 / 382 against 343 / 461MiB | 262 / 364 against 361 / 459MiB | median -23% |
| Steady `N` | 173 / 247MiB, -30% | 166 / 258MiB, -36% | -33% |

Every CPU and latency figure changed sign with the swap, so by the rule none is a cost: most of run 1's difference was the droplet, `logpond-2kb-a` being the slower one whichever arm it ran. Memory is the one effect both runs agree on. Paired by droplet instead of by run, one figure is worse with the arena on both droplets: the per-minute p99 during seals, +9% on `logpond-2kb-a` (68.7 against 62.8ms) and +57% on `logpond-2kb-b` (62.1 against 39.6ms), and with it loadgen's cumulative p99 (+11% and +57%); those pairs compare different times of night, so the rule does not count them. Querybench's `query_24h_attr_facets` errored in every iteration on every arm of both runs, so it adds nothing to either sum.

The user asked for the p99 during seals to be measured again before deciding.

### Run 3: both settings at the same time

Run 3 (load 09:10-18:25 UTC on 2026-12-18) ran both droplets at once, always one arena and one control, swapping by recreating the container at :25 each hour in ABBA order: `logpond-2kb-a` ran arena, control, control, arena, arena, control, control, arena, and `logpond-2kb-b` the opposite. Every counted seal is the first full-hour seal of a process 36 minutes old; the first window's seal was warm-up. Each restart logged the process's own environment, and every period alternated as planned. Both droplets accepted and stored every event (33,261,800 and 33,267,500); loadgen's 760 and 644 errors are the restarts, which took 1.0-6.2s to stop and 0.6-1.0s to be ready.

The decision rule was fixed before the run. With l_h the log of arena over control in period h, E is the geometric mean of the ratios, exp(mean l_h) - 1, which cancels the droplet; c_j averages the two periods of each swap unit (1-2, 3-4, 5-6, 7-8), which cancels the droplet in each; D is each droplet's arena median over its control median. A cost needed E over +10%, all 4 c_j positive and both D positive; no cost was E at most +10% or 2 or fewer c_j positive.

Per seal, the median of loadgen's per-minute p99 during the seal (ms), noisy minutes dropped:

| Period | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `logpond-2kb-a` | A 46.9 | C 66.8 | C 62.8 | A 54.5 | A 61.2 | C 63.3 | C 66.1 | A 65.6 |
| `logpond-2kb-b` | C 31.6 | A 57.3 | A 59.7 | C 40.1 | C 28.6 | A 39.2 | A 55.6 | C 61.3 |

| Metric | E | c_j | D_a / D_b | Verdict |
| --- | --- | --- | --- | --- |
| p99 during seals | +8.8% | +12.1, +12.9, +14.1, -5.3% (3 of 4) | -10.6% / +57.6% | no cost |
| Server-side p99 during seals | +8.3% | 3 of 4 | -14.3% / +55.8% | no cost |
| p99 outside seals | -15.4% | 1 of 4 | -5.2% / -17.4% | no cost |
| CPU median outside seals | -7.5% | 0 of 3 | -5.9% / -6.7% | no cost |
| Throttled ms/s during seals | -0.5% | 2 of 3 | +15.6% / -6.7% | no cost |
| Full-hour seal time | -1.5% | 1 of 4 | -2.0% / -5.4% | no cost |

By the rule, the arena costs nothing on the seal p99: E is +8.8%, under the +10% threshold, and with every minute kept it is +4.9% (2 of 4 units positive). The server-side cross-check (time from the request written to the first byte back, failed requests skipped; it still includes the network round trip) agrees. Two things sit under the verdict. Three of the four swap units point the arena's way at +12-14%, so an effect near the threshold is not ruled out. And the effect differs by droplet: on `logpond-2kb-b`, the faster one, arena seals had a 56ms median p99 against 36ms (+58%, as in runs 1 and 2), while on `logpond-2kb-a`, whose control seals sat at 63-67ms, arena seals had a 58ms median against 65ms (-11%).

`logpond-2kb-a`'s host monitor stopped at 16:25 (the old container's cgroup went away mid-read at a restart), so its periods 7 and 8 have no CPU or throttling figures, and their noise flags come from loadgen-a's monitor alone. Those two secondaries use the first three swap units. Each counted seal ran before `N` reached its steady level, so a steady-state seal may differ either way.

The decision goes back to the user with these figures. Until then the image is unchanged and §8.6.2's terms are for glibc's default.

The 1KB arm's 266MiB median and 336MiB peak are over §8.2's 256MiB budget; the user kept the budget, and #362 is the fix.
