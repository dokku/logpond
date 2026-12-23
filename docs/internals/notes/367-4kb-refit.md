# #367 Refit the 4KB memory term from a 3-hour soak

## Why

#362 refitted §8.6.2's `k` at 1KB and 2KB from pairs run side by side, with and without its fixed 128KiB mmap threshold, by taking the difference in `N` in the second full hour off #205's points. Its 4KB pair ran only 2h15m, so its second full hour was mostly a seal, and 4KB kept #205's 8.9MiB per GB as an upper bound. #367 reruns the 4KB pair for three hours.

## The run

On `logpond-32kb-a` (`s-4vcpu-8gb`), from 14:20 to 17:40 UTC on 2026-12-23. Both images were built on the droplet from main at 5e8a57c with `-tags soaksample`:

- `T` is main as it is.
- `N`, the control, is the same tree with one line of the C constructor in `internal/storage/duckdb/allocator_linux.go` changed, so `mallopt` is never called and glibc keeps its dynamic threshold. Only the threshold differs between the arms.

Each arm ran in a `--memory 2g --cpus 1` container, `T` pinned to CPU 0 and `N` to CPU 1 (the same sides as #362's pairs). The config was `expected_load.event_size: 4096` only, which gives the derived 4KB limits, and data was on the droplet's volume. Each arm had its own loadgen at 1,000 events a second with random filler, on the same droplet. The loadgens and `soak-monitor.sh` were pinned to CPUs 2 and 3 and aimed at each container's bridge address, so `docker-proxy` was out of the path. They stayed off `logpond-loadgen-a`, which #370 was using. CPUs 2 and 3 were 18-19% busy, and CPUs 0 and 1 had 0.2% irq and 4% steal on average. Host memory available never fell under 6.0GiB.

bpftrace confirmed that each arm behaved as built. Over 60 seconds `T` made 1,191 `mmap` and 1,194 `munmap` calls 15 minutes after the first seal, and 1,264 and 1,263 during the second; `N` made 2 and 2, then none. `T`'s glibc mapped bytes peaked at 16MiB in each full hour, while `N`'s stayed at 0.

Both arms accepted 11,999,050 events with no `429`s. After a graceful restart, each had stored exactly that many. `T`'s loadgen counted one error, its last request, which the end of the run cut off and Logpond did not store.

| | `T` (threshold) | `N` (control) |
| --- | --- | --- |
| Median / p95 RSS outside seals, whole run | 308.1 / 374.6MiB | 359.7 / 418.6MiB |
| `N` per clock hour outside seals, 14h / 15h / 16h / 17h | 79.6 / 185.2 / 227.7 / 226.7MiB | 101.5 / 238.6 / 272.3 / 276.1MiB |
| RSS in the second full hour (16h) | 355.5MiB | 399.4MiB |
| Full-hour seal peaks with VmHWM (1s samples) | 530.0, 564.7MiB (512.7, 543.2) | 576.8, 597.0MiB (550.6, 583.3) |
| Partial seal (2.4M rows) peak with VmHWM (1s samples) | 464.4MiB (446.9) | 514.0MiB (500.2) |
| Full-hour seal times | 1,769s, 1,879s | 1,756s, 1,874s |
| CPU outside / during seals, mean | 0.329 / 0.933 cores | 0.324 / 0.926 cores |
| Ingest p99 at loadgen, full-hour seals / outside | 72.2 / 29.4ms | 71.7 / 32.5ms |

A seal's peak is the higher of the 1s samples and the sampler's VmHWM, which it resets after each sample (#162's definition). The p99 figures come from a client on the same host, so they are not compared with #205's. Both arms sealed at the same minute on the same volume, so their seal times are compared only with each other. They are longer than #205's 1,206-1,214s.

## The refit

As #362 did, `ΔN` is the control's `N` minus the threshold's in the second full clock hour (16h, which holds the first full-hour seal), each arm's median outside its own seals:

- 16h: 272.3 - 227.7 = 44.6MiB;
- 15h, the first full hour: 53.4MiB;
- over the 1,480 seconds of 16h when neither arm was sealing: 44.4MiB;
- 17h: 49.4MiB, but only 521 seconds of it were outside seals, under the plan's 10 minutes, so it was not used.

Every check the plan set passed: `ΔN` is positive, the first hour agrees with it in sign, it is within 15MiB of h1's, and the common-window figure is within 5MiB of the per-arm one.

#362's method takes `ΔN` off #205's 245MiB: 200.4MiB, so `k` = (200.4 - 113) / 14.7456 = 5.93, which would be 5.9. But unlike #362's 1KB and 2KB controls, which read lower than #205's soaks, this control read higher (272.3 against 245MiB). The threshold arm alone measured 227.7MiB of `N` in the same hour. A `k` of 5.9 would put the model 28MiB under what current code measured. `k(4KB)` is therefore fitted through the threshold arm's own `N` instead: (227.7 - 113) / 14.7456 = 7.78, which rounds to 7.8. That is the larger of the two readings. Both give the same §8.6.4 verdicts.

Above 4KB, the user decided that only 4KB takes the new value: 8KB and 32KB keep #205's 8.9 until a soak at those sizes measures them (#193). So `NPerGB` gains a point `{8192, 8.9}`. `k` is interpolated on log size between 4KB and 8KB, and held at 8.9 from 8KB up, so the 8KB and 32KB rows don't move. `k` at 4KB (7.8) is now below `k` at 2KB (9.9) and at 8KB (8.9). The model's `N` still rises with event size (186.0MiB at 2KB, 228.0 at 4KB and 375.5 at 8KB, at 1,000/s).

The model now gives a 352MiB median at 4KB against `T`'s 355.5MiB in the second full hour: 3.5MiB under it, since `N` is fitted through `T`'s value and `D` and `G` are the model's own. It gives a 629MiB seal peak against 530.0 and 564.7MiB. The fit still overstates #171's 4KB run (about 208MiB of `N` against 150-200MiB). That run was on code before the threshold and before two-file segments, so it is weak evidence either way.

## What changed

- **4KB at 5,000/s.** On a 2GiB host this load now starts with the ring buffer lowered and no memory warning, where it warned before. Its worst case is 2,285MiB, so the RAM column still says it doesn't fit, and it joins 2KB at 10,000/s in `TestCapAt2GiBMatchesTable`'s gap. It still needs 4GB.
- **Other §8.6.4 verdicts and Needs.** None changed. The 4KB rows' memory cells fell by 16-187MiB.
- **Not affected.** The default-load warning thresholds (890, 985 and 1,621MiB) and everything at 2KB and below.
- **Docs.** The 4KB figure in `docs/configuration.md`, `DefaultMmapThreshold`'s comment and the release notes is now this run's 52MiB (median outside seals), where it was #362's 35MiB from the 2h15m pair.

## Decisions

- The loadgens ran on the measured droplet's spare CPUs rather than on loadgen-a, so they would not add to #370's load there.
- The control was built from the same main with only the `mallopt` call removed, not from an older commit.
- `k(4KB)` is 7.8, fitted through the threshold arm's level, not the difference-only 5.9: the control read 272.3MiB against #205's 245MiB, so the difference-only `k` would sit 28MiB under current code's measurement. The plan had no rule for this case; the user chose 7.8, fitted to current code.
- 8KB and up hold 8.9, the user's decision.
- 4.6 was kept as a sanity floor for `k(4KB)`. It was the bound against #138's 32KB run, which under the rule above no longer depends on `k(4KB)`.
