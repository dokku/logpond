# #341 fix: bound memory of a search over large hours

## What changed

Nothing in the code. #332 saw a `deadline` search with the default facets over large sealed hours drive the process to about 1.85GB on a 1-CPU 2GB host. Measured again on main after #340, the same search peaks at 164-168MB, within §8.2's 256MB budget at 1KB, so the PRD's figures stand.

- **The source.** On main before #340, the peak came inside the facets statement of the 6.54M-row hour (a 61MB grant, 21.6s), with Go at 23MB resident and the process at 1.81-1.86GB. So it was DuckDB outside `memory_limit`, not the Go heap and not the allocator keeping freed pages. That is the plain join with `lp_bm` that #340 found copying the bitmap once a matching row ([340-facet-positions-cliff.md](340-facet-positions-cliff.md)). On main the same hour runs `fold_positions` through the semi join.
- **Against the budget.** The search raises the process's resident memory by at most about 118MB over the idle process (50MB) with a 61MB grant: the 109MB pool plus about 9MB. Most of what is outside the grant is the statement's own footer parse, which §8.6.2's worst case already leaves out (#304), and the allocator.
- **Not measured.** Ingest was not running beside the search, so the open segment's 80-120MB of §8.2 was not in use.

## Measurements

The data was 16.7M events across four sealed hours of 1,906,007, 3,840,323, 4,431,187 and 6,542,518 rows: `demodata seed -span 4h -per-minute 170000` with #332's config and the seed's clock pinned to #332's run (#332's hours were 1.90M, 3.66M, 4.29M and 6.52M). The seed also left a 2.6M-row active hour, which a separate server run sealed first, so no seal ran in the measured process; the query's range leaves that hour out.

The server ran in a Linux container with `--cpus 1 -m 2g` (`host_cpus` 1) at the default 109MB pool. Each repetition ran the `deadline` search with the six default facets (limit 50) over the four hours, then its histogram, on its own range (`to` moves 1ms) so the match cache starts empty; the first was a warm-up, all in one process. Memory was read after each request: VmHWM and VmRSS from `/proc/1/status`, the cgroup's `memory.peak` and `memory.stat`, and Go's memstats from `/metrics`. A scratch sampler in the server (not committed) logged VmRSS and Go's resident memory (runtime/metrics' total less released) every 200ms, and each sealed statement's start and end. DuckDB's share is RSS less Go's. Main 4835e42 against main before #340 (2947263, after #345):

| | main | main before #340 |
| --- | --- | --- |
| process peak (VmHWM) | 164MB after the warm-up, 165MB, 168MB | 1,886MB in the warm-up |
| Go resident at the peak | 23MB (`heap_sys` 23.3MB) | 23MB (`heap_sys` 19.3MB) |
| DuckDB and the allocator at the peak | about 145MB, about 27MB of it there before the request | about 1.84GB |
| idle process | 50MB | 51MB |
| search | 22.1s (warm-up), 21.1s, 20.9s | 51.2s, 52.7s |
| histogram after it | 0.003s | 5.3s, 6.3s |
| out of memory | none | the 6.54M hour's full-row search at 45MB, retried at 103MB, in each repetition |
| container peak | 999-1,009MB: 585-942MB page cache, 47-61MB anon | 1,886MB, then 2,048MB |

The search and histogram responses were the same on both for the same range. The container's peak counts the files' page cache, so the process's VmHWM is the figure to compare with §8.2.
