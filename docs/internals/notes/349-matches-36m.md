# #349 perf: measure returned matches on 36M-row hours

## What changed

#340 removed the row gates on returning a sealed file's matching positions, measured up to a 10.9M-row hour. On the PRD model's 36M-row hour (10,000 events/s), t 7 returned a 4.5MB bitmap, which #340 estimated at roughly 15MB in Go a request against §8.2's 20-40MB query-execution headroom. Measured there, t 6 and t 7 took the search's memory outside the pool over 40MB. So `facet_positions` no longer returns the bitmap. Its t 6 row carries each matching row's position with its time, as `position:time` pairs in position order, and t 7 is gone. The matches now cost Go about 42-45B a match whatever the file's size: 4.7MB at 111,111 matches on the 36M-row hour. The search's out-of-pool peak with them, 35-40MB under the cap, is set by the search itself, which reaches 41MB on `"seq=12"` and without the matches. On a 10.8M-row hour the pairs take the same time as the bitmap; on the 36M-row hour they ran 131-137s against the bitmap's 105-120s, which looks like #360's pass varying between sessions rather than the pairs, but that is not confirmed.

- **Where the bytes went.** The driver (go-duckdb v2.4.3, duckdb-go-bindings v0.1.21) copies every VARCHAR or BLOB value twice in `rows.Next`, before `Scan`: `C.GoBytes`, then `string()` (`mapping.StringTData`). t 7's 6MB of base64 became 12MB in Go, then 4.5MB more decoded, plus t 6's text twice and the entry's slices. A search with the matches allocated 63-65MB in Go against 37-40MB without, and Go resident at the peak reached 30-34MB in 4 of 7 runs against about 12MB in every run without. DuckDB's share at the peak (the peak less Go resident) was the same with and without, within noise.
- **The fix.** t 6 is `string_agg(lp_frn::VARCHAR || ':' || (lp_ms - lp_t0)::VARCHAR, ',' ORDER BY lp_frn)`, one aggregate and one sort, with its `COUNT(*)`, the first time and the `<= 131072` gate as before. `lp_bm` stays: every pass still reads its rows through the semi join (#340). Only the base64 value goes, which also drops the 6MB string on DuckDB's side.
  - `parseMatches` keeps the rows only if the pairs number t 6's count and t 0's rows, the positions strictly increase and fit a uint32, and the times fit an int32. Otherwise it keeps none, as before.
  - A matching row with no time makes its pair NULL. `string_agg` skips it, so the pairs fall short of the count and nothing is kept, as when the times fell short of the bitmap.
  - What the cache keeps (`matchRows`) and everything that reads it are unchanged.
- **Not taken: the bitmap as a BLOB.** With the driver's copies a BLOB t 7 would cost 3 × 4.5MB = 13.5MB in Go against 16.5MB, saving about 3MB, and still growing with the file's rows. A read with no copies would mean leaving database/sql.
- **Not taken: a row bound on t 7.** It was the fallback if the pairs had cost more Go or more time than the bitmap; they cost neither.
- **No time bound.** At 36M rows t 6 and t 7 added 105-120s to a statement of 410-420s (the pairs 131-137s), against the 35-44s histogram they save. That breaks #340's rule (at most about a third of the histogram) by far, but t 6 reads the same semi join that #360 found superlinear: about 1.0s at 10.9M against 105-120s here. A bound set on that cost now would be set on what #360 is meant to remove, so #360 applies #340's rule again after its fix.
- **The search without matches already overruns.** On the 36M-row hour the search used 26-41MB outside the pool with no matches returned (`"seq=12"`, over the cap, with either binary). That is §8.2's whole 40MB headroom, before t 6. It is recorded in PRD §8.2, and the unaccounted memory is #205's ground.
- **Tests.** `TestFacetPositionsSQL_Match` checks t 6's pair aggregate and that no branch returns the bitmap or a t 7 row. `TestParseMatches` covers the pairs: counts that disagree (a row with no time), positions out of order or repeated, positions past uint32, offsets past int32, malformed pairs. `TestFacetPositions_MatchesSameAsFacetScan` still compares the pairs with facet_scan's rows on two files, and keeps none for a file with a NULL time or a span past int32 milliseconds.

## Measurements

**Setup.** One sealed hour of 36,000,000 rows, written by `soakseg -method sql -rate 10000 -span 1h -message-bytes 32 -filler repeat` (lines of about 300 bytes: `loadgen seq=<n> filler=<32 letters>` with the JSON around it).
- **The seal.** A default server sealed it in 302s on two CPUs into an 813MB Parquet: about 26,600-row groups, a 2.31MB footer.
- **The server.** Each run used an instrumented server (a scratch commit, not merged) in a container with `--cpus 1 -m 2g` on `logpond-4kb-a` (s-2vcpu-4gb), with the default 109MB pool (`expected_load` at its 1KB default).
  - The facets were the four built-ins plus `attributes.user_id` and `attributes.duration_ms`, which put B at 23,683, under every case.
  - A scratch switch, set at startup, stopped asking for the matches ("without"), so with and without ran the same binary.
- **The runs.** `POST /api/query` (limit 50, the six facets) over the hour, then its histogram, each on its own range (`to` moves 1ms) so the cache starts empty.
- **The sampler.** The soak sampler ran every 200ms; it resets VmHWM each time, so a request's peak is the largest `rss_hwm_kib` from its start to the first sample after it.
- **Route and responses.** Every run's debug log showed the over-bound line, then `fold_positions` in the bitmap form, and with the matches "keeping the segment's matching rows" with the expected count. The search and histogram responses were the same with and without in every pair (32 compared on main), with histogram totals of 36,000, 111,111 and 1,111,111.

**The cases.** All three are substring terms on `seq`:
- `"123 filler"`: 36,000 matches, every 1,000th row;
- `"seq=123"`: 111,111 matches, clustered;
- `"seq=12"`: 1,111,111 matches, over the cache's cap, so the same work with either binary. It gives the noise floor.

**Out of pool** below is the peak less the idle process at the container's start (51.0-52.1MB) less the grant at the peak (63.2MB).

Main (t 6 and t 7), one container a binary a case, warm-up first:

| Case | Peak with (MB) | Peak without (MB) | Out of pool with | Out of pool without |
| --- | --- | --- | --- | --- |
| `"123 filler"` | 148.6, 161.2, 170.2, 168.8 | 145.5, 143.9, 150.7 | 34-55 | 29-36 |
| `"seq=123"` | 152.3, 152.9, 163.9 | 142.8, 149.4, 153.6 | 37-49 | 28-39 |
| `"seq=12"` | 148.8, 155.3, 154.6 | 141.3, 141.1, 146.5 | 34-41 | 26-31 |

The fold_positions statement's window peak was the request's peak in every run.
- **Statement time.** With the matches: 517-529s (`"123 filler"`) and 525-537s (`"seq=123"`). Without: 414-418s and 411-422s. `"seq=12"`: 402-416s either way.
- **The histogram after the search** took 0.003-0.01s with the matches and 35-44s without.
- **The page.** `"seq=123"` with its count fired together, then the histogram. The count and the search serialized on the grants (whichever got the pool first ran first), and the page's peak was the search's: 151.4 and 164.1MB with the matches, 145.3 and 144.0MB without.
- **Two filters at once.** `"seq=123"` and `"123 filler"` fired together. Their two fold_positions statements ran one after the other, never together. The peak was 170.0 and 162.6MB with the matches, 160.7 and 161.3MB without.

C, the pairs (warm-up and one more), same setup:

| Case | Peak with (MB) | Peak without (MB) | Out of pool with | Go allocations from the matches |
| --- | --- | --- | --- | --- |
| `"123 filler"` | 152.2, 149.8 | 144.2, 145.6 | 35-38 | 1.31, 1.38MB |
| `"seq=123"` | 153.7, 152.7 | 144.7, 151.1 | 38-40 | 4.68, 4.78MB |
| `"seq=12"` | 147.6, 156.1 | 143.1, 141.4 | 32-41 | -0.13, -0.11MB |

Go resident at the peak stayed at 11.6-12.4MB in every C run.
- **How the Go figure was read.** Go's `/gc/heap/allocs:bytes` (runtime/metrics) was read at the fold_positions statement's start and end. The sampler's own allocations were taken out: 64.2-64.8KB/s, measured while each container was idle before its first request, times the statement's length. Then "without" was subtracted from "with".
- **The result.** 37B a match at 36,000 and 42B at 111,111: a slope of about 45B a match between them, with an intercept of about -0.3MB, and about 0 for `"seq=12"`. That is the estimate: the pairs text copied twice by the driver plus the entry's 8B a match.
- **Peaks.** With minus without was +2 to +9MB, within `"seq=12"`'s +4 to +15MB.
- **Statement time at 36M.** With the pairs: 550-554s and 535-539s. Without: 417-419s and 403-406s. So the pairs added 131-137s, against the bitmap's 105-120s in the earlier session (517-529s and 525-537s with it, 414-418s and 411-422s without). Building the text for at most 131,072 rows can't cost 30s, and the 10.8M comparison below shows no difference, so this is likely #360's superlinear pass varying between sessions; it is not confirmed. Either way that cost is the pass over the matching rows' times, which is #360's.

**C's time, where t 6 can be seen.** A sealed hour of 10,800,000 rows (`soakseg -rate 3000`, sealed in 83s; 264MB, 687KB footer, B 23,102), main against C, both with the matches, two containers each, alternating, warm-up plus 3 searches each.
- **The terms.** `"seq=105"` (111,111 matches, clustered) and `"23 filler"` (108,000, every 100th row).
- **Time.** The fold_positions statement took:
  - `"seq=105"`: 51.9-60.0s on main and 53.7-55.1s with the pairs (means 55.0s and 54.2s);
  - `"23 filler"`: 51.0-56.5s on main, with one run at 79.0s, and 51.7-61.8s with the pairs (medians 53.6s and 53.5s).

  So C is no slower.
- **Go allocations in the statement:** 14.0-15.0MB on main against 10.9-11.7MB with the pairs.

**Idle memory between searches.** On main's 36M runs the idle process grew after each search: from about 52MB to 120-140MB with the matches and 85-105MB without. By part:
- **The match cache.** It holds one entry, 0.28 or 0.85MB counted in `granted` (8B a match). Entries are bounded by L_read / 8 and dropped after 60s unused or when the pool takes them back.
- **Go.** With the matches, Go heap in use stayed at 20-22MB between searches against 4MB without, and Go resident at 33-35MB against 12MB, flat from search to search: the last search's garbage waiting for the next GC.
- **File-backed memory** rose once, from 33 to 55MB, in every container.
- **Anonymous memory outside Go** rose 5-10MB a search in both binaries: 22 → 27 → 27MB without the matches, 31 → 41 → 52MB with them.

A 10-search series checked these parts on the 10.8M-row hour. Each series ran in one container, with `GODEBUG=gctrace=1`, `"seq=105"` and its histogram, 150s apart. The figures below are memory just before each next search.
- **Go returns its share.** In every series Go heap in use was back to 3.8-4.9MB and Go resident to 11.5-12.3MB before the next search, after 5-21MB right after it. The sampler's own allocations (about 64KB/s) trigger a GC within each gap, so the heap drops at that GC and the resident memory as the scavenger returns pages. So the 20-35MB of Go between searches on the 36M hour was the last search's garbage, not kept memory.
- **Outside Go, with the bitmap (main).** Anonymous memory outside Go rose steadily, from 14.4 to 28.1MB over the 10 searches, about 1.5MB a search, with no sign of levelling off.
- **Outside Go, with the pairs (C).** It stayed at 15.1-18.4MB, ending at 16.4MB.
- **Outside Go, without the matches.** It rose slowly, from 10.9 to 16.1MB, about 0.5MB a search.

So returning the bitmap was behind the steady growth outside Go, and the pairs remove it. The slow rise without the matches is DuckDB's or the allocator's, and #205's ground. A plateau on this hour does not settle the 36M-row hour, where the growth was 5-10MB a search in both binaries over 3-4 searches.

**Footers at the model's sizes.** The 36M-row hour of 300-byte lines has 1,353 row groups (26,624 rows each) and a 2.31MB footer, so `P = 3.4 × R` is about 7.9MB, outside the pool while its statement runs (§8.2, #304). §8.6.2 leaves a statement's own footer parse out, and it is part of the out-of-pool figures above. A sealed row group holds about 8MB of rows (`sealCopyRowGroupRows`): about 8,192 rows at 500B and 4,096 at 1KB. So the same hour holds about 4,400 groups at 500B and about 8,800 at 1KB. If the footer grows with the groups, R would be about 7.5MB and 15MB and P about 26MB and 51MB. That is an estimate from the row groups, not measured, and context only: it is a cost of the statement's footer parse, not of the matches.

The sealed 36M-row Parquet is kept on `logpond-4kb-a` at `/mnt/logpond-4kb-a-data/lp349/data/segments/sealed/segment-202612180100.parquet` for #360.

#360 replaced the semi join behind these figures with block bitmaps; on this hour the search now takes 72-105s and t 6 3.6-3.9s (see `360-fold-linear.md`).
