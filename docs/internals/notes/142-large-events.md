# #142 perf: keep queries and the UI fast with large events

#142 lands in three pull requests: event ids, cut bodies and the Search view's lazy detail (PR 1); live tail sampling, byte cap, status and pause (PR 2); measurements and budgets (PR 3).

## PR 1: event ids, cut bodies, lazy detail

- **Done-when 1, the page fetch.** Picking a page's rows, facets, counts and histograms already read no body unless the filter needs one. What was left was the page fetch, which read every body of every page row. The Search view's fetch now reads `message` alone, cut to 4KB, by design: the row shows its start. The API's fetch reads every column with `message` and `raw` cut, so its sealed-read need is unchanged; only the bytes shipped shrink.
- **The fetch form travels in the context.** The plan threaded `Request.Form` through `querySegment`, `foldSegment`, `matchSearch`, the sealed paths and `fetchActivePage`. Every page row is read by one of three statements (`querySealedFullRow`, `fetchSealedRows`, `fetchActivePage`), whichever path picked the rows, so `run` puts the form in the request's context and those three read it there. `fold.go` and `match_use.go` are unchanged.
- **`query.result_body_limit` reaches the API through the config it already holds.** `GET /api/admin/config` already gets each applied config (`api.Server.SetConfig`), so the handler reads the limit from it per request; `cmd/logpond/main.go` is not touched. The Search view does not use the setting: its rows read a fixed 4KB of `message` and show 240 bytes.
- **Ids are minted for every page row**, whatever the form. A place id needs the first 1,024 bytes of `message`, so the cut forms select `left(message, max(limit, 1024))` and the id is made before the display cut.
- **View in context highlights by place.** The handler resolves the link's id with the event fetch and marks the row stored at the same segment and position. A link made while the hour was open marks the event after the seal too. Legacy `key=` links open with nothing marked (RELEASE-NOTES.md).
- **Archived notice.** `/ui/event/{id}` shows the Search view's rehydrate banner for the archived range, so admins get its button and dialog and viewers its "Ask an admin" line, and a backend that can't retrieve gets the unsupported wording. Its "Search again" after a rehydrate reruns the search; reopening the row then reads the event.
- **Caching.** Event and raw responses use `Cache-Control: private, no-store`, found or not (review r2), rather than the plan's `private, max-age=300`.
- **A lookup that may succeed later says so (review B1).** A seal takes the segment out of the open set at its start, minutes before the catalog marks it sealed, so the plan's 1s handoff wait does not cover it. When nothing fits and a covering open segment is sealing, the lookup answers `ErrSegmentSealing` (`503 segment_sealing`); when one can't be read while the disk is full, `diskspace.ErrSegmentUnavailable` (`503 segment_unavailable`, a new error code for this route). Both take precedence over the archived answer, since the open segment may hold the event. The UI shows them as busy notices with Retry.
- **A lookup by time starts over once** when its first fit moved between its two steps (review N6).
- **The row's detail request never strands the skeleton (review S2).** The row marks itself loaded only after a 2xx; any other answer, or none, puts "The event could not be read." with Retry in the detail, and the next open asks again. `/ui/event/{id}` answers an invalid id with a 200 notice too, and an unexpected error with generic text, logging the detail (review N1).
- **Payload budget.** The new styles brought the gzipped `/static/` payload to 73,109 bytes with the CI toolchain (Go 1.26.3), past main's 72,698, so `payloadBudget` went from 71 to 72 KiB. Go 1.27's `compress/flate` packs the same files about 2KB larger, so the test fails on main too when run with a newer local Go.

## PR 2: live tail sampling, byte cap, status and pause

- **The rate estimate follows the flusher's batches.** The flusher hands live tail each second's stored events at once, so the plan's estimate of ten times the current 100ms bucket would read a batch as ten times its rate, and a 200ms token burst would cut each batch's sample to its first fifth. The match rate is instead the larger of the last two seconds' average and the current batch's matches plus the events still queued times the share that matched. A batch is the events since a gap of 100ms, at most a second, so one the server takes several buckets to work through is still counted whole (review S3). The share counts at least 100 events seen, so a narrow filter's first match after a quiet spell does not read the whole batch as matching (review S2). Matches while paused count in the rate but not as left out (review S1).
- **Selection sampling (review S3, round 2).** Drawing each match with `p = cap / R` and a token bucket behind it either cut the end of most batches (the last tenth got 32% fewer at a second's burst) or, with headroom, let single seconds reach about double a cap (131 at a cap of 100). Each match is instead drawn with `p = frames left / matches left` (Knuth's selection sampling), the same for bytes, where the matches left are this one plus the queued events times the share, and the frames left are the bucket, refilled at exactly the cap and holding a second, plus the refill the batch can still draw on from how long its events have taken. Only whole frames count, or the last draws of a batch pass and are then refused for a fraction of a token. A batch, at most a second long, also sends no more than the caps, so a full bucket does not add a second's refill to it. Over 1,000 seconds every tenth of the batch is within about 2% of the mean, instant or taken over half a second, and no batch sends more than either cap. The guarantee is per batch: a client averages at most the caps, but the flusher's batches are not exactly a second apart (it runs on a ticker after a flush of varying length, and early when the buffer is half full), so a sliding second spanning two batches can hold up to about twice a cap (199 at a cap of 100 in the review's jitter simulation, review T2). Two known trade-offs stay (review T1, T4). The first batch after a quiet spell or a rate jump is front-loaded: until 100 events are seen the share counts the missing ones as not matching, so the first matches go at a p near 1 (the first tenth got 3.6 times the others in the review's measurement); the batch still sends at most the cap, and this is the price of S2. Under the byte cap with frames of mixed sizes, the end of a batch favours small frames, since a frame larger than the bytes left is refused (the last tenth sent 20% more frames and 11% fewer over 10KB at a 100KB cap). A one-second window holds none or one batch depending on phase; two seconds always hold one or two, so rates a second are half the window's sums, and status counts are averaged over two seconds.
- **`paused_dropped`** is a new status field, the matches since the last pause, so the paused notice can count them while `events_dropped` keeps its meaning: every match not sent since the connection opened.
- **An unknown frame `type` closes with 4002**, like a filter that does not parse, rather than being ignored, so a client using a frame this server does not know finds out.
- **A pause before the first subscription applies to the stream it starts**, so the UI re-sends the subscription and then the pause on reconnect without a window of events in between.
- **Stop ends the subscription (review N9).** The plan had Stop pause the server, but a paused stream keeps matching and gets status frames. `{"type":"stop"}` is a new frame: the server stops matching and sends only the heartbeat until the next subscription, which starts unpaused, so Start sends the subscription alone and no "Paused" banner flashes (review N10). A paused stream gets a status each second only when more matched.
- **The fan-out queue holds a batch (review B1, user decision).** `SendQueueCapacity` no longer defaults to 256: 0 sizes the fan-out queue from `expected_load`, 1.5 seconds of events (`max(256, 1.5 × events_per_second)`) and bytes `max(2 × byte_cap, 5 × event_size × events_per_second)`. The bytes are counted in `ingest.EventSize`, which holds raw, message and the parsed attributes: 3,118 bytes for a 1KB line of 15 short fields, about 3.1 times the line, so 5 is 1.5 seconds with headroom. The r2 N2 bound, a quarter second of `event_size`, dropped about a third of every batch at the default load. At the defaults that is 5MB a client and about 100MB at the 20-client cap, counted in PRD §8.6.2. A reload does not resize a connected client's queue (review N8). An event larger than the byte bound is still let into an empty queue.
- **Counts update under the cap.** The screenshot refresh showed "0 matched/s" beside a streaming list: under the cap a status came only on subscribe. A status now comes each second while events match, and once more when they stop; per-second counts are rounded, so one match in the window is not 0.
- **Queue drops are estimated from their own batch (review S4).** Drops seen during a batch are turned into matching drops when the batch ends, with that batch's share over at least 100 events (review T3); until then the status uses the batch's share so far over at least 100 events. The estimate is booked in the bucket where the batch began, so it leaves the window with the batch's matches even when the next tick settles the batch most of a second later (review R2).
- **`EventSize` once per event (review N7).** `Release` returns the size `Publish` computed, from a queue of sizes kept in step with the events. The size queue has one more slot than the events, for the event taken and not yet released, and a full size queue drops like a full event queue, so `Publish` never blocks under the subscription's lock (review R1). A subscription without a byte bound has none.
- **`live_tail.byte_cap` refuses values under 16KiB**, so a frame of an event cut at the default 4KiB body limit always fits.

## PR 3: measurements and budgets

- **Where the runs ran (the user's decisions).** The user chose existing servers and no new cost. The `logpond-4kb-a/-b` pair the plan named no longer exists: `deploy/soak/terraform.tfvars` was scaled down to the 1KB and 32KB droplets until #193 needs the full set, and only `logpond-32kb-a` kept its 500GiB volume. So all three sizes ran on `logpond-32kb-a` in turn, with `logpond-32kb-b` (no volume) as the client host for loadgen and querybench. 4KB ran with ingest at 1,000/s beside the queries, as done-when 4 asks. 8KB and 32KB ran queries only (planned as 8 sealed hours and 12 ten-minute segments; 7 hours and 10 segments fitted, below), with no ingest, because the droplet carries neither at 1,000/s (§8.6.4 needs 4 and 16 cores); this departs from done-when 4 and the user accepted it (review r2 N4). Every 24h figure is extrapolated from the hours measured with §8.6.2's per-row model and labelled estimated (D4).
- **querybench** gains `-end`, so the 1h and 24h ranges end at prebuilt data, `-only`, the mean response size of every case (`bytes=`), and #142's cases: `query_1h_page_bytes` and `query_1h_page_bytes_full` (a 100-row `/api/query` page at the default `query.result_body_limit` and at `body_limit: 0`), `ui_query_1h_page` (the Search view's `/ui/query`), `query_1h_term` (a free-text term, recorded with no target, D10), and the event fetch: `event_fetch` (ids from the last hour's page, D12's 500ms p95), `event_fetch_open` (the open hour's time ids) and `event_fetch_ties` (ids of events that share one timestamp, from `-ties-at`; `-save-ids` keeps them so the same time ids can be fetched again after their segment seals, from `-ties-ids`).
- **M3, sealed reads on generated fixtures (local).** measure173's `32kb` part gains `page_api`, `page_ui` and `event_fetch`, and `LP173_MEASURE=fixtures` runs them with `search_all` over folders built elsewhere. On this machine (10 cores, the pool Logpond derives for the size), against the tree before PR 1 (6c41a33) on the same fixtures, the existing cases of the `32kb` part were within 3% of their peak memory and most within 7% of their time; the shortest varied more (32KB message `facet_request_id` 0.18s against 0.22s, 22% slower, and 8KB `search_attr` 0.06s against 0.07s). A page of 50 rows:

  | Fixture | `search_all` (whole rows, as before PR 1) | `page_api` | `page_ui` | Event fetch p50 / p95 (first) |
  | --- | --- | --- | --- | --- |
  | 8KB, 12 row groups | 0.06s | 0.07s | 0.04s | 44 / 45ms (73ms) |
  | 32KB message, 12 row groups | 0.19s, 245MiB | 0.18s, 238MiB | 0.10s, 172MiB | 154 / 184ms (158ms) |
  | 32KB attributes, 12 row groups | 0.21s, 247MiB | 0.18s, 242MiB | 0.02s, 61MiB | 154 / 173ms (167ms) |
  | 8KB, 1,755 groups (today's full 8KB hour, #304) | 0.24s | 0.17s | 0.17s | 41 / 47ms |
  | 8KB, 7,143 groups (#141's threaded hour) | 1.29s | 0.72s | 0.72s | 171 / 210ms |
  | 8KB, 14,286 groups | 2.44s, 355MiB | 1.58s | 1.52s | 441 / 480ms |
  | 1KB, 880 groups | 0.18s | 0.10s | 0.10s | 23 / 23ms |

  The Search view's page carries 204,800 bytes of bodies for 50 rows (4KiB of message each) and the API's 410,550 (message and raw), against whole 8KB and 32KB rows before. With 32KB of attributes the Search view's page reads no body at all (300 bytes of message), and the API's carries 1.8MB of cut attributes. A one-row fetch by place still visits every row group: the fetch grows with the group count, 41ms at 1,755 groups to 441ms at 14,286, within D12's 500ms there but with little margin. #305's row-group skipping is what would take it further.
- **M4, live tail (local).** `internal/ws/measure142_test.go` (build tag `measure142`) publishes a second's batch of 1,000 events of each size to 1 or 20 clients with a free-text filter (`needle142`, near the end of 1 message in 8) or a field filter (`service:api`, 1 in 8), at the default caps, for 30 seconds after 5 of warm-up, on this machine. The same harness ran on the tree before PR 2 (bb2dfb2), with that tree's 256-event queue.

  | Case | Frames/s per client, after / before | CPU cores, after / before | Peak RSS, after / before | Delay p50 / p95, after |
  | --- | --- | --- | --- | --- |
  | 4KB, 1 client, text | 99.5 / 32.0 | 0.04 / 0.02 | 41 / 39MiB | 24 / 37ms |
  | 4KB, 20 clients, text | 99.4 / 32.0 | 0.47 / 0.16 | 77 / 62MiB | 63 / 99ms |
  | 4KB, 20 clients, field | 99.2 / 33.0 | 0.22 / 0.08 | 71 / 56MiB | 35 / 48ms |
  | 8KB, 20 clients, text | 99.4 / 32.0 | 0.76 / 0.27 | 117 / 93MiB | 84 / 113ms |
  | 32KB, 1 client, text | 99.4 / 32.0 | 0.13 / 0.05 | 145 / 147MiB | 72 / 118ms |
  | 32KB, 20 clients, text | 99.7 / 32.0 | 2.40 / 0.86 | 210 / 220MiB | 227 / 343ms |
  | 32KB, 20 clients, field | 99.2 / 33.0 | 0.30 / 0.22 | 203 / 192MiB | 44 / 63ms |

  Before PR 2 the 256-event queue dropped about three quarters of each batch before the filter, so a client got only the batch's first quarter: every frame came from its first three tenths. After it the queue holds the batch, each client gets about 100 frames a second (the rate cap), and every tenth of the batch is within 6.5-9.7% of the mean with one client and 4.6-5.4% with 20; most of that is the filter matching 13 or 12 events in alternate tenths. The CPU rises because every event now reaches the filter: per event filtered, the free-text match takes about 120µs at 32KB against about 170µs before. A free-text filter at 32KB for 20 clients takes 2.4 cores, more than a 2-CPU host has; the field filter takes 0.3. Delay stays far under §8.1's 2s, before the flusher's up to one second. CPU counts the bench's clients, which only read and decode about 100 frames a second each.

  #315's two cases ran too: a word (`needle`, which matches the same events as `needle142`) and a quoted non-ASCII term (`"café"`, which matches nothing, so every body is read to its end). With 20 clients the word took 0.41 cores at 4KB, 0.67 at 8KB and 2.45 at 32KB (0.15, 0.24 and 0.81 before), with a 905ms delay p95 at 32KB on this 10-core machine. The non-ASCII term took 0.88 cores at 4KB, 1.77 at 8KB and 2.53 at 32KB (0.10, 0.20 and 0.72 before, over a quarter of the events): about 126µs an event at 32KB against about 140µs before.
- **4KB run caveats.** Ingest paused from 22:56 to 23:45 UTC on 16 December: the script that was to restart loadgen when the first 3-hour run ended waited on `pgrep -f` with loadgen's command line, which also matched the ssh session that had started it and was still running the open-hour cases, so it held off until that session ended. The open-hour cases and the ties lookup by time that ran in that window, and the open-hour 1h cases whose window overlapped hour 21 while it was still sealing (it sealed at 22:25), are not representative: they were rerun with ingest at 1,000/s on a window whose previous hour had already sealed, and the figures below come from the reruns. Later continuations wait on the exact PID of the running loadgen.
- **4KB on `logpond-32kb-a`, with ingest.** The container had 2 CPUs and 3GB, with `expected_load` at 4KB and 1,000/s. Seven hours (08:00-15:00 on 16 December, 3.6M rows and 16.7GB sealed each) were prebuilt with `soakseg`, then loadgen sent 1,000 events/s from `logpond-32kb-b` while querybench ran. Each live hour of 3.6M rows took 1,336-1,937s to seal, from a minute past the hour to :23-:33, so only about half of each hour is free of a seal. The figures are p95 with ingest on, over 20 iterations for 1h and 5 for 24h, except the open hour's `query_1h_core_with_histogram`, pages and event fetches, which ran 10 iterations in the clean batch (03:31-03:48). Cases that were found at the time to overlap a seal were rerun with no seal running. Others, marked †, probably overlapped one too and were not rerun before the 4KB data was deleted: the open hour's cases after `query_1h_attribute` in the 02:24-03:21 run, which ran after hour 02's seal began at about 03:01, and seven 24h cases from the 01:16-01:48 run, whose `query_24h_core` took 134s p95 against 19.4s when rerun (hour 00 sealed from 01:01 to 01:33): the two histograms and `query_24h_attr_range` ran while that seal ran or as it ended, and `query_24h_attr_string`, `query_count_24h_attr` and both `query_24h_core_with_histogram` cases ran after it, in the same disturbed run. The open hour's `query_1h_attribute` keeps its figures, though its last iterations may have overlapped the start of hour 02's seal. They get no budget and need a clean rerun. The 24h cases cover the seven sealed hours, and their estimates scale by 24/7 (§8.6.2's per-row bound, D4).

  | Case | Target | Sealed hour | Open hour |
  | --- | --- | --- | --- |
  | `query_1h_core` | 500ms | 3.18s | 53.9s |
  | `query_1h_attribute` | 2.5s | 14.2s | 81.9s |
  | `query_count_1h` | 100ms | 249ms | 471ms † |
  | `search_suggest_field` | 100ms | 1.2ms | 6.6ms † |
  | `search_suggest_value` | 100ms | 1.22s | 3.22s † |
  | `parse_query` | 5ms | 1.4ms | 1.5ms † |
  | `histogram_1h` | 500ms | 6.8ms | 441ms † |
  | `query_1h_attr_eq` | 2.5s | 2.55s | 8.18s † |
  | `search_suggest_attr_value` | 100ms | 6.48s | 14.4s † |
  | `query_1h_core_with_histogram` | 500ms | 4.33s | 69.6s |
  | `query_1h_page_bytes` / `_full` | 500ms | 4.49s / 4.01s | 3.20s / 3.15s |
  | `ui_query_1h_page` | 500ms | 3.30s (154KB, against the API's 830KB) | 2.85s |
  | `query_1h_term` | none | timed out at 120s, 20 of 20 | not rerun (17 of 20 timed out at 120s in the run in the ingest gap) |
  | `event_fetch` | 500ms (D12) | 699ms | 83.4ms (`event_fetch_open` 76.5ms) |

  The open hour's core and attribute cases stay at 50-80s with no seal running, so their cost is the open segment's scan. The fetch of 50 events that share one timestamp, by their time ids after their hour sealed, took 762-938ms p95 over three runs: 762ms in the ingest gap, 938ms during hour 02's seal and 870ms with ingest and no seal. A fetch by place on a sealed 4KB hour misses D12, 573-713ms over three runs and 699ms in the one with no seal: it visits every row group, as M3 showed. querybench's `event_fetch` takes its ids from a 50-row page but fetches `ids[i % 50]`, so 20 iterations fetch the first 20 of them, one at a time.

  | 24h case | Target | Measured, 7 hours | Estimated, 24 hours |
  | --- | --- | --- | --- |
  | `query_24h_core` | 2s | 19.4s | up to 66.5s |
  | `histogram_24h` / `_all` | 2s | 7.2ms / 2.6ms † | up to 24.5ms / 9.0ms |
  | `query_24h_attr_eq` | 10s | 34.4s | up to 118s |
  | `query_24h_attr_range` | 10s | 87.8s † | up to 301s |
  | `query_24h_attr_string` | 10s | 44.8s † | up to 153s |
  | `query_count_24h_attr` | 500ms | 77.5s † | up to 266s |
  | `query_24h_core_with_histogram` | 2s | 16.6s † | up to 56.9s |
  | `query_24h_core_with_histogram_all` | 2s | 12.2s † | up to 41.7s |

  Ingest got 2,519 backpressure `429`s over the 4KB run, all while the open hour's heavy queries ran: 1,358 in the first loadgen run (about 22:41-22:53), 316 in the second (02:41-02:46) and 845 in the third (02:46-02:55 and 03:35-03:45). The p99 over each run was 103ms, 64.8ms and 57.7ms. Seals were single-threaded throughout, which is still the default after #320 (#141 ships seal threads as opt-in only), so these figures stay representative.
- **8KB on `logpond-32kb-a`, queries only.** The container had 4 CPUs and 6GB, with `expected_load` at 8KB and 1,000/s and no ingest. The plan was eight sealed hours, but seven ran. A prebuilt 8KB hour of 3.6M rows is a 59GB active file and seals to 34.4GB. With seven sealed hours on the volume, the eighth's seal was held back by the free-disk check (§8.3): it needed 208GB, about three times the active file plus the reserve, and 200GB was free. So that hour was dropped and the 24h estimates scale by 24/7, as at 4KB. Hours were built and sealed one at a time; building the next one while the last sealed would not have fitted. With no load, each hour sealed in 1,933-2,359s on one thread, over §8.6.2's 30-minute budget; the model gives 2,016s at `s_b` 0.07ms. Figures are p95 over 20 iterations for 1h (hour 14:00-15:00) and 5 for 24h.

  | Case | Target | 8KB, sealed hour |
  | --- | --- | --- |
  | `query_1h_core` | 500ms | 1.44s |
  | `query_1h_attribute` | 2.5s | 5.9s |
  | `query_count_1h` | 100ms | 158ms |
  | `search_suggest_field` | 100ms | 1.1ms |
  | `search_suggest_value` | 100ms | 634ms |
  | `parse_query` | 5ms | 1.0ms |
  | `histogram_1h` | 500ms | 3.5ms |
  | `query_1h_attr_eq` | 2.5s | 1.2s |
  | `search_suggest_attr_value` | 100ms | 2.0s |
  | `query_1h_core_with_histogram` | 500ms | 1.57s |
  | `query_1h_page_bytes` / `_full` | 500ms | 1.42s (851KB) / 1.52s (1.65MB) |
  | `ui_query_1h_page` | 500ms | 1.23s (158KB) |
  | `query_1h_term` | none | 7m39s (3 iterations, 900s timeout) |
  | `event_fetch` | 500ms (D12) | 347ms |

  | 24h case | Target | Measured, 7 hours | Estimated, 24 hours |
  | --- | --- | --- | --- |
  | `query_24h_core` | 2s | 7.9s | up to 27s |
  | `histogram_24h` / `_all` | 2s | 4.1ms / 2.0ms | up to 14ms / 7ms |
  | `query_24h_attr_eq` | 10s | 7.5s | up to 26s |
  | `query_24h_attr_range` | 10s | 7.8s | up to 27s |
  | `query_24h_attr_string` | 10s | 7.7s | up to 26s |
  | `query_count_24h_attr` | 500ms | 18.5s | up to 63s |
  | `query_24h_core_with_histogram` | 2s | 10.8s | up to 37s |
  | `query_24h_core_with_histogram_all` | 2s | 7.6s | up to 26s |

  These figures have no ingest and twice the 4KB run's CPUs, so they are not comparable with the 4KB figures above: the 4KB sealed-hour cases ran beside ingest at 1,000/s and its seals, on 2 CPUs.
- **32KB on `logpond-32kb-a`, queries only.** The container had 4 CPUs and 6GB, with `expected_load` at 32KB and 1,000/s, `segment_window: 10m` and no ingest. The plan was twelve 10-minute segments, but ten ran (08:00-09:40 on 16 December). A prebuilt segment of 600,000 rows is a 39.5GB active file and seals to 23.5GB. Beside ten sealed segments, the eleventh's seal was held back by the free-disk check: it needed 224GB plus a 7.5GB reserve, and 226GB was free. So that segment was dropped. Segments were built and sealed one at a time; with no load each sealed in 1,755-2,492s on one thread (#138: 1,864s). The 1h cases ran on 08:40-09:40, six sealed segments, with p95 over 20 iterations. The 24h cases ran over the 100 minutes built, with 5 iterations, and their estimates scale by 14.4 (24 hours over 100 minutes), a thinner base than at 4KB and 8KB.

  | Case | Target | 32KB, sealed hour |
  | --- | --- | --- |
  | `query_1h_core` | 500ms | 3.8s |
  | `query_1h_attribute` | 2.5s | 9.8s |
  | `query_count_1h` | 100ms | 115ms |
  | `search_suggest_field` | 100ms | 3.0ms |
  | `search_suggest_value` | 100ms | 948ms |
  | `parse_query` | 5ms | 6.8ms (p50 1.8ms) |
  | `histogram_1h` | 500ms | 9.4ms |
  | `query_1h_attr_eq` | 2.5s | 4.8s |
  | `search_suggest_attr_value` | 100ms | 6.6s |
  | `query_1h_core_with_histogram` | 500ms | 3.6s |
  | `query_1h_page_bytes` / `_full` | 500ms | 2.1s (851KB) / 2.1s (6.6MB) |
  | `ui_query_1h_page` | 500ms | 2.5s (158KB) |
  | `query_1h_term` | none | over 15 minutes: 3 of 3 timed out at 900s |
  | `event_fetch` | 500ms (D12) | 445ms (66KB a fetch, one 32KB event) |

  | 24h case | Target | Measured, 100 minutes | Estimated, 24 hours |
  | --- | --- | --- | --- |
  | `query_24h_core` | 2s | 5.0s | up to 72s |
  | `histogram_24h` / `_all` | 2s | 10ms / 8.4ms | up to 147ms / 121ms |
  | `query_24h_attr_eq` | 10s | 5.4s | up to 77s |
  | `query_24h_attr_range` | 10s | 3.3s | up to 48s |
  | `query_24h_attr_string` | 10s | 5.3s | up to 76s |
  | `query_count_24h_attr` | 500ms | 4.6s | up to 67s |
  | `query_24h_core_with_histogram` | 2s | 5.2s | up to 74s |
  | `query_24h_core_with_histogram_all` | 2s | 2.6s | up to 38s |

  With whole bodies, a 100-row API page is 6.6MB at 32KB, against 851KB at the default body limit, and both take about the same time: the cost is picking and reading the rows, not shipping them. The Search view's page is 154-158KB at every size.
- **Budgets (D9).** PRD §8.6.4's new table gives each case's measured p95 at 4KB, 8KB and 32KB, with the 24h figures estimated. Where §8.1's target is met, the budget is the target. Where it is missed, the budget is the measured or estimated p95 plus 25%. The user accepted the 8KB and 32KB budgets and kept the 4KB ones as proposed, not accepted, until #347's clean rerun. §8.1's two query rows point at the table. The live tail bench ran before #328 (each free-text word matched on its own) and #335 (a byte scan for non-ASCII terms), so its word and non-ASCII cases measure the matcher as it was.
- **querybench times to the last byte.** Each request is now timed until its body has been read, where before it stopped at the response headers, so every case includes reading its response. That makes these figures a little higher than #116's and #129's for the same work.
