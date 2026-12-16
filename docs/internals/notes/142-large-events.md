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

- **The rate estimate follows the flusher's batches.** The flusher hands live tail each second's stored events at once, so the plan's estimate of ten times the current 100ms bucket would read a batch as ten times its rate, and a 200ms token burst would cut each batch's sample to its first fifth. The match rate is instead the larger of the last two seconds' average and the current batch's matches plus the events still queued times the share that matched, and both token buckets have a second's burst. A one-second window holds none or one batch depending on phase; two seconds always hold one or two, so rates a second are half the window's sums, and status counts are averaged over two seconds.
- **`paused_dropped`** is a new status field, the matches since the last pause, so the paused notice can count them while `events_dropped` keeps its meaning: every match not sent since the connection opened.
- **An unknown frame `type` closes with 4002**, like a filter that does not parse, rather than being ignored, so a client using a frame this server does not know finds out.
- **A pause before the first subscription applies to the stream it starts**, so the UI re-sends the subscription and then the pause on reconnect without a window of events in between.
- **Stop pauses the server.** There is still no unsubscribe frame; Stop sends a pause and Start sends the subscription and a resume.
- **The send queue default.** `SendQueueCapacity` no longer defaults to 256: 0 sizes the fan-out queue from `expected_load` (review r2 N2), events `max(256, events_per_second)` and bytes `max(2 × byte_cap, event_size × events_per_second / 4)`. An event larger than the byte bound is still let into an empty queue.
- **`live_tail.byte_cap` refuses values under 16KiB**, so a frame of an event cut at the default 4KiB body limit always fits.

## Pending

- **PR 3 measurements (review r2 N4).** Measuring 8KB and 32KB with no ingest beside the queries, as the plan proposes for the droplets as they are, departs from done-when 4, which asks for latency at 1,000 events/s. The lead is taking it to the user with the full-scale costs before PR 3.
