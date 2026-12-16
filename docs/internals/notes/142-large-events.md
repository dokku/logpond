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
- **Payload budget.** The new styles brought the gzipped `/static/` payload to 73,109 bytes with the CI toolchain (Go 1.26.3), past main's 72,698, so `payloadBudget` went from 71 to 72 KiB. Go 1.27's `compress/flate` packs the same files about 2KB larger, so the test fails on main too when run with a newer local Go.

## Pending

- **PR 3 measurements (review r2 N4).** Measuring 8KB and 32KB with no ingest beside the queries, as the plan proposes for the droplets as they are, departs from done-when 4, which asks for latency at 1,000 events/s. The lead is taking it to the user with the full-scale costs before PR 3.
