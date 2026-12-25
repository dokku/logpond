# #159 Edit source extraction rules from the UI

## Design

The Claude Design canvas offered three variants; variant A was picked (a Tokens / Extraction rules tab strip in the source's detail, a table to read and a form with a preview under it to edit), with all four extras: the per-path hit counts, the sample's JSON with keys to click, the version history with restore, and Copy as YAML.

Beyond the canvas: the "pasted: n of m" line in the form's sample column (the stored counts stay comparable with "before"), the note for a refreshed sample, and the phone layout of the form (each field's cells stack).

## Rules per field, and built-ins

The PRD had extraction rules only in the config. A source's rules are now decided per field: config, then a UI rule, then the built-in paths, then nothing. `config.Config.SourcesBuiltin` is set when neither the file nor `LOGPOND_SOURCES_JSON` defines sources, so the `default` source's paths are "built-in" and the UI can replace each one; with a `sources` key they are config and read-only. The loader probes the YAML for the key, since the struct can't tell a missing key from an empty list.

## Publishing a save

A save rebuilds that source's extractor and publishes through `ingesttoken.Registry.ApplyConfig` with the unchanged config, so `internal/ingesttoken` is not edited and ingest still loads one pointer per request. `cmd/logpond` tests this with real registries: token state, last-used times and the "no longer requires a token" log line are untouched by a save. The lock order is always extraction, then ingest tokens. The reload's `sourceSink` is now the extraction registry's `ApplyConfig`.

## `ExtractTrace`

The preview needs to know which path gave each field. `Extractor.ExtractTrace` shares one body with `Extract`, which passes a nil trace. The gate was no change in allocations: `BenchmarkExtract` is 41 allocs and 5392 B/op for a valid line and 43 allocs and 8592 B/op for an invalid one, before and after, and `BenchmarkRawCopy` 1 alloc and 1024 B/op. Timing, from an interleaved A/B of 10 rounds on an Apple M1 Pro (base and branch test binaries run in turn): `Extract` valid 6.96µs before and 7.01µs after, invalid 8.01µs and 7.94µs, and the new `BenchmarkIngestHandler159` (a 100-line batch through the ingest handler) 315.6µs and 316.8µs with 4,060 allocs both times, none of them a significant difference (p between 0.36 and 0.97). `BenchmarkIngestAuthCheck` is unchanged too (181-185ns, 1 alloc).

The plan said to move the four extractor tests' seed lines into shared slices. They were copied into `extract_trace_test.go` instead, so the existing tests stay as they were.

## The preview

The stored sample is an ordinary search through the query executor (`cmd/logpond/extract_sampler.go`), newest 20 in the last 24 hours and then 7 days, each raw line cut at 64KiB; a cut line is listed as too large. The sample is pinned (upper bound and window) for an edit session, so each keystroke's preview is one search over the same events; a pin from the client that is malformed, in the future or older than an hour is replaced, and a pin that says the source had no events is trusted for 60 seconds and runs no search.

Memory has two bounds. While the search runs, the executor selects up to 64KiB characters of each event's raw line, the same of its message, and its whole attributes JSON, so the bound is 20 events of that size, inside the executor's own limits as for any API search. The sampler keeps only the raw line, cut to 64KiB, and the timestamp from each result, so at most 20 x 64KiB outlives the call.

The sampler's windows are capped by `query.max_time_range` as read at startup. The key is reloadable, but the search routes also keep the startup value, so the sampler matches them. A stored search that fails is logged at warn with the source and the error; the filter holds only the source name, so nothing from a sample reaches the log.

An event is a miss when a field that has paths took its fallback. A field with no paths can't match, so it doesn't make an event a miss (the lead's call in review); otherwise every event of a source that leaves a field unset would be one, and the default "changed and misses first" order would fold nothing. The per-field counts still say how many events fall back.

The plan listed the original level value in the trace. `FieldTrace` doesn't carry it: the event's `logpond_level_original` attribute holds it and the preview doesn't show it.

Both extractors of a preview are built from specs, never the live pointer, with the same clock.

Pasted lines have no "before". `PreviewField` counts them apart (`PastedMatched`, `PastedTotal`) so the UI's counts compare stored events with stored events.

The preview routes are `POST`s that only read. `auth.adminReadPosts` gives the two of them read access under rule 5; a test keeps the map to admin routes that are not browser-only.

## The UI's forms

The plan had the form post repeated `paths.<field>` values. The form posts one `rules` value holding the edited fields as JSON instead, with `revision`: an emptied field and an untouched one stay distinct with no second list, and the same value serves the preview and the save. The UI's preview answers 200 with the validation errors inside the fragment's `data-result`, so the editor can put each under its input and keep the last good preview on screen.

## Stored rules that stop validating

A stored path that no longer parses (the grammar changed, or the row was edited by hand) is skipped at ingest, listed as `invalid` in the API and shown as an error chip. It doesn't stop the start or a reload. In the editor its input keeps the error until the field is edited, so a save of other fields can't go around it.

## The sample's JSON

The tree is cut at depth 6, at 200 object keys and array elements together, and at 200 characters a value, so the size of one event's tree is bounded whatever the event holds.

## Errors

Two new codes: `409 extract_stale` (the revision sent is not the current one) and `409 config_conflict` (the config sets a field of the save; nothing is saved). `config_conflict` is also the answer when a reload puts a source back in the config between the read and a delete of its stored rules.

## End-to-end tests

The plan had the e2e stack restart with a field moved into the config of the edited source. The stack instead gained an open source `apps` for the edit story, two saved versions on `default`, and a `host` rule on `public` that the second start's config takes over, which is the conflict the spec deletes. The `logpond-auth` stack's config sets all five fields of its only source, so no save can change rules there: the spec shows a session reaching the save (a save that changes nothing answers 200, a config field answers `409 config_conflict`), an API token refused with `403 session_required`, and the same token running the preview. A session save that changes rules is covered by the Go tests in `internal/api`.

## Migration number

The migration is v14 and the PRD section 13.35, after #158's v13 and 13.34. Until the rebase onto #158 the branch had it as v13, so a catalog opened by a branch build from before that must not be reused.

Deleting the rules of a source that left the config removes its history, so its revisions start again at 1 if it comes back.

## Payload

With this change the static payload is 82.4KB gzipped of the 100KiB budget.
