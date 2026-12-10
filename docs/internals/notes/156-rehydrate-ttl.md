# #156 Choose a time limit when rehydrating a segment

**Decisions made while planning.** These weren't product questions, so they were settled in the plan and reviewed there:

- The API changes a limit with `PATCH /api/rehydrated/{id}` rather than a separate extend endpoint. It takes exactly one of three bodies, `{"extend_days": N}`, `{"persistent": true}` and `{"persistent": false, "ttl_days": N}`; anything else is `400 bad_request`.
- `persistent: false` with `ttl_days` is accepted on a timed segment too, resetting its limit to N days from now, since "a limit from now" is well defined either way. Only the UI is barred from using it, so the UI can't time-limit a pinned segment.
- `extend_days` on a pinned segment is `409 segment_persistent` rather than silently un-pinning it.
- Every limit change is a compare-and-set on `evict_after` with up to three tries, so two Extends both apply; after three lost races the answer is `409 concurrent_update` (and a rehydrate job fails with that code).
- The audit actions are split per operation (`rehydrated.extend`, `rehydrated.pin`, `rehydrated.set_limit`) so the audit log's search can tell them apart. The PATCH handlers name the row `rehydrated.extend` with its target before reading the body, so an unparseable body still has an action and a target.
- `rehydration.ttl_days` of 0 or below keeps the old fallback to 7 days; only the user's "above 365" rule is a startup (and reload) error.
- A negative `ttl_days` on `POST /api/rehydrate` is now `400 invalid_ttl_days` instead of silently meaning the default, and `persistent: true` with `ttl_days` is `400 bad_request`.
- The UI rehydrate route (`POST /ui/admin/segments/{id}/rehydrate`) now answers `409` ("segment is already rehydrated; use Extend") unless the segment is archived with no local file, so a stale page or two admins can't shorten or un-pin a segment through it. The banner keeps the API's lengthen-only bump.
- Paths that remove a segment's file try the new per-segment lock (`internal/segmentlock`, held by a rehydrate job from its first read of the segment to its catalog write) rather than wait on it: a manual evict answers `409 segment_busy` ("segment is busy", since the evictor may be the holder) and re-reads the row once it has the lock, and the evictor and retention skip the segment until their next pass. Retention reports the skip in a new, additive `skipped` field on the action rather than as an `error`, since nothing failed; `ActionCounts` adds a `skipped` count only when non-zero, so a skipped delete counts under both `delete` and `skipped`. Retention also re-reads each row once it holds the lock and skips it (`"segment changed since planning"`) when its state or local file no longer matches the plan, so a rehydrate that finished between planning and acting isn't undone.
- `rehydration.Settle` removes the old sealed-path file of an "archived, local copy kept" segment after rehydrating it, instead of leaving an untracked file, unless a query is reading the segment.
- The UI routes keep the UI `DELETE`'s status convention (`404` missing, `409` wrong state, plain text); the API keeps its `404 not_found` for a segment that isn't rehydrated, matching the API `DELETE`.

**Job completion swapped a nested row (existing bug, fixed here).** The Segments tab's job indicator polls `GET /ui/admin/jobs/{id}` into the action cell, and on completion that handler rendered the whole segment row into the cell, leaving a `<tr>` inside a `<td>` with a duplicate `id`. It now sets `HX-Retarget: #segment-<id>` and `HX-Reswap: outerHTML` so the finished row replaces the old one. The e2e spec checks for exactly one `#segment-<id>` and no `tr tr`.

**Other fixes the ticket needed.** `rehydration.ttl_days` was documented as reloadable but was read once at startup; the API server, the UI server and the import watcher now read one reloadable value that the config reloader sets. The UI rehydrate and UI evict routes had no audit annotation (their rows were named after the route); they now record `rehydrate.start` and `rehydrated.delete`. The docs' "Make persistent" toggle never existed; Extend's Until removed choice is what pins a segment from the UI now.

**Divergences from the plan.**

- In rehydrate mode the plan had only the checked choice show its end date, while its accessibility section said each label carries its end date. Every day choice shows its end date in both modes, which satisfies both.
- "(default)" is added only to a configured default that isn't 1, 7 or 30 days, the "own option" from the user's answer; a default of 1, 7 or 30 is just the checked choice.
- The plan kept `503` in `POST /api/rehydrate`'s error line. The handler never answers 503 (an unavailable backend is `501 rehydrate_unsupported`), so the corrected line leaves it out.
- `IMPLEMENTATION-STATUS.md` has no per-ticket lines since Phase 17 (none of the recent tickets added one), so it is unchanged.
- The screenshot script gained an optional `cleanup` field on a shot, run after the capture or a failure, so `rehydrate-extend` can evict the two segments it rehydrates.
- The dialog's radios are rendered by the server from `rehydration.Presets`, and the client fills in their labels, dates and disabled state.
- With no dialog on the page, the banner's button starts the rehydrate with the default, as before.
- The rehydrate dialog's script and styles brought the gzipped `/static/` payload to 71,638 bytes, so `payloadBudget` went from 69 to 71 KiB.
