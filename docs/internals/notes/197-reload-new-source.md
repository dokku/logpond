# #197 fix: check that a reload picks up a new source

PRD §7.11.2 and docs/configuration.md mark `sources` reloadable, and #196's notes widened the ticket to changed extraction rules. A reload listed `sources` in `changed_fields` but applied only the token map: `run()` built the extractors once, `api.Server` kept them in a plain map, and `reload` pushed only `buildTokenMap(next)`. A new source answered `404 unknown_source`, changed `extract` rules were ignored, and a removed source kept its extractor while losing its tokens, so it accepted requests without a token until a restart. The user chose to fix that here with a release-notes line, without a security advisory.

## The fix

- `api.Server` holds one `sourceSet` (extractors and tokens) behind an atomic pointer, swapped whole by `SetSources`. `handleIngest` loads it once per request, so a request never pairs one config's extractor with another config's tokens; `TestSetSources_NoTokenlessWindow` swaps between a set where `s` needs a token and a set without `s`, and fails on any 202 (run it with `-race`; a handler that loads the set twice fails it at once). `SetIngestTokens` and the auth checker's own token map are gone. A source with no tokens is still open (PRD §7.1.5), including one whose tokens are removed by a reload.
- `reload` rebuilds every extractor (they hold no state) before the dry-run return and applies them with the tokens through `sourceSink`, after the facets load, so a failed reload applies no sources. It logs `sources reloaded` with the added, removed and changed source names, matched by name so a reorder logs nothing; tokens are never logged.
- A request in progress finishes with the set it loaded, and events already in the ring buffer are written; requests that start after the reload use the new set.

## SIGHUP

- `signal.Notify` for SIGHUP now runs at the top of `run()` (`notifySIGHUP`). Before, it ran after the catalog, storage and router were set up, so a SIGHUP during startup took the default action and ended the process; now it is queued and handled when the loop starts. The loop (`watchSIGHUP`) is started after every reload sink is wired, so a queued SIGHUP never commits a config to `r.current` that a sink missed.
- Only `run()`'s deferred `signal.Stop` stops delivery; the loop does not. After the run context ends, a SIGHUP lands in the channel's buffer and is dropped, so one sent during shutdown (while the buffer drains and, after #166, the journal is written) no longer ends the process.
- `TestWatchSIGHUP_ReloadsSources` sends a real SIGHUP to the test process (`os.Getpid()`, unix only) after registering, and polls ingest until the new source answers 202.

## The #172 observation

#172 saw a reload whose response did not list `sources`. On main a change to the file's sources is listed, so that process did not see a changed file: `LOGPOND_SOURCES_JSON` set (it replaces the file's sources, and a process's environment cannot change), or a single-file bind mount whose file an editor replaced. Neither was confirmed. The troubleshooting entry gives both as general checks. Even with the file seen, the new source would have stayed 404.

## Not changed

A `LOGPOND_INGEST_TOKEN__<name>` env var for a source not in the config makes a source with no extraction rules, so removing a source from the file does not remove it while its env token is set. That is #237.
