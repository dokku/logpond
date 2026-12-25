# #160 Manage ingest tokens from the UI and API

**Design C, per the user's pick.** The Sources tab follows variant C of the design canvas: a list of sources on the left (status line, conflict count, a "Not in config" group) and the selected source on the right (the Require a token bar, Tokens, From config, Revoked). The create form is a flyout from the right edge that turns into the show-once state after a 2xx. Additions beyond the canvas are the locked switch's second line ("Stays on / Turns off if the config tokens are removed") with its flip button, the confirms on both switch directions, the zero-token warning when turning the switch on, the cross-source wording ("This secret also works on `<b>` through its config.") and the flyout line about Require a token staying on.

**Writes are browser-only, per the user's decision.** As with #157's API token creation, the six ingest-token writes (API and UI) are in `browserOnly` (rule 9a), so an admin API token can list sources but gets `403 session_required` on a write. Automation keeps using `sources[].ingest_tokens` and `LOGPOND_INGEST_TOKEN__<source>`. With sign-in off, 9a doesn't apply and the tab works fully (Q9).

**Hash lookup instead of constant-time compare.** PRD §7.1.5 compared the offered token with `crypto/subtle.ConstantTimeCompare` against each configured token. Now every token of a source, config and UI alike, is looked up by its sha256 in a map, as API tokens are. The timing of a map lookup on a hash reveals nothing usable about the secret, and the cost is flat in the number of tokens: `BenchmarkIngestAuthCheck` on an M1 Pro measured about 186ns a request with 1, 10 and 100 tokens, and 38-48ns per request across 8 goroutines on one hot token. §7.1.5 says so.

**Failure log fingerprint.** The `ingest auth rejected` log used the offered token's first 6 characters, which is `lpk_li` for every generated token. It now logs `#` and the first 8 hex characters of the token's sha256, the same fingerprint the From config table shows, so a failure can be matched to a row.

**Config origins on exported `yaml:"-"` fields.** The plan put the env and file token lists on unexported `Config` fields. The config walkers (`redactCopy`, the secret tag check) refuse unexported fields on purpose, so they are exported with `yaml:"-" json:"-"`, as `TrustedProxiesExplicit` is: `IngestTokenEnv` and `IngestTokenFile` (tagged `secret:"true"`, so a redacted copy blanks them) and `SourcesFromJSON`. `yaml:"-"` keeps them out of the file, the env walk and the reload diff.

**Last used.** Each match touches an in-memory entry at most once a second (`Usage.Touch`). Two goroutines can race so the stored second steps back by one until the next request; last used is shown to the minute, so a comment accepts that rather than a CAS loop. The writer flushes dirty entries once a minute in two batched transactions; a failed batch is marked dirty again. Config and env tokens are stored by (source, fingerprint), so two config tokens on one source with the same 8-character fingerprint would share a row: about a 1 in 4 billion chance per pair, accepted. Entries are keyed by (source, hash), so a secret valid on two sources has two last-used times.

**Shutdown flush.** The final flush is a `defer` registered right after the registry loads, so it runs after `httpServer.Shutdown` and `wg.Wait`, and before the deferred `cat.Close`, on every return path, with a 2s timeout. Defers registered later (the segment manager and the like) run before it, so a stop takes Shutdown (up to 5s), those closes and up to 2s more. If a container's stop grace runs out first, the last minute's last-used times are lost, as with a hard kill.

**Purge.** Revoked tokens are deleted 7 days after revoking, at most once an hour, each with an `ingest_token.delete` audit entry by `system`. The audit recorder is built after the registry loads, so main passes it in with `SetAudit` before `Run` starts. Usage rows of config tokens that are gone from the config and unused for 7 days are dropped at the same time.

**Auto-on recorded in the create entry.** Creating a UI token on a source whose config has tokens stores Require a token on, so removing the config tokens later doesn't open the source. That goes in the `ingest_token.create` entry's one `SetChange` call (`before: {require_token: false}`, `after` with `require_token: true`), since a second `SetChange` would overwrite the first.

**Audit entries.** The API and the tab name each write's action before the write, so a refused write is recorded under `ingest_token.*` or `source.update` and not under its route. A write that changes nothing (setting Require a token to the value it has, or renaming a token to its own label) answers as usual and records nothing.

**A failed auto-on fails the create.** If storing Require a token fails while creating a token on a source whose config has tokens, the new token is deleted again and the create answers 500. Keeping the token without the stored switch would let removing the config tokens later open the source. The delete runs on its own 2s context, since a canceled request is the likely reason the store failed; if it fails anyway, the token is revoked instead, so it shows under Revoked and the purge removes it rather than staying active with a secret nobody was given.

**Restore stops at 7 days.** The purge runs hourly, so a revoked token's row can outlive its 7 days by up to an hour. Restore refuses it from the 7-day mark (`404 not_found`), even while the row is still there, and the tab shows such a row as "deleting soon" with no Restore button.

**New error code `token_active`.** Deleting an active token of a configured source answers `409 token_active` ("revoke it first"). Reusing `bad_request` was the alternative; a distinct code lets clients tell it from a bad label.

**Revoke confirm on an open source.** The canvas wording "Senders using it will get 401" is only true when the source requires a token. On an open source the confirm says "Require a token is off, so senders without a token keep working." instead.

**Payload.** With `160-sources.css` and `160-sources.js` the gzipped `/static/` total is 78,080 bytes, under the unchanged 100 KiB `payloadBudget`.

**Downgrade.** A release before this one ignores the three new tables: UI tokens and the switch stop applying, and a source that relied on the switch accepts requests without a token. The release notes' Upgrading section says to put those sources' tokens in the config before downgrading.

**Follow-up: CSRF with sign-in off.** With sign-in off, every request is the anonymous admin, so the ingest-token writes have the same cross-site exposure as every other admin write with sign-in off. That is not new to this ticket; it is worth a ticket of its own.
