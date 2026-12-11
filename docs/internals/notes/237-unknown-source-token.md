# #237 fix: reject an ingest token for an unknown source

PRD §7.1.5 says `LOGPOND_INGEST_TOKEN__<source_name>` appends to the YAML list, and did not say what a name that matches no source does. `applyEnv` staged such a name as a source with the tokens and no extraction rules, with a comment saying `Validate` would complain, but `Validate` had no such check. The phantom failed only when its name broke the name pattern, so an uppercase suffix stopped startup with a misleading `sources[1].name: "DEFAULT" does not match ...`, and a valid lowercase name that was not configured made a source with no rules. After #197 it also kept a source removed from the file alive through a reload. This supersedes the last paragraph ("Not changed") of [197-reload-new-source.md](197-reload-new-source.md).

## Decisions (the user's)

- **Reject at load**, not warn. A variable naming no configured source is an error from `Load`, so startup fails and a reload, dry run or not, fails and applies nothing. Warning would have needed `Load` to return warnings, and the source would then answer `404 unknown_source`, breaking at ingest instead of at startup.
- **Exact suffix match.** Source names are lowercase-only. When the suffix matches a configured name only after lowercasing, the error adds `did you mean LOGPOND_INGEST_TOKEN__<lower>?`. Matching case-insensitively was not taken; it can be added later without breaking anyone.
- **No `_` to `-` mapping.** Names may hold both `_` and `-`, so the mapping is ambiguous.
- The PRD §7.1.5 "Token storage" paragraph now says the suffix must name a configured source.

## Implementation

- The check lives in `applyIngestTokenEnv`, called at the end of `applyEnv`, after `LOGPOND_SOURCES_JSON` replaces the sources, so tokens are checked against the sources Logpond runs with. It is not in `Validate`: `Validate` sees only the merged config and cannot tell an env token from a file token, and keeping the phantom for it would need an unexported field on `Config`, which `Reloadable`'s reflection diff walks. The cost is that this error comes back before any `Validate` error.
- Every unknown variable is reported in one error, sorted, with the configured source names. The error says `is in LOGPOND_SOURCES_JSON` when that env var supplies the sources. It never contains the variable's value, since it reaches the reload response and the audit log.
- An empty value for an unknown source is rejected too, and so is an empty suffix (`LOGPOND_INGEST_TOKEN__=...`), which used to be skipped silently.
- Removing a source from the file while its env token is set refuses the whole reload: the running sources, extractors and tokens stay, so the source is never left without rules or tokens. Unsetting the variable takes a restart, at which the edited file applies.
