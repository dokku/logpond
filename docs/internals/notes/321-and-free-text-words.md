# #321 fix: match each free-text word on its own

## Free text is a list of terms, and `search` stays a string

The PRD said top-level free-text terms were "joined with spaces" into one `search` string, and both the SQL and the live tail searched that string as one needle. Each word or quoted phrase is now its own term, AND-ed, as in Datadog and Kibana. `search` stays a string (in the request, the parse output and saved queries), and it now has a syntax: words, `"..."` phrases with the `\"` and `\\` escapes, and in words the `\*`, `\?` and `\\` escapes. The parser writes the top-level terms back in that syntax one space apart (`query.FormatSearchTerm`), and every place that joined `q`'s terms to a request's `search` (query, count, histogram, export, live tail, alerts) uses `query.JoinSearch`, which re-renders both sides term by term so an unclosed quote on one side can't take in the other. In raw `search`, `OR`, `AND`, `NOT`, a leading `-` and `field:value` are plain words, and a backslash that isn't an escape is literal, since raw `search` never failed before.

## A `search` leaf for free text under `OR` and `NOT`

A word or phrase under `OR` or `NOT` used to become a `message contains` leaf, which didn't read `raw` and couldn't hold a wildcard. It is now a `search` leaf, `{"op":"search","value":"..."}` with no `field`, matched against `message` and `raw` like a top-level term. A `search` leaf with no terms (`*`, `""`) is true. The op is accepted in `filter`, `filters`, saved trees, live tail, the audit log, `logpond read` and the Advanced editor, which gains a "free text" operator that takes one word or one quoted phrase.

## Wildcards in free-text words

The PRD had nothing on wildcards in free text, and a bare `*` or `?` in a free-text word was literal. They are now wildcards (decided with the user): `?` is one non-whitespace character, `*` a run of them, `**` any run, as in Datadog. Stars at either end are dropped, since terms match anywhere. A quoted phrase stays literal. Datadog's escaped space (`waiting\ un*`) is out of scope.

## SQL form: a class regexp, then `contains(LOWER)` past the limits

Every free-text term compiles to `(regexp_matches(message, ?) OR regexp_matches(raw, ?))` with no `LOWER`, where each rune of the term is spelled as the class of every rune with the same `unicode.ToLower` (`i` is `[iIİ]`, `k` is `[kK\x{212A}]`). This matches what the live tail does by construction and costs less than the old `contains(LOWER(col), ?)` for one term (0.36s against 0.85s over 20,000 rows of 32KB on one thread, 0.12s against 0.29s on four), and 8 terms cost 1.88s on one thread.

RE2 in DuckDB falls off a cliff on long patterns (its DFA runs out of memory and falls back to the NFA): on 32KB events a plain term of 768 `ω` (an 18KB pattern) took 5,000 ns a byte, against 11 ns at 512 (12KB). A wildcard word of 576 `?` (about 10KB of pattern) took 8,800 ns a byte, and 256 `ω?` pairs (512 positions, about 10.7KB) took 710 ns, both at or under the 512-1,024 position cap the review proposed. So the limits are two, both measured: a term uses the class regexp while it has at most 1,024 pattern positions and its pattern is at most 6KiB. A plain term past either limit goes back to `contains(LOWER(col), ?)` (about 2-9 ns a byte for terms of 256 bytes to 3KB, as before), and agreement with the live tail there rests on the all-code-point test of DuckDB's `LOWER` against Go's. A wildcard word past either limit is refused where a new search comes in: a syntax error in the search bar and `POST /api/parse-query` ("quote it to search for it literally"), and a 400 `invalid_query_syntax` for a raw `search` or a `search` leaf in an API request body, a live tail subscription (4002) or a new saved query (`query.ValidateSearches`). The executor checks only that a search is valid UTF-8, and alerts parse their saved `q` with `parser.ParseStored`, so a query saved before the limits keeps running, and its over-limit word matches as its literal text on both paths, as it did before #321 made it a wildcard.

Case is compared with Unicode's simple case mapping, one rune to one rune, on both paths: `strasse` doesn't find `straße`. The parity is locked by the all-code-point tests: DuckDB `LOWER(chr(cp))` against `unicode.ToLower`, the non-space class against `unicode.IsSpace`, and every rune's class against the runes Go lowers to it.

## Live tail: multi-word Shift-And

Plain terms keep #318's matchers. A wildcard term runs a Shift-And automaton over up to 16 words of 64 positions (the 1,024-position cap), in fixed-size arrays, so it is linear and allocates nothing. A term whose longest literal run is 2 bytes or more checks that run first with #318's matcher and runs the automaton only on a hit. A subscription prepares its search leaves once and still reads the promoted fields of each event.

## Startup warning and catalog v11

Saved queries and alerts can change meaning. Migration v11 adds `free_text_check`, a one-row marker. On the first start with it, Logpond logs one warning per saved query whose free text may now match differently (`parser.FreeTextChanges`: several terms, a padded lone phrase, a nested term, a wildcard or a word of only stars, raw `search` syntax, or a query that no longer parses), then a total, then writes the marker. Queries are not rewritten. A failure to read the saved queries or write the marker is logged and startup goes on; the next start checks again.

## Audit log

The audit log's free text uses the same terms. Every term, plain or wildcard, goes through a `logpond_term` SQLite function with the live tail's matcher, so it folds case as the log search does; the audit log's `LIKE` used to fold ASCII only. Field filters in the audit log keep `LIKE`.

## Measurements

On the seeded 1KB data dir (618,000 events in the range searched), p50 of 11 runs, main against this branch:

| Query | `/api/query` | `/api/query/count` | `/api/query/histogram` |
|---|---|---|---|
| `deadline` | 0.53s, 0.39s | 0.46s, 0.26s | 0.28s, 0.16s |
| `context deadline` | 0.61s, 0.38s | 0.45s, 0.26s | 0.27s, 0.16s |
| `deadline context` (no match on main) | 0.67s, 0.38s | 0.46s, 0.26s | 0.27s, 0.16s |
| `job failed context deadline` | 0.51s, 0.39s | 0.39s, 0.27s | 0.23s, 0.17s |
| 8 words | 0.53s, 0.39s | 0.39s, 0.28s | 0.23s, 0.17s |
| `dead*ne` (literal on main) | 0.62s, 0.41s | 0.46s, 0.26s | 0.28s, 0.16s |
| `cont?xt dead*ne` | 0.68s, 0.39s | 0.45s, 0.26s | 0.27s, 0.17s |
| `level:error OR deadline` | 0.23s, 0.40s | 0.10s, 0.26s | 0.07s, 0.17s |
| `-deadline` | 0.98s, 2.04s | 0.001s, 0.014s | 0.065s, 0.17s |

Terms cost less than before, as the class regexp reads the text once without lowering it. A nested or negated term reads `raw` as well as `message` now, so `level:error OR deadline` and `-deadline` cost more: `-deadline`'s first page reads both columns of nearly every row, 2.0s against 1.0s. Most of that is #269's facet fallback: when a segment is over the facet statement's row bound, the search's predicate runs again in each facet statement, so the extra `raw` read is paid once per facet. With `facets: ["level"]`, `-deadline` takes 0.21s against main's 0.27s. Evaluating the predicate once per segment in that fallback is a follow-up outside #321.

Live tail, `BenchmarkSearchTerms` (Apple M1 Pro), a byte of event with one term: 0.11ns ASCII, 1.2ns for a wildcard word, 8.3ns non-ASCII; each term adds about the same again; 0 allocations. At the limits (`TestWildcardTimeBound`, 1,024 positions, adversarial text) the automaton takes about 40ns a byte, and 17-26ns a byte at the 6KiB pattern limit. DuckDB at the limits, 16 rows of 32KB: 7-9ns a byte for plain terms, 21-34ns for wildcard words, against 700-15,000ns a byte past the cliff.
