# #416 Return clear errors for filters of the wrong type

## Which values a field takes

The check is a step of its own (`internal/query/filter_check.go`), run by `Executor.checkRequest` before anything is compiled, by the live tail when it takes a subscription, by `POST /api/saved-queries` and by `logpond read`. The compiler and the live tail's matcher are unchanged, so what was accepted and still is compares as before.

A probe ran every operator with each JSON type on each kind of field, on a sealed segment, an open segment and the live tail's matcher, before and after: 2,052 combinations. 512 gave an answer in both and none of those answers changed. 45 were a `500` with DuckDB's error and are now a `400`. 3 matched nothing and are now a `400`. The rest were a `400` already; the ones that named only a Go type, or no field, now name the field.

| Field | Operators | Value | Before | After |
| --- | --- | --- | --- | --- |
| `service`, `level`, `message`, `host`, `source`, `raw` | `eq`, `neq`, `contains`, `starts_with` | text, number, boolean | compared as text | same |
| same | `gt`, `gte`, `lt`, `lte` | text | compared as text | same |
| same | `gt`, `gte`, `lt`, `lte` | number, boolean | 500; the live tail compared as text | 400; 4002 |
| `attributes.*`, promoted or not | `eq`, `neq`, `contains`, `starts_with` | text, number, boolean | lenient | same |
| same | `gt`, `gte`, `lt`, `lte` | text, number | lenient | same |
| same, not promoted, or promoted as `string` or `bool` | `gt`, `gte`, `lt`, `lte` | boolean | 500 | 400 |
| same, promoted as `number` | `gt`, `gte`, `lt`, `lte` | boolean | matched nothing | 400 |
| any but `timestamp` | `in`, `not_in` | a list of text, numbers, booleans, null | lenient | same |
| any | `in`, `not_in` | not a list, or an empty one | 400 | 400, names the field |
| any | `in`, `not_in` | a list holding an object or a list | 400 with a Go type; the live tail took it | 400, names the field and the place in the list; 4002 |
| any | every one with a value but `in` and `not_in` | null | 400 | 400, names the field |
| same | same | object, list | 400 with a Go type; the live tail took it | 400, names the field; 4002 |
| `timestamp` | all | | as #406 left it | same |

A boolean range on a promoted `number` is refused too, though it ran: it can match no event, and the answer would otherwise depend on whether an admin promoted the attribute.

The search bar reads `service:>5` as the number 5, so it is refused, with a message that shows the quoted form. Reading it as text would have changed what the parser returns for a tree that other fields need as a number.

The live tail doesn't refuse a text that is no time, or an operator that `timestamp` doesn't take, since it has no database to ask. That is as before.

## Limits

| What | Limit | Over it |
| --- | --- | --- |
| Conditions: comparisons, groups and free-text words, together | 1,000 | `400 filter_too_large` |
| Values of all lists together | 5,000 | `400 filter_too_large` |
| Regular expressions of all free-text terms together | 256KiB | `400 filter_too_large` |
| Nesting | 32, as before | `400 filter_too_deep` |
| Nested parentheses in `q` | 256 | `400 invalid_query_syntax` |
| Sort keys | 5, the number of sortable fields | `400 bad_request` |
| Requested facets | none; a repeated name is computed once, so the registered facets bound it | |
| Body of `/api/query`, its count and histogram, `/api/parse-query`, `/api/search-suggest` and the Search view's forms | 1MiB | `413 payload_too_large` |

They are fixed, as the depth and the `timestamp` limits are. No use was found that needs another value, and a setting would let one request hold up the others again.

- The issue measured a `level` list with a 1 second deadline: 10,000 values took 1.4s, 30,000 took 5.2s and 100,000 took 52s. DuckDB doesn't stop while it plans, so the limit has to hold a list under that second. 5,000 is half the smallest list that passed it.
- The most a person makes in the UI is a facet with every value checked. A facet shows at most 1,000 values (`cardinality_cap`), so one full facet is a fifth of the limit.
- A comparison is an expression of its own and costs DuckDB more than a value of a list does, so comparisons have a lower limit. Elasticsearch 7.17 has the same split: `indices.query.bool.max_clause_count` is 1,024 and `index.max_terms_count` is 65,536.
- A free-text term runs as a regular expression of up to 6KB, which DuckDB builds for `message` and again for the raw line without looking at a cancel. The review of the pull request ran 999 wildcard terms, about 3.8MB of expressions, for 24s, and 100 words of 800 letters, about 0.3MB, for 0.5 to 0.6s, so 256KiB stays under a second. A letter takes 4 bytes, so it holds about 65,000 letters of words, or 42 terms at the term's own cap. A long pasted text is far below it: 10KB of stack trace takes about 40KB as words, and a phrase over 1,024 characters runs as `contains` and builds no pattern. The terms of the search and of the search leaves are counted together. The histogram, the count, facets, exports, alerts and stored queries run the same check, and a `contains` filter on `message` or `raw` builds no regular expression. The live tail's matcher builds none either, but takes the same limit, so a filter means the same everywhere.
- Saved queries are capped at 64KiB and live tail frames at 32KiB already, so few of those can reach either limit. Loki caps a query's text at 128KiB. No limit was found on the Datadog pages read.
- A list of 5,000 values of 200 bytes fits in 1MiB. `GET /api/query/export` has its query in the URL, which Go caps at 1MB with the headers.

The parentheses limit is there because the parser recurses: a body of a few hundred thousand `(` overflowed the stack, which ends the process. Ones that change nothing make no group, so the depth limit never saw them. The filter tree's own decoder now stops at the depth limit too, rather than reading each level's JSON again first.

## Stored queries

A saved query that is now refused still loads, and so does an alert on it. Running it gives the error, and the alert shows it as its last check while the loop goes on with the others. A new saved query is refused for a value of the wrong type, a limit or a wildcard word too long to run. A syntax error, a node of the wrong shape, an unknown field, `q` next to a filter and a text that is no time are still stored, and fail when the query runs.

## Errors that are not the caller's

`query.PublicMessage` is what a caller is told of an executor error: a named error's own text, "the query ran out of time" or "the query was cancelled", or else a general sentence. Everything else that answered `500 internal_error` with `err.Error()` goes through `writeInternalError`, in the API and in the UI, which logs the error and answers a general sentence. `/healthz` says `catalog unreachable` without the cause. Codes did not change.

These still show the cause, to an admin, since it is what they are for: a job's `error` on `GET /api/jobs/:id`, each segment's `error` in `500 seal_failed`, the results of the archive's verify and probe, and a failed reload's config errors.

htmx puts only a successful answer on the page, so a refused search used to leave the previous results there without a word. `416-search-errors.js` shows the error in their place.

The Live Tail page ignored why the server closed its connection. It now shows the close reason of 4001, 4002 and 4004 in its banner. htmx-ws opens a new connection only after an abnormal close, so after a refused filter Start did nothing until the page was loaded again; Start now opens one.

## Times outside the years 0 to 9999

`9999-12-31T23:59:00-02:00` is a valid RFC 3339 time in the year 10000 in UTC, which `encoding/json` refuses to write, so the histogram answered `200` with an empty body. `query.JSONTime` writes such a time with an offset that brings it back into range. The histogram, the search cursor, the Load more token, the histogram's pin and the export link use it.

A histogram's buckets are still one bucket off for ranges before 1970, where DuckDB's and Go's integer division both round towards zero. That is a wrong answer from before this ticket, and it was left alone.

## Error codes

The lists in the API reference and the PRD were compared with the code both ways. `segment_not_found` and `too_many_clients` were listed and never sent as error codes; `too_many_clients` stays as the name of close code 4004. Added: `filter_too_large`, `segment_conflict`, `facet_set_conflict`, `archive_unsupported`, `verify_unsupported`, `jobs_unavailable`, `invalid_from`, `invalid_to`, `invalid_limit`, `invalid_offset` and `client_closed`.
