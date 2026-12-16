# #315 perf: bound the CPU live tail filters use

Since #142's PR 2 (#314) every ingested event reaches each live tail client's filter. A free-text term searched each event's `message` and `raw` with a byte-at-a-time fold loop after an `isASCII` pass over the text, about 1.4ns a byte, so at 32KB, 1,000 events/s and 20 clients it took 2.2 cores. Its worst case was quadratic in the term's length.

## What was done

- **The design.** The issue suggested sharing match results across clients with the same filter, matching only a sample when a client is far over its cap, or limiting the number of free-text clients. #315 did none of these. It made the case-insensitive substring search itself cheap and bounded, and changed nothing else. Sharing helps only when filters are identical; the expensive case, 20 different narrow filters, is untouched. Sampling before the filter cannot help a narrow filter under the cap, which must see every event (#142's "a narrow filter under the cap loses nothing"), and it would turn the status counts into estimates of estimates. A limit refuses users, and the faster search meets the target without one. Answers are identical to before, so sampling, counts, queue drops and #142's S1-S4 and T1-T4 are untouched.
- **`containsFold`, ASCII term.** A scan over bytes finds candidates and verifies each one with a byte-wise fold:
  - `strings.IndexByte` on the term's rarest byte (by a fixed rank: punctuation, then digits, then uncommon letters, then `etaoinsrhl`, then space and JSON's `" : ,`), when that byte is not a letter. Once candidates come more than once per 64 bytes, it switches to the word scan.
  - The word scan: eight start positions at a time on two bytes of the term. The eight bytes are read by reslicing once and assembling them: one load on amd64 and arm64, and correct on big-endian. `unsafe` was prototyped and dropped (review r1 S1).
  - No `isASCII` pass over the text. The only non-ASCII runes whose `unicode.ToLower` is ASCII are U+0130 (İ, to `i`) and U+212A (Kelvin sign, to `k`); a test checks every rune. So a term with an `i` or `k` is matched rune by rune when the text holds either, and on any other text the byte scan is exact.
- **The fallback.** When the bytes compared in failed verifies pass `64 + p/4` (p the position), as `strings.Index` does, the rest of the text is searched with Knuth-Morris-Pratt over lowered runes, linear in text and term. Rabin-Karp was prototyped first and dropped. A polynomial hash mod 2^32 collides at every position on Thue-Morse terms, for any odd base, which made it as quadratic as the old loop (review r2 B1).
- **One KMP for every path.** The plan had KMP over lowered bytes for ASCII terms and over lowered runes for the rest. One KMP over lowered runes, with an ASCII fast path for decoding and lowering, serves both. It is exact for ASCII terms on any text, the İ/K case included, since it compares lowered runes, as `prefixFold` does.
- **Non-ASCII terms skip the old loop.** A non-ASCII term, or an `i`/`k` term on such a text, runs the KMP directly. It decodes and lowers each rune of the text once, where the old loop did so twice at every position, so non-ASCII terms got about 4 times faster as well. This is a by-product, not #316's fast path.
- **Field `contains` filters (per call).** `containsFold` keeps the term's lowered runes and KMP table in 64-entry arrays on the stack (review r3 S2). A term over 64 runes allocates them on every event it searches, and `query.MatchSearch`, which calls `containsFold`, does the same. Matching an ordinary event allocates nothing, which a test pins for terms up to 64 runes. Before preparing the term, `containsFold` turns down a term with more runes than the field has bytes, counting no further than that, since each term rune pairs with at least one field byte. Without that, a 16,000-rune term cost 235µs and 26 allocations on every 3-byte field, where the old loop took 41ns (PR review B1). With it, preparing the term costs at most about 4 times the field's length. Preparing `contains` terms once per filter leaf would remove the rest; it is left for when a profile shows it.
- **The free-text term (once per subscription).** It is prepared once, with `query.PrepareSearch`, and the plan's name `CompileSearch` was taken by the SQL compiler. `ws.subscription` holds it. A non-ASCII term's table is built then. An ASCII term's table is built the first time its byte scan gives up, behind a `sync.Once` in a separately allocated struct, read-only afterwards. `query.MatchSearch` is unchanged; it allocates nothing for terms up to 64 runes, as above.
- **No term-length cap.** With the fallback, a term's length adds only its preparation. Terms are limited only by coder/websocket's default 32KiB read limit, as before; a larger frame closes the connection.

## Measurements

All on an Apple M1 Pro (10 cores) with Go 1.26.3, CI's toolchain.

**Live tail bench.** #142's live tail bench (`internal/ws/measure142_test.go`, build tag `measure142`, from #142's PR 3 branch, not committed here) ran under the maker-check lock (`315-r1-main` for before, `315-after`). It runs 1,000 events/s in one batch a second at the default caps, for 30 seconds after 5 of warm-up, and counts the whole process's CPU, including the bench's clients. The `word` and `nonascii` cases are local additions to the case list; with them, the line reads:

```go
for _, f := range []struct{ name, q string }{{"text", "needle142"}, {"field", "service:api"}, {"word", "needle"}, {"nonascii", `"café"`}} {
```

`nonascii` must be quoted. Bare `café` does not parse (#317), so the server closes the subscription with 4002, and the child's readiness check (the fan-out's subscriber count) times out after 5s. A case that matches nothing still passes that check, since the fan-out subscription is made on subscribe.

| Case | Cores before | Cores after | p95 delay before / after |
| --- | --- | --- | --- |
| 32KB, 20 clients, `needle142` | 2.21 | 0.44 | 307 / 73ms |
| 32KB, 20 clients, `needle` (letters only) | 2.21 | 0.67 | 297 / 102ms |
| 32KB, 20 clients, `service:api` | 0.37 | 0.38 | 65 / 68ms |
| 32KB, 20 clients, `"café"` (matches nothing) | 7.92 | 1.92 | no frames |
| 32KB, 1 client, `"café"` | 0.38 | 0.10 | no frames |
| 32KB, 1 client, `needle142` | 0.12 (Go 1.27) | 0.04 | 119 / 26ms |
| 8KB, 20 clients, `needle142` | 0.76 (#142's notes, Go 1.27) | 0.31 | - / 66ms |
| 4KB, 20 clients, `needle142` | 0.48 (Go 1.27) | 0.26 | 86 / 60ms |

Frames a second (99.1-99.6 a client), spread (4.4-5.9% with 20 clients) and tenths are the same before and after.

**Per byte.** From the bench, (case - field case) over 20 × 1,000 × 64KiB a second:
- Before: 1.4ns a byte.
- After, `needle`: 0.22ns.
- After, `"café"`: about 1.4ns (the case has no frames, so no floor is subtracted).

From `BenchmarkContainsFold`, per 32KB field (`Search` is the prepared term, `containsFold` a field filter):

| Input | `Search` | `containsFold` |
| --- | --- | --- |
| `needle` | 7.0µs | 7.1µs |
| `needle142` | 0.5µs | 0.6µs |
| `café` | 41µs | 42µs |
| Turkish text, `timeout` | 93µs (34KB) | 91µs |
| Worst case over the adversarial inputs | at most 167µs, about 5ns a byte | at most 469µs (16,000-rune Thue-Morse term, 32,000 bytes, near the 32KiB frame limit), about 14ns a byte; 445µs for a 32,000-byte ASCII Thue-Morse term; under 6ns a byte for terms up to 1KB on fields much longer than the term. On a short field with a term of about as many runes as the field has bytes, preparing the term dominates: 17ns a byte for a 40-rune é term on 40 bytes, 25ns for 1,000 € on 1,000 bytes, 29ns (231µs a call) for 8,000 € on 8,000 bytes (PR review round 2). So a field filter's `contains` term costs up to about 30ns a byte of the field, about 130ns on the reference host |

The adversarial inputs:
- Thue-Morse ASCII and rune terms, the collision inputs for a hashed fallback.
- `a…e…a` and `a…é…a` on runs of `a`.
- Periodic `ab…c` and `éa…ê`.
- An `i` term on text holding `İ`.
- Terms of 64 bytes to 32,000 bytes (16,000 runes for the rune terms).

The old loop took 17-600ms a field on the same inputs.

The PRD's §8.6.2 "Live tail CPU" paragraph turns these into droplet estimates with #129's factor of 4-5. They are not measured on the droplets.

## Others

- **Others' live tails.** Loki runs each tailer's line filter on every entry with no sharing, and bounds cost with `max_concurrent_tail_requests` (10 a tenant), `tail_max_duration` (1h) and a bounded queue; its case-insensitive filter is a byte loop like Logpond's old one. Datadog documents uniform random sampling of what Live Tail shows. Kibana's Stream page reran a search on an interval.
- **Designs left for later.** Two were considered and left out:
  - Lowering each event once a batch and sharing it across clients. That needs event identity through the per-client queues and allocates `2 × S` an event; it is an option for #316.
  - Searching `raw` alone when `message` appears verbatim in it. That needs a flag set at ingest.
- **Follow-ups.** #316 is a fast path for non-ASCII terms. #317 is the parser refusing bare non-ASCII words.

## Tests

- **The search.** `internal/query/match_fold_scan_test.go` checks the new search against the old rune loop and against `strings.Contains` of both sides lowered, invalid UTF-8 included. It has:
  - 400,000 structured random cases, including dense inputs that run out the budget.
  - Table cases: Ⱥ/ⱥ, İ, the Kelvin sign, truncated sequences, every match position in short texts.
  - A match at the end of texts whose length is an allocation size class.
  - A fuzz target.
  - The adversarial inputs, each under 25ms a call (best of three); measured 0.1-0.3ms, against 17-600ms for the old loop.
  - A two-goroutine test on a Thue-Morse term, which builds a prepared term's table during the race.
  - A zero-allocation test.
  - A long term on a short field: no allocation and under 5µs a call (5-12ns measured, against 235µs and 26 allocations for a 16,000-rune term before the early return).
  - KMP started at every offset of a mixed text, including inside a multi-byte rune, as the byte scan's fallback can start it.

  It passes under `-race`. The structured cases follow the #315 reviews' tests.
- **The live tail.** `internal/ws`'s tests, S1-S4 and T1-T4 included, pass unchanged.
