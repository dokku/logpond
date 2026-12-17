# #316 perf: make live tail search fast for non-ASCII terms

After #315, a prepared free-text term took #315's byte scan only when it was ASCII, and a term with `i` or `k` only on text without `İ` (U+0130) or the Kelvin sign (U+212A). Everything else ran KMP over the text's lowered runes, about 1.0-1.3ns a byte on ASCII text and 2-8ns on French, Turkish, Russian or Japanese text. #142's live tail bench measured 1.8 cores for 20 clients with `"café"` at 32KB and 1,000 events/s.

## What was done

- **The design: a class scan.** The issue listed three options: anchor on an ASCII byte of the term other than `i`/`k` and step back, anchor on a lead byte of a rune whose lowercase has no other preimage, or lower each event once a batch and share it. #316 generalises the first two and drops the third.
  - A term rune matches the text runes whose `unicode.ToLower` is its lowercase: its class. The classes come from `unicode.CaseRanges`, the only runes `ToLower` changes, inverted once per process (131µs, 1,424 entries).
  - When every rune of a class encodes in the same number of bytes (`é`/`É`, `ш`/`Ш`, `a`/`A`, `エ`), a run of such classes covers a fixed number of text bytes. For each byte, the bits every encoding shares are fixed and the rest are free, as the case bit is for an ASCII letter: `ш` is `D1 88` or `D0 A8`, so its lead is `D0|D1` and its trail `88|A8`. A match's bytes pass `(x | free) == bits` at every offset of the run, so the scan misses no match.
  - A class whose runes differ in length ends a run. There are 25 in Go 1.26's tables (`ikßåȿɀɐɑɒɜɡɥɦɪɫɬɱɽʂʇʝʞωⱥⱦ`: `i` with İ, `k` with the Kelvin sign, `ß` with ẞ, `å` with the Angstrom sign, `ω` with the Ohm sign, and Latin letters whose capitals sit in another block). U+FFFD also ends a run, since its class takes in every invalid byte. A test pins the list.
  - The run with the best byte anchors the scan. The scan is #315's loop: `strings.IndexByte` on an exact byte while candidates stay rare (non-ASCII bytes first, as they are rare in mostly ASCII logs), then eight start positions at a time on two masked bytes (continuation bytes first, then ASCII by #315's rank, lead bytes last, the second byte from another rune where there is one).
  - Each candidate is verified rune by rune with KMP's compare, forward from the run's start and backward (`utf8.DecodeLastRuneInString`) over the runes before it. An ASCII or lead byte always starts a rune in the forward decode, and backward decoding from one agrees with it; a test checks both on random invalid and truncated bytes. A candidate inside a rune decodes as U+FFFD, which no run holds.
  - A valid term whose every rune is the only rune with its lowercase (`エラー`) is `strings.Contains` on the raw bytes.
  - The first option as written doesn't help `ошибка` at all, and the second doesn't either: every Cyrillic letter has a capital, so no letter of `ошибка` is its lowercase's only preimage. The class scan anchors on the shared bits of any fixed-width class, which covers both.
- **Budget and fallback.** As in #315, failed verifies spend the runes they compared, and past `64 + p/4` the rest of the text goes to KMP. Unlike #315's byte verify, a verify here stops once it has compared what is left of the budget and counts as over, so one long failed verify can't cost more than the budget; KMP then covers the candidate it stopped at. KMP starts at a rune start no later than `p - maxPre`, where `maxPre` is the most bytes the runes before the run can take. Starting at `p - minPre` misses matches: a failed candidate can sit inside the true match's prefix (ê's trail mask takes the second byte of İ), which the plan review found and a test now pins (`"xiiêê"` on 16 `"Xêê"`, `"z"` and `"xİİêê"`). The start is also never inside a rune, which matters now that a term can hold U+FFFD. A term with no fixed-width run at all (`"ik"`, `"ß"`) runs KMP from the start, as before.
- **Where it applies.** It applies to prepared terms: live tail free text, `search` leaves under `OR`/`NOT`, a wildcard word's literal-run prefilter and the audit log's `TermMatcher`. An ASCII term with `i`/`k` keeps #315's byte scan on text without İ/K and takes the class scan on text with them; the İ/K check moved into `asciiTerm.needsRunes` so it runs once. ASCII terms without `i`/`k` are unchanged. `containsFold`, a field filter's `contains`, is unchanged: it prepares its term on every call, fields are short, and the issue is about free text, so a field match with a non-ASCII term is still compared rune by rune (`docs/live-tail.md` says so). The unprepared `MatchSearch` also sends plain terms to `containsFold`, so its callers keep the old path for non-ASCII terms; live tail matches through `PrepareSearch` and `PrepareSearchLeaves`.
- **Two copies of the scan loop.** A first prototype ran the ASCII term and the class scan through one loop taking verify as a function value; letters-only ASCII terms lost about 3% (`needle` 0.213 to 0.221ns a byte over 10 runs). The ASCII term keeps its own loop, so its verify is inlined, and `byteScan.find` is a copy for the class scan. Comments on both point at each other: a change to the budget or to the switch from `strings.IndexByte` belongs in both.
- **Lowering once a batch, dropped.** `strings.ToLower` of a 32KB message and its raw JSON costs 1.2ns a byte on #142's text (the raw JSON's `T` and `Z` force a copy), 3.4ns on Turkish, 5.1ns on Japanese and 8.5ns on Russian, with 1-2 allocations of `2 × S` an event. Each client's `strings.Contains` on the lowered text then costs 0.4ns a byte. At 20 clients that is about 0.6 cores on ASCII text, against 0.02 for the class scan. It also needs event identity through the per-client queues (#315's notes).

## Measurements

All on an Apple M1 Pro (10 cores) with Go 1.26.3, under the maker-check lock.

**Live tail bench.** #142's live tail bench (`internal/ws/measure142_test.go`, build tag `measure142`, from #142's measurements branch) was copied into the worktree and not committed, with local additions that are not committed either:

- cases `ru` (`"ошибка"`), `ja` (`"エラー"`) and `ik` (`timeout`) beside #315's `nonascii` (`"café"`);
- `LP316_TEXT=turkish`, which puts ` İstanbul 300K ` (with the Kelvin sign) in the middle of every message;
- `LP316_MATCH=1`, which appends ` Café ОШИБКА エラー` to the messages that get `needle142` (1 in 8), so the non-ASCII cases send frames.

Whole-process cores, 32KB at 1,000/s:

| Case | main | #316 |
| --- | --- | --- |
| 20 clients, `"café"` (no match) | 1.82 | 0.081 |
| 1 client, `"café"` (no match) | 0.087 | 0.005 |
| 20 clients, `"ошибка"` (no match) | 1.53 | 0.082 |
| 1 client, `"ошибка"` (no match) | 0.074 | 0.006 |
| 20 clients, `"エラー"` (no match) | 1.51 | 0.074 |
| 20 clients, `"café"`, matching | 1.96 | 0.37 |
| 20 clients, `"ошибка"`, matching | 1.67 | 0.37 |
| 20 clients, `"エラー"`, matching | 1.68 | 0.36 |
| 20 clients, `timeout`, Turkish text | 1.81 | 0.38 |
| 1 client, `timeout`, Turkish text | 0.092 | 0.026 |
| 20 clients, `service:api` | 0.30 | 0.31 |

With a matching term, frames a second (99.3-99.4 a client) and spread (4.9-6.1%) are as with an ASCII term, and the p95 delay fell from 220-920ms to 72-119ms. The cases with no match send no frames, so their floor is the fan-out alone, about 0.07 cores.

ASCII terms, whose path is main's, three runs each:

| Case | main | #316 |
| --- | --- | --- |
| 20 clients, `needle142` | 0.365, 0.358, 0.362 | 0.370, 0.370, 0.365 |
| 20 clients, `needle` | 0.591, 0.586, 0.576 | 0.614, 0.609, 0.606 |
| 20 clients, `timeout`, ASCII text (no match) | 0.416, 0.393, 0.404 | 0.411, 0.412, 0.409 |

The `needle` gap is not in the matcher. Test binaries of main and #316, run in turn eight times on `BenchmarkSearchNonASCII`'s ASCII cases, gave the same medians to within 0.5% for every ASCII term on every text: `needle` 0.212ns a byte on both, `timeout` 0.247 on both, `kafka` 0.247 and 0.246. The ASCII path is main's code; only the İ/K check moved into `needsRunes`. The PR review compared `(*asciiTerm).scan` in both binaries with `go tool objdump`: the IndexByte and eight-at-a-time loops are the same instructions, and the only differences are the removed İ/K search and where five register spills sit in the prologue, plus two `t.fold != nil` checks in `(*searchTerm).in`, once a string. What is left of the gap is code layout or machine noise.

**Per byte.** `BenchmarkSearchNonASCII` (`internal/query/match_nonascii_bench_test.go`) searches one term, which doesn't match, in a 32KB message and its raw JSON, built like #142's events, with words of another script mixed in. In ns a byte of message and raw, main then #316, the median of three runs, taken in turn:

| Text \ term | `café` | `ошибка` | `エラー` | `timeout` | `kafka` |
| --- | --- | --- | --- | --- | --- |
| #142's (ASCII) | 1.23, 0.016 | 1.06, 0.016 | 1.04, 0.016 | 0.247, 0.246 | 0.245, 0.245 |
| Turkish (İ in every 4th word) | 2.07, 0.21 | 1.93, 0.016 | 1.94, 0.016 | 2.08, 0.22 | 2.08, 0.22 |
| Kelvin sign in every 8th word | 1.41, 0.016 | 1.23, 0.016 | 1.22, 0.016 | 1.47, 0.24 | 1.43, 0.24 |
| French (é, è, à…) | 2.14, 0.22 | 2.00, 0.016 | 2.01, 0.016 | 0.240, 0.241 | 0.242, 0.241 |
| Russian (every word, near misses) | 7.43, 0.016 | 8.05, 0.21 | 7.40, 0.016 | 0.234, 0.233 | 0.235, 0.233 |
| Japanese (every word, near misses) | 5.31, 0.016 | 5.30, 0.016 | 5.50, 0.34 | 0.233, 0.235 | 0.234, 0.233 |

At 1,000 events/s, 20 clients read `20 × 1,000 × 64KiB` = 1.31GB a second, so the search takes `1.31 × t` cores (0.066 × t for one client).

The worst cases stay linear and no worse than main's KMP. They are now in `foldWorstCases`, so `BenchmarkContainsFold/<case>/Search` reports them. The costliest are the plan review's: `"�é"` eight times then `"�ê"` on `"\xffé"` repeated, 9.4ns a byte, and `ǆǆǆx` on `ǅǇǆ` repeated, 7.0ns, where `unicode.ToLower`'s table search is slowest. Both cost the same on main. #315's 16,000-rune Thue-Morse term on `é` repeated cost 9.8ns a byte with the first version of this change, against 5.1ns for main's KMP: its first candidate's verify compared about 15,700 runes before the budget was checked, and then KMP read the whole text anyway. The PR review's timings showed it; the verify now stops where the budget runs out, and the case costs 5.1ns, the same as KMP. `TestFoldClassBudgetWork` counts the runes failed verifies compare on every worst case, rather than timing them, since a timing test failed 12-22% of the time on a loaded machine. It fails without the cut-off: `thue-morse-runes/16000` compared 15,746 runes against a budget of 65, and 23 other cases went over too. The cut-off is only in the class scan: an ASCII verify is cheap and runs at most about 30% over the budget. #315's "no plain term costs more than about 5ns a byte" was already false on these inputs; the PRD paragraph now gives the measured bound.

**Mapping to the done-when.** The target is under 1 core for 20 clients on #142's live tail bench, which ran on this machine. `"café"` and `"ошибка"` take 0.08 cores with no match and 0.37 with one, from 1.5-2.0. The PRD's §8.6.2 paragraph converts with #129's factor of 4-5: `t` is about 0.1ns on the reference host for a non-ASCII term on mostly ASCII text and up to about 1.5ns in the term's own script. So the search for 20 non-ASCII clients at 32KB goes from about 8.5 cores there to about 0.1, and to at most about 2 on text dense with the term's script, about what an ASCII letters-only term costs.

## Tests

- `internal/query/match_fold_class_test.go`:
  - The preimage table against every code point's `unicode.ToLower`, which also checks that `ToLower` is idempotent, so a class holds its own lowercase.
  - The list of mixed-width classes.
  - Backward decoding against forward decoding from every rune start.
  - Table cases for each tricky rune: İ, ı, the Kelvin, Angstrom and Ohm signs, ẞ, Ⱥ, Ɐ, Σ/σ/ς, ǅ, Cyrillic р-я (whose lead byte differs by case), caseless katakana, U+FFFD in the term and the text, and invalid bytes and candidates inside a rune beside the run.
  - Random cases against the rune loop and `strings.ToLower` oracles.
  - The plan review's cases:
    - every lowercase with preimages, written as each class member between other runes and invalid bytes, and with the last byte moved by up to 2 (about 3.8M checks, skipped with `-short`);
    - recased terms and texts;
    - dense texts with mixed-width prefixes that run the budget out;
    - the `maxPre` sweep, which fails when the fallback backs off only `minPre`.
  - The PR review's: a verify stopped at the budget hands over to KMP (a match after long near misses, a long term at the start of the text, a match behind a mixed-width prefix), and on every worst case the class scan gives up having compared at most `64 + p/4 + 1` runes in failed verifies, with KMP restarting no earlier than about `maxPre` bytes before `p`. The time is left to `BenchmarkContainsFold`.
  - Random multi-term searches, with wildcard words, checked term by term against `strings.Contains` of both sides lowered and #321's regexp oracle.
  - A `FuzzSearch` target, and zero allocations for every new path.
- `FuzzContainsFold` gained non-ASCII seeds, and `foldWorstCases` the class scan's adversarial inputs, each under the 25ms bound.
- One 60s `FuzzSearch` run failed without writing a failing input and didn't reproduce in three more runs (20-120s each). It came straight after a `FuzzContainsFold` run while other agents were busy, so it looks like a fuzz worker timeout, not a wrong answer. The PR review backs that reading: every input in the cached corpora (841 for `FuzzSearch`, 390 for `FuzzContainsFold`) runs in 10ms or less, a 300s `FuzzSearch` run and a 180s `FuzzContainsFold` run passed, and both showed windows of about 15s with no executions on any worker, `FuzzContainsFold` too, which is mostly #315's code. A stall on every worker at once points at the fuzzing coordinator or machine load; an input over the 10s limit would have failed the run and been written out.
