# Search syntax

The search bar accepts a single line of text in a Datadog-style query language. You type predicates (`field:value`), combine them with `AND`/`OR`/`NOT`, and mix in unquoted free-text terms for substring search. The same syntax is what `POST /api/parse-query` parses and what `POST /api/query` accepts as the `q` field.

If you have used Datadog's log explorer, this will feel familiar. If you have not: the rest of this page builds it up operator by operator with worked examples. Every example shows the search-bar string and notes its effect.

To build or read a query without typing the syntax, open the [Advanced filter editor](search-view.md#advanced-filter-editor) under the search bar. It shows the query as a tree of conditions and groups, and every edit there is written back to the search bar in this syntax.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/search-dark.webp">
  <img alt="The search bar running service:api over the last 24 hours, with the result list and facet sidebar below it" src="images/search-light.webp">
</picture>

## Field equality

Type `field:value` for an exact-equal predicate. The value can be a bare word (see [Bare words](#bare-words)); quote it when it holds anything else.

```
service:api
```

That matches events whose `service` column equals `api`.

For values with spaces, quote with double quotes:

```
service:"my web app"
```

The five **core fields** (`service`, `level`, `host`, `source`, `message`) are reachable directly by name. Anything else lives under `attributes` and is reached with the `@` prefix described below.

## Filtering on attributes with `@`

Events carry a JSON `attributes` object alongside the core columns (see [Sources and Extraction](sources-and-extraction.md)). To filter on an attribute, prefix the field name with `@`:

```
@user.id:42
```

The `@` is sugar for `attributes.` - `@user.id` and `attributes.user.id` are the same path. Dotted paths walk into nested objects.

Numeric-looking values are parsed as numbers. To force a string match, quote it:

```
@user.id:"42"
```

`@user.id:42` matches numeric 42; `@user.id:"42"` matches the string `"42"`. Most of the time you do not care which - Logpond does lenient type coercion on attribute filters and will match either. The distinction matters only when your producer is inconsistent and you want to find the cases where it sent the wrong type.

One place needs the quotes: `>`, `>=`, `<`, `<=` and ranges on `service`, `level`, `host`, `source`, `message` and `raw` compare text, so write `service:>"5"`. `service:>5` is refused with `invalid_filter`. On an attribute, `@status:>5` compares numbers as usual.

### Keys that contain dots

A bare path splits on every dot, so `@label.com.dokku.process-type` walks `label`, `com`, `dokku`, `process-type`. To reach a key that itself contains dots, such as a Docker label Dokku leaves under `label` or a Kubernetes label, wrap that segment of the path in double quotes:

```
@label."com.dokku.process-type":web
@label."app.kubernetes.io/name":api
```

This is the same syntax as [extraction paths](sources-and-extraction.md#paths). A quoted segment starts right after the `@` or a dot and ends at the closing quote, which must be followed by a dot or the end of the path. Inside it, `\"` is a double quote and `\\` a backslash. Quoting a segment that doesn't need it changes nothing: `@"user".id` is `@user.id`. Quoted paths work everywhere an `@` path does: in filters, ranges, value lists, existence checks, negation, saved queries, alert rules, the live tail, facets and promoted attributes. The quick filter buttons on an expanded row and the facet sidebar write the quoted form for you. The facet sidebar ticks a value's box when the query holds the token exactly as the sidebar writes it, so a value typed with extra quotes (`@"label"."com.dokku.process-type":web`) finds the same events but leaves its box unticked.

Two keys can't be searched, because the storage engine reads them as path syntax: a key named `*` and an empty key. `@a.*`, `@*` and `@a..b` are syntax errors.

### Promoted attributes

Attribute filters are slower than filters on core fields, because each event's attributes JSON has to be read. An operator can promote attributes that get filtered often (for example `@http.status_code`) with `promoted_attributes` in the config; see [Configuration](configuration.md#promoting-attributes). The search syntax is the same, and promoted fields show up in the field autocomplete. A promoted field compares by its declared type: on a `number` field `@http.status_code:200` also matches a stored `200.0`, and a value that isn't a number (`@http.status_code:abc`) matches nothing; on a `bool` field `@cache_hit:true` matches `true` and `"TRUE"`.

## Multi-value lists (in / not_in)

For "this field is one of these values," wrap the alternatives in parentheses:

```
level:(error OR warn)
```

A comma is an equivalent separator:

```
level:(error, warn)
```

Both compile to a single `in` predicate, which is much cheaper than `level:error OR level:warn`.

## Negation

Two forms work and mean the same thing:

```
service:api -level:debug
```

```
service:api NOT level:debug
```

The leading `-` is shorter; `NOT` reads better when you are building up a complex query. Both produce a negated predicate, not an inequality. (For one-off `!=`, the API supports a `neq` op directly; the search bar does not have a syntax for it.)

A negated filter matches every event the filter itself doesn't, including events that don't have the field at all. `-@http.status_code:200` returns events with any other status and events with no status; `-host:web-1` also returns events with no host. To keep only events that have the field, add an existence check: `@http.status_code:* -@http.status_code:200`. Search, counts, the histogram, facets and live tail all follow this rule, and the API's `neq` and `not_in` ops behave the same as a negated `eq` and `in`.

## Boolean combinators

`AND` between two predicates is implicit:

```
service:api level:error
```

That is `service:api AND level:error`. You can type the `AND` if you want it for clarity. `OR` is never implicit:

```
service:api OR service:worker
```

Operator precedence, tightest to loosest, is:

1. Parentheses.
2. Predicate (`field:value`).
3. `NOT` / `-`.
4. `AND` (implicit or explicit).
5. `OR`.

So this:

```
service:api AND (level:error OR (level:warn AND @duration_ms:>1000))
```

parses the way the parentheses tell it to: any `api` event that is either `error`, or `warn` with a duration above one second. The keywords `AND`, `OR`, `NOT`, `TO` are case-insensitive, but the UI conventionally uppercases them.

## Ranges

For numeric or time ranges on attributes, the bracket forms work:

```
@duration_ms:[1000 TO 5000]
```

Square brackets are inclusive (`gte`/`lte`); curly braces are exclusive (`gt`/`lt`):

```
@duration_ms:{1000 TO 5000}
```

Open-ended ranges use `*`:

```
@duration_ms:[1000 TO *]
```

If you only need one-sided, the shorthand operators are tidier:

```
@duration_ms:>1000
@duration_ms:>=1000
@duration_ms:<5000
@duration_ms:<=5000
```

## Wildcards

Trailing `*` becomes a prefix match (`starts_with`), which is the fast path:

```
service:api-*
```

Leading or middle wildcards (`*-api`, `ap*i`) and single-character `?` wildcards are accepted but compile to a slower full-scan substring match. The UI shows a "this query will be slow" warning when it sees one. Use trailing-only wildcards if you can.

In a field value, `\*`, `\?` and `\\` are a literal `*`, `?` and `\`: `host:web\**` finds hosts starting with `web*`. Free-text words have their own wildcards; see [Wildcards in free text](#wildcards-in-free-text).

## Existence check

`field:*` asks "is this attribute present and non-null on this event?":

```
@user.id:*
```

That matches any event with a `user.id` attribute, whatever value it has, including an empty string, `0` or `false`. An attribute sent as an explicit JSON `null` counts as absent, so `@user.id:*` skips it and `-@user.id:*` matches it. Useful for finding events from a code path that adds a tracing field, regardless of its value.

## Late events

Logpond stores events in time windows (one hour by default). An event whose time falls outside the windows Logpond has open (one that has sealed or is sealing, or one that is not open, for example a timestamp ahead of the server's clock) is stored in the current window instead, with `@logpond_late` set to `true` and `@logpond_intended_segment` set to the id of the window it belongs to (`YYYYMMDDhhmm`, UTC). Find them with `@logpond_late:true`, or one window's with `@logpond_intended_segment:"202605121400"` (quoted, so it reads as an id rather than a number):

```
@logpond_late:true
@logpond_intended_segment:"202605121400"
```

Late events are found by their own time too, whether or not the window they were stored in has sealed. A window that is sealing stays searchable.

When the server's clock goes back into a window that has already sealed, that window's new events are marked the same way and stored in a late segment of the window, `<id>-late-<n>` (see [troubleshooting](troubleshooting.md#the-clock-is-inside-a-window-that-has-already-sealed-writing-its-events-to-a-late-segment)).

## Free text

Words that are not `field:value` predicates are free-text terms. Each term must appear somewhere in the event's `message` or its `raw` line, ignoring case, in any order and at any distance, as in Datadog and Kibana:

```
connection refused
```

That matches events whose message or raw line contains both `connection` and `refused`: `connection refused`, `refused connection from 10.0.0.1`, and a `connection reset` event whose raw line holds `"reason":"refused"`.

Logpond stores an event's message once: when the line holds the message as a plain JSON string, the message is kept apart from the rest of the line. A term is then looked for in the message's text and in the rest of the line, each on its own, and in the rest of the line before and after the place of the message: `":,"` does not match `"msg":,"status"`, which is in no line. So on such an event a term does not match across the edge between the message and the JSON around it (`message":"Conn` finds nothing), and it does not match the way the line spelled the message's escapes: a line break in a message is one character, not the two characters `\n`, and a quote in a message is `"`, not `\"`. A wildcard follows the same rule: a `*` or `?` no longer stands for the quote at the message's edge, so `message*refused` does not reach from the key into the message. A term inside the message's text, or anywhere in the rest of the line, matches as before. An event whose line is stored whole (see [Attributes versus raw](sources-and-extraction.md#attributes-versus-raw)) and every event stored before this change match against the whole line.

To search for an exact phrase, quote it. A phrase matches only those words, in that order, with the same spaces between them:

```
"connection refused"
```

Phrases and words mix, and each is its own term:

```
"connection refused" timeout
```

That matches events holding the phrase `connection refused` and, anywhere, `timeout`. Free text mixes with predicates too:

```
service:api "connection refused"
```

That is `service:api AND <free-text "connection refused">`. Repeating a term, in any case, changes nothing. A quoted phrase that is empty or only spaces is no term.

Under `OR` or `NOT`, a word or phrase is a free-text condition of its own, which also reads the message and the raw line:

```
level:error OR timeout
connection -refused
```

The first matches error events and events mentioning `timeout`; the second matches events mentioning `connection` and not mentioning `refused` anywhere. To match the message alone, use the field: `message:*timeout*`.

Case is compared with Unicode's simple case mapping, one character to one character: `istanbul` finds `İstanbul` and `KELVIN` finds the Kelvin sign `K`, but `strasse` does not find `straße`. The mapping is that of Unicode 15.0: the few letters that got a second case later, such as `Ᲊ`, match only as written.

### Wildcards in free text

In a bare free-text word, `*` matches any run of characters that are not whitespace (possibly none), `?` matches one character that is not whitespace, and `**` matches any run of characters at all, spaces included, as in Datadog:

```
conn*ion
err?r
conn**refused
```

`conn*ion` finds `connection` and `connotation` but not `conn ion`; `conn**refused` finds `connection refused`. The word may match anywhere in the text, so stars at either end add nothing (`*error*` is `error`), and a word of only stars is no term. Wildcards in free text cost about as much as plain words.

A quoted phrase is always literal: `"err*"` finds the text `err*`. In a bare word, `\*`, `\?` and `\\` are a literal `*`, `?` and `\`, so `a\*b*` finds `a*b` followed by anything. Any other backslash outside quotes is a syntax error; quote the word instead.

A wildcard word may hold up to 1,024 characters and wildcards, and fewer when it holds many `?` and `*` or letters with several case forms (its search pattern must stay under 6KB). A longer one is a syntax error that says so; quote it to search for it literally. An alert on a saved query that already holds such a word keeps running, matching the word as its literal text.

### Filtering on the raw line

`raw:` filters the line as it was sent, whichever way Logpond stored it: `raw:*panic*` finds `panic` anywhere in the line, the message included.

On events whose message is stored apart, a `raw` filter reads the message and the rest of the line and compares each line in one pass; where the start of the line decides the answer, it reads no further. Measured on sealed hours of 1KB and 4KB events, against the same events stored with their whole line:

- a prefix (`starts_with`) is decided by the start of the line: a count took a fifth of the time or less, and a page of results less than a tenth.
- a wildcard or `contains` value (`raw:*panic*`) reads every line: a count took about the same time, and a page of results about a third.
- a range on the line (`raw:[a TO b]`, or `gt`, `gte`, `lt`, `lte` in a filter) is as fast as before when its value is shorter than the part of every line before the message, in an hour that is sealed and was not rehydrated or imported. When its value is longer than that, every line is read, where it used to be answered without reading the lines. Use the time range or a range on a field instead.

On the open hour, a page with a facet and a `raw:*text*` filter took as long as before or up to half the time when events matched. When no event matched it took longer, since every line is rebuilt before it is searched: about 1.4s where it took 1.1s on a tenth of an hour of 1KB events, and about 2.5s where it took 2.1s at 4KB.

To find text in the message, a free-text word (`panic`) or `message:*panic*` is the fastest. To filter on a field of a JSON line, use the field (`level:info`, or `@status:500` for a JSON key).

A `raw` filter needs memory for the rest of the line and, where it has to read messages, for the message and one line of the hour's longest. A prefix or a range that the start of every line decides reads no message, and neither does any `raw` filter on a sealed hour whose lines are all stored whole. On a rehydrated or imported hour every `raw` filter reads the messages unless the file's footer says that all its lines are stored whole, and `eq` and `in` compare every line. A sealed hour that needs more than `memory_limits.sealed_reads` holds is left out with a [`segment_too_large`](api-reference.md#post-apiquery) warning that names the memory it needs; set [`expected_load.event_size`](configuration.md) to the size of your events, or raise `memory_limits.sealed_reads`. With the defaults for 1KB events, a sealed hour of 8KB events with different messages, half of them stored whole, is answered for a `raw` filter that reads messages, as a count, in the histogram and as a page of the Search view: it needs 108MB of the 109MB that sealed reads have. Such an hour of 16KB events is left out (it needs 208MB). So is one of 8KB events whose messages hardly compress, such as random or encoded data: a count with a `raw` `contains`, or with a range whose value reaches into the message, needs 112MB there and is left out at the defaults. Set `expected_load.event_size` to 4KB or more, or raise `memory_limits.sealed_reads`, to give it room. On the open hour, see [Search or export fails with `Out of Memory Error`](troubleshooting.md#search-or-export-fails-with-out-of-memory-error).

## Bare words

A bare (unquoted) word, whether a free-text term, a value or a field name, may hold:

- letters and decimal digits in any script, such as `café`, `naïve`, `Привет`, `東京`, `接続エラー` or `٤٢`;
- after a letter or digit, combining marks (an `e` followed by a combining acute accent stays one word, as do the vowel signs of scripts such as Devanagari) and the zero-width joiners some scripts write inside a word;
- `_`, `.`, `-`, `/` and `+`;
- the wildcards `*` and `?`, and the escapes `\*`, `\?` and `\\` (not in a field name or an `@` path; an `@` path quotes a segment instead, see [Keys that contain dots](#keys-that-contain-dots)).

A bare word ends at whitespace or at one of the reserved characters below. Any other character outside quotes is a syntax error: other symbols and punctuation such as `!`, `=`, `#`, `'`, `;` or `。`, emoji, numbers that are not decimal digits such as `½` or `²`, a no-break space, a backslash not followed by `*`, `?` or `\`, and text that is not valid UTF-8. Quote the word to search for it:

```
"user=alice"
```

A bare free-text word without wildcards finds the same events as the quoted word: `café` and `"café"` match alike, in search and in the live tail. Quoting still matters for the keywords `AND`, `OR`, `NOT` and `TO`, for a leading `-` (negation), for `*` and `?`, which are wildcards in a bare word and literal in quotes, and in field values, where it keeps a value that reads as a number a string. Only ASCII digits make a number: `@lat:>٥٠٠` compares the text `٥٠٠`, not the number 500.

## Reserved characters and escaping

The characters `:`, `(`, `)`, `[`, `]`, `{`, `}`, `,`, `<`, `>`, `@`, `"`, `\`, and unescaped whitespace are reserved. To put them inside a value, wrap it in double quotes:

```
message:"user said: hi"
```

Inside a quoted string, `\"` escapes a double quote and `\\` escapes a backslash; any other backslash is itself. Outside quotes, `\*`, `\?` and `\\` are the only escapes.

## Empty query

An empty search bar means "all events in the time range." The API receives no `filter` and no `search`; the time-range picker alone governs the result set. This is the right starting point for "what is going on right now" - select a recent window and let the facet sidebar show you what is moving.

## Case sensitivity

String operators (`eq`, `neq`, `contains`, `starts_with`) are case-insensitive by default. The search bar has no inline switch for this in v1. To opt into case-sensitive matching, either:

- toggle the "case sensitive" checkbox in the UI (planned, but check whether it has shipped); or
- call the API directly with a leaf node that has `"case_sensitive": true`.

## A few more worked examples

Errors from a particular Dokku app in the last hour:

```
service:my-app level:error
```

Slow API requests with a non-debug level:

```
service:api -level:debug @duration_ms:>500
```

Anything from one of two hosts that mentions a specific user:

```
host:(host-1 OR host-2) @user.id:42
```

Free text plus a structured constraint, with grouping:

```
service:api AND (level:error OR @duration_ms:[1000 TO *]) "timeout"
```

## What the parser produces (for API users)

If you are calling Logpond from a script, you have two choices: send the search string as `q` and let Logpond parse it, or build the canonical **filter tree** in JSON yourself and send it as `filter`. Both are accepted by `POST /api/query`.

To see what a search string parses to without executing it, use `POST /api/parse-query`:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/parse-query \
  -H 'Content-Type: application/json' \
  -d '{"q":"service:api level:(error OR warn) -host:debug-*"}'
```

The `Authorization` header is needed only when sign-in is on; any token works (see [Authentication](authentication.md)).

The response shows the canonical tree:

```json
{
  "filter": {
    "op": "and",
    "children": [
      { "field": "service", "op": "eq", "value": "api" },
      { "field": "level",   "op": "in", "value": ["error", "warn"] },
      {
        "op": "and",
        "not": true,
        "children": [
          { "field": "host", "op": "starts_with", "value": "debug-" }
        ]
      }
    ]
  },
  "search": null,
  "warnings": []
}
```

Every leaf has a `field`, an `op` (`eq`, `neq`, `in`, `not_in`, `contains`, `starts_with`, `gt`, `lt`, `gte`, `lte`, `exists`), and a `value` (omitted for `exists`). A free-text word or phrase under `OR` or `NOT` is a `search` leaf instead, with no `field`: `level:error OR timeout` gives `{"op":"or","children":[{"field":"level","op":"eq","value":"error"},{"op":"search","value":"timeout"}]}`. Group nodes have an `op` of `and` or `or` plus a `children` array and an optional `not: true` for negation. The full schema is in [API Reference](api-reference.md#post-apiquery).

The top-level free-text terms come back in `search`, one space apart: a word as typed (a wildcard word keeps its escapes) and a phrase in double quotes, so `"connection refused" timeout` gives `"search": "\"connection refused\" timeout"`. The `search` field of `POST /api/query` reads that same syntax.

Nesting is capped at 32 levels deep. Beyond that you get `filter_too_deep`, which only triggers on programmatically generated queries. So do the size limits: a query with more than 1,000 conditions, more than 5,000 values in its lists, or about 65,000 letters of free text, gets `filter_too_large` (see [API Reference](api-reference.md#post-apiquery)).
