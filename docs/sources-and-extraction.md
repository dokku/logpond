# Sources and extraction

A **source** is one named HTTP ingest endpoint with an associated field-extraction rule. Every event that arrives at `POST /ingest/<source>` is tagged with that source name and run through the source's extractor before being written to a segment.

You need at least one source. Most deployments run one (`default`, or `dokku` if all logs come from Dokku's Vector sink); a multi-tenant host might run several so the `source` facet becomes a useful filter.

## The shape of a source

In YAML:

```yaml
sources:
  - name: default
    extract:
      timestamp: [timestamp, ts, "@timestamp"]
      level: [level, severity]
      message: [message, msg]
      service: [service, app, 'label."com.dokku.app-name"']
      host: [host, hostname]
```

In JSON (`LOGPOND_SOURCES_JSON`):

```json
[
  {
    "name": "default",
    "extract": {
      "timestamp": ["timestamp", "ts", "@timestamp"],
      "level":     ["level", "severity"],
      "message":   ["message", "msg"],
      "service":   ["service", "app", "label.\"com.dokku.app-name\""],
      "host":      ["host", "hostname"]
    }
  }
]
```

The two forms are interchangeable; pick whichever your deployment tooling makes easier.

## Source name rules

Source names must match `^[a-z0-9][a-z0-9_-]{0,63}$`: lowercase alphanumeric, underscore, or hyphen, up to 64 characters, must start with an alphanumeric. The rule exists so that the URL `/ingest/<name>` is always safe and the name can be used as-is in filenames and SQL identifiers without escaping.

Sending to an unconfigured source returns `404`:

```bash
$ curl -X POST http://localhost:8080/ingest/typo --data-binary '...'
{"error":{"code":"unknown_source","message":"source 'typo' is not configured"}}
```

## The extraction map

For each event, Logpond walks the candidate list for each core field in order and uses the first value that "resolves." A candidate resolves when it returns a non-null scalar (and, for timestamps, a parseable one). Candidates that return arrays, objects, or unparseable values are skipped, not erroring out, so a single misconfigured log line does not break the source.

The core fields are:

| Field       | What it means                                                                          |
| ----------- | -------------------------------------------------------------------------------------- |
| `timestamp` | When the event happened. RFC 3339, or a Unix timestamp in s, ms, µs or ns (see [`timestamp`](#timestamp)). |
| `level`     | One of the four canonical log levels: `debug`, `info`, `warn`, `error`.                |
| `message`   | The human-readable log line.                                                           |
| `service`   | What emitted the event - app name, process name, whatever you filter on most often.    |
| `host`      | The host that emitted the event.                                                       |

Anything that is not pulled into a core field stays on the row as part of the JSON-encoded `attributes` column. The original full line is preserved verbatim in the `raw` column, apart from invalid UTF-8 (see [Invalid UTF-8](#invalid-utf-8)), so no data is lost even if your extraction map drops a field.

### Paths

Each candidate is a path into the event. Dots separate the levels: `meta.level` reads `{"meta": {"level": "warn"}}`. A bare segment made of digits indexes into an array when the value there is an array (and is a plain key otherwise), so `items.0.id` reads the `id` of the first element of `items`.

When a key itself contains dots, such as a Docker label (`com.dokku.app-name`) or a Kubernetes label (`app.kubernetes.io/name`), wrap that segment in double quotes. The quotes keep the dots inside the key:

| Path                                         | Reads                                                     |
| -------------------------------------------- | --------------------------------------------------------- |
| `"app.kubernetes.io/name"`                   | `{"app.kubernetes.io/name": "checkout"}`                  |
| `label."com.dokku.app-name"`                 | `{"label": {"com.dokku.app-name": "myapp"}}`              |
| `kubernetes.labels."app.kubernetes.io/name"` | `{"kubernetes": {"labels": {"app.kubernetes.io/name": "checkout"}}}` |

Quotes only count at the start of a segment; a `"` anywhere else is part of the key. Inside a quoted segment, write a literal `"` as `\"` and a literal `\` as `\\`. A quoted segment is always a key, even when it is made of digits. To match an empty key, write `""` (`a."".b`).

Because the quotes are part of the path, they have to survive your config format:

- **YAML**: wrap the whole path in single quotes, `'label."com.dokku.app-name"'` and `'"app.kubernetes.io/name"'`. Do not write `"app.kubernetes.io/name"` with YAML double quotes: YAML removes them, the path arrives as `app.kubernetes.io/name`, which means `app` then `kubernetes` then `io/name`, and it silently never matches.
- **JSON** (`LOGPOND_SOURCES_JSON`): escape the quotes, `"label.\"com.dokku.app-name\""`. In a shell, put the whole JSON value in single quotes.

Logpond checks every path when it loads the config, at startup and on reload. An empty path, an empty segment (`a..b`, `.a`, `a.`), an unclosed quote, an escape other than `\"` and `\\`, or text right after a closing quote is an error that names the source's index, the field and the path, and where the problem is, for example:

```
sources[0].extract.service[0]: path `label."com.dokku`: unterminated quoted segment starting at byte 7
```

## Field-by-field rules

### `timestamp`

Each candidate that resolves to a string is parsed as RFC 3339; each candidate that resolves to a number is a Unix timestamp, whose unit Logpond reads from its magnitude (its absolute value, so times before 1970 work the same way):

| Magnitude                | Unit         | Example (2024-05-12 14:32:01 UTC) |
| ------------------------ | ------------ | --------------------------------- |
| below 10^12              | seconds      | `1715524321`                      |
| 10^12 up to below 10^15  | milliseconds | `1715524321123`                   |
| 10^15 up to below 10^18  | microseconds | `1715524321123456`                |
| 10^18 and above          | nanoseconds  | `1715524321123456789`             |

This is Logpond's own rule. Because the unit comes from the size of the number, each unit is read right only for some dates:

- Seconds: from about 29,700 BC to the year 33658.
- Milliseconds and microseconds: from 2001-09-09 to the year 33658, and before 1938-04-24 back to about 29,700 BC.
- Nanoseconds: from 2001-09-09 to 2262, and from 1677 to 1938-04-24.

A millisecond, microsecond or nanosecond timestamp for a date between 1938-04-24 and 2001-09-09 is smaller than its unit's threshold, so it is read as the next coarser unit and stored at the wrong time: a millisecond timestamp from 1995 is read as seconds, tens of thousands of years ahead. Send older events with RFC 3339 times or Unix seconds.

A fraction is kept to the microsecond, the precision Logpond stores (`1715524321.123` is 123 milliseconds past the second). The first candidate that produces a valid time wins.

A number too large for any unit, such as `1e300` or an integer past a signed 64-bit integer, is out of range: that candidate is skipped like one that is not a timestamp. If no candidate produces a time and at least one was out of range, the event takes the ingest time as below, and also gets `attributes.logpond_timestamp_out_of_range = true`; the value it was sent with stays in `attributes` under its own name, and `logpond_ingest_timestamp_out_of_range_total` counts the event.

A time that can be stored is kept as sent, however far off it is. Such an event is found only by a search over its own time, not over the hour it arrived in. That includes `0001-01-01T00:00:00Z`, which many programs send when a time was never set. The other events of its segment are found as usual.

If every candidate fails, Logpond falls back to **ingest time** - the wall-clock instant the HTTP handler parsed the event - and sets `attributes.logpond_timestamp_fallback = true` so you can tell apart "this was really at 10:00" from "the source omitted the timestamp."

### `level`

Strings are matched case-insensitively against this table:

| Input                                                                  | Normalized |
| ---------------------------------------------------------------------- | ---------- |
| `trace`, `debug`, `dbg`                                                | `debug`    |
| `info`, `information`, `notice`                                        | `info`     |
| `warn`, `warning`                                                      | `warn`     |
| `error`, `err`, `critical`, `crit`, `fatal`, `emerg`, `alert`, `panic` | `error`    |
| anything else                                                          | `info` (with `attributes.logpond_level_unrecognized` set to the original) |

Numbers are read as syslog severities, where `0` is the most severe. An integer, sent either as a JSON number (`"level": 6`) or as a string (`"level": "6"`), maps like this:

| Severity | Syslog name   | Normalized |
| -------- | ------------- | ---------- |
| `0`      | emergency     | `error`    |
| `1`      | alert         | `error`    |
| `2`      | critical      | `error`    |
| `3`      | error         | `error`    |
| `4`      | warning       | `warn`     |
| `5`      | notice        | `info`     |
| `6`      | informational | `info`     |
| `7`      | debug         | `debug`    |

An integer outside `0`-`7` is treated like any other unknown value: the level is `info` and `attributes.logpond_level_unrecognized` holds the number. A fractional JSON number such as `6.5` is not a level; Logpond tries the next candidate and, if none resolves, falls back as described below. A journald `PRIORITY`, for example, can be mapped straight into `level`.

Earlier versions mapped the numbers the other way round (`0` and `1` to `debug` up to `5`, `6` and `7` to `error`). Events already stored keep the level they were given at ingest; they are not rewritten. Their `attributes.logpond_level_original` still holds the number, so `@logpond_level_original:6` finds them.

Whenever normalization changed the value, the original is preserved in `attributes.logpond_level_original` so a query like `@logpond_level_original:fatal` will still find your panics.

If every candidate fails, the level is set to `info` and `attributes.logpond_level_fallback = true` is set.

### `message`

Candidates may return any scalar; non-string scalars are stringified (`true` becomes `"true"`, `42` becomes `"42"`). If every candidate fails, `message` is left null.

### `service` and `host`

Candidates must return strings. Other types are skipped. If every candidate fails, the column is left null. These two columns are the most commonly used facets, so configure them deliberately.

## Attributes versus raw

Two storage columns hold what does not fit into the core five:

- **`attributes`** is a JSON object containing every top-level field of the event that was not picked up by `extract`. If your event had `user_id`, `request_id`, and `duration_ms`, those land here. Fields that were extracted into core columns are removed from `attributes` to avoid duplication.
- **`raw`** is the original NDJSON line verbatim, exactly as received, apart from invalid UTF-8 (see [Invalid UTF-8](#invalid-utf-8)).

Logpond does not store the message twice. When the line holds the message as a JSON string written the way Logpond writes one, it stores the message and the rest of the line, and puts the message back when you read `raw`, so `raw` is still the line byte for byte. Logpond writes a string with `\"` and `\\`, the short escapes `\b`, `\f`, `\n`, `\r` and `\t`, `\u00` and two lowercase hex digits for the other control characters, and every other character as it is. A line that writes its message another way (a non-ASCII character as `\u00e9`, `/` as `\/`, upper-case hex digits), or whose message is not a string or is empty, is stored whole beside its message, as every event was before. `logpond_ingest_whole_line_events_total{source}` counts those events. Vector writes strings the way Logpond does. Fluent Bit escapes every non-ASCII character, so its events with one in the message are stored whole: 14% of the lines in Logpond's test set, against none of Vector's.

The one visible difference is in [free text](search-syntax.md#free-text), which reads the message and the rest of the line apart. A filter on `raw` itself (`raw:*panic*`) is not affected: it matches the line as it was sent.

That separation has one operator-visible consequence: if you query `attributes.level` you will find nothing, because `level` was extracted into the `level` core column. Query the `level` column directly (the search bar's `level:error` does this for you). The UI's field autocomplete steers you toward the right column.

If you need a field that lives in `attributes` to participate in faceting and one-click filtering, declare it as a custom facet - see [Facets](facets.md).

## A worked example: Dokku Vector

Dokku's Vector sink ships events with this top-level shape:

```json
{
  "message":  "user 42 logged in",
  "timestamp": "2026-05-12T14:32:01.250Z",
  "host":     "dokku.example.com",
  "container_name": "web.1.abc123",
  "container_id":   "f1d2...",
  "image":          "dokku/myapp:latest",
  "label": {
    "com.dokku.app-name": "myapp"
  }
}
```

The Dokku app name lives in the `label` object under the key `com.dokku.app-name`, which contains dots, so the path quotes it: `label."com.dokku.app-name"`. The source mapping pulls it into `service` and the `service` facet then becomes "filter by Dokku app":

```yaml
sources:
  - name: dokku
    extract:
      timestamp: [timestamp]
      message: [message]
      service: ['label."com.dokku.app-name"']
      host: [host]
```

The `container_name` field is not part of the core five, so it remains in `attributes`. You can still filter on it with `@container_name:web*` in the search bar, and you can promote it to a sidebar facet by declaring it as a custom facet. See [Dokku Deployment](dokku-deployment.md) for the full Vector-plus-Logpond integration.

## Editing extraction rules from the Sources tab

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/admin-sources-rules-dark.webp">
  <img alt="The Extraction rules tab of the default source in the edit form: a path added to level, hit counts beside each path, and a preview of the latest stored events with the changed one tinted" src="images/admin-sources-rules-light.webp">
</picture>

**Admin > Sources** shows each configured source's rules under **Extraction rules**, and lets an admin change them without editing the config or restarting. For each of the five fields the tab lists the paths in order, who set them, and how many of the source's latest 20 stored events they match.

### Which rule applies

Each field is decided on its own, in this order:

1. The config. A field that `sources[].extract` (or `LOGPOND_SOURCES_JSON`) sets is read-only in the tab.
2. A rule saved in the tab ("UI").
3. The built-in paths, on the `default` source Logpond creates when the config has no `sources` at all.
4. Nothing: `timestamp` falls back to the ingest time, `level` to `info`, and the others stay empty.

So the tab sets the fields the config leaves out. If the config later starts to set a field that has a UI rule, the config wins: the UI rule is kept, ignored and marked as a conflict, with a button to delete it. If the config stops setting the field, the UI rule applies again.

### Editing and the preview

**Edit rules** opens a form with a row for each path: type a path, reorder with the arrows, remove with the cross, and **+ Add path**. A field takes up to 16 paths of up to 256 characters each, in the grammar described under [Paths](#paths). **Reset** removes a field's UI rule, so it goes back to the built-in paths or to nothing.

Under the form, the preview runs the rules as typed, before anything is saved, on:

- the source's latest 20 stored events, from the last 24 hours, or the last 7 days when there are fewer than 20. The same events are used for the whole edit until you press **Refresh**. An event whose line is over 64KiB is listed as too large to preview.
- any lines you paste, one JSON object per line: up to 50 lines and 256KiB.

Each path shows how many of those events it matched, each field shows its count next to the count under the rules in effect, and the table shows each event's values with the path that gave them, the old value struck through when it changed. Events that changed or missed a field come first; an event misses a field when the field has paths and none of them matched, so a field with no paths never counts. Opening an event shows its JSON; choosing a key there adds that key's path to a field. A path with a mistake is named under its input and the save is held until it is fixed.

Samples are read with an ordinary search. Nothing from a stored event or a pasted line is written to the catalog, the audit log or the server log.

### Saving, history and undo

**Save rules** asks first, with what changes, then stores a new version. New events on the source use the rules from the next request; a request already in progress finishes with the old rules, and stored events are never rewritten. If someone else saved while you were editing, the save is refused and nothing is stored: load the current version and make the change again.

**History** lists the last 10 versions with who saved each and what changed. **Preview** shows what a version would do to the latest events, and **Restore** saves it again as a new version; the versions after it stay in the history. The notice after a save has an **Undo** that restores the version before.

**Copy as YAML** copies the UI rules as an `extract:` block, for moving them into the config file.

When a source is removed from the config, its rules stay, listed under **Not in config**. They don't apply while the source isn't configured, and putting the source back makes them apply again. There they can be copied as YAML or deleted.

The tab works with sign-in off. With sign-in on it needs an admin, and saving, resetting, restoring and deleting need a browser session: an admin API token gets `403 session_required`. Reading the rules, the versions and running a preview work with an admin API token, a read-only one included. Changes are in the audit log as `source.extract.update`, `source.extract.reset`, `source.extract.restore` and `source.extract.delete`, with the paths before and after; a very large change records the number of paths for each field instead of the lists. See [API Reference](api-reference.md#extraction-rules).

## Authenticating ingest with bearer tokens

Sources accept unauthenticated POSTs by default - the assumption is that Vector lives on the same host and reaches Logpond over an internal address. If you want to expose `/ingest/<source>` publicly, give the source tokens and require them. A token can come from three places:

- the **Sources** tab in Admin, or the `/api/admin/sources` API, which store the token hashed in the catalog;
- the config file's `sources[].ingest_tokens` list;
- the `LOGPOND_INGEST_TOKEN__<source>` environment variable.

A source requires a token when its config has tokens or when its **Require a token** switch is on. Requests to such a source must present `Authorization: Bearer <token>` matching one of the source's active tokens, from any of the three places. Mismatches and missing headers get `401 unauthorized` with `WWW-Authenticate: Bearer`. The offered token is hashed and looked up, as API tokens are, so the number of tokens does not leak through timing. On a source that doesn't require a token, every request is accepted, and a request that sends one of the source's tokens still counts as a use of it.

### Managing tokens from the Sources tab

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/admin-sources-dark.webp">
  <img alt="The Sources tab with the default source selected: Require a token locked on by config tokens, two UI tokens, two config tokens and a revoked token" src="images/admin-sources-light.webp">
</picture>

**Admin > Sources** lists every configured source with its status, then any sources that are no longer in the config but still have tokens or extraction rules. The selected source has two sections, **Tokens** and **Extraction rules** (see [Editing extraction rules from the Sources tab](#editing-extraction-rules-from-the-sources-tab)). Tokens shows:

- **Require a token**. Turning it on asks first and lists the active tokens with their last use, so you can check every sender has one. When the config has tokens for the source, the switch is always on; a second line says whether it stays on if those config tokens are removed.
- **Tokens**, created here: label, prefix, who created it, and last use. **+ Create token** asks for a label (1-200 characters, unique on this source) and shows the secret once, with a Copy button. Logpond keeps only its hash. A source can have 50 active tokens.
- **From config**, read-only: where each config token comes from (config file or env var), its fingerprint (the first 8 hex characters of its sha256, such as `#3e1a07c2`), its last use, and how to change it.
- **Revoked** tokens, which can be restored for 7 days and are then deleted.

Revoking a token stops it on the next request, if the source requires a token. A token whose secret is also in this source's config is marked "also in config": revoking it here doesn't stop it while the config has it. A token whose secret is in another source's config is marked "also in config on" that source: revoking it stops it on this source, and it keeps working only on the other one.

When a source is removed from the config, its tokens stay and are listed under **Not in config**. They don't work while the source isn't configured, and putting the source back makes them apply again. Tokens of a source that isn't configured can be deleted.

Last-used times are shown to the minute and written to the catalog once a minute.

The tab works with sign-in off. With sign-in on, it needs an admin, and every change on it needs a browser session: an admin API token can list sources and tokens through `GET /api/admin/sources`, but creating, renaming, revoking, restoring or deleting a token, or flipping the switch, answers `403 session_required`. For automation, put tokens in the config file or the env var. See [API Reference](api-reference.md#ingest-tokens).

Ingest that a browser sends from another website is refused unless the source requires a token (see [Ingest from a browser](authentication.md#ingest-from-a-browser)).

### Tokens in the config

```yaml
sources:
  - name: public
    ingest_tokens:
      - "lpk_live_4f8a..."
      - "lpk_live_9c3b..."   # rotation overlap - both valid during cutover
    extract: { ... }
```

Generate a token with the bundled subcommand (32 base64-url characters, `lpk_live_` prefix), the same generator the Sources tab uses:

```bash
docker run --rm dokku/logpond:latest gen-token
# -> lpk_live_<random>
```

The prefix is a convention, not a requirement. Operators can use any non-empty string with no internal whitespace. The prefix makes leaked tokens easy to spot in logs and code search.

For Dokku setups, a single token can also be set via env var (the file-based form is the right knob for hot rotation - see below):

```bash
dokku config:set logpond LOGPOND_INGEST_TOKEN__public=lpk_live_4f8a...
dokku config:set logpond LOGPOND_INGEST_TOKEN__public=lpk_live_4f8a,lpk_live_9c3b   # comma-separated
```

The part after `LOGPOND_INGEST_TOKEN__` is the exact, lowercase name of a source that is already configured. A variable for any other name stops Logpond from starting with an error that names the variable.

**Rotation from the Sources tab.** Create a new token, update your sender to use it, check the old token's last use stops moving, then revoke the old one. Nothing needs a reload or a restart.

**Rotation, hot.** Tokens live in the YAML file's `sources[].ingest_tokens` list. Edit the file (the recommended Dokku setup mounts it via `dokku storage:mount` so the host path is the same as the container path), add a new token alongside the old, then:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/admin/reload
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

The new token is accepted immediately. Update your producer to use it, then remove the old token from the file and reload again. If the source should keep requiring a token once its config tokens are gone, create a token in the Sources tab first: that turns its Require a token switch on, so removing the config tokens never opens the source. A reload that leaves a source with no config tokens and the switch off logs `ingest source no longer requires a token`.

**Rotation, env-only.** Tokens supplied through `LOGPOND_INGEST_TOKEN__<source>` are read at process start and **cannot hot-rotate**. A Linux process's environment is fixed at `execve` time, so `dokku config:set --no-restart` updates the stored value on disk but not the running container's namespace. Rotating an env-set token requires `dokku ps:restart`. Use the file-based form or the Sources tab whenever zero-downtime rotation matters.

**Failure logging.** Logpond emits a rate-limited (one per minute per source) warning log on each authentication failure, carrying the source name and the offered token's fingerprint: the first 8 hex characters of its sha256, as the Sources tab shows config tokens (`#3e1a07c2`). Successful auth is silent. The Prometheus counter `logpond_ingest_auth_failures_total{source}` increments on every 401 so you can alert on unexpected probes.

**Redaction.** Configured tokens are blanked as `***` in both startup config logs and `GET /api/admin/config`. They are not safe to read from the running config; treat the YAML file's permissions (`0600`, owned by the runtime user) as the boundary. Tokens created in the Sources tab are stored only as hashes and never shown again after creation.

## Adding or changing sources

The `sources` config key is reloadable. After editing the sources in the config file, hit `POST /api/admin/reload` (or send `SIGHUP`):

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/admin/reload
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

The response's `changed_fields` lists `sources` when the file's sources changed. New sources accept events from the next request, and removed sources answer `404 unknown_source`. A source whose `LOGPOND_INGEST_TOKEN__<source>` env var is set cannot be removed by a reload: the whole reload is refused, the running config stays as it was, and the error names the variable. Remove the source from the file and unset the variable, which takes a restart. A request already in progress finishes with the old rules. Existing segments are not rewritten - the source's old field-extraction rules are baked into rows already stored, so changing `extract` only affects events ingested from this moment on. Rules saved in the Sources tab survive a reload; a field the reloaded config sets wins over a UI rule for it (see [Which rule applies](#which-rule-applies)).

`LOGPOND_SOURCES_JSON` replaces the file's sources and, like every env var, changes only with a restart; while it is set, editing the sources in the file changes nothing. See [What a reload changes](configuration.md#what-a-reload-changes).

## Body format and limits

The ingest endpoint accepts:

- `Content-Type: application/x-ndjson`, `application/ndjson`, `application/json`, or an empty Content-Type (Vector's NDJSON sink omits the header in some versions). Anything else returns `415`.
- `Content-Encoding: gzip` is the only supported encoding.
- The decompressed body is capped at 32 MB. Larger requests get `413`. Split your batch.
- Lines are terminated with `\n` or `\r\n`. Empty lines are silently skipped.
- Lines that are not parseable JSON objects are skipped; the rest of the batch is accepted. The response's `skipped` field tells you how many lines were dropped, and `logpond_ingest_skipped_lines_total` increments. This lenient behavior exists so one bad line in a Vector batch does not force the whole batch to retry.
- Lines with invalid UTF-8 are accepted; see [Invalid UTF-8](#invalid-utf-8).
- NUL bytes in a string are kept; see [NUL bytes](#nul-bytes).

### Invalid UTF-8

Logpond stores text as UTF-8. A line holding bytes that are not valid UTF-8, such as Latin-1 text or a cut-off multi-byte character, is accepted, and each invalid byte is replaced with the replacement character U+FFFD (`�`), in the `raw` column as well as in the message, the other core columns and attribute names and values. Live tail, the ingest journal and the stored row all hold the same text, and the rest of the line is kept as received. A search for the original bytes will not match; search for the text around them. To keep such text readable, convert it to UTF-8 before it reaches Logpond, for example with your shipper's encoding option.

### NUL bytes

A string that holds a NUL byte, written `\u0000` in JSON, is stored whole: the message, the other core columns and attribute values keep the NUL and everything after it. Search results, the event detail, live tail and exports return the same text. JSON answers and exports write the NUL as `\u0000`, and CSV exports hold the byte itself; `logpond read` writes it as `\x00` in its text format. A web page cannot hold a NUL, so the UI shows it as the replacement character U+FFFD (`�`), and filtering to such a value from an expanded row or a facet finds nothing; search for the text around the NUL, or send the filter to the [API](api-reference.md) with `\u0000` in the value.

Events stored by a version of Logpond that cut these strings at the first NUL keep the cut text. Their `raw` column still holds the full line, except for a line with a bare NUL byte after its JSON object: its `raw` was cut there too, and the rest of the line is lost.

Success returns `202 Accepted`:

```json
{ "accepted": 487, "skipped": 0 }
```
