# Live tail

Live tail streams matching events to your browser (or any WebSocket client) within about two seconds of ingest. It is the right tool for watching a deploy unfold, debugging a flaky request as it happens, or just confirming events are flowing.

It is **not** a way to back-fill - the stream only shows events ingested after you subscribe. Use the Search view for anything that already happened.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/live-tail-dark.webp">
  <img alt="The live tail view streaming events that match service:(api OR web OR billing), newest first" src="images/live-tail-light.webp">
</picture>

## The live tail view

Type a filter and click **Start tail**. New matching events appear at the top of the list, and the list keeps the newest 500; an open row goes too once 500 newer ones have arrived. Each row shows the start of the event's message, like a row in the Search view; click it to open the whole event, with its attributes, raw JSON and actions.

Next to the status, the counts say how many events match a second and how many are shown. When more match than the [caps](#rate-and-connection-limits) allow, a **Sampling about 1 in N** chip (or a percentage, when more than half are shown) and a notice above the list say that the list is a random sample, and how many events were not shown. Tightening the filter shows every match again.

**Pause** stops new events on the server, so a paused tab is sent none; the notice counts the matches while paused. **Resume** (in the notice, or the button below the list) streams again from that moment: the events matched while paused are not sent. **Stop tail** ends the stream on the server, which then sends this tab nothing until the next **Start tail**. **Clear** empties the list.

## Starting from a search

**Tail this query** in the Search view's **More** menu opens the live tail with the current query in the filter and starts streaming (see [Search view](search-view.md#tail-this-query)). You can also link straight to a tail: `/tail?q=service%3Aapi+level%3Aerror` fills the filter from `q` and starts it. A `/tail` link without `q` opens the view with an empty filter, as before.

## The endpoint

```
GET /api/query/stream
```

The connection is an HTTP GET upgraded to WebSocket. The Live tail view in the UI handles all the protocol details for you; this page covers it so you can build a programmatic client if you want one.

With [sign-in](authentication.md) on, the upgrade needs a viewer: a browser session (from the same origin) or `Authorization: Bearer lp_...`. A stream ends when its token is revoked, its user is disabled or deleted, or the session reaches its absolute lifetime.

With sign-in off, anyone who can reach Logpond can connect, but a browser only from Logpond's own pages: from another site the upgrade is refused with `403 cross_origin`. A client that sends no `Origin` header, as most outside a browser do, is not affected. If it connects by a host name, the name has to be in `auth.allowed_hosts`, or it gets `403 host_not_allowed` (see [With sign-in off](authentication.md#with-sign-in-off)).

## Subscribing

Once connected, send a subscription message containing a filter. Three forms are accepted; pick whichever is most convenient:

```json
{ "q": "service:api level:error" }
```

```json
{ "filter": { "op": "and", "children": [
  { "field": "service", "op": "eq", "value": "api" },
  { "field": "level",   "op": "eq", "value": "error" }
] } }
```

```json
{ "filters": [
  { "field": "service", "op": "eq", "value": "api" }
] }
```

Free text in `search` and `q` matches as it does in search: each word on its own and a quoted phrase exactly, in the message or the raw line, with the same rule for an event whose message is stored apart from the rest of its line (see [Free text](search-syntax.md#free-text)). A wildcard word too long to run closes the connection with `4002 invalid_filter`. So does a filter that `POST /api/query` refuses for a value of the wrong type, its nesting or its size (see [API Reference](api-reference.md#post-apiquery)); the close reason says which, and the Live Tail page shows it.

A subscription frame may also carry `"type": "subscribe"`. At least one leaf predicate or a non-empty free-text `search`/`q` is required - an unfiltered stream would mean every event from every source, which is not what you want and would saturate the rate cap immediately. An empty subscription closes the connection with code `4001 filter_required`.

## Incoming messages

The server sends two kinds of frames:

**Status:**

```json
{
  "type": "status",
  "subscribed": true,
  "paused": false,
  "paused_dropped": 0,
  "rate_capped": true,
  "events_dropped": 5214,
  "sampling": {
    "active": true,
    "ratio": 0.123,
    "reason": "events",
    "matched_per_second": 812,
    "sent_per_second": 100,
    "bytes_per_second": 61440
  },
  "queue_dropped": 0,
  "queue_dropped_matching": 0,
  "rate_cap": 100,
  "byte_cap": 1048576,
  "filter_summary": "service = api AND level = error"
}
```

`events_dropped` counts the matches not sent since the connection opened: those left out by sampling and those that matched while paused. `sampling` describes the last two seconds: `ratio` is the share of matches sent, and `reason` is the cap that binds, `events` (`live_tail.rate_cap`), `bytes` (`live_tail.byte_cap`) or `queue` (see [Slow clients](#slow-clients)). `rate_capped` is `true` while `sampling.active` is. `paused_dropped` counts the matches since the last pause. `queue_dropped` counts the events skipped before the filter because the client's queue was full, and `queue_dropped_matching` estimates how many of them would have matched, from the share of events that matched. `rate_cap` and `byte_cap` are the caps in force.

Status frames arrive on subscribe, on each subscription, pause, resume and stop frame, with the heartbeat, at once when sampling starts, once a second while events match or sampling lasts, and once more when both stop. While paused, one comes each second in which more events matched. After the status frame that answers a stop, a stopped stream gets only the heartbeat.

**Event:**

```json
{
  "type": "event",
  "event": {
    "timestamp": "2026-05-12T14:58:14.221000Z",
    "service": "api",
    "level": "error",
    "message": "db connection refused",
    "host": "app-1",
    "source": "default",
    "attributes": { "user_id": 42, "request_id": "r-882" },
    "raw": "{...}",
    "id": "ev1.AAYHH0Zk6NAA..."
  }
}
```

The event payload shape matches what `POST /api/query` returns for a single result row. `id` reads the whole event from [`GET /api/events/{id}`](api-reference.md#get-apieventsid) once its batch has been stored. `message`, `raw` and each attribute string value longer than `query.result_body_limit` (4KiB unless configured) are cut, and the event gets `truncated` with the full length of each cut body, as in `POST /api/query`.

## Pausing and stopping

Send `{"type": "pause"}` to stop event frames without dropping the connection; the stream keeps counting matches in `paused_dropped` and `events_dropped`, and sends a status frame each second in which more matched. Send `{"type": "resume"}` to stream again from that moment. A pause sent before the first subscription applies to the stream it starts, so a reconnecting client that was paused can send its subscription and its pause together.

Send `{"type": "stop"}` to end the subscription without dropping the connection: the server answers with one status frame, then stops matching and sends no event or status frames, apart from the heartbeat, until the next subscription, which starts unpaused. The connection still counts against `live_tail.max_clients`.

A frame with any other `type` closes the connection with `4002 invalid_filter`.

## Updating the filter mid-stream

To change what you are tailing without dropping the connection, send another subscription message. The new filter replaces the old one and the stream continues. The UI does this when you edit the search bar - no flicker, no reconnect.

## Rate and connection limits

A live stream of every event from a busy ingest path would overwhelm the browser. Two caps protect both sides:

- **Per-client rate and byte caps:** 100 events a second (`live_tail.rate_cap`) and 1MiB of frames a second (`live_tail.byte_cap`) by default. The byte cap counts the frames as sent, after long bodies are cut. When more match than the caps allow, each match is sent with the same chance, so what arrives is a random sample spread over the second rather than its first events. No batch (Logpond hands live tail about a second of events at a time) sends more than either cap, and a client averages at most the caps; a second that spans two batches can hold more. The status frame says so in `sampling`, and `events_dropped` counts the matches not sent. Tighten the filter if you see sampling; raising the caps rarely helps because the bottleneck is usually the browser, not the server.
- **Connection cap:** 20 concurrent clients globally (`live_tail.max_clients`), counting `/api/query/stream` clients and the UI's live tail together. The 21st client gets a `4004 too_many_clients` close. This is conservative - each live tail holds memory and a goroutine, and its filter runs on every event Logpond takes in (see [Filter cost](#filter-cost)) - so raise it cautiously.

All three are hot-reloadable. A reload changes the rate and byte caps for connected clients from their next event; a client's queue (see [Slow clients](#slow-clients)) keeps the size it had when it connected. A lower connection cap keeps the clients already connected and refuses new ones until fewer are connected than the cap.

## Filter cost

Each client's filter runs on every event Logpond takes in, so the CPU live tail uses grows with the number of clients times the bytes coming in. A field filter (`service:api`, `@http.status:500`) reads only its field and is cheap; a wildcard match inside a field (`service:*api*`) costs at most about 30ns a byte of the field on a fast machine, the most when the term is about as long as the field; a field match with a non-ASCII term (`service:*café*`) is compared character by character. A free-text term reads the event's message and its raw JSON, about twice the event's size:

- A term of plain ASCII (letters, digits, punctuation) is cheap: about 0.2ns a byte of event on a fast machine, so 20 clients each tailing a term over 32KB events at 1,000 a second take about 0.3 cores for the search.
- A term with a non-ASCII character (an accented or non-Latin letter, such as `"café"`, `"ошибка"` or `"エラー"`), or a term with `i` or `k` on logs that hold `İ` or the Kelvin sign `K` (Turkish text, for example), is just as cheap. On mostly ASCII logs a non-ASCII term is the cheapest of all, about 0.02ns a byte; on logs written in the term's own script it costs about what an ASCII term does on English text, 0.2-0.35ns a byte.
- A term made only of letters whose other forms take a different number of bytes in UTF-8 (`i` and `İ`, `k` and `K`, `ß` and `ẞ`, `å` and `Å`, `ω` and `Ω`, and some rarer Latin letters), such as `"ik"`, is still compared character by character: about 1-9ns a byte.
- A free-text word with wildcards (`conn*ion`, `err?r`) is matched by a small automaton: about 1.2ns a byte of event on a fast machine, and at most about 40ns a byte at the longest word allowed.

No term, however long or unusual, costs more than a fixed amount a byte of the events it reads. On large events, prefer field filters.

## Slow clients

Each client has a queue of events waiting to be filtered, sized from `expected_load` to hold a second and a half of events: 1,500 events and 5MB at the defaults, or twice `live_tail.byte_cap` if that is larger. Logpond hands live tail a second of events at once, so at the expected load nothing is skipped. When a client falls behind, or events arrive faster than expected, and the queue fills, new events are skipped before the filter: `queue_dropped` counts them, `queue_dropped_matching` estimates how many would have matched from the share of their second's events that matched, and when those outnumber the matches left out by the caps, `sampling.reason` is `queue`. While they keep the view sampled, the live tail view shows them on their own line.

If your end of the connection is slow to read (a browser tab in the background, a flaky network), the server's per-client send queue fills. After 30 seconds of stalled writes, the server closes the connection with `4003 slow_client`. The browser UI handles this transparently by reconnecting; a programmatic client should reconnect with backoff.

## Heartbeats

The server sends a heartbeat every 30 seconds. If the UI does not see one for 60 seconds it marks the connection stale and tries to reconnect. Programmatic clients should do the same - either reconnect on heartbeat timeout or trust the WebSocket's own keepalive (most libraries handle this).

## Close codes

| Code   | Meaning                                                     |
| ------ | ----------------------------------------------------------- |
| `1001` | Going away (normal browser tab close).                      |
| `1011` | Server error.                                               |
| `4001` | `filter_required` - subscription had no leaf predicate.     |
| `4002` | `invalid_filter` - subscription filter failed to parse, or the frame's `type` is unknown. |
| `4003` | `slow_client` - send queue stalled past the grace period.   |
| `4004` | `too_many_clients` - connection cap hit.                    |

The names are for reference. The close reason a client receives is a sentence.

`4001` and `4002` are client errors: fix the filter and reconnect. `4003` and `4004` are operational: read faster, or back off and retry.

## A minimal Python client

For one-off debugging, a tiny client is enough:

```python
import asyncio, json, os, websockets

async def tail():
    # The header is needed only when sign-in is on.
    headers = {"Authorization": "Bearer " + os.environ["LOGPOND_TOKEN"]}
    async with websockets.connect("ws://localhost:8080/api/query/stream", additional_headers=headers) as ws:
        await ws.send(json.dumps({"q": "service:api level:error"}))
        async for frame in ws:
            msg = json.loads(frame)
            if msg["type"] == "event":
                e = msg["event"]
                print(f'{e["timestamp"]}  {e["level"]:6s}  {e["service"]:12s}  {e["message"]}')

asyncio.run(tail())
```

That same shape works from anything that speaks WebSocket - shell scripts via `websocat`, Go programs, anything.

## Why this is not a query-replay

Live tail forwards events as they cross the ingest path. Events that already landed in a segment do not get replayed when you subscribe - that is what `POST /api/query` is for. If you need "the last 100 errors and then anything new," issue a query first, then start a tail with the same filter and concatenate.
