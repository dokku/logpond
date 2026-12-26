# Search view

The Search view at `/` is where you query stored events. Type a query in the search bar using the [search syntax](search-syntax.md), pick a time range, and browse the results. The sidebar's [facets](facets.md) show value counts and filter in one click. Click a result row to expand it and see every attribute and the raw payload.

## Signing in

With [sign-in](authentication.md) on, the masthead has a round button with your initials at the right. It opens a menu with your name and role, **Account and API tokens** (`/account`), **Change password** and **Sign out** (the last two are hidden when an auth proxy signs you in). The **Admin** link shows only for admins; the **Alerts** link shows for everyone, with the number of triggered alerts.

While sign-in is off, a yellow banner above the masthead on every page says the UI is unauthenticated, with a link to turn sign-in on. Operators who run Logpond behind their own access control can hide it with `auth.hide_unauthenticated_banner`.

<!--
Each Phase 17 ticket adds its section directly under its own marker below,
so tickets merged in any order do not touch the same lines. Delete a marker
only when its section is written.
-->

<!-- #40 timestamps -->

## Timestamps

Timestamps show in your browser's local time with the zone abbreviation, for example `10:55:33.882 EDT`. The **Local | UTC** switch in the top bar, beside the theme button, changes every timestamp on the page to UTC and back: search results, expanded rows and the live tail. Hover a timestamp to see its full date and time in the other zone. Your choice is saved in the browser, like the theme, and applies to rows that arrive later, such as **Load more** results and new live tail events.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/timezone-dark.webp">
  <img alt="Search results with timestamps in America/New_York local time, such as 00:40:06.854 EST, and the Local and UTC switch in the top bar" src="images/timezone-light.webp">
</picture>

<!-- #78 display density -->

## Display density

The **Display** button in the top bar, between the **Local | UTC** switch and the theme button, opens a small panel with the density choices. **Compact** is the default and keeps the spacing Logpond has always used. **Comfortable** adds space to result rows, live tail rows, facet values, the attributes of an expanded row and the tables in the Admin view. The change applies at once, without a reload, on every page. Your choice is saved in this browser, like the theme, so other browsers and other people keep their own.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/density-dark.webp">
  <img alt="The Display panel open in the top bar with Comfortable chosen, over the search results with extra row spacing" src="images/density-light.webp">
</picture>

The panel works from the keyboard: the button opens it with the current choice focused, the arrow keys switch between **Compact** and **Comfortable**, and Escape closes it and puts focus back on the button. Clicking outside the panel or tabbing out of it also closes it.

<!-- #102 phone width -->

## Phone-width screens

On a screen 640px wide or narrower, such as a phone, the Search view fits the screen without scrolling sideways. The facet sidebar moves above the results and folds behind a **Facets** button: press it to show the facets and the facet set button, and press it again to hide them. Each result row shows the time, level and service on its first line and the message, wrapped to at most two lines, below. The host is left out of the row but is still in the row's detail, which opens with a tap as usual. Live tail rows wrap the same way. In the Admin view, a table that is too wide for the screen scrolls sideways inside its own box instead of widening the page. Wider screens keep the usual layout.

<!-- #43 shareable links and live tail handoff -->
## Shareable links

Every search you run is saved in the page's address, so you can bookmark a search, paste it into an incident channel, or reload the page without losing it. The browser's back and forward buttons step through the searches you ran.

The address carries the query (`q`), the time range (`range`, plus `from` and `to` for a custom range) and the sort order (`sort`):

```
/?q=service%3Aapi+level%3Aerror&range=1h&sort=desc
/?q=level%3Aerror&range=custom&from=2026-05-12T13:35&to=2026-05-12T14:35&sort=asc
```

`range` is one of `15m`, `1h`, `6h`, `24h`, `7d` or `custom`. Custom `from` and `to` times are read as UTC and also accept RFC 3339 values such as `2026-05-12T13:35:00Z`. `sort` is `desc` (newest first, the default) or `asc` (oldest first). There is no sort control in the page, so `sort=asc` is only reachable from a link. Opening a link with a query or a time range runs that search right away. A missing or unknown value falls back to its default.

Because the range is stored as written, a link with a preset such as `range=1h` shows the last hour as of when it is opened, not when it was shared. Use a custom range to share a fixed window.

To copy the link, open **More** next to the Search button and choose **Copy link to this search**. "Link copied" confirms it. The link is the address of the last search you ran, so run the search before copying if you have edited the query since.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/search-share-dark.webp">
  <img alt="The More menu open next to the Search button, listing Copy link to this search and Tail this query" src="images/search-share-light.webp">
</picture>

## Tail this query

To watch new events that match a search as they arrive, open **More** and choose **Tail this query**. The [live tail](live-tail.md) opens with the query in its filter and starts streaming right away. It uses the query that is in the search bar.

The **More** menu works from the keyboard: Down or Up on the button opens it, the arrow keys, Home and End move between items, and Escape closes it.

<!-- #37 saved queries -->

## Saved queries

To keep a search for later, click **Save query** next to **Search**. Give it a name and click **Save** (or press Enter). The saved query keeps the search bar text and the time range. If the name is already taken, the form says so and stays open so you can pick another name.

A preset time range such as **Last 24 hours** is saved as a relative range, so the saved query always covers the 24 hours before you run it. Tick **Freeze times** to save the exact window instead, from 24 hours before you saved it to the moment you saved it. A custom range is always saved as its fixed From and To times.

The **Saved** menu beside the time range lists every saved query by name, with its query and range underneath. Click one to load its query and time range into the search form and run it. A relative range that matches a preset selects that preset; any other range loads as a custom From and To in UTC. Click the trash icon beside an entry to delete it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/saved-queries-dark.webp">
  <img alt="The Saved menu open beside the time range, listing three saved queries with their query text and range" src="images/saved-queries-light.webp">
</picture>

Both menus work from the keyboard: Escape closes them and returns focus to their button, and in the **Saved** menu the arrow keys move between entries. Saved queries are stored in the catalog and shared by everyone using this Logpond server. With sign-in on, the **Saved** menu groups them into **Yours**, **Others** (with "by <name>") and **Before sign-in**, and a bell marks the ones with an alert. Anyone signed in can use and delete any of them. You can also manage them with the [saved-query API](api-reference.md#post-apisaved-queries).

Tick **Alert on this query** in the Save query form to be notified when the query's count goes above or below a threshold. Deleting a saved query also deletes its alert. See [Alerts](alerts.md).

<!-- #38 advanced filter editor -->

## Advanced filter editor

Click **Advanced** under the search bar to see the query as a filter tree you can edit with the mouse or keyboard. Each condition is a pill such as `service = api`, and a group in parentheses is a dashed bracket around its pills. The words between items show how they combine: `AND`, `OR`, and `AND NOT` before an excluded item. Free text shows as a dashed pill, a phrase in quotes and a wildcard word as typed; its `×` removes it, and you edit it in the search bar. To add a free-text condition inside a group, for example to match `level:error OR timeout`, add a condition and pick **free text** as its operator, then enter one word or one quoted phrase. Click **Advanced** again to hide the editor.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/filter-tree-dark.webp">
  <img alt="The Advanced filter editor under the search bar showing a query as condition pills, an OR group in a dashed bracket and an AND NOT pill" src="images/filter-tree-light.webp">
</picture>

The editor and the search bar stay in step. Typing in the search bar redraws the tree a moment after you stop. While the search bar holds a query that does not parse, the editor keeps the last valid tree, dimmed, and shows the parse error under it. Every change in the editor rewrites the search bar and runs the search.

- **Edit a condition.** Click a pill (or focus it and press Enter) to open its editor: a field, an operator and a value. Write attributes with `@`, as in the search bar (`@http.status_code`). The operators are `=`, **is one of** (a comma-separated list), **contains**, **starts with**, `>`, `>=`, `<`, `<=` and **exists**. A number is matched as a number; wrap it in double quotes to match it as text. Tick **Exclude (NOT)** to exclude matches. Press Enter or click **Apply** to save, and Escape or **Cancel** to close without a change. **Remove** deletes the condition.
- **Remove a condition.** Click the `×` on its pill. A group left empty goes away with it.
- **Add a condition or a group.** Click **+ add** at the end of the tree, or the `+` inside a group, and choose **Add condition** or **Add group**. A new group starts with one condition and uses `OR` inside an `AND` group, and `AND` inside an `OR` group.
- **Change how a group combines.** Click an `AND` or `OR` between two items to switch that group between `AND` and `OR`.
- **Exclude or remove a group.** The `+` menu of a group also has **Negate group (NOT)** (or **Remove NOT**) and **Remove group**.

**contains** and **starts with** take one word of letters, digits and `_ . - / +`, since the search bar has no way to write other values for them (see [wildcards](search-syntax.md#wildcards)). The editor says so instead of applying such a condition.

<!-- #46 histogram -->

## Event-count histogram

A thin bar strip above the results shows how many events match your search over the selected time range, so you can see at a glance when something started. Each bar is one time bucket. The bucket size depends on the range, aiming for about 30 to 60 bars: 15 seconds for the last 15 minutes, 1 minute for the last hour, 30 minutes for the last 24 hours, and so on. Labels under the strip show the start, middle and end of the range.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/histogram-dark.webp">
  <img alt="The event-count histogram above the results with a tooltip showing a bucket's time range and event count" src="images/histogram-light.webp">
</picture>

Hover a bar to see its time range and count, for example `18:30 - 19:00 · 412 events`. Times follow the **Local | UTC** switch in the top bar.

To zoom in, drag across the strip. While you drag, the selection is highlighted and the tooltip shows its range and event count. Let go to set the time range to the buckets you covered and re-run the search. Clicking a single bar zooms to that bar. The time range changes to **Custom** with the new From and To in UTC, and the page address updates, so the browser's back button returns to the wider range.

From the keyboard, Tab to the strip, use the Left and Right arrow keys (or Home and End) to move between bars, and press Enter to zoom to the selected bar. Escape hides the tooltip. Screen readers announce the selected bar's range and count, and the strip has a text summary of the busiest bucket and the total.

The strip loads in its own request after the results appear, so it never delays them. It covers the same time range as the results above it, even for a relative range such as the last 15 minutes that has moved on since the search ran. It is hidden when the search has no matches. The counts come from the [histogram API](api-reference.md#post-apiqueryhistogram).

Each sealed hour keeps its events counted per minute and level, so a strip for a search with no terms, or one that filters only on `level`, adds up those counts instead of reading the hour, once its bars are a minute or wider. Other searches read every hour in the range, as the results do. An hour sealed by an older Logpond, imported or rehydrated is counted the first time a strip needs it, which makes that first strip slower.

<!-- #39 archived time ranges -->

## Archived time ranges

Logpond only searches segments that are on local disk. When part of your time range has been [archived](archival.md) and its local copy deleted, a banner above the results says which part is missing, so fewer results don't go unexplained:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/rehydrate-banner-dark.webp">
  <img alt="A banner above the search results saying older time is not in local storage, with a button to rehydrate the archived span and its size" src="images/rehydrate-banner-light.webp">
</picture>

```
Older than 30d not in local storage.  [ Rehydrate Apr 1-14 (~2.6 GB) ]
```

When the archived part is explained by `retention.max_age`, the banner names that age. Otherwise, for example when `retention.max_size` removed the local copy, it names the archived span instead ("Apr 1-14 is not in local storage."). Dates in the banner are UTC. The size is the archived Parquet the rehydrate would download.

Click the button to [rehydrate](rehydration-and-import.md) that span. A dialog asks how long to keep it (1 day, 7 days, 30 days or until removed, with the configured default checked); click **Rehydrate** to start. The banner shows a progress bar and how many segments are done ("4 of 14 segments"). When the job finishes, click **Search again** to run the search with the rehydrated events. If you search again while the job runs, the banner picks up its progress.

Rehydrating is for admins: with sign-in on, a viewer sees "Ask an admin to rehydrate this range." instead of the button.

If the archive backend can't retrieve segments, for example a script backend without a `retrieve` mode or `archive.backend: none`, the banner says so in yellow instead of offering the button. The [rehydration guide](rehydration-and-import.md#when-the-backend-cannot-retrieve) covers what to do then.

<!-- #45 quick filter actions -->
## Large events

A results page holds only the start of each event's message, so a page of large events stays small and quick to load. A row whose message is longer than 4KB shows its size, such as `32.1 KB`, at the end of the row. The rest of the event, its attributes and its raw payload, loads when you first expand the row; a few grey lines stand in for it while it loads. A message or raw payload longer than about 12 lines is clamped, with a **Show all 32.1 KB** link that shows the rest. **Open raw** opens the raw payload on its own as plain text in a new tab.

An expanded row can show a note in the event's place:

- "This event is no longer stored." Retention removed its hour after the search ran.
- "This event's hour is archived." The hour was archived and is not on local disk. Admins get the rehydrate button below the note, the same one as the [archived time ranges](#archived-time-ranges) banner; viewers are asked to ask an admin.
- "Searches are busy, so the event could not be read." with a **Retry** button.
- "This event's hour is being sealed; try again in a few minutes." with a **Retry** button. Sealing an hour takes minutes, longer for large events, and its events can be read again once it finishes. The note is the same kind when the hour can't be read while the disk is full, or while it is being reopened.
- "The event could not be read." with a **Retry** button, when the request failed or the server could not be reached. Closing and opening the row again asks again too.
- "2 events match this link; showing the first." above the event, when two events from the same source at the same microsecond have identical raw payloads and the row came from the open hour.

## An open hour that is unavailable

When the disk is full, an open segment can become unreadable for a while, for example after a seal failed and its database could not be reopened. Its events are safe in its files, but search cannot read them until space frees. The results then show a yellow banner such as "The open hour 202605121300 is unavailable while the disk is full. Its events are safe and show again once space frees." Everything else in the range is searched as usual, and the histogram and count leave that hour out too. See [troubleshooting](troubleshooting.md#search-warns-that-an-open-hour-is-unavailable-while-the-disk-is-full).

An open hour can also need more memory to open than Logpond has. It is left out in the same way, and the banner says which setting to raise, and above what. See [troubleshooting](troubleshooting.md#an-open-hour-needs-more-memory-to-open).

A sealed, rehydrated or imported hour whose file cannot be read, for example because it is damaged on the disk, is left out too, and the banner says why and what to do. A page you loaded before it was found keeps its events. A link to one of its events says that the event's hour is in a file that can't be read. See [Damaged data](rehydration-and-import.md#damaged-data).

## Busy searches and segments too large to read

Every read of a sealed hour shares one memory pool, `memory_limits.sealed_reads`. When it stays full for 30 seconds while more than four other requests are queued ahead of the search, as when two or more people search at once, the results, the count or the histogram show "Searches are busy. Try again in a few seconds." in their place; search again. One search page on its own waits instead, however long its hours take to read. A sealed hour whose events are much larger than `expected_load.event_size` can need more memory than the whole pool; it is left out, and a yellow banner names it, such as "The hour 202605121000 needs more memory to read than memory_limits.sealed_reads allows, so its events are missing from these results." The count notes "some segments skipped" beside it. See [troubleshooting](troubleshooting.md#search-warns-that-a-segment-is-too-large-to-read).

In the facet sidebar, a facet over a field with many values is approximate and says so below its values: "Top 10 of at least about 3,600,000 values (approximate)". The counts shown are exact; see [how facets are computed](facets.md#how-facets-are-computed). A facet that could not be computed shows why in place of its values: "Too many values to count in memory. Narrow the search or the time range.", or for `message` and `raw`, "Message and raw can't be used as facets."

## Quick filter actions

An expanded result row lets you narrow the search from the event in front of you. Hover over an attribute, or move keyboard focus onto it, and two buttons appear at the end of its row:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/quick-filters-dark.webp">
  <img alt="An expanded error row with the Filter to value and Exclude buttons showing beside a hovered attribute" src="images/quick-filters-light.webp">
</picture>

- "Filter to value" adds `field:value` to the search bar and re-runs the search.
- "Exclude" adds `-field:value` to the search bar and re-runs the search.

Both work for every attribute, not only the ones configured as [facets](facets.md). Attributes use their `@` path, so a nested `dokku.app` attribute becomes `@dokku.app:shop-web`, and the `source` and `host` rows use their bare core field names, such as `host:dokku-02`. Values are written the way the [search syntax](search-syntax.md) reads them back: a value with spaces or reserved characters is quoted and escaped (`@msg:"connection refused"`), and a string that looks like a number is quoted so it still matches as a string (`@user.id:"42"`).

The new term is added to the end of the query you already have. Clicking "Exclude" on a value the query is filtered to swaps `field:value` for `-field:value`, and the other way around, rather than leaving both. A term that is already in the query is not added twice. Attributes whose value is `null`, an array or an object have no filter buttons, since the search syntax cannot match them as a single value. `service` and `level` are shown in the row header rather than the attribute list, so filter on them from the facet sidebar.

On touch screens, which have no hover, the buttons stay visible.

The "Copy raw JSON" button at the top of the expanded row copies the event's raw payload to the clipboard and briefly reads "Copied" to confirm.

<!-- #44 view in context -->

## View in context

When an event catches your eye, the next question is usually what happened around it. Expand a result row and click **View in context**. A drawer opens over the right side of the results with the 10 events before and the 10 events after that one from the same service and host, oldest first, with the event you picked highlighted. The active search does not apply to this list, so you see every event from that service and host, not only the ones that match. Events more than 15 minutes either side are not included.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/view-in-context-dark.webp">
  <img alt="The View in context drawer over the right side of the results, showing events before and after the picked event with the picked event highlighted" src="images/view-in-context-light.webp">
</picture>

The drawer's rows work like search results: click one to expand it. **Show more around** adds 10 more events on each side, up to 100. Press Escape or the close button to close the drawer and go back to the row you opened it from.

**Open in results** moves the list into the results area, with a banner such as "Context: 10 before and after 03:31:13.886 UTC from worker on dokku-02". **Back to results** brings your search results back as you left them, without running the search again.

If the event has no service or no host, the list holds the events that also have none. If the event is no longer stored, for example after retention removed it, the list still shows the events around its time with a note. A View in context link saved from an earlier version, which names the event by a key rather than its id, shows the events around its time without marking one.

<!-- #47 export -->
## Export results

To download the results you are looking at, open **Export** at the right end of the results summary line and choose a format:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/export-dark.webp">
  <img alt="The Export menu open on the results summary line, offering NDJSON and CSV with the 10,000 row cap noted" src="images/export-light.webp">
</picture>

- **NDJSON** - one event per line, with the same fields as the [API](api-reference.md#get-apiqueryexport): `timestamp`, `service`, `level`, `message`, `host`, `source`, `attributes` and `raw`.
- **CSV** - the core fields `timestamp`, `level`, `service`, `host`, `source` and `message`, then one `attributes.<path>` column for each attribute in the export. Nested attributes are flattened to dotted paths such as `attributes.http.status_code`. When one event in the export holds a key that contains dots and the same path nested, such as `{"a.b": 1, "a": {"b": 2}}`, the export has a column for each, named as the search bar writes it: `attributes."a.b"` for the key with the dot and `attributes.a.b` for the nested path (see [Keys that contain dots](search-syntax.md#keys-that-contain-dots)).

The download uses the query, time range and sort of the results being shown. A preset such as "Last 1 hour" is exported as the exact hour the results cover, not the hour before you click, and the file is named after that window, for example `logpond-20260512T133500Z-20260512T143500Z.csv`.

An export stops at 10,000 rows, the newest first (or the oldest first for a search sorted oldest first). The menu notes the cap. When the count next to the search bar reads more than 10,000 events, the export holds only the first 10,000, so narrow the time range or the query to export the rest in parts.

In the CSV, a text value that starts with `=`, `+`, `-` or `@`, or with NUL bytes and then one of them, is written with a leading `'`, so a spreadsheet shows it as text instead of running it as a formula. Numbers are written as they are.

The **Export** menu works from the keyboard like the **More** menu: Down or Up on the button opens it, the arrow keys, Home and End move between formats, Enter downloads, and Escape closes it. The button is hidden when nothing matches.
