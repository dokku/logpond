# Search view

The Search view at `/` is where you query stored events. Type a query in the search bar using the [search syntax](search-syntax.md), pick a time range, and browse the results. The sidebar's [facets](facets.md) show value counts and filter in one click. Click a result row to expand it and see every attribute and the raw payload.

<!--
Each Phase 17 ticket adds its section directly under its own marker below,
so tickets merged in any order do not touch the same lines. Delete a marker
only when its section is written.
-->

<!-- #40 timestamps -->

## Timestamps

Timestamps show in your browser's local time with the zone abbreviation, for example `10:55:33.882 EDT`. The **Local | UTC** switch in the top bar, beside the theme button, changes every timestamp on the page to UTC and back: search results, expanded rows and the live tail. Hover a timestamp to see its full date and time in the other zone. Your choice is saved in the browser, like the theme, and applies to rows that arrive later, such as **Load more** results and new live tail events.

<!-- #43 shareable links and live tail handoff -->

<!-- #37 saved queries -->

<!-- #38 advanced filter editor -->

<!-- #46 histogram -->

<!-- #39 archived time ranges -->

<!-- #45 quick filter actions -->
## Quick filter actions

An expanded result row lets you narrow the search from the event in front of you. Hover over an attribute, or move keyboard focus onto it, and two buttons appear at the end of its row:

- "Filter to value" adds `field:value` to the search bar and re-runs the search.
- "Exclude" adds `-field:value` to the search bar and re-runs the search.

Both work for every attribute, not only the ones configured as [facets](facets.md). Attributes use their `@` path, so a nested `dokku.app` attribute becomes `@dokku.app:shop-web`, and the `source` and `host` rows use their bare core field names, such as `host:dokku-02`. Values are written the way the [search syntax](search-syntax.md) reads them back: a value with spaces or reserved characters is quoted and escaped (`@msg:"connection refused"`), and a string that looks like a number is quoted so it still matches as a string (`@user.id:"42"`).

The new term is added to the end of the query you already have. Clicking "Exclude" on a value the query is filtered to swaps `field:value` for `-field:value`, and the other way around, rather than leaving both. A term that is already in the query is not added twice. Attributes whose value is `null`, an array or an object have no filter buttons, since the search syntax cannot match them as a single value. `service` and `level` are shown in the row header rather than the attribute list, so filter on them from the facet sidebar.

On touch screens, which have no hover, the buttons stay visible.

The "Copy raw JSON" button at the top of the expanded row copies the event's raw payload to the clipboard and briefly reads "Copied" to confirm.

<!-- #44 view in context -->

<!-- #47 export -->
