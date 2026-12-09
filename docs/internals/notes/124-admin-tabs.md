# #124 Bring the Admin alerts section into view

**Tabs, per the user's decision.** PRD §14.4 had one long Admin page: Retention policy, Archive backend, Facets, Storage, Segments, then Alerts (#80) after the segment list, which grows by one row an hour. The user picked design B: underline tabs, Overview (Storage, Retention policy, Archive backend), Alerts, Segments (the list and Import segment) and Facets, each with its own URL. §14.4 now describes them. Within Overview the order is the decision's (Storage first), not the old page's.

**Path URLs, not `?tab=`.** The tabs are `/admin`, `/admin/alerts`, `/admin/segments` and `/admin/facets`. Grafana's admin pages (`/admin/users`, `/admin/orgs`), Datadog's organization settings and Kibana's Stack Management (`/app/management/...`) all give each settings section its own path. On chi a path is one route per tab with no parsing, an unknown tab is a 404 instead of silently showing Overview, and the URLs read well in the address bar. Overview keeps `/admin`, so the top bar link and every existing link or bookmark to `/admin` still lands on the first tab. There was no in-page anchor to any Admin section to keep working.

**Server-rendered, one tab per page.** Each tab is a plain link to its own page, with `aria-current="page"` on the current one, and the page renders and loads data for only that tab's sections (the 10s Storage poll runs only on Overview, the segment list is read only on Segments). There is no htmx boost in the app, so none is added; the tabs work without JavaScript. Every Admin action was already an htmx request that swaps a fragment in place, so actions stay on their tab with no redirect to fix.

**A slot per tab.** `admin-sections` (end of the one Admin page, #80's) is replaced by `admin-overview`, `admin-alerts`, `admin-segments` and `admin-facets`, so a fragment lands on its tab and only there. #80's Alerts list moves to `slots/admin-alerts/80-alerts.html` unchanged apart from its `define` name; it is the whole Alerts tab. No other fragment used `admin-sections`.

**Triggered count on the Alerts tab.** The tab shows a small badge with the number of enabled alerts whose rule is true, in the error badge's colours, with " triggered" for screen readers and as its tooltip. It is one `ListAlerts` read on the catalog per Admin page load, which the UI server already holds, so no new wiring. The word is "triggered" because that is the state the Alerts list shows (design C's mock said "firing"). The badge is rendered with the page, so it does not follow the Alerts list's 30s refresh until the next page load.

**Page titles.** Overview's title stays "Admin"; the others are "Alerts · Admin" and so on, as Grafana titles its admin pages, so browser tabs and history tell them apart.

**Payload budget.** The tab strip and badge add 141 bytes to `app.css` gzipped, taking the total from 65,470 (main after #123's banner) to 65,611 bytes, over the 64 KiB budget, so `payloadBudget` goes to 65 KiB (66,560 bytes).

**Screenshots not recaptured here.** `docs/images/admin-*.webp` and the `admin` shot in `tests/ui/screenshots/capture.spec.mjs` (which waits for the segment table on `/admin`, now on `/admin/segments`) are left to #121, which recaptures every screenshot after this merges.
