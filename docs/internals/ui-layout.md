# UI layout and extension points

The web UI in `internal/ui` is split so that a feature adds its own files instead of editing lists that other features also edit. A feature can add JavaScript, CSS, template fragments, UI and API routes, and icons without touching a shared file. This page lists where each piece goes.

## File naming

First-party asset files start with a number, which sets their load order:

- Core files use `00-` to `09-`, for example `js/03-facets.js`.
- Feature files use the feature's issue number and a short slug, for example `js/37-saved-queries.js`, `css/37-saved-queries.css` and `templates/slots/search-toolbar/37-saved-queries.html`. Feature files therefore load after the core files.

Go files have no number: name them after the feature, for example `internal/ui/saved_queries.go`.

## JavaScript

Source files live in `internal/ui/static/js/`. The server concatenates every `*.js` file there, in file name order, into one asset at `/static/js/app.js` and minifies it (`assetBundles` and `buildBundle` in `internal/ui/static.go`; see [minifying](#minifying-fonts-and-the-payload-budget)). The head template loads only that bundle, before Alpine, so the page still makes one request and every `alpine:init` listener is attached before Alpine starts. Adding a file needs no other edit.

Core files:

| File | Contents |
| --- | --- |
| `00-theme.js` | `themeController` |
| `01-search-view.js` | `searchView` |
| `02-search-bar.js` | `searchBar` |
| `03-facets.js` | `composeFacetToken`, `findFacetToken`, `stripFacetToken`, `syncFacetChecks` |
| `04-tail.js` | `tailView` |
| `05-admin.js` | `adminView` |
| `06-timestamps.js` | `renderLocalTimes` and its listeners |

Rules for a feature file:

- Register Alpine components from the file's own listener: `document.addEventListener("alpine:init", () => { Alpine.data("savedQueries", () => ({ ... })); });`.
- The bundle is one classic script, so every file shares one global scope. Top-level `function` declarations are visible to every file, which is how a feature calls a core helper such as `composeFacetToken`. Give top-level names a feature prefix, and keep private state inside a function or block, since two files declaring the same top-level `const` or `let` is a syntax error that stops the whole bundle.
- Do not add `<script>` tags for first-party code.

Unit tests: `tests/ui/unit/load-app.mjs` concatenates the files the same way as the server, without minifying, so `loadApp()` sees every file. Put a feature's tests in its own file, `tests/ui/unit/<issue>-<slug>.test.mjs`, including a check that its components register. `app.test.mjs` covers the core files.

## CSS

Source files live in `internal/ui/static/css/` and are concatenated and minified the same way into `/static/css/app.css`. Feature rules come after the core rules in the cascade. Core files:

| File | Contents |
| --- | --- |
| `00-base.css` | Plex Mono `@font-face`, every design token (light and dark), reset, focus ring, utilities (`.muted`, `.caption`, `.card`) |
| `01-topbar.css` | masthead top bar, status pills and dots, icon buttons |
| `02-controls.css` | buttons (primary, secondary, danger, busy shimmer), inputs, checkboxes |
| `03-search.css` | view padding, search form, search bar, suggestions, count indicator |
| `04-facets.css` | search body layout and facet sidebar |
| `05-results.css` | result list, rows, level chips, empty and placeholder states |
| `06-tail.css` | live tail |
| `07-admin.css` | admin view |
| `08-modals.css` | modals |
| `09-errors.css` | inline errors, reduced motion |

### Tokens and components for new features

The UI uses the Tide look (PRD §12). Every design token lives in `00-base.css`; each colour is `light-dark(<light>, <dark>)`, so a feature that uses tokens follows the Auto, Light and Dark themes with no theme rules of its own. Never write a raw colour, an Open Props token (Open Props is gone) or a font stack in a feature file. `missingCustomProps` stops the server at startup when a source reads `var(--name)` that nothing defines.

| Need | Use |
| --- | --- |
| Page, card, popover, dialog background | `--bg-page`, `--bg-surface` (cards, popovers, menus, dialogs), `--bg-panel` (nested panels, expanded rows), `--bg-field` (inputs) |
| Row hover | `--bg-row-hover` |
| Borders | `--border-subtle` (cards, rows, popovers), `--border-strong` (buttons, the search bar) |
| Text | `--text-body`, `--text-muted` (also captions and table headers), `--link` for link-coloured text |
| Accent | `--accent-fill` for fills and checkboxes (with `--accent-on` text), `--accent` only for decorative marks (underlines, chart bars, outlines), `--accent-soft` for highlighted backgrounds |
| Status | `--text-ok`, `--text-warn`, `--text-danger` for words; `--status-healthy`, `--status-degraded`, `--status-failing` for dots, borders and bars |
| Badges | `.level-chip` with `--level-error-text` on `--level-error-bg` (and the same pair for `debug`, `info` and `warn`); Admin's `.state-badge` and `.al-state` follow the same shape |
| Type | `--font-sans`, `--font-mono` (log text, timestamps, queries, code), `--logpond-text-xs/sm/base/md` |
| Spacing, radii | `--size-px-1` to `--size-px-5` (4, 8, 16, 20, 24px); `--logpond-radius-control` (6px), `--logpond-radius-card` (8px), `--logpond-radius-modal` (10px) |
| Shadows | `--shadow-card` (cards), `--shadow-pop` (popovers, menus), `--shadow-modal` (dialogs, drawers), `--scrim` behind a modal |
| Focus | nothing: `:focus-visible` already draws `--focus-ring` on every control. Inside a box that clips (`overflow: hidden`) or a full-width row, draw it inset: `box-shadow: inset 0 0 0 1px var(--accent-fill), inset 0 0 0 3px var(--accent-soft)`. Never remove a focus style without drawing another. |
| Masthead controls | `--masthead`, `--masthead-ink`, `--masthead-ink-strong`, `--masthead-line`, `--masthead-on` (a control in the `topbar-controls` slot sits on the dark bar in both themes) |
| Chart marks | `--chart-bar` |

Classes to reuse instead of restyling: `.btn` (secondary), `.btn btn-primary` (one per screen or dialog, its main action), `.btn btn-danger`, `.icon-btn`, `.card`, `.caption` (small uppercase label), `.muted`, `.level-chip`, `.modal-overlay` and `.modal`. A popover or menu is a `--bg-surface` box with a `--border-subtle` border, `--logpond-radius-card` and `--shadow-pop` (see `.more-menu-list` or `.display-menu-panel`).

When a feature adds a new text/background pair, add it to `TestThemeContrast` in `internal/ui/contrast_test.go`, which checks WCAG AA (4.5:1 text, 3:1 marks) for both themes.

## Minifying, fonts and the payload budget

The server builds every served asset once, at startup, in `newStaticHandler` (`internal/ui/static.go`):

- `app.js` and `app.css` are the concatenated sources described above, then minified (`minifyBundle` in `internal/ui/minify.go`, using `github.com/tdewolff/minify/v2`). The JS minifier drops comments and whitespace and shortens names local to a function or block, but never renames a top-level declaration, so the helpers that files and templates share keep their names (`TestMinifyBundle_KeepsTopLevelNames` checks this against the real sources). The sources in the repo stay readable, and the Vitest unit tests load them, not the minified bundle. A syntax error in a source file stops the server at startup.
- Every custom property is defined in Logpond's own CSS (there is no Open Props since #115). If a CSS or JS source or a template reads `var(--name)` without a fallback and no source defines `--name`, the server refuses to start and names the property (`missingCustomProps` in `internal/ui/customprops.go`).
- IBM Plex Mono is vendored by `scripts/vendor.sh` from the `@fontsource/ibm-plex-mono` package pinned in `internal/ui/package.json`: the Latin subset in Regular, Medium and SemiBold (`vendor/ibm-plex-mono-latin-{400,500,600}-normal.woff2`, 45,140 bytes together, already compressed) and its licence (`vendor/ibm-plex-mono-OFL.txt`), which the SIL OFL requires to ship with the fonts. `00-base.css` declares them with `font-display: swap`. They are served like the other vendored files, with the year-long `max-age`.
- `/static/vendor/htmx-ws.js` is the minified upstream build (`dist/ws.min.js`), fetched by `scripts/vendor.sh`.
- `scripts/vendor.sh` takes every vendored file from its package's npm tarball, at the `resolved` URL in `internal/ui/package-lock.json`, after checking the tarball against the lockfile's `integrity` hash. Verified tarballs stay in `.vendor-cache/` (gitignored, but part of the Docker build context), and a cached tarball that still matches is used without the network, so builds keep working when the registry is down. Downloads retry with backoff. `make vendor-test` checks the offline paths.

Every asset keeps its served path and gets an ETag of its served bytes, so conditional requests still get a 304.

`TestStaticPayload_UnderBudget` (`internal/ui/payload_test.go`) loads every `/static/` asset the head template links, gzips each at level 6 (the standard library's default level) with `github.com/klauspost/compress/gzip` and fails when the total is over `payloadBudget` (PRD §3.1 asks for about 60KB). Go 1.27 replaced `compress/flate`'s encoder with klauspost/compress's, so the standard library gives the same assets different sizes on Go 1.26 and Go 1.27; klauspost/compress, pinned in `go.mod`, gives the same sizes on every toolchain (#343). A klauspost/compress bump that fails the test means the compressor changed, not the UI. The test logs each asset's size, so `go test ./internal/ui -run TestStaticPayload -v` prints the current numbers. The vendored files are gitignored, so on a checkout without them the test skips; with `CI` set it fails instead, and the `ci` workflow runs `scripts/vendor.sh` before `go test`. When a change has to go over the budget, raise `payloadBudget` in the same pull request and say why. #157 (sign-in, the Users and Audit log tabs, the Alerts page and creator grouping), merged after #154's promoted fields, raised it to 69 KiB, #156's rehydrate dialog to 71 KiB, and #142's size tags, loading skeleton and "Show all" clamp to 72 KiB, and #321's free-text editor and search-term reader (74,367 bytes) to 76 KiB, which the user chose to leave room for the next few UI changes. Those figures were measured with Go 1.26's encoder; #343's switch to klauspost/compress measured the same assets at 76,888 bytes, and the user raised the budget to 100 KiB. The fonts are not in the total: the head template does not link them, and the browser fetches a weight only when a page first uses it.

## Template slots

A slot is a named place in a host template that renders every fragment in `internal/ui/templates/slots/<slot>/`, in file name order. An empty or missing folder renders nothing. A feature adds markup to a page by adding a fragment file; it does not edit the host template.

| Slot | Host template | Position | Fragment data |
| --- | --- | --- | --- |
| `topbar-controls` | `fragments/topbar.html` (every page) | after the archive status pill, before the theme toggle | `pageData` (`.Title`, `.View`, `.Archive`, `.Page`, `.Auth`, `.AlertsFiring`) |
| `search-time-row` | `search.html` | at the end of the time range row, after the custom From and To inputs | `pageData` |
| `facets-sidebar` | `search.html` | at the top of the facet sidebar, before `#facets`, outside the search form | `pageData` |
| `facet-header-actions` | `fragments/facet.html` | inside each facet's `<header>`, after the toggle button (the #154 facet menu) | `facetView` |
| `search-toolbar` | `search.html` | in the submit row, right after the Search button | `pageData` |
| `search-below-bar` | `search.html` | inside the search form, between the search bar row and the submit row | `pageData` |
| `results-header-actions` | `fragments/result_list.html` | inside `<header class="result-header">`, after the match summary | `resultsView` (`.Events`, `.Stats`, `.NextCursor`, `.RequestB64`, `.Sidebar`, `.IsAdmin`) |
| `results-above-list` | `fragments/result_list.html` | after the result header, before the rows or the empty state | `resultsView` |
| `row-detail-actions` | `fragments/result_row.html` | at the end of an expanded row's detail, after the raw payload | `eventView` (the row's event) |
| `row-attr-actions` | `fragments/result_row.html` | inside each `<dd>` of an expanded row's attribute list, after the value: `source`, `host` and every attribute | `attrSlotData` (`.Event`, `.Field`, `.Key`, `.Value`) |
| `page-overlays` | `search.html`, `tail.html`, `admin.html`, `alerts.html` | after `</main>`, before `</body>` | `pageData` (check `.View` to target one page) |
| `search-more-menu` | `slots/search-toolbar/43-search-share.html` | inside the "More" menu next to Search, after its own items | `pageData` |
| `save-query-dialog` | `slots/search-toolbar/37-saved-queries.html` | inside the Save query popover, after Freeze times, before Cancel and Save | `pageData` |
| `admin-overview` | `admin.html` | at the end of the Admin Overview tab (`/admin`), after Archive backend | `pageData` (`.Page` is `adminPage`) |
| `admin-segments` | `admin.html` | at the end of the Admin Segments tab (`/admin/segments`), after the Segments section | `pageData` |
| `admin-facets` | `admin.html` | at the end of the Admin Facets tab (`/admin/facets`), after the Facets section | `pageData` |
| `admin-sources` | `admin.html` | at the end of the Admin Sources tab (`/admin/sources`, #160; its Extraction rules section is #159's `fragments/sources_extract.html`), after the sources pane | `pageData` |
| `admin-users` | `admin.html` | at the end of the Admin Users tab (`/admin/users`, shown only with sign-in on), after the users pane | `pageData` |
| `admin-audit` | `admin.html` | at the end of the Admin Audit log tab (`/admin/audit`), after the audit pane | `pageData` |
| `alerts-page` | `alerts.html` | the body of the Alerts page (`/alerts`); #80's Alerts list is its only fragment (#157 moved it from the Admin Alerts tab) | `pageData` (`.Page` is `alertsPage`) |

The Admin page is split into tabs (#124; #157 moved Alerts to its own `/alerts` page and added Users and Audit log), each its own URL and its own server-rendered page, so each tab has its own slot and a fragment renders only on its tab. `adminPage` fills only the active tab's data (`.Page.Tab` names it), so a fragment that needs, say, the segment list belongs in `admin-segments`. The tabs themselves are the `adminTabs` list in `internal/ui/pages.go`; adding a tab is a core change (a route, an entry there, a branch in `admin.html` and a slot). The Overview tab's Retention policy section (#158) is not a slot: `admin.html` includes `fragments/retention_policy.html` inside `#retention-policy`, and its own routes under `/ui/admin/retention/policy` swap that element as a whole (`internal/ui/retention_policy.go`, `158-retention.js`, `158-retention.css`).

A `save-query-dialog` fragment sits inside `savedQuerySave`'s scope, so it can read `open` and `name`. Just before posting, `savedQuerySave` dispatches a `saved-query-before-save` event on its root (`.sq-anchor`) with `detail.body`, the request body, and `detail.error`; a listener adds fields to the body, or sets `detail.error` to show that message and stop the save. Give its inputs no `name`, so the search form does not send them.

For `search-more-menu`, give each item `role="menuitem"` and `tabindex="-1"` (class `more-menu-item` matches the built-in items). It then joins the menu's arrow-key navigation, and the menu closes after a click on it.

For `row-attr-actions`, `.Field` is the search-syntax path for the row (`@http.status_code` for an attribute, `source` or `host` for a core field), `.Key` the label the row shows and `.Value` the displayed value. The slot names are listed in `slotNames` in `internal/ui/templates.go`. A folder under `templates/slots/` that is not a known slot fails at startup, so a typo does not silently render nothing.

A fragment file is a normal template. Its name is its path under `templates/`, so it can be wrapped in a matching `define` like the other fragments, or left unwrapped:

```html
{{define "slots/search-toolbar/37-saved-queries.html" -}}
<button type="button" class="btn">Save query</button>
{{- end}}
```

Templates that are not slot fragments, such as the body of an htmx response, go in `templates/fragments/` as usual, named after the feature (`fragments/saved_query_list.html`). Template helper funcs are listed in `loadTemplates` in `templates.go`; adding one is a shared edit, so prefer methods on the view type a fragment receives.

## Routes

The core routes stay in their tables: `Register` in `internal/ui/ui.go` and `New` in `internal/api/server.go`. A feature registers its routes from an `init` function in its own file with `registerRoutes`, which both packages provide (`routes.go`):

```go
// internal/ui/saved_queries.go
func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/ui/saved-queries", s.handleSavedQueries)
	})
}
```

```go
// internal/api/export.go
func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Post("/api/query/export", s.handleQueryExport)
	})
}
```

Feature routes run after the core routes, on the same router, so they get the same middleware (`CapturePeer`, `RealIP`, `Recoverer` and the #157 access check for every route). The UI `Router` interface has `Get`, `Post`, `Put`, `Patch`, `Delete` and `Handle`.

### Route policy

With sign-in on, every route gets an access level from its chi pattern, in `auth.Classify` (`internal/auth/policy.go`): open (`/healthz`, ingest, `/static/*`, sign-in), token-only (`/metrics`), viewer, or admin. A `GET` is viewer-level unless it is under `/admin`, `/ui/admin/` or `/api/admin/` (or one of the few admin routes outside them); a write is admin-level unless it is listed as a viewer write. So a new admin page or action needs nothing. A new viewer-level write (like saving a query) needs a line in `viewerWrites`, and a new `POST` that only reads (like a query) one in `readPosts`. A route that must refuse bearer tokens goes in `browserOnly`. `cmd/logpond/auth_routes_test.go` lists every route with its rule, so a new route fails that test until it is added there.

Templates get the sign-in state as `pageData.Auth` (fill it with `s.newPageData(r, title, view)` in a page handler), and `s.isAdmin(r)` is the one check for admin-only markup; `resultsView.IsAdmin` carries it into the results fragment.

### Recording changes in the audit log

The access middleware records every write request in the audit log after the handler runs: success for 2xx, failure (aggregated) for 4xx and 5xx. A handler names the entry with `audit.Annotate(r.Context(), "thing.verb", audit.Target{...}, details)` once it knows what it is changing, and `audit.SetChange(ctx, before, after)` for an update's diff; without it the entry is named after the route pattern. Background work calls `Recorder.Record` with `audit.System` as the actor. Actions are `<object>.<verb>` in lower case (`saved_query.create`, `user.update`, `rehydrated.delete`). Never put secrets in details: `audit.Change` drops password, secret, token and URL keys.

## Icons

Core icons are in `coreIcons` in `internal/ui/icons.go`. A feature adds Lucide icons from its own file with `registerIcons`, then uses them with `{{icon "name"}}`:

```go
func init() {
	registerIcons(map[string]template.HTML{
		"bookmark": lucide(`<path d="m19 21-7-4-7 4V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v16z"/>`),
	})
}
```

Two features may register the same name with the same markup. The same name with different markup panics at startup.

## Tests and docs

- Go tests go in the feature's own `_test.go` file.
- Playwright specs go in `tests/ui/e2e/<slug>.spec.mjs`. Keep helpers that only the feature uses in its spec file rather than in `fixtures.mjs`.
- Documentation screenshots: the `SHOTS` map in `tests/ui/screenshots/capture.spec.mjs` has one comment line per Phase 17 ticket. Add entries directly under your ticket's line.
- Divergences go in the ticket's own file under [notes/](notes/README.md), named `<issue>-<slug>.md`.

## What is still shared

Some changes still need a shared file, and should stay as small as possible: new fields on the UI `Server` or `Options` (`ui.go`) and their wiring in `cmd/logpond/main.go`, new fields on the view types in `view.go`, a new template func, and a new slot (`slotNames` plus the host template).
