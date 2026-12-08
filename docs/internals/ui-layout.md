# UI layout and extension points

The web UI in `internal/ui` is split so that a feature adds its own files instead of editing lists that other features also edit. A feature can add JavaScript, CSS, template fragments, UI and API routes, and icons without touching a shared file. This page lists where each piece goes.

## File naming

First-party asset files start with a number, which sets their load order:

- Core files use `00-` to `09-`, for example `js/03-facets.js`.
- Feature files use the feature's issue number and a short slug, for example `js/37-saved-queries.js`, `css/37-saved-queries.css` and `templates/slots/search-toolbar/37-saved-queries.html`. Feature files therefore load after the core files.

Go files have no number: name them after the feature, for example `internal/ui/saved_queries.go`.

## JavaScript

Source files live in `internal/ui/static/js/`. The server concatenates every `*.js` file there, in file name order, into one asset at `/static/js/app.js` and minifies it (`assetBundles` and `buildBundle` in `internal/ui/static.go`; see [minifying](#minifying-open-props-and-the-payload-budget)). The head template loads only that bundle, before Alpine, so the page still makes one request and every `alpine:init` listener is attached before Alpine starts. Adding a file needs no other edit.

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
| `00-base.css` | role tokens, light and dark themes, reset, utilities |
| `01-topbar.css` | top bar, status pills and dots, icon buttons |
| `02-controls.css` | buttons and inputs |
| `03-search.css` | view padding, search form, search bar, suggestions, count indicator |
| `04-facets.css` | search body layout and facet sidebar |
| `05-results.css` | result list, rows, level chips, empty and placeholder states |
| `06-tail.css` | live tail |
| `07-admin.css` | admin view |
| `08-modals.css` | modals |
| `09-errors.css` | inline errors, reduced motion |

Use the role tokens from `00-base.css` (`--bg-panel`, `--text-muted`, `--accent` and so on) so a feature follows the light and dark themes.

## Minifying, Open Props and the payload budget

The server builds every served asset once, at startup, in `newStaticHandler` (`internal/ui/static.go`):

- `app.js` and `app.css` are the concatenated sources described above, then minified (`minifyBundle` in `internal/ui/minify.go`, using `github.com/tdewolff/minify/v2`). The JS minifier drops comments and whitespace and shortens names local to a function or block, but never renames a top-level declaration, so the helpers that files and templates share keep their names (`TestMinifyBundle_KeepsTopLevelNames` checks this against the real sources). The sources in the repo stay readable, and the Vitest unit tests load them, not the minified bundle. A syntax error in a source file stops the server at startup.
- `/static/vendor/open-props.min.css` is the vendored Open Props trimmed to the custom properties Logpond uses (`trimOpenProps` in `internal/ui/openprops.go`). A property is kept when its name appears anywhere in the CSS or JS sources or the templates, together with the properties its value refers to, so a token set from a `style` attribute or from JS is kept too. Keyframes are kept only when something names them. If a source reads `var(--name)` without a fallback and neither Open Props nor any source defines `--name`, the server refuses to start and names the property. A feature needs no edit to use another Open Props token: it is picked up on the next start. Since the trimmed copy changes with Logpond's sources, it gets the short first-party `max-age` instead of the year-long one the other vendored files get.
- `/static/vendor/htmx-ws.js` is the minified upstream build (`dist/ws.min.js`), fetched by `scripts/vendor.sh`.

Every asset keeps its served path and gets an ETag of its served bytes, so conditional requests still get a 304.

`TestStaticPayload_UnderBudget` (`internal/ui/payload_test.go`) loads every `/static/` asset the head template links, gzips each at the default level and fails when the total is over `payloadBudget` (PRD §3.1 asks for about 60KB). The test logs each asset's size, so `go test ./internal/ui -run TestStaticPayload -v` prints the current numbers. The vendored files are gitignored, so on a checkout without them the test skips; with `CI` set it fails instead, and the `ci` workflow runs `scripts/vendor.sh` before `go test`. When a change has to go over the budget, raise `payloadBudget` in the same pull request and say why.

## Template slots

A slot is a named place in a host template that renders every fragment in `internal/ui/templates/slots/<slot>/`, in file name order. An empty or missing folder renders nothing. A feature adds markup to a page by adding a fragment file; it does not edit the host template.

| Slot | Host template | Position | Fragment data |
| --- | --- | --- | --- |
| `topbar-controls` | `fragments/topbar.html` (every page) | after the archive status pill, before the theme toggle | `pageData` (`.Title`, `.View`, `.Archive`, `.Page`) |
| `search-time-row` | `search.html` | at the end of the time range row, after the custom From and To inputs | `pageData` |
| `facets-sidebar` | `search.html` | at the top of the facet sidebar, before `#facets`, outside the search form | `pageData` |
| `search-toolbar` | `search.html` | in the submit row, right after the Search button | `pageData` |
| `search-below-bar` | `search.html` | inside the search form, between the search bar row and the submit row | `pageData` |
| `results-header-actions` | `fragments/result_list.html` | inside `<header class="result-header">`, after the match summary | `resultsView` (`.Events`, `.Stats`, `.NextCursor`, `.RequestB64`, `.Sidebar`) |
| `results-above-list` | `fragments/result_list.html` | after the result header, before the rows or the empty state | `resultsView` |
| `row-detail-actions` | `fragments/result_row.html` | at the end of an expanded row's detail, after the raw payload | `eventView` (the row's event) |
| `row-attr-actions` | `fragments/result_row.html` | inside each `<dd>` of an expanded row's attribute list, after the value: `source`, `host` and every attribute | `attrSlotData` (`.Event`, `.Field`, `.Key`, `.Value`) |
| `page-overlays` | `search.html`, `tail.html`, `admin.html` | after `</main>`, before `</body>` | `pageData` (check `.View` to target one page) |
| `search-more-menu` | `slots/search-toolbar/43-search-share.html` | inside the "More" menu next to Search, after its own items | `pageData` |
| `save-query-dialog` | `slots/search-toolbar/37-saved-queries.html` | inside the Save query popover, after Freeze times, before Cancel and Save | `pageData` |
| `admin-sections` | `admin.html` | at the end of the admin page, after the Segments section | `pageData` |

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

Feature routes run after the core routes, on the same router, so they get the same middleware (`RealIP` and `Recoverer` for every route). The UI `Router` interface has `Get`, `Post`, `Put`, `Patch`, `Delete` and `Handle`.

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
