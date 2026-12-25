# UI tests and documentation screenshots

`tests/ui/` holds everything that drives the web UI from outside the Go process:

- **End-to-end tests** (`e2e/`): Playwright specs that click through the Search, Live tail and Admin views of a real Logpond in headless Chromium.
- **Unit tests** (`unit/`): Vitest tests for the `app.js` bundle built from `internal/ui/static/js/*.js` (see [ui-layout.md](ui-layout.md)), run in a happy-dom window without a browser.
- **Documentation screenshots** (`screenshots/`): the Playwright project that generates `docs/images/`.

The end-to-end tests and the screenshots are two projects of one `@playwright/test` suite. They share one Docker stack, one Playwright pin and the fixtures in `fixtures.mjs`. The Go template tests in `internal/ui` check what the server renders. These tests check that the rendered page actually works once htmx and Alpine run in a browser.

## Running

Requirements: Docker with BuildKit and the compose plugin, Compose 2.17 or newer (the builds use `additional_contexts`). Nothing is installed on the host. Run the harness through `make`: it creates the cache directories the compose builds name as build contexts, and a plain `docker compose -f tests/ui/docker-compose.yml up` on a fresh checkout fails until they exist.

```bash
make ui-unit       # Vitest against app.js, no browser
make ui-test       # Playwright e2e project against a seeded stack
make screenshots   # regenerate docs/images/*.webp
```

`make ui-test` and `make screenshots` build two images, bring up a seeded Logpond, run one Playwright project, tear everything down, and exit with the project's status. Each run starts from an empty data dir, so results depend only on the code and the seed. Timestamps are relative to when the run starts.

Useful overrides, passed as environment variables to `make`:

| Variable | Applies to | Default | Effect |
| --- | --- | --- | --- |
| `GREP` | both | none | Only run tests whose title matches this regular expression, e.g. `GREP=tail make ui-test`. |
| `REPEAT_EACH` | both | none | Run each test this many times, e.g. `GREP=import REPEAT_EACH=5 make ui-test` to check that a new test fails reliably before its fix. |
| `SHOTS` | `screenshots` | all | Comma-separated subset to capture, e.g. `SHOTS=admin,search`. |
| `THEMES` | `screenshots` | `light,dark` | Comma-separated subset of themes. |
| `SEED` | both | `42` | RNG seed for the seeded history. |
| `SEED_SPAN` | both | `24h` | How much history to seed. |
| `FEED_RATE` | both | `6` | Live events per second while the tests run. |

## CI

The [`ui` workflow](../../.github/workflows/ui.yml) runs `make ui-unit` and `make ui-test` on pushes and pull requests that touch `internal/`, `cmd/`, `tests/ui/`, `go.mod`, `go.sum`, the root `Dockerfile`, `scripts/vendor.sh`, `scripts/ui-test-cache.sh`, `scripts/go-mod-cache.sh`, the three cache actions (`.github/actions/vendor/`, `.github/actions/ui-test-cache/`, `.github/actions/go-mod-cache/`) or the workflow itself. Docs-only and bats-only changes skip it. It is not a required check, since a required check with a paths filter would block the pull requests that skip it. The regular `ci` workflow stays browser-free.

In CI, a failing e2e test is retried once. A test that still fails keeps its trace, and the workflow uploads `tests/ui/test-results/` as the `ui-test-results` artifact. To read it, download and unzip the artifact, then from `tests/ui/`:

```bash
npx playwright show-report test-results/report
npx playwright show-trace test-results/artifacts/<test>/trace.zip
```

The trace has the DOM, network and console at every step. Running `npx playwright` there needs a local `npm ci` first. Use the same Playwright version as `package.json`, or the trace viewer may refuse the file. A local `make ui-test` writes the same directory.

The [`screenshots` workflow](../../.github/workflows/screenshots.yml) runs `make screenshots` on demand (Actions tab, "Run workflow") and uploads the images as an artifact. It does not commit them.

## Download caches

On a cold build the harness images download the vendored frontend assets (`scripts/vendor.sh`, from the npm registry), the Logpond builder's Go modules (`go mod download`, from proxy.golang.org), the harness's npm packages (`npm ci`) and the Playwright browsers (Playwright's browser CDN). Three caches let a build skip those downloads:

| Cache | Filled by | Holds | Read by |
| --- | --- | --- | --- |
| `.vendor-cache/` | `make vendor` | npm tarballs of the vendored assets, checked against `internal/ui/package-lock.json` | `scripts/vendor.sh` in every Logpond build, from the main build context |
| `.go-mod-cache/` | `make go-mod-cache` | Go module zips, `.mod` and `.info` files (no `.ziphash`, so Go checks every zip against `go.sum` when it reads it) | `go mod download` in both Logpond Dockerfiles, as the `gomodcache` build context |
| `.ui-test-cache/` | `make ui-test-cache` | an npm cache for `tests/ui/package-lock.json` (`npm/`) and the Playwright browsers (`ms-playwright/`) | `tests/ui/Dockerfile.playwright`, as the `uinpm` and `uibrowsers` build contexts |

All three are gitignored. The last two are dockerignored and reach only the builds that read them, through named build contexts, so the other builds don't send them. `make go-mod-cache` and `make ui-test-cache` run in the Dockerfiles' own Go and Node images, as you, in scratch folders inside the container: your `tests/ui/node_modules` and Go module cache are left alone. Each Dockerfile has an empty `FROM scratch` stage of the same name as each context, so a build without the context downloads as before. That makes the Logpond Dockerfiles, the root one included, BuildKit-only (`RUN --mount`).

Locally all three are opt-in: `make ui-test` doesn't fill them, and a checkout that never ran the fill targets builds and downloads exactly as before.

With all three warm, a build still needs the network for:

- Docker Hub, for base images that aren't already pulled (`golang`, `debian`, `node`).
- The Debian apt mirrors, for the Logpond builder's packages (`build-essential`, `curl`, `jq`, `openssl`) and the Playwright image's (`playwright install --with-deps`, `webp`, `fonts-noto-color-emoji`).
- In CI, the GitHub Actions cache service, to restore the caches at all.
- The npm registry, proxy.golang.org or Playwright's CDN for anything a cache misses: the first build after a lockfile, `go.sum` or Playwright change, or after CI evicts an entry.

The builder image sets `GOTOOLCHAIN=local`, so if `go.mod` ever asks for a newer Go than the builder image has, the build fails rather than downloading a toolchain; bump the image's `FROM` line.

A cached Go module zip that doesn't match `go.sum` fails `make go-mod-cache` and the build with a `checksum mismatch`; unlike `scripts/vendor.sh`, nothing evicts it. Delete `.go-mod-cache/` and fill it again.

In CI three composite actions restore the caches and run the fill steps on the runner: `.github/actions/vendor` before `make ui-test` (and in the `ci` workflow's `test` and `vendor` jobs), `.github/actions/go-mod-cache` before `make ui-test` and `make screenshots`, and `.github/actions/ui-test-cache` before `make ui-unit`, `make ui-test` and `make screenshots`. The release workflow uses the first two. `.vendor-cache/` is keyed on `internal/ui/package-lock.json` with a prefix fallback, since `scripts/vendor.sh` drops tarballs the lockfile no longer names. The other two are keyed on the runner's OS and arch and the files that decide their contents (`go.sum`, the root `Dockerfile` and the fill script; `tests/ui/package-lock.json`, `tests/ui/Dockerfile.playwright` and the fill script), with no fallback. Only pushes to main save any of them; pull requests and tags read what main left. The npm packages and Go modules are checked against their lockfile or `go.sum` when used. The browsers have no pinned checksum, so the main-only writes are what keep a pull request from planting one.

## How it works

Everything lives in `tests/ui/` and `cmd/demodata`.

1. **`logpond` container** (`Dockerfile.logpond`) builds Logpond and `demodata` the same way the release image does, with the config in `demo.yaml`. Its `entrypoint.sh`:
   - runs `demodata seed`, which writes the seeded history (24h by default) into the empty data dir. Each past hour is written through the real segment manager with a clock pinned inside that hour and then sealed to Parquet, so the catalog, manifests and sealed files match what a long-running instance would have. Events go through the same extractor as `POST /ingest/{source}`. Writing history over HTTP would not work: Logpond files backdated events into the current segment and tags them `logpond_late`.
   - starts Logpond, which recovers the still-open current hour as its active segment.
   - runs `demodata feed`, which posts a few events per second with the current time so the live tail has something to stream.
   A second container, **`logpond-archive`**, runs the same image with the files in `tests/ui/archive/` for the rehydrate spec (`e2e/rehydrate.spec.mjs`, the banner and the Segments tab's rehydrate and Extend dialog, run in order because they share the archived segments) and the `rehydrate-*` captures: two Logponds with a test-only script archive backend, one that can retrieve (port 8080) and one that can't (port 8081), each with seeded history whose older part has been archived and deleted locally. The spec reaches them through `ARCHIVE_URL` and `NO_RETRIEVE_URL`. Their configs set `expected_load.events_per_second` close to the seed's rate (1/s, the minimum): they take no ingest after the seed, so the disk check (#144) projects the open window from the expected load, and the default would refuse rehydrates with `429 disk_full` on a Docker disk with less than ~19GB free (#266).

   A third, **`logpond-auth`**, runs the same image with sign-in on (#157), a bootstrap admin, and the proxy user header trusted from the compose network's pinned subnet (`10.213.57.0/24`), so specs can sign in with a password or with `X-Forwarded-User`. Specs reach it through `AUTH_URL`. `global-setup.mjs` does the bootstrap admin's forced password change once before any worker starts; `tests/ui/e2e/auth157-setup.mjs` has the sign-in helpers. The other two services set `LOGPOND_AUTH_HIDE_UNAUTHENTICATED_BANNER` to keep the banner out of their specs and captures.

   A fourth, **`logpond-diskfull`**, runs the same image with the files in `tests/ui/diskfull287/` for the import refusal spec (`e2e/import-refusal.spec.mjs`, #287): no seeded history, and `storage.disk_reserve: 1000TB`, so free space is always below the reserve and every import is refused with `disk_full`. Its entrypoint only marks itself ready once `/healthz` answers `503` for the full disk, and exits otherwise. Specs reach it through `DISKFULL_URL`.
   Another, **`logpond-sources160`**, runs `tests/ui/sources160/entrypoint.sh` for the Sources tab spec (`e2e/sources160.spec.mjs`, #160) and the `admin-sources` shot: it starts once to create and use ingest tokens through the API, then restarts with a config that drops a source and puts one UI token's secret in another source's config, so the tab shows a conflict, config tokens and a source not in the config. The first start also sends events to `default` and `apps` saves two versions of UI extraction rules on `default`, and saves a `host` rule on `public` that the second start's config takes over, for the extraction rules spec (`e2e/extract159.spec.mjs`, #159), which edits `apps`, and the `admin-sources-rules` shot. Specs reach it through `SOURCES_URL`.
   Another, **`logpond-retention158`**, runs `tests/ui/retention158/entrypoint.sh` for the retention policy spec (`e2e/retention158.spec.mjs`, #158): its config sets none of the three retention values and a script archive backend, and it seeds 96h of history with `demodata seed -sealed-ago 2h`, so the seeded segments are outside retention's protected hour and a review can count them. It starts once to store a `max_size` through the API and archive the segments older than three days, then restarts with `LOGPOND_RETENTION_MAX_SIZE` set, so the stored value shows as ignored. `evaluation_interval` is 24h and nothing runs retention, so the spec's counts hold still; the spec is one serial story with no retries. Specs reach it through `RETENTION158_URL`.
2. **`playwright` container** (`Dockerfile.playwright`, target `playwright`) runs `npx playwright test --project "$PROJECT"` with Chromium at 1440x900, in UTC and `en-US`, against `http://logpond:8080`. Every service with sign-in off lists its own name in `LOGPOND_AUTH_ALLOWED_HOSTS`, or the specs get `403 host_not_allowed` (#412). It runs as the invoking user, so the screenshots in `docs/images/` and the reports in `tests/ui/test-results/` are not owned by root.
3. **`unit` image** (`Dockerfile.playwright`, target `unit`) has Node and the npm packages but no browser. `make ui-unit` builds and runs it directly, without the stack.

The generated data models a small shop on a Dokku host: `web`, `api`, `worker`, `billing`, `auth` and `scheduler` services across three hosts, with HTTP attributes (`http.method`, `http.endpoint`, `http.status_code`), a daily traffic curve, and a 25-minute payment-gateway incident a few hours back that makes the error counts worth looking at. `demo.yaml` adds the `endpoint` and `status_code` custom facets from the [facets guide](../facets.md).

`demodata` is also useful on its own for poking at the UI locally:

```bash
go run ./cmd/demodata seed -config /path/to/config.yaml -span 24h   # before starting Logpond, empty data_dir
go run ./cmd/demodata feed -url http://localhost:8080 -rate 5         # while Logpond runs
```

`seed -sealed-ago 2h` also moves each sealed segment's `sealed_at` that far back, so retention, which leaves segments sealed within the last hour alone, plans them:

```bash
go run ./cmd/demodata seed -config /path/to/config.yaml -span 96h -sealed-ago 2h
```

## Writing end-to-end tests

Import `test` and `expect` from `fixtures.mjs`, not from `@playwright/test`, so every test gets the shared fixtures:

- **`consoleErrors`** runs for every test on its own. It fails the test if the page logged a console error or threw an uncaught exception. That alone catches whole classes of breakage, such as Alpine components that never registered or an htmx request that failed. There is no allowlist: if a test trips it, find out why the page logged an error.
- **`theme`** is an option. Set it with `test.use({ theme: "dark" })` to seed `localStorage["logpond.theme"]` and the color-scheme media feature before the first navigation. Left unset, the page starts on its `auto` theme.

`fixtures.mjs` also has helpers for the common steps: `search(page, query, preset)`, `openRow(page, i)`, `startTail(page, filter)`, `tailServices(page)` and `waitForSwap(page, target, action)`. `waitForSwap` plants a marker element in `target` before running `action` and waits for htmx to replace it, so a test never mistakes the previous results for new ones. Use it around anything that triggers an htmx swap.

Rules that keep the suite reliable:

- **No exact counts.** The seed is fixed but timestamps are relative to the run, and `demodata feed` keeps adding events. Assert properties instead: every row is at the filtered level, the row count went up, only the filtered services arrived.
- **Wait on state, not time.** Use `expect` with its auto-retry, `expect.poll` for counts, and `waitForSwap`. A fixed `waitForTimeout` is only for asserting that nothing changes, like the stopped live tail.
- **Leave the server as you found it.** All tests share one Logpond, and two workers run files in parallel. A test that changes server state uses unique names and undoes its change, as the admin facet test does. Never click Run now, Archive or other destructive admin actions.
- **Live tail tests wait generously.** `FEED_RATE` spreads events across six services, so a filter on one or two services can take several seconds to collect rows. Two workers stay well under the default cap of 20 concurrent tail clients.

If a new test fails because of a real UI bug, fix the bug, or mark the test `test.fixme` with a link to a filed issue. Do not weaken the test until it passes.

## Writing unit tests

`unit/load-app.mjs` builds the `app.js` bundle the way the server does (every `internal/ui/static/js/*.js` file in name order) and loads it into a fresh happy-dom window, unchanged, with a fake `Alpine.data` that records each component factory, then dispatches `alpine:init`. `loadApp(html)` returns the window and a `component(name, magics)` helper that instantiates a component with the Alpine magics its methods use (`$el`, `$refs`, `$root`) bound onto it. The top-level helpers such as `composeFacetToken` are globals on the returned window.

Unit tests suit logic that is awkward to reach from a browser: token quoting, keyboard edge cases, and the live tail's socket handling driven by synthetic `htmx:wsOpen`, `htmx:wsClose` and `htmx:wsBeforeMessage` events. Behaviour that depends on htmx, Alpine and the server working together belongs in an e2e spec.

## Adding or changing a screenshot

Shots are defined in the `SHOTS` map in `tests/ui/screenshots/capture.spec.mjs`. Each entry has a `prepare(page)` function that navigates and waits for the state to capture, plus an optional `viewport` (to override the default 1440x900), `fullPage: true`, `auth: true` (capture from the `logpond-auth` stack), `baseURL` (capture from another service, such as `SOURCES_URL`), or `cleanup(page)`, which undoes what `prepare` changed on a stack after the capture or a failure (the `rehydrate-extend` shot evicts the segments it rehydrated). Every shot is captured at a device scale factor of 2 and converted from PNG to WebP with `cwebp`. Add an entry, run `SHOTS=<name> make screenshots`, then embed both themes where the image belongs:

```html
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/<name>-dark.webp">
  <img alt="Describe what the screenshot shows" src="images/<name>-light.webp">
</picture>
```

Paths are relative to the Markdown file: `images/...` from files in `docs/`, `docs/images/...` from the top-level `README.md`.

Regenerate the screenshots whenever the UI changes visibly, and commit the refreshed images with the UI change.

## Versions

`@playwright/test`, `vitest` and `happy-dom` are pinned exactly in `tests/ui/package.json` and its lockfile. The Playwright version alone selects the Chromium build. The Node base image in `Dockerfile.playwright` is the harness's only Node pin and also pins the OS and fonts. Dependabot watches all of these, plus the Go base image in `Dockerfile.logpond`. After merging one of those bumps, rerun `make screenshots`, since font or browser changes can shift rendering slightly.
