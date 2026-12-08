# Documentation screenshots

The screenshots in `docs/images/` are generated, not hand-captured. Rerun the harness whenever the UI changes visibly and commit the refreshed images alongside the UI change.

## Regenerating

Requirements: Docker with the compose plugin. Nothing else is installed on the host.

```bash
make screenshots
```

This builds two images, runs them, writes `docs/images/<shot>-<theme>.webp`, and tears everything down. Each run starts from an empty data dir, so the output depends only on the code and the seed, not on anything left over from a previous run. Timestamps in the images are relative to when the harness runs.

Useful overrides, passed as environment variables to `make`:

| Variable | Default | Effect |
| --- | --- | --- |
| `SHOTS` | all | Comma-separated subset to capture, e.g. `SHOTS=admin,search`. |
| `THEMES` | `light,dark` | Comma-separated subset of themes. |
| `SEED` | `42` | RNG seed for the seeded history. |
| `SEED_SPAN` | `24h` | How much history to seed. |
| `FEED_RATE` | `6` | Live events per second while capturing. |

The [`screenshots` workflow](../../.github/workflows/screenshots.yml) runs the same target on demand (Actions tab, "Run workflow") and uploads the images as a build artifact. It does not commit them.

## How it works

Everything lives in `scripts/screenshots/` and `cmd/demodata`.

1. **`logpond` container** (`Dockerfile.logpond`) builds Logpond and `demodata` the same way the release image does, with the config in `demo.yaml`. Its `entrypoint.sh`:
   - runs `demodata seed`, which writes the seeded history (24h by default) into the empty data dir. Each past hour is written through the real segment manager with a clock pinned inside that hour and then sealed to Parquet, so the catalog, manifests and sealed files match what a long-running instance would have. Events go through the same extractor as `POST /ingest/{source}`. Writing history over HTTP would not work: Logpond files backdated events into the current segment and tags them `logpond_late`.
   - starts Logpond, which recovers the still-open current hour as its active segment.
   - runs `demodata feed`, which posts a few events per second with the current time so the live tail has something to stream.
2. **`capture` container** (`Dockerfile.capture`) runs `capture.mjs` with Playwright's Chromium at 1440x900 (1440x1600 for the admin view) and a device scale factor of 2, in UTC and `en-US`. For each theme it sets `localStorage["logpond.theme"]`, drives each page into the state worth showing, takes a PNG, and converts it to WebP with `cwebp`. Any shot that fails to reach its expected state fails the run.

The generated data models a small shop on a Dokku host: `web`, `api`, `worker`, `billing`, `auth` and `scheduler` services across three hosts, with HTTP attributes (`http.method`, `http.endpoint`, `http.status_code`), a daily traffic curve, and a 25-minute payment-gateway incident a few hours back that makes the error counts worth looking at. `demo.yaml` adds the `endpoint` and `status_code` custom facets from the [facets guide](../facets.md).

`demodata` is also useful on its own for poking at the UI locally:

```bash
go run ./cmd/demodata seed -config /path/to/config.yaml -span 24h   # before starting Logpond, empty data_dir
go run ./cmd/demodata feed -url http://localhost:8080 -rate 5         # while Logpond runs
```

## Adding or changing a shot

Shots are defined in the `SHOTS` map in `scripts/screenshots/capture.mjs`. Each entry has a `prepare(page)` function that navigates and waits for the state to capture, plus an optional `viewport` (to override the default 1440x900) or `fullPage: true`. Add an entry, run `SHOTS=<name> make screenshots`, then embed both themes where the image belongs:

```html
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/<name>-dark.webp">
  <img alt="Describe what the screenshot shows" src="images/<name>-light.webp">
</picture>
```

Paths are relative to the Markdown file: `images/...` from files in `docs/`, `docs/images/...` from the top-level `README.md`.

## Versions

Playwright is pinned exactly in `scripts/screenshots/package.json` and its lockfile, and that version alone selects the Chromium build. The Node base image pins the OS and fonts. Dependabot watches both, plus the Go base image in `Dockerfile.logpond`. Rerun the harness after merging one of those bumps, since font or browser changes can shift rendering slightly.
