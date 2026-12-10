# Documentation

Complete documentation for Logpond, a single-container log search service for Dokku hosts.

## Getting started

- [Getting Started](getting-started.md) - what Logpond is, install, ship your first event, and search it.
- [Dokku Deployment](dokku-deployment.md) - the production walk-through: app create, storage mount, Vector sink, upgrades, backups.

## Reference

- [Configuration](configuration.md) - YAML and environment-variable settings, including which keys hot-reload.
- [API Reference](api-reference.md) - every public `/api/*` endpoint with request and response shapes.
- [Metrics and Health](metrics-and-health.md) - `/healthz`, `/metrics`, and the memory watchdog.

## Guides

- [Sources and Extraction](sources-and-extraction.md) - defining ingest sources and mapping incoming JSON to core fields.
- [Fluent Bit](fluent-bit.md) - shipping logs to Logpond with Fluent Bit, on one host and on k3s.
- [Search View](search-view.md) - running searches, reading results, and the actions on the search page.
- [Search Syntax](search-syntax.md) - the Datadog-style query language used by the search bar and `POST /api/parse-query`.
- [Facets](facets.md) - the sidebar's faceted browsing, built-in facets, and adding your own.
- [Retention](retention.md) - keeping disk usage bounded with `max_age` and `max_size`.
- [Archival](archival.md) - the S3 backend, the script backend, and how segments leave the local disk.
- [Rehydration and Import](rehydration-and-import.md) - pulling archived segments back into the UI and sideloading Parquet directly.
- [Reading Segments](reading-segments.md) - searching sealed or archived Parquet files from the command line with `logpond read`, without the service.
- [Live Tail](live-tail.md) - the WebSocket stream of matching events as they ingest.
- [Alerts](alerts.md) - alerting on a saved query's result count by webhook or script.

## Operations

- [Authentication](authentication.md) - turning on sign-in, users and roles, API tokens, auth proxies, and the audit log.
- [Troubleshooting](troubleshooting.md) - symptom-indexed responses to the most common operator issues.
- [Soak Test](soak-test.md) - the operator playbook for the 7-day load run that gates v1 releases.

## Internals

Spec and dev-process docs live in [`internals/`](internals/). They are not required reading for running Logpond.
