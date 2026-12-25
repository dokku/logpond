# Dokku deployment

Logpond ships as a standard Dokku app. Dokku's `logs` plugin has built-in Vector support: setting a `vector-sink` (globally or per-app) starts a Vector container that ships Docker container logs to whatever you point it at. Logpond is just the other end of that pipe.

This page walks through deploying Logpond, wiring Dokku's Vector sink to its ingest endpoint, and avoiding the obvious pitfall of Logpond shipping its own logs back to itself.

## Dokku's Vector source, briefly

When Dokku's Vector sink is active, every container's log line becomes one JSON event with this shape:

| Field                       | Description                                                  |
| --------------------------- | ------------------------------------------------------------ |
| `message`                   | The log line itself                                          |
| `container_name`            | Docker container name (Dokku-generated, like `web.1.<hash>`) |
| `container_id`              | Docker container ID                                          |
| `image`                     | Image name                                                   |
| `host`                      | The Dokku host's hostname                                    |
| `label`                     | Docker labels, keyed by label name. The `com.dokku.app-name` key holds the Dokku app name (for example `myapp`) |
| `timestamp`                 | Time Docker received the log line                            |

Knowing the field names matters because Logpond extracts the Dokku **app name** out of the `label` object's `com.dokku.app-name` key, with the path `label."com.dokku.app-name"`, and puts it on the row as `service`. The quotes keep the dots inside the label key (see [Paths](sources-and-extraction.md#paths)). That is what makes the sidebar's `service` facet read "filter by Dokku app." If Dokku is set to ship the app name under a label alias instead, use `label."<alias>"`.

The other Docker labels stay in the event's attributes under `label`, keyed by their full name, so the same quoting reaches them in the search bar, custom facets and promoted attributes (see [Keys that contain dots](search-syntax.md#keys-that-contain-dots)). For example, `@label."com.dokku.process-type":web` finds the events of an app's `web` processes, a custom facet with `field: 'attributes.label."com.dokku.process-type"'` counts events by process type, and `promoted_attributes` can promote that field. Written without the quotes, `@label.com.dokku.process-type` looks for nested `com`, `dokku` and `process-type` objects and finds nothing.

## 1. Deploy Logpond as a Dokku app

### Step 1: create the app and persistent storage

```bash
dokku apps:create logpond
dokku domains:set logpond logpond.example.com

dokku storage:ensure-directory logpond
dokku storage:mount logpond /var/lib/dokku/data/storage/logpond:/data
dokku ps:set logpond stop-timeout-seconds 60
dokku checks:disable logpond
```

The `/data` bind mount holds the SQLite catalog, the active DuckDB segment, sealed Parquet files, and rehydrated segments. Without it everything disappears on `dokku ps:rebuild`. Pinning the storage path under `/var/lib/dokku/data/storage/logpond` matches Dokku's convention so your host backups already cover it. The 60-second stop timeout lets Logpond finish a background checkpoint before it exits (see [troubleshooting](troubleshooting.md#stopping-takes-longer)).

`checks:disable` makes Dokku stop the old container before it starts the new one on a deploy or restart, so the old Logpond has written its [ingest journal](troubleshooting.md#the-ingest-journal) and closed its files before the new one starts. The cost is a short gap in ingest during the deploy, which Vector's buffer covers.

Logpond also locks `/data` (the file `/data/logpond.lock`): a second Logpond on the same data directory waits until the first has stopped (see [Waiting for the data directory lock](troubleshooting.md#waiting-for-the-data-directory-lock)). So Dokku's default zero-downtime deploy is safe too, but no faster: the new container waits for the lock, passes Dokku's default checks (it stays running; the `port listening check` failure Dokku prints is only a warning), and Dokku then switches traffic to it and stops the old container, which writes its journal and exits; only then does the new one start serving. Ingest pauses for about as long as with `checks:disable`. Dokku 0.38 and later signal the old container right after the checks; earlier versions wait `wait-to-retire` first (60 seconds; `dokku checks:set logpond wait-to-retire <seconds>` lowers it), which lengthens the pause. `dokku checks:skip logpond` skips the 10-second check. With checks enabled, do not add a healthcheck on `/healthz` to `app.json`: a new container waiting for the lock cannot pass it, so every deploy fails and the old container keeps running. Keep `web` scaled to 1 (`dokku ps:scale logpond web=1`); a second `web` container would wait for the lock for as long as the first runs.

The lock only protects a deploy when the running Logpond already takes it. Keep `checks:disable` for the deploy that upgrades to a version with the lock, and for a downgrade to a version without it.

When you limit Logpond's CPU with `dokku resource:limit --cpu`, Dokku uses a quota (Docker's `--cpus`). A one-CPU quota stalls ingest during seals, so the p99 your senders see goes over 50ms while Logpond's own histogram stays under it (see [CPU limits and ingest latency](configuration.md#cpu-limits-and-ingest-latency)). Give Logpond two CPUs of quota, or a whole core:

```bash
# two CPUs of quota
dokku resource:limit --cpu 2 logpond
```

Or a whole core, with no `--cpu` limit set (`dokku resource:limit-clear logpond` removes one, along with any other resource limits):

```bash
dokku docker-options:add logpond deploy "--cpuset-cpus 1"
dokku config:set logpond GOMAXPROCS=2
```

Or keep one CPU with a 10ms quota period, again with no `--cpu` limit set:

```bash
dokku docker-options:add logpond deploy "--cpu-period 10000 --cpu-quota 10000"
```

These were measured with the data on a local disk; on a network block volume the volume's stalls can keep the p99 over 50ms anyway.

### Step 2: configure with environment variables

With sign-in off, the default, Logpond answers only to `localhost`, IP addresses and the host names you list. Dokku doesn't pass an app's domains to its container, so list them yourself, or the UI and API answer `403 host_not_allowed`:

```bash
dokku config:set logpond LOGPOND_AUTH_ALLOWED_HOSTS=logpond.example.com
```

List every domain you use, separated by commas (`dokku domains:report logpond --domains-app-vhosts` prints them), and set it again when you change the domains. Add `logpond.web` if another container calls the API or scrapes `/metrics` by that name; Vector's ingest doesn't need it. With [sign-in on](#step-6-turn-on-sign-in) the setting isn't used. See [With sign-in off](authentication.md#with-sign-in-off).

For a typical S3-backed deployment (Cloudflare R2 shown - swap the endpoint for AWS or MinIO):

```bash
dokku config:set logpond \
  LOGPOND_LOG_LEVEL=info \
  LOGPOND_RETENTION_MAX_AGE=30d \
  LOGPOND_RETENTION_MAX_SIZE=10GB \
  LOGPOND_ARCHIVE_BACKEND=s3 \
  LOGPOND_ARCHIVE_S3_ENDPOINT=https://abc.r2.cloudflarestorage.com \
  LOGPOND_ARCHIVE_S3_BUCKET=logs-archive \
  LOGPOND_ARCHIVE_S3_PREFIX=logpond/ \
  LOGPOND_ARCHIVE_S3_REGION=auto \
  LOGPOND_ARCHIVE_S3_ACCESS_KEY_ID=... \
  LOGPOND_ARCHIVE_S3_SECRET_ACCESS_KEY=... \
  LOGPOND_SOURCES_JSON='[{"name":"dokku","extract":{"timestamp":["timestamp"],"message":["message"],"service":["label.\"com.dokku.app-name\""],"host":["host"]}}]' \
  LOGPOND_FACETS_JSON='[{"name":"container","field":"attributes.container_name","display_label":"Container","cardinality_cap":50}]'
```

`LOGPOND_SOURCES_JSON` defines one source named `dokku` whose extractor maps `label."com.dokku.app-name"` to the `service` field (the quotes are escaped as `\"` inside the JSON), which is what surfaces app names in the facet sidebar. The `LOGPOND_FACETS_JSON` line adds a custom facet so you can also filter by container.

A retention value set by an env var, as `LOGPOND_RETENTION_MAX_AGE` and `LOGPOND_RETENTION_MAX_SIZE` are here, wins over one set from the Admin page, and its row on the Overview tab can't be edited. Leave a variable out to set that value from the Admin page instead; see [Changing the policy from the Admin page](retention.md#changing-the-policy-from-the-admin-page).

For a script archive backend instead of S3:

```bash
dokku config:set logpond \
  LOGPOND_ARCHIVE_BACKEND=script \
  LOGPOND_ARCHIVE_SCRIPT_PATH=/etc/logpond/scripts/archive.sh \
  LOGPOND_ARCHIVE_SCRIPT_TIMEOUT=600s \
  LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_REPOSITORY=sftp:backup.example.com:/srv/logpond \
  LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_PASSWORD=...
```

See [Archival](archival.md) for the full backend reference.

To have people sign in (see [Step 6](#step-6-turn-on-sign-in)), add:

```bash
dokku config:set logpond \
  LOGPOND_AUTH_ENABLED=true \
  LOGPOND_AUTH_BOOTSTRAP_ADMIN='admin:a-long-temporary-password'
```

`LOGPOND_AUTH_PROXY_TRUSTED_PROXIES` defaults to loopback and private networks, which covers Dokku's nginx, so client addresses in the audit log and the sign-in rate limit come from nginx's `X-Forwarded-For`. Set it to nginx's actual address when you can: until you do, a client on a private network that reaches Logpond directly can choose the address it is recorded under. Dokku's nginx sets `X-Forwarded-For` to its own peer, so behind a further load balancer, configure nginx's `real_ip` for that balancer.

### Step 3: deploy

The cleanest path is `git:from-image`, which deploys the published image directly without building anything on the Dokku host:

```bash
dokku git:from-image logpond dokku/logpond:latest
```

Pin a specific tag in production (for example `dokku/logpond:v1.0.0` once cut) so an upstream release does not surprise you. If you want to extend the image - to bake a custom archive script in, for example - point a tiny Dockerfile-based git deploy at Dokku instead:

```bash
git init logpond-deploy && cd logpond-deploy
cat >Dockerfile <<'EOF'
FROM dokku/logpond:latest
RUN apt-get update && apt-get install -y --no-install-recommends restic \
 && rm -rf /var/lib/apt/lists/*
EOF
git add . && git commit -m "deploy logpond"
git remote add dokku dokku@dokku.example.com:logpond
git push dokku main
```

### Step 4 (script backend only): mount your archive script

If you set `archive.backend: script`, the script binary needs to be inside the container at `archive.script.path`. Use Dokku's storage mounting for that:

```bash
sudo mkdir -p /var/lib/dokku/data/storage/logpond-scripts
sudo cp ~/my-archive.sh /var/lib/dokku/data/storage/logpond-scripts/archive.sh
sudo chmod +x /var/lib/dokku/data/storage/logpond-scripts/archive.sh
dokku storage:mount logpond /var/lib/dokku/data/storage/logpond-scripts:/etc/logpond/scripts
```

### Step 5: verify

```bash
curl https://logpond.example.com/healthz
open https://logpond.example.com/
```

`/healthz` should return `{"status":"ok",...}`. The UI's Admin view should show the archive backend status (a green dot once Logpond has successfully reached it).

### Step 6: turn on sign-in

Without sign-in, anyone who can reach the UI can change settings and delete data, and every page says so in a banner. To turn it on:

1. Set `LOGPOND_AUTH_ENABLED=true` and `LOGPOND_AUTH_BOOTSTRAP_ADMIN=name:password` (Step 2) and restart.
2. Open the UI, sign in as that admin and choose a new password.
3. Optionally `dokku config:unset logpond LOGPOND_AUTH_BOOTSTRAP_ADMIN`. It is ignored while an enabled admin exists; it is how you get back in if you are ever locked out.
4. Add people and service accounts on the Admin **Users** tab.
5. For Prometheus, create a `prometheus` service account with a read-only token and add it to the scrape config (see [Metrics and Health](metrics-and-health.md)); `/metrics` returns `401` until then.

Ingest and `/healthz` don't change. See [Authentication](authentication.md) for roles, tokens and the audit log.

#### Behind an auth proxy

If an auth proxy in front of Logpond already signs people in, set `LOGPOND_AUTH_PROXY_USER_HEADER` (and optionally the groups header and admin group) and set `LOGPOND_AUTH_PROXY_TRUSTED_PROXIES` to the proxy's exact address, not the Docker bridge subnet. The proxy must overwrite both headers on every request: in Dokku, set them in the app's `location /` block through a custom `nginx.conf.sigil` (files in `nginx.conf.d` are included at the server level and don't reach `location /`). Don't publish the container's port. Then check from outside that a forged header does nothing:

```bash
curl -s -H 'X-Forwarded-User: admin' https://logpond.example.com/api/account
```

`dokku http-auth` (Basic auth in front) is not a Logpond sign-in: Logpond doesn't see the user, and with sign-in off the domain still has to be in `LOGPOND_AUTH_ALLOWED_HOSTS`. See [Behind an auth proxy](authentication.md#behind-an-auth-proxy).

## 2. Wire Dokku to ship logs to Logpond

You have two routing choices: ship to Logpond's internal Dokku alias (preferred - traffic stays on the host) or ship to its public hostname (used when something off-host also needs to ingest into the same source). The mechanics are nearly identical; only the `uri=` part of the Vector sink DSN differs.

### Step 1 (recommended): route Vector internally

This path requires **Dokku >= 0.38.5**, which added a `vector-networks` config knob so the Vector container can declaratively join a shared Docker network with Logpond. Older Dokku versions either ship logs through the public hostname (Step 1, alternative) or upgrade.

Put both Logpond and Vector on a shared network, then point the Vector sink at Logpond's internal alias:

```bash
dokku network:create dokku-logs
dokku network:set logpond initial-network dokku-logs    # survives rebuilds
dokku logs:set --global vector-networks dokku-logs      # global only; rejected at app level
dokku logs:vector-stop                                  # cycle so compose re-renders
dokku logs:vector-start
```

```bash
dokku logs:set --global vector-sink \
  "http://?uri=http://logpond.web:8080/ingest/dokku&encoding[codec]=json&framing[method]=newline_delimited&compression=gzip&batch[max_events]=500&batch[timeout_secs]=1"
```

`logpond.web` is Dokku's internal DNS alias for the `web` process of the Logpond app, available on any custom non-bridge network. `8080` is Logpond's listen port (`EXPOSE 8080` in the Dockerfile, default `LOGPOND_PORT=8080`). Confirm with `dokku config:get logpond LOGPOND_PORT` if it has been overridden.

**A caveat to know.** When `vector-networks` is set, Vector leaves the default `bridge` network entirely - Docker compose can't combine `bridge` with user-defined networks in one config. Outbound to external sinks still works through the user-defined network's NAT, so Datadog, Better Stack, or any hosted HTTP sink remain reachable. Operators using a Vector sink whose hostname only resolves on the default bridge need to either put that destination on the shared network or stay on Step 1's alternative.

### Step 1 (alternative): route Vector through the public hostname

When you also need to accept ingest from a remote producer (a CI runner, a remote app) into the same `dokku` source, route Vector through Logpond's public URL instead. Traffic round-trips through Dokku's external nginx, which is wasted bandwidth on-host but means one URL handles every producer:

```bash
dokku logs:set --global vector-sink \
  "http://?uri=http://logpond.example.com/ingest/dokku&encoding[codec]=json&framing[method]=newline_delimited&compression=gzip&batch[max_events]=500&batch[timeout_secs]=1"
```

In this mode, require a token on the source so the public endpoint is not unauthenticated (see [Authenticating ingest with bearer tokens](sources-and-extraction.md#authenticating-ingest-with-bearer-tokens)). The quickest way is **Admin > Sources** in the Logpond UI: pick `dokku`, create a token, copy it into the sink below, then turn on **Require a token**. The token can also go in `LOGPOND_INGEST_TOKEN__dokku` (`dokku config:set logpond LOGPOND_INGEST_TOKEN__dokku=lpk_live_...`, which restarts Logpond). The Vector sink encodes a header via `request[headers]`:

```bash
dokku logs:set --global vector-sink \
  "http://?uri=https://logpond.example.com/ingest/dokku&encoding[codec]=json&framing[method]=newline_delimited&compression=gzip&batch[max_events]=500&batch[timeout_secs]=1&request[headers][authorization]=Bearer%20lpk_live_..."
```

**What each DSN option does:**

- `uri=...` - the ingest endpoint. The `/dokku` suffix matches the source name in `LOGPOND_SOURCES_JSON`.
- `encoding[codec]=json` - emit JSON, one object per event.
- `framing[method]=newline_delimited` - join events with newlines (NDJSON).
- `compression=gzip` - compress each batch. Vector sets the `Content-Encoding` header; Logpond decompresses automatically.
- `batch[max_events]=500` and `batch[timeout_secs]=1` - send a batch every 500 events or every second, whichever comes first.
- `request[headers][authorization]=...` - URL-encode the bearer header (`Bearer%20<token>`). Only needed when the source requires a token.

Use `--global` to apply to every app on the host, or set per-app to be selective.

### Step 2: start the Vector container

```bash
dokku logs:vector-start
```

(Skip this step if you already cycled Vector during Step 1's internal-routing setup.)

This launches the Vector container managed by Dokku. It survives restarts of individual apps.

### Step 3: verify shipping

```bash
dokku logs:vector-logs --tail
curl -H "Authorization: Bearer $LOGPOND_TOKEN" https://logpond.example.com/metrics | grep logpond_ingest
```

The `Authorization` header is needed only when sign-in is on; any token works (see [Authentication](authentication.md)).

In the Search view, set the time range to "Last 15 minutes" and you should see events with `service` set to your Dokku app names. If you took Step 1's internal-routing path, Logpond's nginx access log should show zero ingest traffic - everything stays on the shared Docker network.

## 3. Avoid the Logpond -> Logpond feedback loop

The global `vector-sink` ships logs from **every** Docker container on the host, including Logpond itself. That means Logpond's startup logs would ingest into Logpond, generating more logs, ingesting more logs, and so on. Three ways to stop the loop:

### A. Per-app sinks (recommended)

Skip the global sink and set Logpond's destination only on the apps you actually want shipped:

```bash
dokku logs:set web-app vector-sink "http://?uri=http://logpond..."
dokku logs:set api-app vector-sink "http://?uri=http://logpond..."
# do not set vector-sink on the logpond app itself
```

This is the cleanest of the three. New apps need to opt in, which is a small drawback in exchange for never accidentally shipping host-internal containers.

### B. Blackhole Logpond's logs

If you do use the global sink, override the Logpond app to point at the null destination:

```bash
dokku logs:set logpond vector-sink "blackhole://?"
```

Vector still runs for that app; it just discards everything.

### C. Quiet Logpond's logging

You can also reduce Logpond's own log volume to where ingesting it is harmless:

```bash
dokku config:set logpond LOGPOND_LOG_LEVEL=warn
```

This does not eliminate the loop; it just makes the loop trivial.

The three are not mutually exclusive. A common combination is A plus C: per-app sinks for the apps you actually care about, plus a quieter Logpond default in case someone re-enables the global sink without thinking.

## 4. What the facet sidebar shows

With the source and facet configuration above, the Search view's sidebar shows:

- **Service** - the Dokku app name (`web-app`, `api-app`, and so on).
- **Level** - from the app's structured logs, falling back to `info` when the app emits plain text.
- **Host** - the Dokku host's hostname.
- **Source** - always `dokku` under this setup.
- **Container** - the custom facet, surfacing Dokku's `web.1.<hash>` container names.

A typical investigation query in the search bar:

```
service:api-app level:(error OR warn) @container_name:web*
```

If the underlying app emits structured JSON, every JSON field becomes queryable as `@field` automatically - that is the value of running an app that logs in JSON.

## 5. Upgrading

For a `git:from-image` deploy, point at the new tag and re-deploy:

```bash
dokku git:from-image logpond dokku/logpond:v1.1.0
```

For a Dockerfile-based deploy, edit the `FROM` line and push:

```bash
echo "FROM dokku/logpond:v1.1.0" > Dockerfile
git commit -am "upgrade to v1.1.0"
git push dokku main
```

The catalog, sealed Parquet files, and saved queries are forward-compatible between minor versions. The implementation notes call out any migration steps when a release needs them.

Sign-in is opt-in: after an upgrade to a release with it, nothing changes except a banner on every page that says the UI is unauthenticated (hide it with `LOGPOND_AUTH_HIDE_UNAUTHENTICATED_BANNER=true`) and a warning at startup. Every change is recorded in the audit log either way. The Admin Alerts tab moved to the top-level Alerts page; `/admin/alerts` redirects there.

## 6. Backups

The `/data` volume contains segments, the catalog, and rehydrated segments. To decide what to back up:

- **Sealed and archived segments** are already off-host if you have an archive backend. No separate backup needed - your S3 bucket (or wherever your archive script writes) is the backup.
- **The active segment** is volatile. Loss is bounded by Vector's disk buffer, which retries on restart. You will lose at most a few seconds of events.
- **The catalog** (`/data/catalog.db`) is the only file that genuinely needs explicit backup. It is small - under 100 MB typically. Back up `/var/lib/dokku/data/storage/logpond/catalog.db` with your regular host-backup tooling.

If the catalog is lost, Logpond rebuilds from disk on startup by scanning `/data/segments/` and reconciling. Archived segments are rediscovered by listing the archive backend. The rebuild is slower than restoring the catalog file, but the data is not lost.
