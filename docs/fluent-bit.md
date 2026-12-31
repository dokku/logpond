# Shipping logs with Fluent Bit

[Fluent Bit](https://fluentbit.io) is a common log shipper, and the usual one on Kubernetes clusters, including k3s. Logpond does not care which shipper sends it events: anything that can `POST` NDJSON to `/ingest/<source>` works. This page shows Fluent Bit's `http` output pointed at Logpond, first on a single host, then on a k3s cluster. For the Vector setup that Dokku ships with, see [Dokku Deployment](dokku-deployment.md).

The configs here were checked against Fluent Bit 5.2.1 and the Fluent Bit Helm chart 0.59.0 (app version 5.2.1), shipping to a Logpond built from `main`. The local config ran in Docker, and the k3s config ran on k3s v1.34.1. [What was checked](#what-was-checked) lists what ran and what did not.

## What Logpond expects

Every config below is an instance of the same contract, described in full in [API Reference](api-reference.md#post-ingestsource_name) and [Sources and Extraction](sources-and-extraction.md):

- `POST /ingest/<source>` with a body of one JSON object per line. The source must exist in `logpond.yaml`, or the request gets `404 unknown_source`.
- `Content-Encoding: gzip` is accepted. The decompressed body is capped at 32 MB.
- When the source requires a token (it has `ingest_tokens`, or Require a token is on in Admin > Sources), the request needs `Authorization: Bearer <token>`. Ingest tokens are separate from sign-in: ingest never needs a user session, and a source that doesn't require a token is open to anything but a browser on another website. Fluent Bit can use any host name for Logpond: only the UI, the API and `/metrics` need it listed in `auth.allowed_hosts` while sign-in is off (see [With sign-in off](authentication.md#with-sign-in-off)).
- A request is answered with `202` and `{"accepted": N, "skipped": M}`. When the buffer is full, Logpond answers `429` with `Retry-After: 1`, and when its disk is nearly full, `429 disk_full` with `Retry-After: 30`.
- Each line's timestamp must be RFC 3339 or a Unix timestamp in seconds, milliseconds, microseconds or nanoseconds (see [`timestamp`](sources-and-extraction.md#timestamp)).

## The output settings that matter

The same `http` output block is used in every example. Each setting, and why it is there:

| Setting                          | Value                                | Why                                                                                                          |
| -------------------------------- | ------------------------------------ | ------------------------------------------------------------------------------------------------------------ |
| `host`, `port`, `uri`            | Logpond's address and `/ingest/<source>` | The `uri` ends with the source name from `logpond.yaml`.                                                 |
| `format`                         | `json_lines`                         | One JSON object per line, which is NDJSON. The default `json` format sends one array and Logpond skips it.   |
| `json_date_key`                  | `date`                               | The key Fluent Bit writes each record's time into. Map it with `timestamp: [date]` in the source.            |
| `json_date_format`               | `iso8601`                            | Writes RFC 3339 times that Logpond parses. The default `double` (Unix seconds with a fraction, kept to the microsecond) also works, but is harder to read in `raw`. |
| `compress`                       | `gzip`                               | Compresses each request. Logpond decompresses it.                                                            |
| `header`                         | `Authorization Bearer <token>`       | Only needed when the source requires a token. Read the token from an environment variable.                   |
| `retry_limit`                    | `false`                              | Retry without limit when Logpond or the network is down, instead of dropping after one retry.                |
| `throttle`, `throttle.base`, `throttle.cap` | `on`, `1`, `30`           | Fluent Bit 5.2 or later. Treats `429` as a slow-down signal and honors Logpond's `Retry-After`. See [Retries](#retries-and-backpressure). |
| `tls`                            | `on`                                 | When shipping to a public hostname. Leave it off on a private network.                                       |

Fluent Bit has no batch size setting on the `http` output. It sends one request per chunk of buffered records, so `service.flush` (how often chunks are flushed, in seconds) is the knob that sets how many events one request carries. A chunk is a few megabytes at most, well under Logpond's 32 MB cap.

Fluent Bit writes every non-ASCII character in a string as a `\uXXXX` escape. Logpond stores an event's message once only when the line writes it the way Logpond does, which leaves those characters as they are, so an event whose message holds a non-ASCII character is stored with its whole line beside the message, as events were before Logpond stored each message once (see [Attributes versus raw](sources-and-extraction.md#attributes-versus-raw)). Nothing is lost and searches find it the same way; it takes more disk. Messages of plain ASCII, with quotes, backslashes, tabs and line breaks included, are stored once.

### Retries and backpressure

Logpond answers `429 buffer_full` or `429 ingest_busy` with `Retry-After: 1` when it is briefly over its memory limits, and `429 disk_full` with `Retry-After: 30` while its free disk space is at the reserve (see [Free disk space](configuration.md#free-disk-space)), which can last until someone frees space. Nothing from that request is kept, so the whole request is sent again. Fluent Bit buffers the chunks meanwhile, so give it room for them (its `storage.path` filesystem buffer) if Logpond's disk can stay full for long.

- On Fluent Bit 5.2 or later, set `throttle` to `on`. Fluent Bit then pauses the output for a short cooldown, honors `Retry-After`, and resends the same chunk without counting the wait against `retry_limit`. This was checked against a server that answered `429` twice and then `202`: the chunk was delivered on the third attempt.
- Without `throttle` (or on a version before 5.2, which has no such key, so leave the three `throttle` lines out), a `429` is retried through Fluent Bit's normal retry scheduler, which ignores `Retry-After`. Keep `retry_limit` high so the chunk is not dropped.

Other failures are not retried. A `401` (wrong or missing token), `404` (unknown source) or `415` is logged by Fluent Bit as `could not flush records ... chunk will not be retried` and the chunk is dropped, even with `retry_limit` set to `false`. Both the `401` and the `404` were seen this way. A wrong token therefore loses data and shows up only in Fluent Bit's own log and in Logpond's `logpond_ingest_auth_failures_total{source}` metric. Check Fluent Bit's log after changing a token.

### Ingest tokens

Generate a token and add it to the source, as described in [Authenticating ingest with bearer tokens](sources-and-extraction.md#authenticating-ingest-with-bearer-tokens):

```bash
docker run --rm dokku/logpond:latest gen-token
# -> lpk_live_<random>
```

Never write the token into the Fluent Bit config. Fluent Bit expands `${NAME}` from its environment, so the config holds `Bearer ${LOGPOND_INGEST_TOKEN}` and the process gets the value from a systemd `EnvironmentFile`, a Docker `-e` flag, or a Kubernetes Secret.

## Fluent Bit on one host

This setup runs Fluent Bit as a service on the same host as your apps (or on any host that can reach Logpond), tails log files, and optionally reads the systemd journal.

### The Logpond sources

Add two sources to `logpond.yaml`, one per input type, so each gets its own field map and shows up as its own `source` in the sidebar:

```yaml
sources:
  - name: fluent-bit
    ingest_tokens:
      - "lpk_live_4f8a..."
    extract:
      timestamp: [date]
      level: [level, severity]
      message: [message, msg, log]
      service: [service, app]
      host: [host, hostname]

  - name: journal
    ingest_tokens:
      - "lpk_live_4f8a..."
    extract:
      timestamp: [date]
      level: [PRIORITY]
      message: [MESSAGE]
      service: [SYSLOG_IDENTIFIER, _SYSTEMD_UNIT]
      host: [_HOSTNAME]
```

What each source reads:

- Files with a JSON line per event (the `tail` input with the `json` parser) yield a record with the app's own keys, plus `date` from the output. A line that is not JSON arrives as `{"date": ..., "log": "<the line>"}`, so `log` is a `message` candidate, and the event gets the fallback level `info` (flagged with `attributes.logpond_level_fallback`). `service` and `host` come from the app's own fields; `host` is added below for files that do not carry it.
- The journal (the `systemd` input) yields the upper-case journald fields: `MESSAGE`, `SYSLOG_IDENTIFIER`, `_SYSTEMD_UNIT`, `_HOSTNAME`, `PRIORITY` and so on. `PRIORITY` is a syslog severity (`0` emergency to `7` debug), which Logpond maps to a level (see [`level`](sources-and-extraction.md#level)) and keeps in `attributes.logpond_level_original`. Everything not mapped, such as `_PID`, stays in `attributes`.

Reload with `POST /api/admin/reload`, or restart Logpond, after adding sources.

### The Fluent Bit config

Save this as `/etc/fluent-bit/fluent-bit.yaml`:

```yaml
service:
  flush: 1
  log_level: info
  parsers_file: /etc/fluent-bit/parsers.conf

pipeline:
  inputs:
    - name: tail
      tag: files.app
      path: /var/log/myapp/*.log
      parser: json
      db: /var/lib/fluent-bit/tail.db
      read_from_head: false

    - name: systemd
      tag: host.journal
      read_from_tail: on
      db: /var/lib/fluent-bit/journal.db

  filters:
    - name: record_modifier
      match: files.*
      record: host ${HOSTNAME}

  outputs:
    - name: http
      match: files.*
      host: logpond.example.com
      port: 443
      tls: on
      uri: /ingest/fluent-bit
      format: json_lines
      json_date_key: date
      json_date_format: iso8601
      compress: gzip
      header: Authorization Bearer ${LOGPOND_INGEST_TOKEN}
      retry_limit: false
      throttle: on
      throttle.base: 1
      throttle.cap: 30

    - name: http
      match: host.*
      host: logpond.example.com
      port: 443
      tls: on
      uri: /ingest/journal
      format: json_lines
      json_date_key: date
      json_date_format: iso8601
      compress: gzip
      header: Authorization Bearer ${LOGPOND_INGEST_TOKEN}
      retry_limit: false
      throttle: on
      throttle.base: 1
      throttle.cap: 30
```

Notes on the pieces:

- `tail` with `parser: json` expects the `json` parser from Fluent Bit's stock `parsers.conf`, which `parsers_file` loads. The `db` files remember how far each file was read, so a restart does not resend or skip lines. Set `read_from_head: true` the first time if you want existing file contents shipped.
- The `record_modifier` adds a `host` field because plain files do not say which host wrote them. `${HOSTNAME}` is read from the environment of the Fluent Bit process.
- Two outputs keep the journal and the files in separate sources. Use one output and one source if you only tail files.
- For a plain host, use `port: 8080` and `tls: off` when Logpond is reachable on a private address.

Start Fluent Bit with the token in its environment. With systemd, put it in an environment file that only root can read:

```bash
sudo install -m 0600 /dev/null /etc/fluent-bit/logpond.env
echo 'LOGPOND_INGEST_TOKEN=lpk_live_4f8a...' | sudo tee /etc/fluent-bit/logpond.env
sudo systemctl edit fluent-bit   # add: [Service] EnvironmentFile=/etc/fluent-bit/logpond.env
sudo systemctl restart fluent-bit
```

For a quick try in Docker, mount a file of sample logs, pass the token with `-e`, and point at the host's Logpond. Use `host.docker.internal` on Docker Desktop:

```bash
docker run --rm \
  -e LOGPOND_INGEST_TOKEN=lpk_live_4f8a... \
  -v "$PWD/fluent-bit.yaml:/fluent-bit/etc/fluent-bit.yaml:ro" \
  -v "$PWD/logs:/logs" \
  fluent/fluent-bit:5.2.1 /fluent-bit/bin/fluent-bit -c /fluent-bit/etc/fluent-bit.yaml
```

With `path: /logs/*.log`, `parsers_file: /fluent-bit/etc/parsers.conf` and the `http` output's `host`, `port` and `tls` changed to match, Fluent Bit logs one line per request:

```
[ info] [output:http:http.0] host.docker.internal:8247, HTTP status=202
{"accepted":3,"skipped":0}
```

### Docker container logs

To ship the logs of Docker containers on the host instead of your own files, tail Docker's JSON files and use the `docker` parser:

```yaml
    - name: tail
      tag: files.docker
      path: /var/lib/docker/containers/*/*-json.log
      parser: docker
      db: /var/lib/fluent-bit/docker.db
```

The record is `{"log": "<line>", "stream": "stdout"}`, so `message: [message, msg, log]` already maps it. These files do not carry the app name, only the container ID in the file name, so `service` stays empty. If you run Dokku, use its Vector sink instead (see [Dokku Deployment](dokku-deployment.md)), which adds the app name.

## Fluent Bit on k3s

On Kubernetes, Fluent Bit runs as a DaemonSet. Each pod tails the container log files on its node, the `kubernetes` filter asks the API server for each pod's metadata, and the `http` output posts to Logpond. The [Fluent Bit Helm chart](https://github.com/fluent/helm-charts/tree/main/charts/fluent-bit) deploys that DaemonSet along with its service account and RBAC. On k3s, containerd writes the logs under `/var/log/pods` and links them from `/var/log/containers`, and the chart's default mount of `/var/log` covers both.

### What the records look like

The `tail` input with the `docker, cri` multiline parser reads one record per line: `time`, `stream`, `log` and an `_p` flag. The `kubernetes` filter then adds a `kubernetes` object. With `Merge_Log On`, a `log` that is a JSON object has its fields lifted to the top of the record, and `Keep_Log Off` drops the original `log`. The output adds `date`. A record from a pod labeled `app=checkout`:

```json
{
  "date": "2026-12-10T03:33:58.135459Z",
  "time": "2026-12-10T03:33:58.135459013Z",
  "stream": "stdout",
  "_p": "F",
  "level": "error",
  "message": "payment failed",
  "order_id": 7,
  "kubernetes": {
    "pod_name": "jsonapp",
    "namespace_name": "default",
    "container_name": "web",
    "host": "node-1",
    "labels": { "app": "checkout" },
    "pod_ip": "10.42.0.4",
    "container_image": "docker.io/library/busybox:latest"
  }
}
```

A line that is not JSON keeps its text in `log` instead.

### The Logpond source

```yaml
sources:
  - name: k3s
    ingest_tokens:
      - "lpk_live_4f8a..."
    extract:
      timestamp: [date]
      level: [level, severity]
      message: [message, msg, log]
      service: [service, 'kubernetes.labels."app.kubernetes.io/name"', kubernetes.labels.app, kubernetes.container_name]
      host: [kubernetes.host]
```

How each core field is filled:

| Field       | From                                                                                                                  |
| ----------- | --------------------------------------------------------------------------------------------------------------------- |
| `timestamp` | `date`, the time Fluent Bit read the line. For container logs this is the runtime's own timestamp.                    |
| `level`     | `level` or `severity` when the app logs JSON. Plain-text lines get `info` with `attributes.logpond_level_fallback`.    |
| `message`   | `message` or `msg` from a JSON line, otherwise `log`, the raw line.                                                    |
| `service`   | The app's own `service` field, then the pod's `app.kubernetes.io/name` label, then its `app` label, then the container name. |
| `host`      | `kubernetes.host`, the node the pod runs on.                                                                          |

Paths are dotted, so a label key that itself contains dots, such as `app.kubernetes.io/name`, is written as a quoted segment: `kubernetes.labels."app.kubernetes.io/name"`. In YAML, wrap the whole path in single quotes as above (see [Paths](sources-and-extraction.md#paths)). The rest of the `kubernetes` object stays in `attributes`, so `@kubernetes.namespace_name:payments` works in the search bar. To get a sidebar facet for the namespace, declare a custom facet (see [Facets](facets.md)):

```yaml
facets:
  custom:
    - name: namespace
      field: attributes.kubernetes.namespace_name
      display_label: Namespace
```

### The token as a Secret

```bash
kubectl create namespace logging
kubectl -n logging create secret generic logpond-ingest \
  --from-literal=token=lpk_live_4f8a...
```

### The Helm values

Save this as `values.yaml`. The `config.*` values are Fluent Bit's classic format, which is what the chart renders:

```yaml
env:
  - name: LOGPOND_INGEST_TOKEN
    valueFrom:
      secretKeyRef:
        name: logpond-ingest
        key: token

config:
  inputs: |
    [INPUT]
        Name              tail
        Path              /var/log/containers/*.log
        Exclude_Path      /var/log/containers/*_logpond_*.log,/var/log/containers/fluent-bit-*_logging_*.log
        multiline.parser  docker, cri
        Tag               kube.*
        Mem_Buf_Limit     5MB
        Skip_Long_Lines   On

  filters: |
    [FILTER]
        Name                kubernetes
        Match               kube.*
        Merge_Log           On
        Keep_Log            Off
        Labels              On
        Annotations         Off
        K8S-Logging.Parser  On
        K8S-Logging.Exclude On

  outputs: |
    [OUTPUT]
        Name              http
        Match             kube.*
        Host              logpond.example.com
        Port              443
        Tls               On
        URI               /ingest/k3s
        Format            json_lines
        Json_Date_Key     date
        Json_Date_Format  iso8601
        Compress          gzip
        Header            Authorization Bearer ${LOGPOND_INGEST_TOKEN}
        Retry_Limit       False
        Throttle          On
        Throttle.Base     1
        Throttle.Cap      30
```

Install it:

```bash
helm repo add fluent https://fluent.github.io/helm-charts
helm upgrade --install fluent-bit fluent/fluent-bit -n logging -f values.yaml
```

This replaces the chart's default inputs, filters and outputs, which tail the same files and ship to Elasticsearch. The default `systemd` input for the kubelet is gone too; add it back with a second `[INPUT]`, a `host.*` tag and its own `[OUTPUT]` and Logpond source if you want node logs.

Notes on the pieces:

- `Host` and `Port` are Logpond's address. For a Logpond in the same cluster, use its Service, for example `logpond.logpond.svc.cluster.local` on port `8080` with `Tls Off`. For one outside the cluster, use its public hostname with `Tls On`. Either way, set `ingest_tokens` on the source whenever the endpoint is reachable by anything other than Fluent Bit.
- `Merge_Log On` is what lifts a JSON log line's fields to the top level, so `level` and `message` can be mapped. Leave it on for apps that log JSON. Fluent Bit's `Keep_Log Off` then drops the raw `log` for those lines, and Logpond's `raw` column still holds the full line Fluent Bit sent.
- `Labels On` is needed for the `app` label. `Annotations Off` keeps events smaller.
- `K8S-Logging.Exclude On` lets a pod opt out with the annotation `fluentbit.io/exclude: "true"`.
- `Mem_Buf_Limit` caps what the input holds in memory while the output is retrying.

### Keeping Logpond's logs out of Logpond

Fluent Bit tails every container on the node, so without a rule Logpond's own logs would be shipped to Logpond, which logs the ingest, which is shipped again. Fluent Bit has the same problem with itself: at `info` level it logs a line for every request it sends, and those lines would be shipped too. This was seen on the test cluster, where Fluent Bit's own `HTTP status=202` lines made up most of the first events.

The `Exclude_Path` in the values above drops both before they are read. Container log files are named `<pod>_<namespace>_<container>-<container id>.log`, so:

- `/var/log/containers/*_logpond_*.log` skips every container in a namespace called `logpond`. Change `logpond` to the namespace Logpond runs in.
- `/var/log/containers/fluent-bit-*_logging_*.log` skips the Fluent Bit pods in the `logging` namespace.

To exclude by pod instead, set the annotation `fluentbit.io/exclude: "true"` on the Logpond pod. This works because of `K8S-Logging.Exclude On`, but the lines are read and parsed before being dropped, so `Exclude_Path` is cheaper.

On a host, the same rule applies when Fluent Bit tails Docker's JSON files: exclude the Logpond container's file, or tail only the apps you want. On Dokku, see [Avoid the Logpond to Logpond feedback loop](dokku-deployment.md#3-avoid-the-logpond---logpond-feedback-loop).

### Checking that events arrive

```bash
kubectl -n logging logs daemonset/fluent-bit --tail=20
```

Look for `HTTP status=202` lines. Then, in Logpond's Search view, pick the `k3s` source and a recent time range. `service` should list your apps and `host` your nodes. If nothing arrives:

- `HTTP status=401` or `404` in the Fluent Bit log means a wrong token or a `URI` that does not match a source name. The chunk is dropped, so fix it and wait for new events.
- `getaddrinfo` or connection errors mean the pods cannot reach Logpond. From a pod, `curl http://<host>:<port>/healthz` should answer.
- Events that arrive with `host` and `service` empty mean the `kubernetes` filter did not add metadata. Check the filter's `Match` against the input's `Tag`, and that the chart's service account was created (`rbac.create` is on by default).
- Events with a `timestamp` of ingest time and `attributes.logpond_timestamp_fallback` mean `date` is missing. Check `Json_Date_Key` against `timestamp: [date]`.

See [Troubleshooting](troubleshooting.md) for Logpond's side.

## What was checked

Checked against Fluent Bit 5.2.1 in Docker, Fluent Bit Helm chart 0.59.0, and k3s v1.34.1+k3s1 running in Docker on a Mac, shipping to a locally built Logpond with sign-in off and per-source `ingest_tokens` on:

- Local files: the `tail` input with the `json` parser, the `record_modifier` filter, and the `http` output with `json_lines`, `iso8601` dates, `gzip` and the bearer header. Events were accepted (`202`), and `service`, `level`, `message`, `host` and `timestamp` were extracted as described. A wrong token and an unknown source were both dropped without a retry.
- Journal: the journal source was run on a record shaped like a journald entry. The real `systemd` input was not run, because there is no journal in a Docker Desktop container. Mapping `PRIORITY` to `level` was checked by posting such records, one per severity `0` to `7`, straight to Logpond without Fluent Bit.
- `429` handling: against a stand-in server that answered `429` with `Retry-After: 1` twice and then `202`, with `throttle` on.
- k3s: the Helm values above, with the Secret, delivered pod logs from a JSON-logging pod and a plain-text pod. The `kubernetes` filter fields mapped to `service` (from the `app` label) and `host`, and the `Exclude_Path` rules kept the Logpond namespace and the Fluent Bit pods out.
- How messages are stored: 1,000 application log lines, half of them JSON, were sent through Fluent Bit 4.2 with the `tail` input, the `json` parser filter and the `http` output above. 860 were stored with the message once. The other 140 are the lines whose message holds a non-ASCII character.
- Not checked: TLS to a public hostname (the tests used plain HTTP), the Docker container log tail, running Fluent Bit as a system service with an `EnvironmentFile`, and a multi-node cluster. The test cluster's Logpond was reached by `host.docker.internal`, so the in-cluster Service address is untested too.
