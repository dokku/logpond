# Soak test

The Logpond release process gates new versions on a 7-day continuous load run at 1,000 events per second on a 2 GB host, with resident memory staying under 256 MB the whole time, segment seals included. This page is the operator playbook for running that soak, including the tooling that ships in `cmd/loadgen` and `cmd/querybench`.

You do not need to run the soak to use Logpond. This page is for releases - cutting a tag, validating a configuration change, or qualifying a new host - and for anyone diagnosing a slow leak.

## Prerequisites

- A 2 GB / 1-vCPU host with at least 50 GB of free disk. The worst case is roughly 6.1 GB per day, so seven days needs 43 GB before retention kicks in.
- Logpond deployed and reachable from the load generator. See [Dokku Deployment](dokku-deployment.md) for the standard setup.
- An archive backend configured (S3 or script). The soak validates the full retention -> archive -> rehydrate cycle, not just ingest. With `archive.backend: none` the run still works but skips the archive path.
- `retention.max_age` set to 24h or shorter, so the retention cycle exercises archive plus delete during the run rather than only at the end.

### Test droplets on DigitalOcean

`scripts/soak-droplets.sh` creates a set of DigitalOcean droplets for running soaks side by side, so a change can be compared against `main` on identical hosts at the same time. It needs `curl` and `jq`, and a token in `DIGITALOCEAN_TOKEN` with the `droplet:create`, `droplet:read`, `droplet:update`, `block_storage:create`, `block_storage:read`, `block_storage_action:create`, `firewall:create`, `firewall:read`, `firewall:update`, `ssh_key:read` and `tag:create` scopes. Attaching a volume while creating a droplet needs `droplet:update` and `block_storage_action:create`.

```bash
DIGITALOCEAN_TOKEN=... scripts/soak-droplets.sh --key my-key
```

`--key` is the SSH key to install, given as its name in your DigitalOcean account, its MD5 fingerprint, or a path to a local `.pub` file. The script creates six droplets in `nyc3` running Ubuntu 26.04:

| Droplets | Default size | Purpose |
|---|---|---|
| `logpond-1kb-a`, `logpond-1kb-b` | `s-2vcpu-4gb` | Standard soaks, one for `main` and one for the change |
| `logpond-32kb-a`, `logpond-32kb-b` | `s-4vcpu-8gb`, plus a 500 GiB volume each mounted at `/mnt/logpond-32kb-<a\|b>-data` | Large-event soaks, which need far more disk |
| `logpond-loadgen-a`, `logpond-loadgen-b` | `s-2vcpu-4gb` | Load generators for the large-event droplets |

`--region`, `--prefix`, `--image` and `--volume-size` change the defaults, and `--size-1kb`, `--size-32kb` and `--size-loadgen` pick other droplet sizes, for example larger large-event droplets and load generators for higher ingest rates. `--dry-run` prints what would be created. Run Logpond in a container capped at the memory and CPU under test (for example `docker run --memory 2g --cpus 1`), so the larger droplets leave headroom to record an overshoot rather than have the host kill the process.

The script also creates a `logpond-soak` cloud firewall on the `logpond` tag. It allows SSH from `--ssh-from` (repeatable; anywhere by default, since login is by key only), all traffic between the tagged droplets, Logpond's port (`--port`, default 8080) from any `--allow-from` range such as your own address for the UI, and all outbound traffic. Rerunning the script updates the firewall to match the options. When it finishes, it prints each droplet's public and private (VPC) address: point the load generators at the private addresses, which keeps load traffic inside the VPC.

The script skips droplets and volumes that already exist by name, and reports an existing droplet whose size differs from the one requested instead of resizing it. It never deletes anything: everything it creates is tagged with the prefix (`logpond` by default), so remove the droplets, volumes and the firewall by that tag and name when you are done.

## The sustained run

The load generator is a Go program in this repo. Run it from a separate host so it does not compete with Logpond for memory:

```bash
go run ./cmd/loadgen \
  -url https://logpond.example.com \
  -source dokku \
  -rate 1000 \
  -duration 168h \
  -report-every 5m \
  >loadgen.log 2>&1 &
```

What each flag does:

- `-url` is Logpond's base URL.
- `-source` matches a configured source name. Use whatever your real Vector sink uses.
- `-rate 1000` is the sustained events-per-second target.
- `-duration 168h` is seven days.
- `-report-every 5m` prints a progress line every five minutes with running totals and rolling latency percentiles.

Tail `loadgen.log` from another shell to spot regressions early. Progress lines look roughly like:

```
[run] elapsed=42m rate=1000.0/s accepted=2520000 skipped=0 p50=8.2ms p95=14.1ms p99=22.7ms 429s=0
```

## What to watch

Scrape Logpond's `/metrics` endpoint on a 15-second interval and watch these against the budget:

| Metric                                                        | Target                              |
| ------------------------------------------------------------- | ----------------------------------- |
| `logpond_ingest_request_duration_seconds{code="202"}` p99     | < 50 ms                             |
| `logpond_ingest_events_total` rate                            | smooth around 1,000/s               |
| `logpond_ring_buffer_fill_ratio`                              | < 0.5 in steady state               |
| `logpond_memory_inuse_bytes`                                  | < 256 MB                            |
| `logpond_segment_seal_duration_seconds{result="ok"}` p95      | < 30 s                              |
| `logpond_archive_script_invocations_total{mode="archive",exit="0"}` | climbs with each retention pass (script backend) |
| `process_resident_memory_bytes`                               | < 256 MB                            |
| `rate(process_cpu_seconds_total[5m])`                         | < 0.10 (10 % of one core)           |

Disk on the host:

```bash
watch -n 60 df -h /var/lib/dokku/data/storage/logpond
```

If resident memory or buffer-fill rises monotonically over hours - not a brief excursion but a clear upward trend - stop the run and capture a heap profile for analysis:

```bash
curl -o heap.pprof http://localhost:8080/debug/pprof/heap
```

The memory budget has no room for unbounded growth, so a monotonic rise is the signal of a leak.

The heap profile only covers Go's memory. Most of Logpond's resident memory is DuckDB's, outside Go's heap, and on Linux it stays within budget only because Logpond tells DuckDB's allocator to return freed memory at once. If resident memory sits far above `logpond_memory_inuse_bytes` plus DuckDB's 128 MB limit, check that the host does not set `DUCKDB_JE_MALLOC_CONF` to something else (see [Configuration](configuration.md#environment-variables)).

### Breaking down resident memory

To see which part of resident memory DuckDB, Go and the allocator each hold, build Logpond with the soak sampler:

```bash
go build -tags soaksample -o logpond ./cmd/logpond
```

That binary logs a `soak sample` line every 30 seconds (set `LOGPOND_SOAK_SAMPLE`, for example `1s`, to change it) with the process's resident memory, its peak since the previous sample, and its anonymous and file-backed parts (`rss_kib`, `rss_hwm_kib`, `rss_anon_kib`, `rss_file_kib`), the active segments' `duckdb_memory()` total and its largest tags (`duckdb_active_bytes`, `duckdb_tags`), and Go's heap (`go_heap_inuse`, `go_sys`, `go_heap_released`). The resident memory fields come from `/proc`, so they are 0 outside Linux. The sampler resets the kernel's high-water mark (`VmHWM`, through `/proc/self/clear_refs`) after each sample, so `rss_hwm_kib` catches spikes shorter than the interval, such as a checkpoint's. Normal builds leave the sampler out.

Once the first segment is open, the same build logs a `soak settings` line with DuckDB's version and its memory, thread, checkpoint, WAL, buffer and allocator settings, so you can confirm what the run is using. For experiments, set `LOGPOND_SOAK_SQL` to a statement and `LOGPOND_SOAK_SQL_EVERY` to an interval, and it runs that statement on every open active segment at that interval (for example `LOGPOND_SOAK_SQL=CHECKPOINT LOGPOND_SOAK_SQL_EVERY=5m`), logging `soak sql failed` if it errors.

Summarise a run from its log:

```bash
python3 scripts/soak-analyze.py logpond.out logpond.err --buckets
```

It prints resident memory (median, p95, max, samples over 256 MiB, trend per hour, and per 20 minutes with `--buckets`), the peaks between samples, `duckdb_memory()`, Go's heap, and every seal with its row count, duration and peak.

## The burst test

The burst phase confirms backpressure works. It is a one-shot, not part of the 7-day run:

```bash
go run ./cmd/loadgen \
  -url https://logpond.example.com \
  -burst-rate 5000 -burst-duration 10s \
  -rate 0
```

Setting `-rate 0` disables the sustained phase so only the burst runs.

Expected outcome:

- The first second or two surface a small number of `429`s as the ingest buffer fills and the writer applies backpressure.
- The load generator's `backpressure_429` counter is non-zero but bounded.
- Once the burst stops and the buffer drains, ingest p99 returns to under 50 ms within about 30 seconds.

Vector retries `429`s automatically with backoff; the load generator does not retry, which is why a positive 429 count is expected and fine.

## Query bench during the soak

Once the soak has accumulated a few hours of data, run the query benchmark from another shell on the load-generator host. It exercises the representative-query latency suite and reports PASS/FAIL against the per-case budget:

```bash
go run ./cmd/querybench -url https://logpond.example.com -iterations 50
```

Re-run periodically through the week. A mid-soak regression is worth investigating before it compounds - either the data shape is degrading query performance, or a slow leak in the query path is widening latencies.

## Cross-tool Parquet verification

Roughly every 24 hours, pick one freshly-sealed segment and verify it reads in all three target tools (DuckDB, pyarrow, pandas):

```bash
seg=$(curl -s https://logpond.example.com/api/segments | jq -r '.segments[] | select(.state=="sealed") | .id' | head -1)
scp logpond.example.com:/var/lib/dokku/data/storage/logpond/segments/sealed/${seg}.parquet /tmp/
scripts/verify-parquet.sh /tmp/${seg}.parquet
```

The script reports per-tool PASS / FAIL / SKIPPED. The release-gating criterion is that DuckDB and pyarrow both read every sealed file; pandas is reported but not required.

## When the run ends

After 168 hours, capture these for the release record:

- The final `loadgen.log` - total accepted, total skipped, total 429s, plus p50, p95, and p99 latencies over the full run.
- A 24-hour Grafana export of the metrics above.
- The Prometheus `process_resident_memory_bytes` series - the 95th percentile of resident memory across the run is the headline number.
- Output of `scripts/verify-parquet.sh` against three random sealed segments and one rehydrated segment.

If every criterion held, the release ships. If any did not, the failure window's metrics plus a stdout-log slice from five minutes around the failure are the evidence for the regression report.

## Rolling back a failed soak

If the run fails before 168 hours:

1. Capture the failure window's metrics and a stdout log slice (`docker logs <container>` or `dokku logs logpond`) covering five minutes on either side of the failure.
2. Stop the load generator and let Logpond drain. The buffer and flush should complete within a minute.
3. File the regression with the metrics window attached.
4. Do not retry the soak on the same host until the cause is understood. Unbounded growth or correctness bugs will repeat.
