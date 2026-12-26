# Soak test

The Logpond release process gates new versions on a 7-day continuous load run at 1,000 events per second on a 2 GB host, with resident memory staying under 256 MB the whole time, segment seals included. This page is the operator playbook for running that soak, including the tooling that ships in `cmd/loadgen` and `cmd/querybench`.

You do not need to run the soak to use Logpond. This page is for releases - cutting a tag, validating a configuration change, or qualifying a new host - and for anyone diagnosing a slow leak.

## Prerequisites

- A 2 GB / 1-vCPU host with at least 50 GB of free disk. With the standard 1KB events, the active segment grows to about 3.3 GB by the end of its hour plus up to about 1 GB of temporary files while it seals. Sealed segments took about 120 MB per hour (2.9 GB per day) in the first 1KB soak, so seven days needed about 25 GB before retention kicks in, but that soak repeated the same filler in every event, as `-fixed-filler` does now, so its sealed figures are a lower bound: with loadgen's random filler, or real logs, expect sealed segments to be larger. A full hour written with loadgen's default random filler measured 5.4 GB active and 2.3 GB sealed, which needs far more disk than 50 GB over seven days. Size the volume for random filler: with `retention.max_age` at 24h, a 1KB soak at 1,000 events per second needs about 77 GB (a day of sealed segments, about 58 GB, plus about 19 GB for the active, closed and spilling segments; see the PRD, §8.6.2). The 50 GB figure assumes fixed filler.
- Logpond deployed and reachable from the load generator. See [Dokku Deployment](dokku-deployment.md) for the standard setup.
- An archive backend configured (S3 or script). The soak validates the full retention -> archive -> rehydrate cycle, not just ingest. With `archive.backend: none` the run still works but skips the archive path.
- `retention.max_age` set to 24h or shorter, so the retention cycle exercises archive plus delete during the run rather than only at the end.

### Test droplets on DigitalOcean

The Terraform configuration in `deploy/soak/` manages a set of DigitalOcean droplets for running soaks side by side, so a change can be compared against `main` on identical hosts at the same time. Terraform keeps state, so the same configuration later resizes a pair, grows the volumes, changes the firewall rules and tears everything down. It needs Terraform 1.5 or newer and a token in `DIGITALOCEAN_TOKEN` with the scopes listed below; nothing about your account is kept in the repository.

```bash
cd deploy/soak
cp terraform.tfvars.example terraform.tfvars  # set ssh_key_name
export DIGITALOCEAN_TOKEN=...
terraform init
terraform plan
terraform apply
```

`ssh_key_name` is the name of an SSH key already in your DigitalOcean account, installed for `root` on every droplet. Terraform creates ten droplets in `nyc3` running Ubuntu 26.04, six of them with a data volume mounted at `/mnt/<droplet>-data`:

| Droplets | Default size | Purpose |
|---|---|---|
| `logpond-1kb-a`, `logpond-1kb-b` | `s-2vcpu-4gb` | Standard soaks, one for `main` and one for the change |
| `logpond-2kb-a`, `logpond-2kb-b` | `s-2vcpu-4gb`, plus a 250 GiB volume each | 2KB-event soaks, gated on the 1KB soak's throughput budget with their own memory budget (see [2KB events](#2kb-events)) |
| `logpond-4kb-a`, `logpond-4kb-b` | `s-2vcpu-4gb`, plus a 250 GiB volume each | 4KB-event soaks, gated on the same budgets as the 1KB soak |
| `logpond-32kb-a`, `logpond-32kb-b` | `s-4vcpu-8gb`, plus a 500 GiB volume each | Large-event soaks, which need far more disk |
| `logpond-loadgen-a`, `logpond-loadgen-b` | `s-2vcpu-4gb` | Load generators, shared by the soak targets |

At DigitalOcean's list prices of $24 a month for `s-2vcpu-4gb`, $48 for `s-4vcpu-8gb` and $0.10 per GiB for volumes, the default set costs about $488 a month: $288 for the droplets and $200 for the 2,000 GiB of volumes. The 1KB, 32KB and load generator droplets with the 32KB volumes are $292 of that, and the 2KB and 4KB pairs with their volumes $196. Droplets and volumes are billed by the hour until they are destroyed, powered off or not.

If you created the droplets before the 2KB and 4KB pairs were added, `terraform plan` only adds those four droplets with their volumes and attachments (12 to add, 0 to change, 0 to destroy). Apply it, then provision them with `scripts/soak-provision.sh logpond-2kb-a logpond-2kb-b logpond-4kb-a logpond-4kb-b`.

Set any of these in `terraform.tfvars` (or with `-var`) to change the defaults:

| Variable | Default | What it sets |
|---|---|---|
| `ssh_key_name` | required | SSH key to install, by its name in your account |
| `region` | `nyc3` | Region for the droplets and volumes |
| `prefix` | `logpond` | Name prefix for every droplet, volume and the firewall, and the tag they share |
| `image` | `ubuntu-26-04-x64` | Droplet image |
| `targets` | the droplets above | Every droplet: its size, role, and whether it has a volume and how big |
| `ssh_from` | `["0.0.0.0/0", "::/0"]` | Address ranges allowed to SSH in; login is by key only |
| `allow_from` | `[]` | Address ranges allowed to reach Logpond's port, such as your own address for the UI |
| `port` | `8080` | Logpond's port, opened to `allow_from` |

Everything is tagged with the prefix. A `logpond-soak` cloud firewall on that tag allows SSH from `ssh_from`, all traffic between the tagged droplets, Logpond's port from `allow_from`, and all outbound traffic; change the lists and apply again to update it. `terraform output droplets` prints each droplet's public and private (VPC) address, size and volume mount: point the load generators at the private addresses, which keeps load traffic inside the VPC.

`targets` is keyed by the name after the prefix. Each entry sets `size`, `role` (`logpond` for a soak target, `loadgen` for a load generator), and optionally `volume = true` with a `volume_size` in GiB. Setting `targets` replaces the whole default set, so copy the default from `deploy/soak/variables.tf` into `terraform.tfvars` and edit it there. To add a soak target, add its entries, for example an 8KB pair:

```hcl
targets = {
  # ...the default entries...
  "8kb-a" = { size = "s-2vcpu-4gb", role = "logpond", volume = true, volume_size = 250 }
  "8kb-b" = { size = "s-2vcpu-4gb", role = "logpond", volume = true, volume_size = 250 }
}
```

Then run `terraform plan`, which should only add the new droplets, volumes and attachments, `terraform apply`, and the provisioning script below for the new droplets. The firewall covers them through the shared tag. Removing an entry, or renaming its key, deletes that droplet and its volume with the data. `targets` replaced the `size_1kb`, `size_32kb`, `size_loadgen` and `volume_size` variables; setting any of them now fails the plan with a pointer to the entry to change instead.

To run a pair at a higher rate, change the size of its entries (for example `"s-8vcpu-16gb"` for `32kb-a` and `32kb-b`) and apply. Terraform powers each droplet off, resizes it and powers it back on, keeping its disk, its data and its volume, and setting the size back and applying again returns it to the original size. The droplets never grow their disk (`resize_disk = false`), which is what allows the way back down, so create them at the smallest size you plan to use. To grow a volume, raise its entry's `volume_size`, apply, and rerun the provisioning script below to grow the filesystem; volumes cannot shrink. Changing `image` rebuilds the droplets and reattaches the same volumes, while changing `region` or `prefix` replaces the volumes too, losing their data.

If you made droplets with the old `scripts/soak-droplets.sh`, Terraform does not know about them: delete them, their volumes and the `logpond-soak` firewall before the first apply, or choose another `prefix`. When starting fresh there is nothing to `terraform import`.

When you are done, `terraform destroy` deletes the droplets, the volumes with their data, the firewall and the tag. The state file (`terraform.tfstate`) and `terraform.tfvars` stay on your machine; both are ignored by git. To check a change to the configuration without a token, run `terraform test` in `deploy/soak`, which plans and applies against a mocked provider, and `deploy/soak/tests/provision-dry-run.sh`, which checks what the provisioning script would do on each kind of droplet.

#### Token scopes

The token needs these custom scopes:

| Scope | Used for |
|---|---|
| `ssh_key:read` | Looking up `ssh_key_name` |
| `tag:create`, `tag:read` | The prefix tag |
| `droplet:create`, `droplet:read`, `droplet:update` | Creating and reading the droplets; resizing one needs both `droplet:update` and `droplet:create` |
| `block_storage:create`, `block_storage:read` | The volumes |
| `block_storage_action:create` | Attaching, detaching and resizing volumes |
| `actions:read` | Waiting for a resize, attach or detach to finish |
| `firewall:create`, `firewall:read`, `firewall:update` | The firewall |
| `droplet:delete`, `block_storage:delete`, `firewall:delete`, `tag:delete` | `terraform destroy`, and replacing a droplet or volume |

`block_storage:update` is not needed: growing a volume is a volume action. Leave the delete scopes off a token used for day-to-day changes if you prefer, and destroy with one that has them.

#### Provisioning the droplets

`scripts/soak-provision.sh` sets the droplets up over SSH, reading them from `terraform output -json droplets`. It connects as `root` with your own SSH agent and keys, needs `jq`, and is safe to rerun at any time, for example after a resize or a new commit:

```bash
scripts/soak-provision.sh                                  # every droplet, at HEAD
scripts/soak-provision.sh --ref main logpond-1kb-a logpond-32kb-a
scripts/soak-provision.sh --ref my-branch logpond-1kb-b logpond-32kb-b
```

On each droplet it installs Docker from Ubuntu's packages, and on every droplet with a data volume formats the volume as ext4 if it holds nothing yet (it never formats a volume that has a filesystem), mounts it at `/mnt/<volume>` through `/etc/fstab`, and grows the filesystem after a volume resize. It then uploads the source of `--ref` (any commit, branch or tag; `git archive` sends committed changes only, pushed or not) and builds it on the droplet:

- On every `logpond` role droplet, the Logpond image, tagged `logpond:<commit>` and `logpond:soak`. It includes the soak sampler (`-tags soaksample`, see [Breaking down resident memory](#breaking-down-resident-memory)); pass `--tags ""` for a normal build.
- On every droplet, `loadgen` and `querybench` in `/usr/local/bin`.
- On the droplets with a data volume, `soakseg` in `/usr/local/bin` (see [A prebuilt segment for seal experiments](#a-prebuilt-segment-for-seal-experiments)).

`--skip-build` only installs Docker and mounts the volume, `--dry-run` prints what it would do, and `--help` lists the other options. Run Logpond from the image in a container capped at the memory and CPU under test, so the larger droplets leave headroom to record an overshoot rather than have the host kill the process, with its data on the volume on the droplets that have one:

```bash
docker run -d --name logpond --memory 2g --cpus 1 -p 8080:8080 \
  -e LOGPOND_CONFIG=/etc/logpond/config.yaml \
  -e LOGPOND_AUTH_ALLOWED_HOSTS=logpond.example.com \
  -v /root/logpond.yaml:/etc/logpond/config.yaml:ro \
  -v /mnt/logpond-32kb-a-data:/data \
  logpond:soak
```

`LOGPOND_AUTH_ALLOWED_HOSTS` lists the host name the commands below open Logpond by, which it otherwise refuses with sign-in off (see [With sign-in off](authentication.md#with-sign-in-off)).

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
- `-report-every 5m` prints a progress line every five minutes with running totals and latency percentiles.

The progress line's `p50`, `p95` and `p99` are cumulative: they cover every request since the run started, so once a run is long they barely move, and once seals have slowed a share of the requests they stay up between seals too. The `win_p50`, `win_p95`, `win_p99` and `win_max` fields on the same line cover only the requests answered since the previous line, so they show the latency of that interval, during a seal or between seals. The final `total` line has the cumulative figures, which are what the soak's ingest p99 is read from, against the 50ms budget. Logpond's `logpond_ingest_request_duration_seconds` times only the ingest handler, so it misses time a request waits before Logpond reads it, such as while the container's CPU quota holds the process (#228); record it, but do not judge the budget by it.

Two more flags help when you need to know where latency goes:

- `-trace-file loadgen.csv` writes one CSV line per request: when it started, its latency, status and body size, whether its connection was reused (and its local port), and when the connection was made, the request written and the first response byte arrived. `scripts/soak-latency.py` reads it.
- `-idle-conns 8` keeps that many idle connections per host. By default Go keeps 2, so when more than 2 requests are in flight the extra connections are closed after use and the next requests open new ones. Set it to `-concurrency` to keep every worker's connection.

Each event is an NDJSON line of 1KB (1,024 bytes without its newline), the standard soak's event size, so 1,000 events per second is about 1MB/s of ingest. loadgen pads each event's `message` field to reach that size. `-event-bytes` sets another size, for example `-event-bytes 32768` for a large-event soak, and `-message-bytes` gives the message a fixed amount of filler instead, so lines vary in length with the other fields. The filler is random words drawn per event, so sealed segments compress more like real messages than a repeated filler does. `-fixed-filler` repeats one filler in every event instead, as loadgen did before, which compresses far better; use it only to compare with earlier soaks. Soaks before the 1KB standard used `-message-bytes 300 -fixed-filler` in effect, lines of about 480 bytes.

Tail `loadgen.log` from another shell to spot regressions early. Progress lines look roughly like:

```
sustained:progress accepted=2520000 skipped=0 backpressure_429=0 disk_full_429=0 errors=0 requests=50400 rate_eps=1000.0 p50=3.4ms p95=14.1ms p99=22.7ms win_requests=6000 win_p50=3.3ms win_p95=12.9ms win_p99=20.1ms win_max=48.2ms
```

## What to watch

Scrape Logpond's `/metrics` endpoint on a 15-second interval and watch these against the budget. The soak setup runs with sign-in off; with it on, `/metrics` and the `/api/segments` call below need a token (see [Authentication](authentication.md)):

| Metric                                                        | Target                              |
| ------------------------------------------------------------- | ----------------------------------- |
| `logpond_ingest_request_duration_seconds{code="202"}` p99     | recorded; the ingest p99 budget is read from loadgen (below) |
| `logpond_ingest_events_total` rate                            | smooth around 1,000/s               |
| `logpond_ring_buffer_fill_ratio`                              | < 0.5 in steady state               |
| `logpond_memory_inuse_bytes`                                  | < 256 MB                            |
| `logpond_segment_seal_duration_seconds{result="ok"}` p95      | < 30 s                              |
| `logpond_segment_checkpoint_duration_seconds` p95             | recorded; up to about 20 s during a 2KB seal, which writes do not wait on |
| `logpond_segment_checkpoint_waits_total`, `logpond_segment_checkpoint_over_cap_writes_total` | flat (writes never waited on a checkpoint) |
| `logpond_archive_script_invocations_total{mode="archive",exit="0"}` | climbs with each retention pass (script backend) |
| `process_resident_memory_bytes`                               | < 256 MB                            |
| `rate(process_cpu_seconds_total[5m])`                         | < 0.10 (10 % of one core)           |

Disk on the host:

```bash
watch -n 60 df -h /var/lib/dokku/data/storage/logpond
```

If resident memory or buffer-fill rises monotonically over hours - not a brief excursion but a clear upward trend - stop the run and capture a heap profile for analysis. Logpond serves Go's profiles only in a soak build (`-tags soaksample`, below) with `LOGPOND_SOAK_PPROF` set, on a listener of its own, never on port 8080. Set it to `0.0.0.0:6060` inside the container and publish it on the host's loopback only, so the profiles are not reachable from the network:

```bash
docker run -d --name logpond ... -e LOGPOND_SOAK_PPROF=0.0.0.0:6060 -p 127.0.0.1:6060:6060 ...
```

Logpond logs `soak pprof listener on` with the address at startup, or an error if it could not listen. From your machine, reach it over an SSH tunnel to the droplet:

```bash
ssh -L 6060:127.0.0.1:6060 root@<droplet>
curl -o heap.pprof http://127.0.0.1:6060/debug/pprof/heap
curl -o cpu.pprof 'http://127.0.0.1:6060/debug/pprof/profile?seconds=60'
```

The memory budget has no room for unbounded growth, so a monotonic rise is the signal of a leak.

The heap profile only covers Go's memory. Most of Logpond's resident memory is DuckDB's, outside Go's heap, and on Linux it stays within budget only because Logpond tells DuckDB's allocator to return freed memory at once. Searches of sealed hours take their memory from a separate pool, `memory_limits.sealed_reads` (109MB at 1KB), so while `querybench` or the UI searches past the open hour, resident memory can be up to that much higher; read the 256 MB gate against it, and say in the soak notes whether queries ran during the window. If resident memory sits far above `logpond_memory_inuse_bytes` plus DuckDB's 128 MB limit and the sealed-read pool in use (`logpond_sealed_read_granted_bytes`), check that the host does not set `DUCKDB_JE_MALLOC_CONF` to something else (see [Configuration](configuration.md#environment-variables)).

### Breaking down resident memory

To see which part of resident memory DuckDB, Go and the allocator each hold, build Logpond with the soak sampler:

```bash
go build -tags soaksample -o logpond ./cmd/logpond
```

That binary logs a `soak sample` line every 30 seconds (set `LOGPOND_SOAK_SAMPLE`, for example `1s`, to change it) with the process's resident memory, its peak since the previous sample, and its anonymous and file-backed parts (`rss_kib`, `rss_hwm_kib`, `rss_anon_kib`, `rss_file_kib`), the active segments' `duckdb_memory()` total and its largest tags (`duckdb_active_bytes`, `duckdb_tags`), and Go's heap (`go_heap_inuse`, `go_sys`, `go_heap_released`). On Linux it also logs glibc's `malloc` totals from `mallinfo2` (`glibc_arena` and `glibc_mmap`, bytes in its heaps and in mapped blocks; `glibc_inuse`, `glibc_free` and `glibc_keepcost`; `glibc_mmap_blocks`), the per-heap totals from `malloc_info` (`glibc_heaps`, `glibc_system` for the bytes glibc holds from the system, `glibc_heap_mib` with each heap's size, `glibc_free_fast` and `glibc_free_rest`), DuckDB's jemalloc statistics (`je_allocated`, `je_active`, `je_resident`, `je_metadata`, `je_mapped`, `je_retained`) and parts of `/proc/self/smaps_rollup` (`smaps_anonymous_kib`, `smaps_anonhugepages_kib`, `smaps_private_dirty_kib`, `smaps_shared_clean_kib`, `smaps_private_clean_kib`). `N`, resident memory less `duckdb_active_bytes` and less `go_sys - go_heap_released`, is mostly glibc's share (#205, #362). To see how much of it `malloc_trim` gives back, create the file named by `LOGPOND_SOAK_TRIM_FILE` (the next sample runs `malloc_trim(0)` once and removes it) or set `LOGPOND_SOAK_TRIM_EVERY_SAMPLE=1`; the sample then adds `trim_anon_before_kib` and `trim_anon_after_kib`. The resident memory fields come from `/proc`, so they are 0 outside Linux. The sampler resets the kernel's high-water mark (`VmHWM`, through `/proc/self/clear_refs`) after each sample, so `rss_hwm_kib` catches spikes shorter than the interval, such as a checkpoint's. Normal builds leave the sampler out.

Once the first segment is open, the same build logs a `soak settings` line with DuckDB's version and its memory, thread, checkpoint, WAL, buffer and allocator settings, so you can confirm what the run is using. For experiments, set `LOGPOND_SOAK_SQL` to a statement and `LOGPOND_SOAK_SQL_EVERY` to an interval, and it runs that statement on every open active segment at that interval (for example `LOGPOND_SOAK_SQL=CHECKPOINT LOGPOND_SOAK_SQL_EVERY=5m`), logging `soak sql failed` if it errors.

While a segment seals, the open segments checkpoint once their WAL passes `storage.seal_checkpoint_threshold` (32MB at the default expected load) instead of `storage.checkpoint_threshold` (64,000,000 bytes since #193) and run under the lower of the seal memory limit and their own (64MB at the default expected load) (see [Seals and the memory budget](#seals-and-the-memory-budget)). To compare other settings, set `LOGPOND_SOAK_HOLD_THRESHOLD` to the WAL size they checkpoint at during a seal (`256MB` is the hold before #161, `16MB` no hold) and `LOGPOND_SOAK_HOLD_MEMORY` to the memory limit they run under (a size, or `off` to leave their limit alone). The build logs the values in use in a `soak checkpoint hold` line at startup.

The same build times every seal. A `soak seal steps` line gives the time of each step of the seal (reading the row count, time range and sources, the export, hashing and syncing the Parquet file, the catalog update), and a `soak seal export` line splits the export into counting the rows and estimating a row's size (`size`), cutting the rows into time slices (`slices`), sorting each slice into a temporary Parquet part (`parts`), copying the parts into the sealed Parquet (`copy`), copying them again on one thread after a copy on several ran out of memory (`copy_one_thread`, only then) and removing the parts (`drop`). It also gives the row and slice counts, the estimated row size, the parts' count and largest total size (`parts`, `parts_bytes`) and whether the copy kept insertion order (`copy_keeps_order`). Set `LOGPOND_SOAK_SEAL_PROFILE=1` to also turn on DuckDB's profiler for the seal: the export line then adds each DuckDB operator's time per step, such as `ORDER_BY` and `COPY_TO_FILE` in `parts` and `TABLE_SCAN` and `COPY_TO_FILE` in `copy`. Profiling slows the seal slightly, so take step times from runs without it.

To see where ingest latency goes (#228), the same build reads two more variables. `LOGPOND_SOAK_REQTRACE` names a file the build writes one CSV line to per HTTP request: its connection and its sequence on it, the client's port, and the times Go accepted the connection, first read the request, started and ended the handler chain and last wrote the response, in Unix nanoseconds. `logpond_ingest_request_duration_seconds` times only the ingest handler, so the trace also covers the time before the handler starts and after it ends. These are Go's own times, though: a process stopped by its container's CPU quota, or waiting for a CPU, reads the request late, and that wait shows only in a capture of the wire, such as `tcpdump` on the container's veth interface. `LOGPOND_SOAK_RUNTIME=1` adds a `soak runtime` line to every sample with Go's scheduling latency (how long runnable goroutines waited to run; p50, p99 and largest, and how many waited over 10ms), its GC pauses, GC cycles and the CPU time spent in GC and mark assists, all for the interval since the previous sample. The `soak sampler on` line gives `GOMAXPROCS` and the CPUs Go sees. The request trace is flushed once a second and not at shutdown, so its last second can be missing.

`scripts/soak-latency.py` puts the pieces together. Give it loadgen's `-trace-file`, and optionally the request trace, the capture (a pcap, with `--port` set to Logpond's port in it), Logpond's log for the seal windows and `soak-monitor.sh`'s output. It splits each accepted request's latency into the server's span on the wire, the wait before Go read the request, the handler and the response write, and the network and loadgen outside them, before, inside and after each seal. It also gives the p99 inside seals with a bootstrap interval, and the p99 a whole soak would report with seals taking a given share of the requests (`--seal-share`, 0.25 by default).

To compare seal variants, the same build reads three more variables. `LOGPOND_SOAK_SEAL_LIMIT` sets the seal's memory limit (for example `48MB`), and the time slices shrink with it. `LOGPOND_SOAK_SEAL_COPY=bytes` copies the parts without keeping insertion order and checks the sealed file's order from its footer (`order`, the default, keeps it). `LOGPOND_SOAK_SEAL_SLICE_DIV=16` cuts a seal whose final copy runs on several threads (`duckdb.seal_threads`) into slices of its memory limit divided by 16 instead of 8MB, so the sealed file, which then has one row group a slice, has fewer, larger row groups (#141); seals on one thread keep 8MB. It applies to an explicit `duckdb.seal_threads` too, and replaces the sixteenth that derived seal threads already cut (#322); so does `LOGPOND_SOAK_SEAL_LIMIT`'s eighth.

Summarise a run from its log:

```bash
python3 scripts/soak-analyze.py logpond.out logpond.err --buckets
```

It prints resident memory (median, p95, max, samples over 256 MiB, trend per hour, and per 20 minutes with `--buckets`), the peaks between samples, `duckdb_memory()`, Go's heap, and every seal with its row count, duration and peak.

### Seals and the memory budget

A seal is where resident memory peaks: the sealing segment runs under a 64MB DuckDB limit next to the open segment that keeps taking events. While a segment seals, the open segments checkpoint once their WAL passes 32MB rather than 64,000,000 bytes (16MB before #193) and run under the same 64MB limit, then go back to their own when the seal ends. On the `s-2vcpu-4gb` soak droplets, sealing a prebuilt full hour beside 1,000 events/s measured (for 1KB, medians of three runs on an hour written in order and one written by 8 concurrent clients, since #162):

| Events | Seal time | Peak during the seal |
| ------ | --------- | -------------------- |
| About 480 bytes (`-message-bytes 300 -fixed-filler`) | 77-82s | 211-223MiB |
| About 1KB (`-message-bytes 830 -fixed-filler`) | 149-151s | 260-261MiB |
| 1KB with random filler (`-event-bytes 1024`) | 313-331s | 275-280MiB |

So a 1KB soak still goes over 256MiB during full-hour seals. The budget allows that: 256MiB is the steady budget for 1KB events, and a full-hour seal of 1KB events has a ceiling of 295.8MiB, the worst median of #193's 16MiB runs (280.1MiB, #162's worst median, before it), with no queries on the sealing hour. Queries on the sealing hour can add up to their share of `memory_limits.sealed_reads`: under a page load every 30s and an alert every minute, the seal peaked at a 282.5MiB median (#209). Before #162 the same 1KB seals took 182-192s and 397-412s and peaked at 257-268MiB and 291-294MiB; before #161 the open segments also held their checkpoints for the whole seal, and the seals peaked at 240-242MiB (480 bytes), 302-340MiB and 368MiB.

To seal a prebuilt hour yourself, fill an open segment with loadgen at 6,000/s for 10 minutes (at `-concurrency 1` for an hour written in order), stop Logpond, keep the segment's files in `segments/active` (`<id>.duckdb`, `<id>.duckdb.b` and their `.wal` files), then copy them into a fresh data directory under the ID of a window that has already closed and start Logpond beside loadgen at 1,000/s: it seals that window at its first pass.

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
- The load generator's `backpressure_429` counter is non-zero but bounded, and its `disk_full_429` counter is 0.
- Once the burst stops and the buffer drains, loadgen's `win_p99` returns to under 50 ms within about 30 seconds.

Vector retries `429`s automatically with backoff; the load generator does not retry, which is why a positive 429 count is expected and fine.

## Query bench during the soak

Once the soak has accumulated a few hours of data, run the query benchmark from another shell on the load-generator host. It exercises the representative-query latency suite and reports PASS/FAIL against the per-case budget:

```bash
go run ./cmd/querybench -url https://logpond.example.com -iterations 50
```

With sign-in off, querybench gets `403 host_not_allowed` by a host name that isn't in `LOGPOND_AUTH_ALLOWED_HOSTS`; an IP address or `localhost` needs nothing, and neither does loadgen.

Re-run periodically through the week. A mid-soak regression is worth investigating before it compounds - either the data shape is degrading query performance, or a slow leak in the query path is widening latencies.

Each request is timed until its whole body has been read, and each case line also gives `bytes=`, the mean response size. `-only` runs just the cases named, and `-end <RFC 3339>` makes the 1h and 24h ranges end at that time instead of now, for data prebuilt with `soakseg` that ended earlier.

The cases for large events (#142) measure what the Search view and the API send:

- `query_1h_page_bytes` and `query_1h_page_bytes_full`: a 100-row `/api/query` page at the default `query.result_body_limit` and with `body_limit: 0`, whole bodies.
- `ui_query_1h_page`: the Search view's page, `/ui/query`.
- `query_1h_term`: a free-text term (`-term`, default `needle142`), which reads `message` and `raw`. It has no target.
- `event_fetch`: `GET /api/events/{id}` for the ids of the last hour's 50-row page, which must take under 500ms p95. Each iteration fetches the next id, one at a time, so 20 iterations fetch the first 20 ids, and `bytes=` is the size of one fetch; `ids=` is how many ids the page gave. `event_fetch_open` does the same for the open hour, using the real time even with `-end`.
- `event_fetch_ties`: the fetch for events that share one timestamp. Ingest a few thousand lines with one timestamp in the open hour, then run `querybench -only event_fetch_ties -ties-at <that timestamp> -save-ids ties.txt`, which fetches their ids while the hour is open and keeps them. After the hour seals, `querybench -only event_fetch_ties -ties-ids ties.txt` fetches the same ids again, now found by their time.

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

- The final `loadgen.log` - total accepted, total skipped, total 429s, plus p50, p95, and p99 latencies over the full run. Its p99 is the soak's ingest p99.
- The container's CPU and memory settings (`--memory`, and `--cpus`, `--cpuset-cpus` or `--cpu-period` and `--cpu-quota`), from `docker inspect`. How the CPU is limited changes the ingest p99 during seals (see [CPU limits and ingest latency](configuration.md#cpu-limits-and-ingest-latency)).
- A 24-hour Grafana export of the metrics above.
- The Prometheus `process_resident_memory_bytes` series - the 95th percentile of resident memory across the run is the headline number.
- Output of `scripts/verify-parquet.sh` against three random sealed segments and one rehydrated segment.

If every criterion held, the release ships. If any did not, the failure window's metrics plus a stdout-log slice from five minutes around the failure are the evidence for the regression report.

## Large events

The steps above use 1KB events. Soaks with large events (32KB, 128KB or 256KB lines at 1,000 to 10,000 a second) run on the `logpond-32kb-*` droplets, with Logpond's data on the volume and the load generator on a `logpond-loadgen-*` droplet sending to the 32KB droplet's private address. Measured on these droplets, Logpond on the standard container (`--memory 2g --cpus 1`, default config) does not carry 32KB events at any of these rates, so these runs measure where it fails rather than gate a release.

### Generating large events

`loadgen -event-bytes` sets the line size, so `-event-bytes 32768`, `131072` and `262144` give the three sizes, in requests of 50 lines of 1.6MB, 6.6MB and 13.1MB. The baseline runs used a loadgen from before `-event-bytes`, with `-message-bytes 32576` (lines of 32,756-32,760 bytes) and one filler repeated in every line, as `-fixed-filler` does now; none of their segments sealed, so the filler did not affect the sealed sizes below, which come from `soakseg -filler random`. Above about 2,500 events a second the default 8 workers cannot keep up with Logpond's slower answers; raise `-concurrency` (64 for 5,000 a second, 128 for 10,000) and check that loadgen's `requests` count matches the rate you asked for.

loadgen counts rate refusals (`buffer_full` and `ingest_busy`) as `backpressure_429` and refusals for a nearly full disk as `disk_full_429`. A `disk_full` 429 is not a miss of the no-`429`s rate budget: it means the volume is too small for the run, so check free space and `logpond_disk_level`, and rerun with more disk. `logpond_ingest_refused_total{reason}` splits the same refusals on the server. To split `buffer_full` (the ring buffer) from `ingest_busy` (in-flight requests), send a request of the same size now and then from another shell and keep the response's `error.code`, or watch `logpond_ring_buffer_fill_ratio` and `logpond_ingest_inflight_bytes` against `memory_limits.ingest_requests`.

### Watching the host

The soak sampler only sees the process. `scripts/soak-monitor.sh` samples the rest on the Logpond droplet every few seconds: the container's CPU and memory from its cgroup, the volume's read and write rates, the network interface's rates, free disk, the size of the active segments (both files of each and their WALs), the sealed segments and the spill files (the seal's, and an open segment's while one of its files waits for a checkpoint), and Logpond's ingest, 429 (all of them, and the `disk_full` ones apart), ring buffer, in-flight and disk level metrics. It also records what can stall the container: the share of CPU periods its quota throttled it in and the time throttled, its CPU, memory and IO pressure (PSI), its page reclaim (direct reclaim apart), and the host's steal time. With `-t threads.tsv` it also writes each of Logpond's threads' CPU time and run-queue wait every interval; the wait includes time the quota held the thread. Pass `-c` with the container's name if it is not `logpond`. `soak-analyze.py` reports the rate `429`s and the `disk_full` ones separately. Run it next to the container and summarise it with the log:

```bash
scripts/soak-monitor.sh -u http://localhost:8080 /mnt/logpond-32kb-a-data sda eth1 >monitor.tsv &
docker logs -f logpond >logpond.out 2>&1 &
python3 scripts/soak-analyze.py logpond.out --monitor monitor.tsv
```

The volume is `sda` and the private network `eth1` on these droplets.

### A prebuilt segment for seal experiments

An hour of 32KB events at 1,000 a second takes an hour to send and is too much for the writer anyway, so seal experiments start from a prebuilt active segment instead. `soakseg`, which the provisioning script installs on the droplets with a volume, writes one: loadgen-shaped events for a window, at a rate and message size, in a file Logpond opens as its own.

```bash
soakseg -out /mnt/logpond-32kb-a-data/prebuilt -start 2026-01-01T00:00:00Z \
  -rate 1000 -span 10m -message-bytes 32576 -filler random
```

It prints the file's path, named after its window (`202601010000.duckdb`). The file's row groups are the size Logpond derives for events the size of a whole generated line, the filler plus the JSON around it (2,048 rows for 32KB lines; see [Sizing for your event size and rate](configuration.md#sizing-for-your-event-size-and-rate)); `-row-group-rows` sets another size. Set `expected_load.event_size` on the instance that seals it to the same line size, so its limits match. It writes 1,600-1,800 rows a second of 32KB on an `s-4vcpu-8gb` droplet, so 10 minutes of 1,000 a second takes about 6.5 minutes and a full hour about 35. `-filler words` gives each row random words from loadgen's own vocabulary, as loadgen sends by default, so a seal costs what §8.6.2's 0.07ms per KiB was fitted on; `-filler random` gives each row different random letters, which compress somewhat less (the 0.10ms bound); `-filler repeat` matches loadgen's `-fixed-filler`. `-attrs m173` adds the sealed-read harness's fields, the attributes `k` (the row number modulo 8) and `request_id` (`r-<row>`) in both the attributes and the raw line, and `needle173` in 1% of messages, so the harness's attribute searches, facets, sampler and term searches match rows of a prebuilt file (#322); it works with `-method sql` only. `-method appender` sends every line through the ingest extractor and appender instead, as Logpond does, at about a third of the speed.

To seal it, stop Logpond, copy the file into `segments/active/` under the data directory, keeping a window at least two hours before now in its name, and start Logpond again. Startup recovery registers it and the first seal pass, a minute later, seals it next to whatever else is running; the `sealed segment` line has its duration and `soak-analyze.py` its peak. Keep the prebuilt file for the next run: the seal removes the copy.

### Disk and host sizes

Each event is stored twice in an active segment, as the raw line and as the message, and DuckDB does not compress strings this long, so an active segment takes about 70-80KB per 32KB event and 270KB per 128KB event. A seal copies the whole segment into spill files next to it while it sorts, then writes the Parquet file, so it needs about twice the segment's size free on top of the segment. Measured on these droplets:

| Case | Active segment | Seal spill | Sealed |
| --- | --- | --- | --- |
| 32KB, 10 minutes at 1,000 a second | 40.6GB | 81GB | 22.8GB with random filler |
| 32KB, an hour at 1,000 a second (scaled) | about 245-290GB | about 490GB | about 137GB with random filler |

The 500GiB volume holds one 10-minute 32KB segment and its seal, not an hour. Larger sizes and rates scale with the bytes a second: 32KB at 5,000 a second is five times the hour above, and 128KB at 1,000 a second about four times. The network and the load generator were not the limit at any rate tested: an `s-2vcpu-4gb` load generator offered 10,000 32KB events a second (about 320MB/s) using about half of its two cores, and the private network carried up to 130MB/s into Logpond while it refused most requests.

## 2KB events

The 2KB soak runs on the `logpond-2kb-*` droplets with the standard container, its data on the volume, and `loadgen -rate 1000 -event-bytes 2048` on a `logpond-loadgen-*` droplet sending to the 2KB droplet's private address. It is held to the same throughput budget as the 1KB soak, 1,000 events a second accepted with no `429`s, but has its own memory budget: resident memory outside seals at a median under 448MiB and a p95 under 512MiB, and under 720MiB at any moment, seals included (see the PRD, §8.2). Keep loadgen running until the second full-hour seal has finished, so that both seals run beside ingest.

Measured over two full-hour seals each beside 1,000 events a second, on main with the derived limits (#193, one droplet, b45abb3), on two droplets side by side after two-file segments took checkpoints off the writer's path (#204), after the bounded checkpoint hold during seals (#161), and before it:

| | 2KB, #193 | 2KB, two-file segments (#204) | 2KB, after #161 (#204) | 2KB, before #161 (#170) | 1KB (#145) |
| --- | --- | --- | --- | --- | --- |
| Accepted events/s | 1,000, no `429`s, seals included | 1,000, no `429`s, seals included | 1,000 between seals; 1,835 and 299 requests (0.13-0.78%) refused with `buffer_full`, in every seal | 1,000 between seals; 188 and 309 requests (0.06-0.09%) refused with `buffer_full` during seals | 999, no `429`s |
| Ingest p99, loadgen | 56.5ms (16.0ms median a minute outside seals) | 57.1-57.7ms (just over 25ms in Logpond's histogram) | 27-43ms | 24-47ms | 15.6ms |
| Resident memory, median / p95 / peak | 260 / 281 / 332MiB (second full hour; the peak in a seal) | 349-352 / 409-412 / 462-466MiB | 344-365 / 428-455 / 529-546MiB | 365-375 / 440-445 / 565-578MiB | 162 / 186 / 304MiB |
| Full-hour seal | 743-758s beside ingest | 1,019-1,091s beside ingest | 931-1,127s beside ingest | 756-1,005s beside ingest, 624-757s alone | 84s |
| Active segment at the end of its hour | not read | about 11GiB | about 11GB | about 11GB | 3.25GB |
| Seal spill, most | about 12GiB | about 19GiB | about 20GB | about 21.5GB | about 1GB |
| Sealed per hour | about 5.7GB with random words filler | about 4.9GB with random filler | about 4.9GB with random filler | about 4.9GB with random filler | 120MB with fixed filler |

Every accepted event was stored. Before #204 the refusals came in bursts during a seal: the writer checkpointed the open segment between flushes, and during a seal some of those checkpoints took 12-19s, longer than the 12 seconds of 2KB events the 50MiB ring buffer holds, so it filled. Since #204 the checkpoints run in the background while writes go to the segment's other file; they still take up to about 20s during a seal, but the writer does not wait on them, and the ring buffer stayed under 0.12 full. A 2KB soak passes the throughput budget only with no `429`s, seals included. The ingest p99 at loadgen was over the 50ms target in that run. The standard container's one-CPU quota is why: the seal and the open segment's background checkpoints use it up early in each period and the kernel holds Logpond until the next, so requests wait before Logpond reads them. With a whole core, two CPUs of quota or a 10ms quota period, the p99 at loadgen during a seal was 29-41ms with the data on a local disk; on a network volume it stayed over 50ms (74-127ms), held up by the volume's own stalls (#228; see [CPU limits and ingest latency](configuration.md#cpu-limits-and-ingest-latency)). The memory figures are within the 2KB budget, and the seal time within the 30 minutes the PRD's scaling model (§8.6) allows at this size, though not §8.1's 30 seconds.

**Disk and retention for a 7-day run.** With random filler, sealed 2KB events take about 1,360 bytes each, about 110GiB a day at 1,000 a second, so the 250GiB volume (about 233GiB usable) holds under two days. Outside of sealed segments, the data directory needed up to about 37GiB: the closed hour, its spill, the next hour's active segment and the Parquet file being written. Set `retention.max_size: 175GB`, which leaves that, an hour of sealed segments between retention passes and about 15GiB of margin. It keeps about 38 hours of sealed segments. With `retention.max_age: 24h`, as the prerequisites ask, age triggers first and the volume peaks at about 147GiB, so `max_size` is only the safety net.

## 4KB events

The 4KB soak runs on the `logpond-4kb-*` droplets with the standard container, its data on the volume, and `loadgen -rate 1000 -event-bytes 4096` on a `logpond-loadgen-*` droplet sending to the 4KB droplet's private address. It is held to the same throughput budget as the 1KB soak, 1,000 events a second accepted with no `429`s, but has its own memory budget: resident memory outside seals at a median under 512MiB and a p95 under 640MiB, and under 1GiB at any moment, seals included (see the PRD, §8.2).

Measured over two full-hour seals each, on main with `expected_load.event_size: 4KB` (#193, b45abb3) and before the derived limits and two-file segments in two runs side by side (#171):

| | 4KB, #193 | 4KB (#171) | 1KB (#145) |
| --- | --- | --- | --- |
| Accepted events/s | 1,000, no `429`s through both seals (querybench beside ingest afterwards caused `429`s) | 814-828, 17-19% of requests refused with `buffer_full` | 999, no `429`s |
| Ingest p50 / p99 | 4.4ms / 57.9ms | 5.5-7.8ms / 70-71ms | 2.6ms / 15.6ms |
| Resident memory, median / p95 / peak | 304 / 326 / 517MiB (second full hour; the peak in a seal) | 463-480 / 643-667 / 767-785MiB | 162 / 186 / 304MiB |
| Full-hour seal | 1,357-1,395s, under the 134MB derived seal limit | 1,694-1,842s, after a failed attempt at the 64MB seal limit | 84s |
| Active segment at the end of its hour | not read | about 20GiB (about 24GiB at 1,000/s) | 3.25GB |
| Seal spill, most | about 25GiB | about 31GiB | about 1GB |
| Sealed per hour | about 11.9GB with random words filler | about 8.2GB (about 10GB at 1,000/s) with random filler | 120MB with fixed filler |

Every accepted event was stored. Since #200 and #205, 4KB at 1,000 events a second fits one CPU and is held to the hard budget of no `429`s through seals; #193 met it, and its seals stayed within 30 minutes. Searches beside ingest still refuse it (#402). The memory figures are within the 4KB budget.

**Disk and retention for a 7-day run.** With random filler, sealed 4KB events take about 2,800 bytes each, about 225GiB a day at 1,000 a second, so the 250GiB volume (about 232GiB usable) cannot hold seven days. Outside of sealed segments, the data directory needed up to about 62GiB at about 820 events a second: the closed hour, its spill, the next hour's active segment and the Parquet file being written. That is about 75GiB at 1,000 a second. Set `retention.max_size: 140GB`, which leaves that plus about 15GiB of margin. It keeps about 15 hours of sealed segments, so retention deletes (or archives and deletes) by size from the first day of the run, before a 24h `max_age` would.

## Measuring sealed reads

`internal/query/measure173_test.go` times each read of sealed segments (searches, facets, the histogram, the count, exports, type suggestions and whole Search page loads) through the real query executor on generated fixtures, one child process per read, and reports its time and peak resident memory in `M173` lines. Each line also counts the read's sealed statements (`stmts=`), those that parsed their file's footer (`footer_first=`) and those that reused a footer their request had parsed (`footer_hits=`), the statements run again after running out of memory (`retries=`), the largest footer read (`footer_bytes=`) and why the request's reader was closed early, by reason (`closes=`, from #304's close reasons, or `none`). It is behind the `measure173` build tag, so `go test ./...` skips it; `go vet -tags measure173 ./internal/query` checks it still builds, and `go test -tags measure173 ./internal/query -run '^TestMeasure173Self$'` checks the sampled fixture and the early stop on a small hour in a few seconds. The `1kb` part writes a full hour of 1KB events (3.6 million rows) and 24 hours of 60,000 1KB events each; the `32kb` part writes hours of 8KB and 32KB events in message and of 32KB attributes, 12 row groups each.

To compare two commits, check both out on the test droplet and run `deploy/soak/measure173.sh` there, for example `deploy/soak/measure173.sh quick 1kb 2 3g /root/m173-out main=/root/main branch=/root/branch`. It writes the fixtures with the first tree, then runs each tree back to back in its own container with the CPUs and memory given, and writes `<label>-<part>.txt`, a `status.txt` and, for each tree after the first, `report-<label>-<part>.md` to the output folder. The report is a table of each case's time and peak memory on main and on the branch, with the gate: the branch passes a case when it finishes ok within 20% of main's time. If the fixtures cannot be written, `status.txt` says `failed` and no tree runs. Copy the harness file into a checkout that predates it, and add `:unbounded` to a tree's path to run it without the sealed-read pool. The script takes no host names or credentials; run it over `ssh` in the background and copy the output folder back when `status.txt` says `done`. Its containers (named `lp173-<label>-<part>`, or with `$PREFIX` in place of `lp173`) are removed when they exit. Record the rows in [the performance history](internals/perf-history.md), then remove the output folder.

The `32kb` part also loads a page with the API's and the Search view's fetch forms (`page_api`, `page_ui`) beside `search_all`, which reads whole rows, and times 20 event fetches by id (`event_fetch`). To run those four over fixture folders built elsewhere, each a `catalog.db` and its sealed files, set `LP173_MEASURE=fixtures` and `LP173_FIXTURES=<name>=<dir>:<event size>,...`.

The live tail has its own bench, `internal/ws/measure142_test.go`, behind the `measure142` build tag: it publishes 1,000 events a second of 4KB, 8KB and 32KB to 1 and 20 clients with a free-text term, a field filter, a word and a quoted non-ASCII term, and reports CPU, peak memory, frames and bytes a second per client, how evenly the frames come from each part of a second's batch, and the delay. Run it with `go test -tags measure142 ./internal/ws -run '^TestMeasure142Tail$' -v -timeout 2h`; `LP142_CASES` picks cases (such as `32kb-20-text`) and `LP142_SECONDS` sets each one's length.

### Tiers

The first argument picks the cases:

- **quick** runs every non-page case and one page load at a time, over the 24 hours of demo data and over a sample of the 1KB hour (`1h-sample`: the rows whose `host` hashes to 0 modulo 10, about 360,000 rows, in time order). It leaves out the page loads over the full hour and every two-pages-at-once case.
- **full** runs every case, with the page loads over the full 3.6-million-row hour (`1h-full`) and two pages at once.

The `32kb` part has no page loads, so its tiers run the same cases. Run the full tier for a change to the sealed-read pool, the busy rule, page loads or locking: the sample has about a tenth of the hour's row groups, so a page over it is short, never queues long enough for the busy rule, and does not show effects that grow with the row-group count, such as the full hour's 311-450s term-search page. Otherwise the quick tier is enough.

### Stored baselines

The first tree is the baseline, normally main. When it finishes, its results are stored in `/var/lib/lp173/baselines/<key>/<part>-<tier>.txt`, under a first line that says when and where they were measured. The key is made of:

- the tree's commit, with a hash of its changes when it has any (for example the harness copied into an older checkout);
- the fixtures' fingerprint;
- the host's size (its CPUs and memory, or `HOST_SIZE`), a hash of its CPU model, its kernel and the ID of the `golang:1.27-bookworm` image;
- the container's CPUs and memory, and whether the tree runs `:unbounded`;
- a format version in the script, raised when its Docker flags or the harness's settings change.

A later run whose key matches a baseline under 14 days old (`MAX_AGE_DAYS`) copies it rather than measuring the first tree again, and `status.txt` says `from baseline <key>`. A baseline is per tier: a full-tier baseline is not used for a quick run. `-f` measures the first tree again and replaces the stored baseline; use it when a stored main case crashed or failed for a reason that has since gone. A tree that is not a git checkout, or a harness from before the tiers, is measured but not stored, and `status.txt` says why. To clear the baselines, with no measurement running:

```shell
rm -rf /var/lib/lp173/baselines
```

### Stopping a case early

A later tree's case is stopped once it has run 1.2 times main's time for that case, counted from the moment the read starts (not the child's startup), since it has failed the gate by then. The report shows it as `stopped at <time>` with the peak memory reached so far, a lower bound. A case whose main time is under 5s is never stopped early, nor is one where main did not finish ok. `-n` turns the early stop off; use it when the branch's full time matters even though it fails the gate, for example to decide whether to accept a slowdown.

### Two droplets at once

`deploy/soak/measure173-pair.sh`, run on your machine, measures main on one droplet and the branch on another of the same size at once, for example `deploy/soak/measure173-pair.sh quick 1kb 2 3g root@<1kb-a> root@<1kb-b> /root/main /root/branch ./m173-pair`. Both droplets need the main checkout at the same path, and the second droplet the branch checkout: the second droplet writes its fixtures with main, so both measure the same fixtures. It copies `measure173.sh` to `/root/lp173-pair` on both and starts the runs there in the background. Every 15 seconds it copies main's results from the first droplet to the second through your machine, and the branch's cases are stopped and gated against them as they arrive. When both end, it copies both output folders back and writes `<local-out>/<run-id>/report.md`.

A difference between the droplets goes straight into the gate, so the driver checks them first. It stops when their size, CPU model, kernel or image differ (`-k` goes on and says so in the report). Then, once per pair, it measures main afresh on both droplets at once (the first droplet ignores its stored baseline) in the tier being compared, with the early stop off: the A/A run. It refuses to compare a branch while any case of 5s or more differs by more than 5% between the two runs, or a case finished ok on one droplet and not the other. The A/A result is kept on the second droplet in `/var/lib/lp173/aa/`, keyed by the tier, part, container CPUs and memory and both droplets' name, CPU model, kernel and image, and is run again after 14 days or with `-A`. The first droplet stores main's results as a baseline as usual, so after an A/A run, pairs measure only the branch until main moves.

If your machine sleeps or loses the connection, run the same command again later to start a new pair; to stop a pair, run `deploy/soak/measure173-pair.sh stop root@<1kb-a> root@<1kb-b> <run-id>` with the run ID the driver printed (without it, the last pair started), which stops that pair's `measure173.sh` processes that have not ended on each droplet, by PID, and removes that pair's containers (named `lp173-<run-id>-<label>-<part>`), leaving other runs alone. The driver gives up on the A/A or the branch pair when either has not ended after 7 hours (`LIMIT`) and says to run `stop`. Its ssh connections time out after 10 seconds unanswered and are retried; they run in BatchMode, so your key must be in your ssh agent, and `SSH_OPTS` and `SCP_OPTS` replace these options. On the second droplet, the branch stops waiting for main once main's results have gained no case for 30 minutes (`LP173_BASELINE_WAIT`), so a slow main that is still running is waited for, and the report marks the cases main has not reached.

### Run times

These are estimates from the #173 measurements on these droplets, not measured runs of the tiers: on `logpond-1kb-a` (2 CPUs, 3g), the full tier takes about 40 minutes for main and 24 minutes for a branch like #173's, and the quick tier about 10 minutes for main and 6-7 minutes for such a branch, with the fixtures already written. With main's baseline stored, a run measures only the branch: about 7 minutes quick, 24 minutes full, less when a slow case is stopped early. A pair measures both at once, so a run without a baseline takes about as long as main alone. The `32kb` part takes about 11 minutes a tree.

### What is kept on the droplet

The fixtures and the Go caches are kept on the droplet between runs, so a later run starts measuring in seconds rather than after about 8.5 minutes:

- **Fixtures** are in `/var/lib/lp173` (set `DATA` to use another folder), one folder a shape (`s0-1kb-hour`, `s0-1kb-day`, `s0-1kb-hour-sample`, `s0-8kb-msg-12rg`, `s0-32kb-msg-12rg`, `s0-32kb-attrs-12rg`) beside the `query-tmp` spill folder. Each fixture's `done` file holds a fingerprint of the harness's generator code in `internal/query`, every non-test source file of `internal/catalog` and `internal/storage/duckdb`, the DuckDB version and the fixture's shape; the sample's holds its own code and the hour's fingerprint. The first tree (or `FIXTURES_SRC`) writes a fixture again when the fingerprint differs, so a change to any of those regenerates it; a change elsewhere does not, so run with `REGENERATE=1` after one that could change the fixtures, which writes every fixture of the part again. The other trees measure the fixtures as they are, and each opens a fixture's catalog with its own code, which applies that tree's catalog migrations to the kept fixture. List the tree whose generator you want first. `DATA` and each tree's path must be absolute. The script holds a lock on the folder, so a second run on the same folder stops at once. The `done` file is written last but not synced, so after a crash or power loss mid-write remove the folder or run with `REGENERATE=1`.
- **Baselines** are in `/var/lib/lp173/baselines` and A/A results in `/var/lib/lp173/aa`, a few KB each.
- **Go caches** are in the Docker volumes `lp173-gocache` (the build cache, which holds DuckDB's compiled bindings) and `lp173-gomod` (downloaded modules).

Disk on each droplet: the `1kb` fixtures take about 3.5GiB on the 1KB droplet (2.5GiB for the hour, 1GiB for the day) and the `32kb` fixtures about 2.5GiB on the 32KB droplet (1.1GiB for each 32KB shape, 0.3GiB for the 8KB one). These were measured by building the fixtures on a laptop with the same generator and DuckDB version, not on the droplets. The hour's sample adds an estimated 0.25GiB, not measured. The two cache volumes take an estimated 1-2GiB on each droplet, most of it DuckDB's bindings, not measured. To remove them all, baselines and A/A results included, with no measurement running (use your `DATA` folder if you set one):

```shell
rm -rf /var/lib/lp173
docker volume rm lp173-gocache lp173-gomod
```

## Rolling back a failed soak

If the run fails before 168 hours:

1. Capture the failure window's metrics and a stdout log slice (`docker logs <container>` or `dokku logs logpond`) covering five minutes on either side of the failure.
2. Stop the load generator and let Logpond drain. The buffer and flush should complete within a minute.
3. File the regression with the metrics window attached.
4. Do not retry the soak on the same host until the cause is understood. Unbounded growth or correctness bugs will repeat.

## Reading a soak against the scaling model

The PRD's §8.6 estimates every budget for 500B to 32KB events at 1,000 to 10,000 events a second, and says which combinations a 1-CPU, 2GB host carries. A soak at any size and rate checks those estimates. Read it in this order.

1. **Find the row.** Take the event size from loadgen's `-event-bytes` and the rate from `-rate`, and find that row in §8.6.4. For a size or rate between rows, use the formulas in §8.6.2. The table assumes random filler; with `-fixed-filler`, use the fixed-filler disk figures and the fixed-filler seal constant (0.04ms per KiB) instead.
2. **Check the host.** The estimates are for one vCPU of the `s-2vcpu-4gb` soak droplets in the standard container. On another host, run the 1KB standard soak there too, compare its full-hour seal with the 1KB row, and scale the seal times and CPU by that factor. Memory and disk do not need scaling.
3. **Check the hard budgets first.** Every accepted event is stored: after loadgen stops, restart Logpond gracefully and compare the stored count (`/api/query/histogram` over the run) with loadgen's accepted count. The target rate is accepted with no `429`s: loadgen's `backpressure_429` stays at 0 and its rate at the target. A `disk_full_429` above 0 means the volume filled; that run says nothing about the budget, so rerun it with more disk. A run that misses either fails, whatever the rest shows, and on a row marked unsupported that is the expected result.
4. **Use the accepted rate.** If the run accepted less than the target, put the accepted rate into the formulas before comparing the other budgets; otherwise every estimate is too high. For a seal, the work `W_s` comes from the rows in the sealed window and ingest's share `u_i` from the rate accepted during the seal. For example, #171's full hours held about 2.92M 4KB events, so `W_s` is about 818 CPU-seconds, and it accepted 685 events a second during the seals, so `u_i` is 0.53; the estimate is 818 / (1 − 0.53) = 1,743s against 1,694-1,842s measured. Using 685/s for both would give 690 CPU-seconds and 1,472s.
5. **Compare each budget with its estimate:**

| Budget | Where the soak's figure comes from |
| --- | --- |
| Resident memory, median and p95 outside seals | `soak-analyze.py`, outside the seal windows |
| Resident memory, peak | `soak-analyze.py`, the largest peak between samples during a full-hour seal |
| Seal duration | the `sealed segment` line for each full hour, not the first partial window |
| CPU, steady and during seals | `soak-monitor.sh`'s container CPU, median outside and during the seals |
| Disk writes | `soak-monitor.sh`'s volume write rate, median over whole hours, divided by the incoming MB/s |
| Ingest p99 | loadgen's final p99, with the container's CPU settings |
| Disk per hour | the active segment's size at the end of its hour, the most seal spill, and the Parquet file's size |
| Query latency | `querybench` against at least a day of data at the soak's rate |

6. **Decide.** A figure within the estimate plus 25% agrees with the model. A figure further over means the model or the code is wrong: correct the constant in §8.6 and say why in the ticket's notes, or file a fix ticket under #137 if the code is at fault. A figure far under means a constant is too cautious and can be tightened the same way. Where the model gives a range (the seal constant, the row-group rewrites above 4KB, query latency), note where in the range the soak fell.
7. **Mark the cell.** In §8.6.4, add `(m)` after each figure the soak measured at that size, rate and host on current code, keep the model's figure in the cell, and put the measured figures in the row's Source column with the issue, the commit and the host. Current code is, for memory, code with #370's 2-arena cap (5e8a57c and later), and for CPU, seal, p99 and writes, code with #192's derived limits and #204's two-file segments (f1e1b85 and later); a figure from older code goes in the Source column without a mark. A figure measured on a host other than the 1-CPU, 2GB reference (the Needs host of an unsupported row, for example) goes in the Source column with the host named and is not marked, except ingest cores, which don't depend on the host's size. The verdict and the Needs column come from the model and are never marked.

#193's first 1KB soak measured the four budgets §8.6.4 predicted the standard soak misses: CPU between seals, CPU during a seal, disk writes and the 1h query at full volume, with the 24h query beside them. All four were over; §8.6.4's "Fits" table has the figures.

## Repeating the grid

#193 ran one soak at each size and rate §8.6 covers that the droplets can carry, on b45abb3; `docs/internals/notes/193-soak-grid.md` has its results. To repeat it on a later commit:

**Droplets.** The `targets` the grid needs, all in `nyc1`: `2kb-a`, `2kb-b` and `4kb-a` (`s-2vcpu-4gb` with a 250GiB volume), `32kb-a` (`s-4vcpu-8gb` with a 500GiB volume), `32kb-b` (`s-4vcpu-8gb`, data on the root disk) and `loadgen-a` and `loadgen-b`. Build the image and the tools on each droplet from the commit, with `-tags soaksample`, and run every container with `LOGPOND_SOAK_SAMPLE=1s`, `soak-monitor.sh` beside it and data on the volume.

**Runs.** Each run with seals starts at :40, so it carries two full-hour seals beside ingest, and ends after its second full hour has sealed and querybench has run. Each loadgen is pinned to one CPU of its droplet with `taskset`, sends 50-line requests to the private address with `-concurrency 16 -idle-conns 16 -report-every 1m`, and keeps its droplet under half a CPU.

| Row | Droplet | Container | `expected_load` | Length | Data directory, most |
| --- | --- | --- | --- | --- | --- |
| 1KB, 1,000/s | `2kb-b` | `--cpus 1 --memory 2g` | `1KB`, 1,000 | 2h30m, then the staged day | about 150GB with the staged files |
| 2KB, 1,000/s | `2kb-a` | `--cpus 1 --memory 2g` | `2KB`, 1,000 | 2h30m | about 41GB |
| 4KB, 1,000/s | `4kb-a` | `--cpus 1 --memory 2g` | `4KB`, 1,000 | 2h45m | about 90GB |
| 8KB, 1,000/s | `32kb-a`, `--cpuset-cpus 0-1` | `--cpus 2 --memory 4g` | `8KB`, 1,000 | 3h | about 235GB |
| 1KB, 5,000/s | `32kb-a`, `--cpuset-cpus 0-1` | `--cpus 2 --memory 2g` | `1KB`, 5,000 | 3h | about 100GB |
| 4KB, 5,000/s | `32kb-b` | `--cpus 4 --memory 6g` | `4KB`, 5,000 | 40 minutes, no seal | about 87GB |
| 32KiB, 100/s | `32kb-a` | `--cpus 4 --memory 6g` | `32KiB`, 100 (derives two seal threads) | 2h30m | about 90GB |
| 32KB, 1,000/s | `32kb-a` | `--cpus 4 --memory 7g` | `32KB`, 1,000, from two loadgens at 500/s | 40 minutes, no seal | about 160GB |

32KB at 1,000/s and 4KB at 5,000/s run without seals. An hour of 32KB at 1,000/s is about 283GB active plus up to 566GB of spill, more than any volume holds. A 4KB hour at 5,000/s seals for longer than an hour on any core count, since a seal below 32KB runs on one thread. Their seal and memory cells stay estimated. `7g` is the most an `s-4vcpu-8gb` container gets with room for the host; the derived ring buffer is lowered slightly to fit. Check the `limits` line in each container's log against the expected load before starting loadgen.

**Querybench.** After each run's second full-hour seal, with ingest still running and outside any seal, run querybench from `loadgen-a`: 10 iterations of each 1h case and 5 of each 24h case, with `-http-timeout 600s`. Stop it if ingest starts refusing requests, and record when.

**The staged day at 1KB.** A day of 1KB events at 1,000/s takes a day to send, so the 1KB row stages one:

1. While the 1KB run keeps going, build 21 earlier hours with `soakseg -method appender -filler words -rate 1000 -span 1h -message-bytes 854 -threads 0 -start <hour>`, one hour at a time on the droplet. Each takes about 6-7 minutes.
2. Stop the container, move a batch of hours into `segments/active/` and start it again; the running Logpond seals them one after another beside ingest.
3. When all are sealed, check one staged hour's Parquet against a live hour's: row groups, footer size and column chunk sizes.
4. Run querybench twice. The first pass uses `-end` at the last sealed hour's end, with the page cache dropped first, so the 1h cases read sealed hours. The second pass ends now, so the 1h cases read the open hour.
5. Finish with the graceful restart and the stored count over the day: the staged hours' rows plus everything accepted.

**The checkpoint threshold sweep.** To compare a threshold with the derived one at 1KB and 1,000/s, run the two side by side on one `s-2vcpu-4gb` droplet, each pinned to one CPU with `--cpus 1 --memory 2g`, one with `storage.checkpoint_threshold` set and one derived, for two full-hour seals. Run a second round with the slots swapped. Read each arm's writes from its cgroup's `io.stat` write bytes on the volume's device, since the device's sectors count both arms. A threshold that writes at least 10% less outside seals in both rounds, with full-hour seal peaks no more than max(10MiB, 3%) over its control's, then gets a 3-hour run alone in the standard container, against the 1KB full-hour seal ceiling. Each arm ends with a crash test: kill the container at 80% of its WAL cap and time the start to `/healthz`.

**What to copy back.** Keep the droplets' data there and copy only summaries: `monitor.tsv`, the container's log, a metrics scrape, loadgen's and querybench's logs, the count, and for the sweep the `io.stat` samples. Delete each run's data directory when it is done.
