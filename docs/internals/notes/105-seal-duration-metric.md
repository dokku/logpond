# #105 fix: expose the seal duration metric

**Seal budget revised from 5s to 30s.** PRD §8.1 asked for a one-hour segment at target rate to seal in under 5s, and `docs/metrics-and-health.md`, `docs/troubleshooting.md` and `docs/soak-test.md` repeated it. #93 measured 12-15s for a 3.6M-event hour with one thread on an Apple M-series laptop, and 16.1s and 17.1s for the two seals of its Linux soak (3.2M and 3.6M rows at 1,000 events/s, one CPU shared with ingest); see [93-sealing-memory.md](93-sealing-memory.md). Sealing runs on one thread to stay inside the DuckDB memory limit, so 5s is not reachable without undoing that. The budget is now a p95 under 30s, which leaves about 2x headroom over the slowest measured seal for a slower disk or a busier CPU. Sealing itself is unchanged.

**`result` label.** The docs named the metric without labels, and the PRD's metrics list in §13.25 does not name it; that list is left alone because #80's pull request rewrites the same line. It has a `result` label (`ok`, `error`), as `logpond_alert_checks_total{result}` does, so a seal that fails part way does not pull the success p95 down and failures are visible. Both series are created at startup, so `/metrics` shows the histogram before the first seal.

**What is timed.** One observation per seal attempt, from taking the segment out of the active set to closing its DuckDB connection: flush, export, hash, fsync, rename, catalog update and file removal. An empty segment that is only dropped also counts as an `ok` seal. The `sealed segment` log line now carries the same `duration`.

**Buckets.** 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 45 and 60 seconds: short windows and small segments land at the low end, and the 10-30s buckets resolve the measured hour and the budget.
