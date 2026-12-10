# #221 Harden the segment job queue

Two hardening points from #219's second review. The plan went through two review rounds; this records what the code does.

**One job at a time.** `runQueueOnce` picks the job and sets `jobStop`/`jobDone` in one critical section under `mu` and `jobMu`, and starts nothing while `jobDone` is set. A job abandoned by a cancelled ctx keeps `jobDone` set until it ends, so restarting the seal loop with a new ctx cannot start a second job, and `Close` waits for the one that runs.

**Only a window's own files block it.** `queued[id]`, which `open` refuses, is now set only by a copy check or a late seal, the jobs that work on the window's A and B. A `seal_reserved` job works on its reserved late file, a different path (`runJob`'s backstop already exempted it), so once a late seal has reserved the files, the window opens at once instead of waiting for the late file's seal, which can be delayed for disk. Recovery's lost marking counted every queued id as present; it now counts the windows of the pending late files explicitly, so an `active` row whose only file is a reserved late file is still not marked lost.

**The current window's job first.** The case needs the clock to go back into a sealed, archived or rehydrated window. Ingest is refused until the job runs, so:
- `open`'s refusal sends on a new channel, `queueKick`, which the seal loop answers by running only the current window's job: no seal pass, no retention pass, no reset of the disk back-offs (`Kick` does all three), however often the flusher retries.
- A due copy check or late seal of the current window is picked ahead of other jobs and skips the waits for closed windows (a sealable or disk-delayed seal). The shutdown, deferred-action and deferred-reopen gates stay, as does the job's own disk admission.
- `SealOnce` runs it before each seal, and stops when its ctx is done, so the longest wait is the seal already running.

The job runs on the seal loop's goroutine, never beside a seal: a job's private DuckDB runs at the seal memory limit, and two side by side would break PRD §8.2's budget.

**Warning, no metric.** After 30 seconds of refusals `open` logs `ingest waiting: the current window's leftover files are queued for recovery` with the job's kind (or `running`), the wait and `retry_in` when the job backs off, then at most every 10 minutes (as `sealing delayed`). The record is cleared with `queued[id]`, and a clock that goes back starts it again. A job that keeps failing keeps its back-off (up to 30 minutes) and is not given up on. No metric: the case needs a clock gone backwards, and the flusher's retry warning and the 429 metrics already show the effect.

**Not done.** With the clock back inside a sealed window, once the job has cleared the files, Flush opens a fresh file next to the `sealed` row, and that file's seal later meets the row and possibly its Parquet. That is the clock problem in general, reported as a follow-up.
