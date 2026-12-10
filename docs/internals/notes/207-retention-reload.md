# #207 fix: apply retention changes on reload

PRD §7.11.2 and docs/configuration.md marked `retention.*`, `archive.s3.*` and `archive.script.*` reloadable, but a reload only listed them in `changed_fields`: the retention evaluator and the archive backend kept their startup values. `POST /api/admin/reload` also ignored the `{"dry_run": true}` body PRD §13.20 specifies. The user folded the archive rebuild and the dry run into this ticket.

## Retention

- The evaluator holds the policy (`max_age`, `max_size`, `archive_before_delete`, `evaluation_interval`) behind an atomic pointer, swapped by `SetPolicy`. Each `Plan` and `Run` takes one snapshot of the policy and the archive backend at its start, so a running pass finishes with the values it started with. A lock that serialises runs (#144) belongs above that snapshot.
- `RunLoop` no longer returns when no policy is configured; it waits for one. After a change of interval, or a policy set or cleared, the next pass runs one new interval after the change, or right after a running pass that outlasts that (the user's decision). `SetPolicy` records the change time with `time.Now()`, which keeps the monotonic reading, and the loop arms a one-shot timer with `time.Until`; `Options.Now` is only for planning, so tests with a fixed clock still get real timing. Intervals are compared after the default is applied, so going from unset to `5m` does not move the next pass. Apart from right after a change, a scheduled pass now starts one interval after the previous pass ends, where the old ticker fired every interval from startup: passes drift by their own duration, and after a pass longer than the interval the next one waits a full interval rather than starting at once (no fixed-rate catch-up).
- A reload never runs a pass (the user's decision).
- The Admin view's retention and archive summaries are now set on reload too, and each render reads them once.

## Archive backend

- `archive.Live` holds the backend; the API server, the UI server and retention share it. Every handler or job that makes more than one backend call resolves it once (`archive.Resolve`): API and UI archive, rehydrate and verify, the Admin Test button, and each retention pass. A job started before a reload finishes with the old backend. The backend swap and the policy swap are separate atomics, so a pass can start between them with the new backend and the old policy; that is harmless because `archive.backend` cannot change on reload, so the two backends differ only in credentials, endpoint, bucket, prefix or script.
- The backend is rebuilt only when the active backend's own section changed. A config it cannot be built from fails the reload, and every fallible step of `Reload` now runs before anything is applied.
- PRD §7.9.3's one script invocation at a time was a per-instance mutex, which a rebuild would have split in two. It is now an `archive.InvocationLock` shared by every script backend, a one-slot channel that a waiter leaves when its context ends. A waiter that gives up returns `script <mode>: waiting for the script lock: <context error>` without running, logging or counting an invocation. For #144: a script archive inside the seal-triggered retention pass also stops waiting for the lock when its context (the seal's timeout, or shutdown) ends.
- `ScriptBackend.Probe` never returned an error, so the startup warning "script probe failed" could not fire; it is replaced by an info line with the probed capabilities. A probe whose context ends neither records capabilities nor logs "probe complete".
- On reload the script is probed in the background after the swap, on the run context with no outer deadline (each mode has its own timeout), so a probe that waits for the lock is not cut short (the user's decision). Until it finishes, the new backend reads archive, retrieve and verify as available, and an unsupported mode is learned from its exit 64: the lazy discovery §7.9.3 allows. Capabilities are not carried over from the old backend. A later rebuild cancels a probe that is still running or waiting, its context and `WaitGroup` count are created under the reload lock, no probe starts once the run context has ended, and `run()` waits for a running probe at shutdown.

## Dry run

`HandleReload` parses the body (400 for invalid JSON), marks the audit entry as a dry run before calling `Reload`, and with `dry_run` runs the checks (load, reloadable fields, retention policy, building a changed archive backend without probing it) and applies nothing. Its warnings are the host limit checks without the host metric update; facet warnings come from loading the facets and are not reported.

## Env vars

A reload re-reads the config file, and env vars win over it, so a key set by an env var changes only with a restart. The docs now say so next to the reload instructions, and the retention docs no longer show `dokku config:set` (which restarts the app) as a reload example.
