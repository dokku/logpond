# #179 Name the Segments tab archive action in the audit log

**Action name.** The issue says the API's archive route records `archive.start`, but it records `archive.run`. The Segments tab archive route (`POST /ui/admin/segments/{id}/archive`) now records `archive.run` too, so both entries match under `action:archive.*` and `action:archive.run`.

**Target.** The API route records only the target type `segment`, since one request can archive many segments by `older_than`. The UI route archives exactly one, so it also records the segment id as the target id and name, as the UI rehydrate and evict routes do since #156.

**Failures.** The annotation is made before any check, so a request that fails (no archive backend, unknown segment, not eligible) is still named `archive.run` with the segment as its target.

**Docs.** `docs/authentication.md` lists archive among the recorded writes without naming actions, so it needed no change.
