# #158 Edit the retention policy from the UI and API

What the issue, the PRD or the approved design (variant C, one row per save) said, what was built instead, and why.

## Decisions

- **Config wins per field.** `max_age`, `max_size` and `archive_before_delete` each come from the config file or an env var, else from a value stored in `retention_settings` (migration 13), else the default. A stored value for a field config sets is kept, shown as ignored, and can be removed. Removing a key from config hands the field back to the stored value, not the default; the startup log and a reload's warnings say so, and the docs tell operators to use Remove UI value first.
- **`evaluation_interval` stays config-only.** The section shows it in its footer.
- **One row per save.** The UI edits and saves one field at a time. The API replaces the whole stored set in one `PUT`.
- **Rows kept with NULL.** Removing a value keeps the row with a NULL `value`, so "Changed by" still names who removed it.

## The preview is a `GET`, not `dry_run`

The issue's API line suggested a `dry_run` flag on the write. The preview is `GET /api/admin/retention/policy/preview` instead: a read-only admin token can ask, nothing is recorded in the audit log, and the write route stays browser-only without an exception for dry runs.

## Value grammar, floors and caps

Config accepts any Go duration and any size. Stored values are narrower: a whole number of hours or days from `1h` to `3650d`, and a whole number of MB or GB from `100MB` to `999999GB`. A typo in a form should not delete a year of logs or everything over 1KB. A plain zero gets the floor's message rather than the grammar's, since "0" reads as "no limit" and the message points at No limit. A config-set field's `value` in the API is the config's own string, not rewritten to this grammar.

## Confirmation

- The degree is counted on the actions the change adds over the current policy's next pass, not on the whole pass: a save that only repeats what the current policy already does needs no confirm.
- Segments sealed within the protected hour are counted separately (`protected_later`), planned over what remains after the next pass, and they raise the degree too, since the save causes them once their hour is up.
- `acknowledge` also applies when `archive_before_delete` goes from on to off with an active archive backend, even if the next pass deletes nothing, because later passes delete without archiving. The issue's API line did not have "with an active backend"; without one the flag has no effect.
- The API takes one `confirm` flag for either degree. The UI sends the degree it showed, the policy's `base` and the review's time; the save shows a fresh review when the base changed, the degree rose or the review is over 10 minutes old on the manager's clock.
- Reset to config goes through the same review, though it can only loosen: a stored limit applies only where config sets none, so removing it leaves no limit, and removing a stored `archive_before_delete` turns archiving back on.

## UI refusals answer 200

The API answers `409 retention_conflict` and `409 confirmation_required`. The UI's routes answer 200 with the section re-rendered and the message in place, and mark the audit entry failed with `audit.Fail`: the shared `data-auth-form` handler shows any 4xx body as plain text, which would replace the review with an error string.

## Startup guard removed

Config refused to start with an archive backend active, `archive_before_delete` on and neither limit set (`IMPLEMENTATION-NOTES.md:916` describes that error and stays as history). A limit can now be stored from the Admin page, which config validation cannot see, so the check became a warning at startup and in a reload's `warnings`.

## Smaller differences from the design and the plan

- The estimate line says the active segment and segments sealed in the last hour are "not touched at the next pass" where the mock said "never touched": they follow once their hour is up.
- A save that writes no stored row writes no audit entry, as #160's no-op writes do. A save that clears a stored value dropped as invalid at startup does write a row, so it is recorded although its preview lists no change.
- A stored value dropped as invalid at startup can't be cleared from the Admin page by itself: it reads as absent, so Reset to config is hidden and reviewing No limit answers "No change.". The API's `PUT` or `DELETE` clears it, as does saving a value for the field and then removing it, and the startup warning names the row until then. It takes a hand-edited catalog or an older build to have one, so the page has no control for it.
- A whole-set `PUT` may send back a stored value that config overrides: unchanged, it is not a conflict, so a client can write back every `ui_value` it read.
- Reviewing a value that is already in effect answers the plain section with "No change." in place of a review with nothing in it.
- The preview reads the catalog with `ListForPlan`, the same listing a pass plans from.
- Token and role tests for the API live in `internal/api`; the UI routes' rules are covered by the route table test in `cmd/logpond/auth_routes_test.go`.
- The phone layout keeps the label and value on one line and puts the source and the buttons on the next, where the mock put the source chip beside Cancel and Review.
- `demodata seed` gained `-sealed-ago` so the e2e stack's seeded segments are outside the protected hour.
