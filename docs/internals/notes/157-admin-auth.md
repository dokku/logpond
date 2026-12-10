# #157 Add admin authentication to the UI and API

**Built-in sign-in, against the v1 non-goal.** PRD §3.2 and §5 left UI and API authentication to a reverse proxy. The user decided on #157 to build it in, opt-in, with two roles (admin and viewer) and an audit log. §3.2, §5 and §18 are rewritten, and the design is §7.14 (sign-in) and §7.15 (audit log). Proxy-header sign-in stays, so existing proxy setups keep working once `auth.proxy.user_header` is set.

**Answers to the open questions.** As recommended in the plan unless noted: alert writes are open to viewers (Q1, the user's decision, against the admin-only recommendation); rehydrate is admin-only and viewers see "Ask an admin to rehydrate this range." (Q2); the bootstrap admin must change the password at first sign-in (Q3); lockout recovery re-enables and promotes an existing built-in or proxy person, and also revokes their tokens (Q4); tokens survive a password reset (Q5); the admin group grants admin per request without storing it (Q6); user and token management answer `404 auth_disabled` while auth is off (Q7); cross-origin and WebSocket origin checks only with auth on (Q8); startup with no way to get an admin logs an error and starts (Q9); admins list and revoke a person's tokens but create them only for service accounts (Q10); argon2id from `golang.org/x/crypto` (Q11); user deletion, the absolute lifetime and the audit log are in scope, the idle notice is not (Q12). Changes are recorded with auth off as `anonymous` (R1), failed writes are recorded, aggregated (R2), scheduled retention runs that archive or delete are `system` (R3), and the audit log has no edit or delete (R4).

**argon2id parameters.** `time=5`, `memory=7 MiB`, `threads=1`, a 32-byte key and a 16-byte salt, encoded in the PHC string so parameters can change later without breaking stored hashes. This is one of OWASP's equivalent argon2id settings, picked for the low memory: sign-ins run one at a time under the 256MB budget (§8.2).

**Rule 11 default.** A route that the policy table doesn't list is viewer-level for `GET` and admin-level for any other method, so a new write is admin until someone decides otherwise. `cmd/logpond/auth_routes_test.go` lists every route, #154's promoted-attribute routes included, with its rule and fails on a new one.

**Creator plumbing.** `InsertSavedQuery`, `UpsertAlert` and `InsertFacetSet` read the creator from a new `CreatedBy` field on the struct they already take, rather than a separate argument, so no call site from earlier tickets changes shape.

**Cookie re-issued with the touch.** A session's idle expiry slides at most once a minute (one catalog write a minute per active session). The cookie is re-issued on the same requests, with the new expiry, rather than on every response.

**Account and user writes with auth off.** The `/api/account*` and `/api/admin/users*` writes, the Users tab's form posts and `POST /account/password` answer 404 while auth is off. The refused request is still recorded, as an anonymous failure with code `auth_disabled`, since failed write attempts are recorded and changes with auth off are recorded as anonymous. `/account` and `/account/password` render a 404 "Sign-in is off" notice with a link to the sign-in docs instead of the `303` to `/` that plan section 7 describes, so someone who follows an old link learns why the page is gone.

**No `next` after a password change.** Saving a password doesn't follow `next`: a forced change goes to `/` and a voluntary one to `/account?changed=1`, and sign-in with a forced change sends the user to `/account/password` without carrying the original `next`. Plan section 6 had the save redirect to `next`. With no redirect to a caller-supplied path there is nothing to validate, at the cost of losing a deep link after a forced change.

**The bell in the Saved picker.** The picker loads `GET /api/alerts` once when it opens, to mark saved queries that have an alert, instead of adding an alert flag to `GET /api/saved-queries`. That keeps #37's response unchanged.

**Generated passwords.** **Generate** in the Add and Reset dialogs makes four groups of four characters joined by dashes, from a 55-character alphabet without look-alikes (about 92 bits), with `crypto.getRandomValues`.

**The UI e2e stack's subnet.** The `logpond-auth` compose service, which tests proxy-header sign-in, needs a fixed address for `trusted_proxies`. The network is `10.213.57.0/24`, outside Docker's default address pools (`172.17.0.0/16` to `172.31.0.0/16` and `192.168.0.0/16` in /20s), so it can't collide with a network Docker hands out on a developer machine or a CI runner.

**Payload budget.** The static bundle grew by about 1.5 KB gzipped with the sign-in banner, the user menu, the Users and Audit log tabs, the Alerts page and the creator grouping. With #154's promoted fields merged first, the total is 69,938 bytes, and `payloadBudget` is raised to 69 KiB.

**Merged after #154.** #154 (#175) merged first, so this ticket did the second-merger steps of plan section 19a: the auth migration is v7 (v6 is `promoted_attributes`; there is no v5), the facet header menu's admin flag is `resultsView.IsAdmin`, the promote dialog renders only for admins, #154's audit hook is filled by `promoteAudit` (`internal/api/promoted_audit.go`), and #154's routes are in the route table and the audit-row tests.

**The More menu's Create alert.** Both the Save query dialog and its alert section listen for `create-alert` on the window. Opening the dialog resets the alert form in a microtask, so the section switches its alert on in a task after that, instead of through a pending flag.

## Additions beyond the decisions

- `audit.export` entries for each CSV export, and `config.reload` entries for API and `SIGHUP` reloads.
- A global cap of 120 failure entries a minute. It drops failures the user asked to record; the dropped ones are counted in an `audit.failures_suppressed` entry and in `logpond_audit_dropped_total` when the queue is full.
- `auth.session.secret`, for operators who want to set the signing key; unset, one is generated and kept in `auth_secrets`.
- Built-in names are accepted through the proxy header (the proxy's word is enough), except service-account names.
- Token revocation on lockout recovery.
- `system` entries for the rehydrated-segment evictor and the import watcher.
- `GET /api/segments` and `GET /api/jobs/{id}` are admin-only although outside `/api/admin`.
- The Audit log tab shows with auth off (entries are `anonymous`); the Users tab doesn't.
- Ingest successes and failures are left out of the audit log: ingest has its own tokens and metrics, and recording every batch would swamp the table.
- A 403 page for viewers who open an admin page, the `308` from `/admin/alerts` to `/alerts`, and `429` throttles on sign-in, the current-password check and concurrent audit exports (one at a time).
- The private-network `trusted_proxies` default, with its spoofing caveat, is the user's decision; it is recorded here for the record.
- Per-user caps of 50 sessions (the oldest is ended) and 50 tokens (`409 token_limit`).
- Startup warnings: auth off, `auth.session.secure_cookie: never`, an explicitly empty `trusted_proxies` with `secure_cookie: auto` (the cookie won't be `Secure` behind a TLS-terminating proxy; set `trusted_proxies` or `secure_cookie: always`), and a `trusted_proxies` entry wider than one address while `user_header` is set.
