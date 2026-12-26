# Authentication

Logpond can ask people to sign in before they use the UI or the API. Sign-in is off by default, and while it is off every page shows a banner that says the UI is unauthenticated, every change is still recorded in the [audit log](#audit-log) as `anonymous`, and Logpond answers only to [host names you list](#with-sign-in-off).

Ingest (`POST /ingest/:source`) and `GET /healthz` never need a sign-in. Ingest keeps its own per-source tokens (see [Sources and Extraction](sources-and-extraction.md)).

## With sign-in off

Anyone who can reach Logpond can then read everything and change everything. Two checks keep other websites from doing it through the browser of someone who can reach it, such as a Logpond on a private network:

- **Requests from other sites.** Every request that isn't a plain read (`POST`, `PUT`, `PATCH` and `DELETE`, on the API and the UI's own forms, search included), every live tail WebSocket and [some reads](#frames-and-links-from-other-sites) are refused with `403 cross_origin` when a browser sends it from another site. Logpond checks `Sec-Fetch-Site`, or `Origin` when a browser leaves that out. Tools that send neither header, such as `curl`, scripts, `logpond seal` and log shippers, are not affected.
- **Host names.** Logpond answers only to `localhost`, IP addresses, the names in `auth.allowed_hosts` and its own `listen_address`, if that is a name. Any other host name gets `403 host_not_allowed`, or a page that says the same in a browser. Without this check, a website could point its own host name at Logpond's address, and to the browser the two would be the same site.

If you open Logpond, call its API or scrape `/metrics` by a host name, list that name and restart:

```bash
LOGPOND_AUTH_ALLOWED_HOSTS=logs.example.com,logpond.internal
```

```yaml
auth:
  allowed_hosts: [logs.example.com, "*.logs.example.com"]
```

- List names only, with no scheme, port or path. Case, the port and a trailing dot in a request don't matter. Write a name with other than ASCII letters in its `xn--` form.
- `*.example.com` allows every name under `example.com`, at any depth, but not `example.com` itself. Use it only for a domain whose names you control: with a service like `nip.io`, anyone can make a name point at your address.
- `*` allows any name, which turns the check off.
- Quote entries with a `*` in YAML.
- Like the other `auth.*` settings, it is read at start and a reload that changes it is refused.

Two routes don't need a listed name: `GET /healthz`, for load balancers, and `POST /ingest/:source` from anything but a browser, so a log shipper can keep sending to `http://logpond:8080`. `/metrics` does need one, since a browser's request for it looks the same as Prometheus's.

Behind a reverse proxy, list the name people use. Have the proxy pass the `Host` header on unchanged, port included. Dokku's nginx does; in your own nginx, add this line:

```nginx
proxy_set_header Host $http_host;
```

Without a `Host` line, nginx sends the address in `proxy_pass`. With `$host` it drops the port, which is only right on port 80 or 443. If the proxy has to send another `Host`, have it set `X-Forwarded-Host` to the original one: from a peer in `auth.proxy.trusted_proxies`, every name in that header must be allowed as well as the `Host`, and an `Origin` that matches it counts as Logpond's own. `X-Forwarded-Host` never lets in a `Host` that isn't allowed, and is ignored from other peers. A proxy that passes on neither leaves Logpond unable to see which name was used: over plain HTTP the page loads, but search, the live tail and changes are then refused as `cross_origin`, with an error on the page that says so, and the host check sees only the proxy's own name.

Refused writes are in the audit log. The first refusal of each kind in a minute is logged with the host or origin, and the host name one names the setting. At start, Logpond logs which hosts it answers to.

These checks don't replace sign-in: anyone who can reach Logpond directly still has full access.

**With sign-in on**, `auth.allowed_hosts` is not used. A page on another host name has no session cookie, since a browser keeps cookies per host name, and doesn't know a token, so its requests get `401`. The exceptions are the routes that never need a sign-in: `/healthz`, and ingest to a source that doesn't require a token.

### Frames and links from other sites

With sign-in off and on, only Logpond's own pages can show Logpond in a frame. Every response has `X-Frame-Options: SAMEORIGIN` and a `Content-Security-Policy` with `frame-ancestors 'self'`. Otherwise another site could show Logpond in its own page and trick a visitor into clicking in it. There is no setting for it: link to Logpond from a dashboard or portal instead of embedding it.

A link from another site to a page of the UI works. Loading a page any other way from there, such as an image, from a script or in a frame, is refused with `403 cross_origin`. These `GET`s are refused with `403 cross_origin` when a browser sends them from another site, because they do costly work or, for the audit export, add an audit entry:

- `/api/query/export`
- `/api/admin/audit` and `/api/admin/audit/export`
- `/api/admin/promoted-attributes/suggest-type`
- `/api/admin/retention/policy/preview`
- everything under `/ui/`, the fragments the UI's pages load

An address typed or pasted into the address bar works. If a proxy signs people in on another host, the first download after signing in can be refused, because the browser marks the request as coming from the sign-in host. Try it again. Over plain HTTP to anything but `localhost`, browsers don't say that a `GET` came from another site, so there Logpond can't refuse it.

### Ingest from a browser

Ingest that a browser sends from another website is refused with `403 cross_origin`, with sign-in off and on, unless the source requires a token. This stops any page from adding fake lines. It also stops web apps that send logs straight from the browser without a token. For those, [require a token](sources-and-extraction.md#authenticating-ingest-with-bearer-tokens) on the source and send it. Logpond sends no CORS headers and doesn't answer preflight requests, so the app also needs a proxy that does, or a backend that forwards its logs.

`logpond_ingest_refused_total` counts refused ingest with the reason `cross_origin` or `host_not_allowed`.

## Turning it on

Set two variables and restart:

```bash
LOGPOND_AUTH_ENABLED=true
LOGPOND_AUTH_BOOTSTRAP_ADMIN='admin:a-long-temporary-password'
```

On start, Logpond creates the bootstrap admin when no enabled admin exists. Open the UI, sign in with that name and password, and choose a new password; the bootstrap password is temporary and must be changed at the first sign-in. After that, the variable is ignored while an enabled admin exists, so you can leave it or remove it. Removing it from the config file takes effect at the next restart: a `SIGHUP` reload that changes any `auth.*` key is refused with `field_not_reloadable`, which rejects the whole reload.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/sign-in-dark.webp">
  <img alt="The Sign in to Logpond card with Username and Password fields and a Sign in button" src="images/sign-in-light.webp">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/password-change-dark.webp">
  <img alt="The Choose a new password page with the new password typed twice and the three rules checked: at least 12 characters, not the temporary password, both entries match" src="images/password-change-light.webp">
</picture>

The settings, all read at start (none hot-reload):

| Key | Env var | Default | Notes |
| --- | --- | --- | --- |
| `auth.enabled` | `LOGPOND_AUTH_ENABLED` | `false` | Turns sign-in on for the UI and API. |
| `auth.bootstrap_admin` | `LOGPOND_AUTH_BOOTSTRAP_ADMIN` | (unset) | `name:password` for the first admin, and for lockout recovery. |
| `auth.hide_unauthenticated_banner` | `LOGPOND_AUTH_HIDE_UNAUTHENTICATED_BANNER` | `false` | Hides the banner while sign-in is off. |
| `auth.allowed_hosts` | `LOGPOND_AUTH_ALLOWED_HOSTS` | (none) | Host names Logpond answers to while sign-in is off, besides `localhost`, IP addresses and its own `listen_address`. Comma-separated in the env var. See [With sign-in off](#with-sign-in-off). |
| `auth.session.idle_timeout` | `LOGPOND_AUTH_SESSION_IDLE_TIMEOUT` | `7d` | A session ends after this long without a request. |
| `auth.session.max_lifetime` | `LOGPOND_AUTH_SESSION_MAX_LIFETIME` | `30d` | A session ends this long after sign-in, however active. |
| `auth.session.secure_cookie` | `LOGPOND_AUTH_SESSION_SECURE_COOKIE` | `auto` | `auto` marks the cookie `Secure` when the request came over HTTPS (directly or through a trusted proxy's `X-Forwarded-Proto`); `always` or `never` force it. |
| `auth.session.secret` | `LOGPOND_AUTH_SESSION_SECRET` | (generated) | Signs session cookies. Unset, Logpond generates one and keeps it in the catalog. At least 32 bytes. |
| `auth.proxy.user_header` | `LOGPOND_AUTH_PROXY_USER_HEADER` | (unset) | A header a trusted proxy sets to the signed-in user's name. See [Behind an auth proxy](#behind-an-auth-proxy). |
| `auth.proxy.groups_header` | `LOGPOND_AUTH_PROXY_GROUPS_HEADER` | (unset) | A header with the user's groups, comma-separated. |
| `auth.proxy.admin_group` | `LOGPOND_AUTH_PROXY_ADMIN_GROUP` | (unset) | Members of this group are admins while they are in it. |
| `auth.proxy.trusted_proxies` | `LOGPOND_AUTH_PROXY_TRUSTED_PROXIES` | loopback and private networks | Addresses or CIDRs whose forwarding headers Logpond believes. Comma-separated in the env var. |
| `audit.retention` | `LOGPOND_AUDIT_RETENTION` | `90d` | How long audit log entries are kept, at least `1d`. Hot-reloads. |

## Roles

There are two roles:

- **Viewer**: search, live tail, saved queries, facet sets, alerts (create, edit, test and delete any alert), and their own API tokens and password.
- **Admin**: everything a viewer can do, plus the Admin tabs (storage, retention and its policy, archive, segments, facets and promoted fields, users and the audit log), rehydrate, changing a rehydrated segment's time limit and import, sealing the open segments (`logpond seal`), and config reload.

Saved queries, alerts and facet sets are shared: anyone signed in can use, edit and delete them. Lists group them into **Yours**, **Others** (with "by <name>") and **Before sign-in** (made while sign-in was off).

Any signed-in user can make Logpond send a webhook to any URL or run any executable path on the host through an alert. Give accounts only to people you would trust with that.

## Users and service accounts

Admins manage accounts on the **Users** tab (`/admin/users`), which shows only while sign-in is on. The list has two groups:

- **People** sign in with a password. **Add** asks for a username, a role and an initial password (type one or use **Generate**); the person must change it at their first sign-in. **Reset password** sets a new temporary password and signs them out everywhere.
- **Service accounts** never sign in; they exist to own API tokens, for scripts and for Prometheus. Pick **Service account** in the Add dialog.

The detail shows the role, the status (active, new password, or disabled), the account's tokens, who created it and what it owns. **Disable** signs the account out everywhere and stops its tokens from working, and **Enable** undoes it. You can't change your own role or disable or delete yourself, and the last enabled admin can't be demoted, disabled or deleted.

**Delete** removes the account, its sessions and its tokens, and can't be undone. You type the username to confirm. The saved queries, alerts and facet sets they made stay, shown as created by "deleted user"; the audit log keeps their name. Disabling is the reversible choice.

Usernames are 1-128 characters: letters, digits and `. _ @ + -`, starting with a letter or digit. They are unique without regard to case.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/users-dark.webp">
  <img alt="The Admin Users tab listing people and service accounts with their roles and statuses, and the detail of the prometheus service account with its read-only scrape token" src="images/users-light.webp">
</picture>

Passwords need at least 12 characters (and at most 1,024 bytes). There is no other composition rule. They are stored as argon2id hashes.

## Sessions

A browser sign-in lasts while it is used: each request slides the idle timeout (7 days by default), up to the absolute lifetime (30 days by default), after which you sign in again. The cookie is `HttpOnly` and `SameSite=Lax`. It is named `__Host-logpond_session` when it is `Secure` and `logpond_session` otherwise, and Logpond reads only the name that matches the request.

Changing your password signs out your other sessions; an admin's reset, a disable and a delete sign out all of them, and end any live tail streams. Each user has at most 50 sessions; a new sign-in beyond that ends the oldest.

To sign everyone out at once, set a new `auth.session.secret` (or, if you never set one, delete the `session_hmac` row from the catalog's `auth_secrets` table) and restart.

With sign-in on, writes from a browser, sign-in and sign-out included, are refused with `403 cross_origin` when they come from another site (Logpond checks `Sec-Fetch-Site` and `Origin`), and a live tail WebSocket must come from the same origin. Tools that send neither header, such as `curl`, are not affected. Requests with sign-in off are [checked too](#with-sign-in-off).

## API tokens

Scripts and other tools use API tokens: `Authorization: Bearer lp_...`. Create one on the **Account** page (`/account`, from the user menu); it is shown once, so copy it then. A token acts with its owner's role. Tick **Read-only** for a token that can only read: it can search (including `POST /api/query` and the other read-only POSTs) but every write gets `403 forbidden`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/account-tokens-dark.webp">
  <img alt="The Account page's API tokens card showing a newly created token once, with a Copy button" src="images/account-tokens-light.webp">
</picture>

Token creation, user management writes, ingest token writes (creating, renaming, revoking, restoring or deleting an ingest token, and the Require a token switch on the Sources tab), extraction rule writes (saving, resetting, restoring or deleting a source's rules on the Sources tab) and retention policy changes (saving or resetting the policy; reading it and previewing a change work with a token) need a browser sign-in: a request with a bearer token gets `403 session_required`. Previewing extraction rules is a read, so an admin token can run it, a read-only one included. Admin tokens can still read users, sources and the audit log, revoke API tokens, and do the other admin work.

Admins create tokens for service accounts from the account's detail on the Users tab, and can list and revoke a person's tokens there. Each user has at most 50 tokens.

Only bearer values shaped like a Logpond token (`lp_` and 48 hex characters) are read as tokens. Any other `Authorization` value (a JWT from a proxy, say) is ignored, so the request can still sign in by cookie or proxy header. A token-shaped value that doesn't match a token is a `401`.

### Prometheus

`/metrics` needs a token when sign-in is on; a browser session is not enough. Create a service account named `prometheus`, give it a read-only token, and add it to the scrape config:

```yaml
scrape_configs:
  - job_name: logpond
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/logpond-token
    static_configs:
      - targets: ["logpond.internal:8080"]
```

With sign-in off, leave `authorization` out and list the target's host name in `auth.allowed_hosts`, or scrape by IP address (see [With sign-in off](#with-sign-in-off)).

Turning sign-in on makes `/metrics` return `401` until the token is in place, so expect a short gap in scrapes: turn it on, create the account and token, then update Prometheus.

## Behind an auth proxy

If an auth proxy (oauth2-proxy, Authelia, an nginx `auth_request` setup) already signs people in, Logpond can take the user from a header the proxy sets:

```bash
LOGPOND_AUTH_ENABLED=true
LOGPOND_AUTH_PROXY_USER_HEADER=X-Forwarded-User
LOGPOND_AUTH_PROXY_GROUPS_HEADER=X-Forwarded-Groups
LOGPOND_AUTH_PROXY_ADMIN_GROUP=logpond-admins
LOGPOND_AUTH_PROXY_TRUSTED_PROXIES=172.17.0.5
```

The first request with a new name creates a viewer account. Members of `admin_group` are admins for as long as they are in it, shown as "admin via group" on the Users tab. Proxy users have no Logpond password, so their menu has no Change password or Sign out.

Logpond reads the header only from a peer in `trusted_proxies`. With `user_header` set you must set `trusted_proxies` yourself, to the proxy's exact address rather than a range: anyone who can reach Logpond from a trusted address can claim to be any user. Logpond logs a warning at start when a trusted entry is a range. Do not publish the container's port when you use proxy-header sign-in; every request must go through the proxy.

The proxy must strip both headers from the client's request and set its own. A proxy that passes a client's header through lets anyone sign in as anyone. In Dokku, overwrite the headers in the app's `location /` block through a custom `nginx.conf.sigil` (not `nginx.conf.d`, whose files are included at the server level and don't reach `location /`), then check from outside:

```bash
curl -s -H 'X-Forwarded-User: admin' https://logs.example.com/api/account
```

That must not return the admin account.

A request that repeats the user header (or the groups header) is refused with `403`. A groups header over 8KB or with more than 256 entries is refused for a proxy sign-in. Built-in names work through the proxy too (the proxy's word is enough), except service account names, which are refused.

Putting HTTP Basic auth in front (`dokku http-auth`) is not a Logpond sign-in: Logpond doesn't see the user, so with sign-in off everyone is still `anonymous` and an admin, and the host name still has to be listed in `auth.allowed_hosts`.

### Client addresses

The audit log and the sign-in rate limit use the client's address. Logpond takes it from `X-Forwarded-For` when the TCP peer is in `trusted_proxies`, walking the header from the right and skipping trusted hops; when every hop is trusted, it uses the leftmost. `X-Forwarded-Proto` is believed only from a trusted peer.

The default `trusted_proxies` (loopback and private networks) covers Dokku's nginx. Set it to the real proxy address when you can: until you do, a client on a private network that reaches Logpond directly can choose the address it is recorded and rate-limited under.

## Rate limiting

After 5 failed sign-ins for one username from one client, that pair waits 1 minute. Each further 5 failures double the wait, up to 15 minutes. A client with 30 failures in 15 minutes (across usernames) waits too. IPv6 clients are counted per /64. The same limit guards the current-password check when you change your password.

The limiter keeps at most 10,000 entries per kind. When it is full of blocked entries it fails closed: a large distributed attack can stop new clients from signing in until blocks expire.

The sign-in form never says whether a username exists: unknown users, wrong passwords, disabled accounts and service accounts all get "That username and password don't match."

## Locked out

If no enabled admin is left (or nobody knows an admin password), set `LOGPOND_AUTH_BOOTSTRAP_ADMIN=name:password` and restart. When no enabled admin exists:

- a missing name is created as an admin;
- an existing built-in person by that name is re-enabled, made admin, given that password (to change at the next sign-in), and their old tokens are revoked;
- an existing proxy user by that name becomes a built-in admin the same way.

A service account by that name is never used. Remove the variable when you are back in.

## Audit log

Logpond records every change, with sign-in on or off, in an audit log that admins read on the **Audit log** tab (`/admin/audit`). It records:

- each write request (sign-in, sign-out, password changes, users and tokens, saved queries, alerts and alert tests, facets (`facet.create`, `.update` and `.delete`, including built-in facet caps) and facet sets, promoted fields (`promoted_attribute.create`, `.update` and `.delete`), retention runs, retention policy changes (`retention.policy.update` and `retention.policy.reset`, with each changed field's value before and after), archive, verify, rehydrate, import, extending or pinning rehydrated segments (`rehydrated.extend`, `rehydrated.pin` and `rehydrated.set_limit`), deleting rehydrated segments, sealing the open segments on demand (`segment.seal_requested` with the segment ids when a request is accepted, and `segment.seal` with each one's outcome when its seals end; neither is aggregated), and config reloads), with who, from which address, what changed (before and after, with secrets left out) and the result;
- failed writes and failed sign-ins, aggregated: repeats of the same failure from the same client within a minute become one entry with a repeat count, and at most 120 failure entries are written a minute (the rest are counted in an `audit.failures_suppressed` entry);
- background work as `system`: scheduled retention runs that archive or delete, rehydrated segment eviction, the import watcher, the first-start bootstrap and `SIGHUP` reloads.

Writes refused as `cross_origin` or `host_not_allowed` are recorded like other failures, with the origin or host name of the first one in the details. Reads are not recorded, and neither is ingest (it has its own tokens and metrics).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/audit-log-dark.webp">
  <img alt="The Audit log tab filtered to action:user.*, with Who, Action and Result filters on the left, the matching entries in the middle and a user.create entry open on the right showing its details" src="images/audit-log-light.webp">
</picture>

The tab has a time range, a query box, filters for who, action and result, and a panel with an entry's details. The query language follows [search syntax](search-syntax.md):

| Field | Matches |
| --- | --- |
| `who:` (or `actor:`) | the actor's name |
| `actor_kind:` | `person`, `service`, `system` or `anonymous` |
| `method:` | `session`, `token`, `proxy` or `none` |
| `token:` | the token's name |
| `action:` | the action, such as `user.create` (`action:user.*` for a prefix) |
| `result:` | `success` or `failed` (`failure` works too) |
| `target:`, `target_type:`, `target_id:` | what was changed |
| `ip:` | the client address |
| `status:` | the HTTP status, with `>`, `<` and ranges |
| `code:` | the error code of a failure |
| `@path:` | a key in the details, such as `@after.role:admin` |

Free text matches the action, the actor, the target and the details. `AND`, `OR`, `NOT`/`-` and parentheses work as in search.

**Export CSV** downloads the matching entries (up to 100,000 rows, one export at a time). Cells that start with `=`, `+`, `-` or `@`, or with NUL bytes and then one of them, are prefixed with `'` so spreadsheets don't run them as formulas. Each export is itself recorded, as `audit.export`. The first 5 by the same user or client within 10 minutes get an entry each, with the query; the rest are merged when the 10 minutes are over, into an entry for each sign-in method, API token and address, with a repeat count and the queries (up to 20). Past 5 such entries for one user, the others share one marked `other_clients`.

An entry's details hold up to 8KB. When they are larger, long texts and lists in them are cut, each ending in `...` or `... 12 more`, and the entry has `truncated: true`.

Entries are kept for `audit.retention` (90 days by default) and deleted hourly after that. Nobody can edit or delete an entry.

The API is `GET /api/admin/audit`, `GET /api/admin/audit/{id}` and `GET /api/admin/audit/export`; see [API Reference](api-reference.md#audit-log-admin).
