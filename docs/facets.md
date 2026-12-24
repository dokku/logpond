# Facets

A **facet** is a field whose distinct values are summarized in the Search view's sidebar, with a count per value. The sidebar lets you see what dimensions exist in the data and one-click-filter by them. Click `level: error (1,013)` in the sidebar and the search bar fills in `level:error`, the result list re-runs, and you are looking at just the errors.

Logpond ships with four built-in facets and lets you declare any number of custom ones, either statically in config or interactively through the admin UI.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/search-dark.webp">
  <img alt="The facet sidebar showing value counts for the built-in service, level, host and source facets and the custom endpoint facet" src="images/search-light.webp">
</picture>

## Built-in facets

These four are always available and cannot be disabled:

| Facet     | Underlying field | Default cap |
| --------- | ---------------- | ----------- |
| `service` | `service`        | 100         |
| `level`   | `level`          | 10          |
| `host`    | `host`           | 50          |
| `source`  | `source`         | 50          |

The **cap** is the maximum number of distinct values the sidebar will show for that facet. Values are ordered by count descending. If the field has more distinct values than the cap, the sidebar shows the top N and a "+ N more" affordance. The fields and display labels of built-ins are fixed.

### Changing a built-in facet's cap

A built-in facet's cap can be anything from 1 to 1000. Change it on the Admin **Facets** tab: click **Edit cap** on the facet's row, type the new cap and click **Save**. The input holds the cap set there before, if there is one; otherwise it starts empty, with what the cap falls back to as a placeholder ("default 50"). The row keeps showing the current cap next to it. Saving the input empty removes the cap set there, and the facet goes back to the cap set in config, or to its default if config doesn't set one. Escape or **Cancel** closes the editor without saving. Scripts use `PATCH /api/facets/<name>` with `{"cardinality_cap": 25}`; `0` removes the cap.

You can also set a cap in config, with `facets.builtin.<name>.cap` or `LOGPOND_FACETS_BUILTIN_<NAME>_CAP`. **A cap set in config wins** over one set on the Facets tab. You can still save a cap on the tab while config sets one. It is stored, and it takes over once the config value is removed and the config reloaded. Until then the row shows a **config wins, UI 25 ignored** badge, and while you edit a cap that config sets, a note under the input says so. A config value above 1000 is used as 1000, and Logpond logs a warning at startup and on reload.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/facet-caps-dark.webp">
  <img alt="The Admin Facets tab with the level row showing a cap of 10 and a config wins, UI 25 ignored badge, and the host row's cap being edited with a cap input, Save and Cancel" src="images/facet-caps-light.webp">
</picture>

Changing a built-in cap is for admins when [sign-in](authentication.md) is on, and is recorded in the audit log as `facet.update`, with the cap set on the tab before and after.

## Custom facets

To add a facet on `attributes.user.id` or any other field, declare it as a custom facet. There are two ways.

### In config (YAML or JSON)

```yaml
facets:
  custom:
    - name: user_id
      field: attributes.user.id
      display_label: User ID
      cardinality_cap: 25
      value_type: string
```

Or with the JSON env var:

```bash
LOGPOND_FACETS_JSON='[{"name":"user_id","field":"attributes.user.id","display_label":"User ID","cardinality_cap":25}]'
```

The fields:

- **`name`** is the unique identifier. It is what the sidebar section's heading uses internally and what `GET /api/facets` returns. It is not part of the search syntax - you still filter on the underlying field path with `@`.
- **`field`** is the dotted JSON path. Core columns (`service`, `level`, `host`, `source`, `message`) and `attributes.<...>` paths are both valid. A key that contains dots is written as a quoted segment, as in the search bar (see [Keys that contain dots](search-syntax.md#keys-that-contain-dots)): `attributes.label."com.dokku.process-type"`. Logpond stores the field in one form, quoting only the segments that need it, so `attributes."user".id` is stored as `attributes.user.id`.
- **`display_label`** is what the sidebar header shows. Defaults to a title-cased version of `name`.
- **`cardinality_cap`** caps how many distinct values appear, from 1 to 1000. Unset or `0` uses `facets.default_cardinality_cap`, which is `50` unless config sets it (also 1-1000, with `0` meaning 50). A cap below 0 or above 1000, in either setting, stops Logpond from starting, and a reload with one is refused and keeps the running config.
- **`value_type`** controls how a value parses when you click it. `string` (default), `number`, or `bool`. Click `42` on a `number`-typed facet and you get `@user.id:42`; click it on a `string`-typed facet and you get `@user.id:"42"`.

The quotes of a quoted segment have to survive your config format, as for [extraction paths](sources-and-extraction.md#paths). In YAML, wrap the whole field in single quotes; in `LOGPOND_FACETS_JSON`, escape them:

```yaml
facets:
  custom:
    - name: process_type
      field: 'attributes.label."com.dokku.process-type"'
```

```bash
LOGPOND_FACETS_JSON='[{"name":"k8s_app","field":"attributes.label.\"app.kubernetes.io/name\""}]'
```

Config-defined facets are loaded at startup and on `POST /api/admin/reload`. The `facets.custom` key is reloadable, so you can add a facet without restarting.

A facet on an attribute field reads every sampled event's attributes JSON. If the facet is slow, also [promote the field](configuration.md#promoting-attributes): sealed segments then store it as a column the facet reads directly. A facet on a promoted `number` field counts `200`, `"200"` and `200.0` as one value, shown as `200`.

### In the admin UI (or via API)

For ad-hoc facets - the case of "I just realized I want to see request_id values" - the admin view's **Facets** tab (`/admin/facets`) has a "+ Add facet" button that POSTs to `/api/facets`. The same endpoint is available directly:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/facets \
  -H 'Content-Type: application/json' \
  -d '{"name":"request_id","field":"attributes.request_id","cardinality_cap":50}'
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

Adding, editing and deleting facets is for admins when [sign-in](authentication.md) is on. UI-managed facets are stored in the SQLite catalog and survive restarts. Edit with `PATCH /api/facets/<name>`; delete with `DELETE /api/facets/<name>`.

A UI facet's cap is from 1 to 1000, as on the Facets tab, where a cap outside that range is refused with a message under the form. Through the API, `0` means the default cap. A cap above 1000 stored before this limit is used as 1000, and Logpond logs a warning at startup and on reload. Saving the row on the Facets tab writes an allowed value; a `PATCH` that only changes the label leaves the stored cap, which is still used as 1000.

The Facets tab lists every facet, built-in and custom; the retention policy, storage usage and segment table are on the other Admin tabs:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/admin-facets-dark.webp">
  <img alt="The Admin Facets tab listing the built-in service, level, host and source facets and the custom endpoint and status code facets, with their field, label, cap and source, and an Add facet button" src="images/admin-facets-light.webp">
</picture>

### When config and UI facets collide

If a config-defined facet and a UI-defined facet share a name, **config wins**. The UI facet is hidden: searches use the config facet, and the Facets tab lists only it. The reason is consistency: an operator who put a facet in `config.yaml` for a reason should not see it silently overridden by something a previous admin clicked. This happens when a facet is added on the tab first and config defines one with the same name later; the tab refuses a name that is already taken.

The config facet's row on the Facets tab shows a **config wins, UI facet hidden** badge under its name. Hover over it to see the hidden facet's field and cap. Logpond also logs a warning at startup and on reload.

To resolve, either rename one or remove the loser:

- **Delete UI facet**, on the config facet's row, deletes the hidden UI facet after you confirm. The config facet stays, and the badge goes away. Scripts do the same with `DELETE /api/facets/<name>`. It is recorded in the audit log as `facet.delete`, with the hidden facet as it was.
- To keep the UI facet instead, remove the config facet from the YAML or env var and reload: the UI facet is back.

## The facet header menu

Each facet in the Search sidebar has a menu button (**⋯**) in its header, next to the facet's name. It holds:

- **Promote this field**, on attribute facets whose field isn't promoted yet. It opens a dialog with the field filled in and a type suggested from recent values, and promotes the field when you confirm. The item is gone on the next search once the field is promoted. See [Promoting attributes](configuration.md#promoting-attributes).
- **Copy field name**, which copies the field as you'd type it in the search bar (`@http.endpoint`, or `service` for a built-in facet).
- **Edit facet in Admin**, which opens the Admin **Facets** tab with that facet's row highlighted.

With [sign-in](authentication.md) on, Promote this field and Edit facet in Admin are for admins; a viewer's menu has only Copy field name. Promoting, changing and removing a field are recorded in the audit log as `promoted_attribute.create`, `promoted_attribute.update` and `promoted_attribute.delete`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/facet-menu-dark.webp">
  <img alt="The Endpoint facet's header menu open in the Search sidebar, with Promote this field, Copy field name and Edit facet in Admin" src="images/facet-menu-light.webp">
</picture>

The Admin **Facets** tab also has a **Promoted fields** card listing every promoted field with its type and whether it comes from the config or the UI, with a count of the 32 slots in use. **+ Promote field** opens the same dialog; UI-promoted fields have Edit, to change the type or remove the field. Config fields are listed without actions: change them in the config. A changed type or a removed field applies to segments sealed afterwards; segments already sealed keep their columns.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/promoted-fields-dark.webp">
  <img alt="The Promote field dialog over the Admin Facets tab, with attributes.duration_ms entered and number suggested because all 2,000 sampled values fit, above the Promoted fields card listing the config field attributes.http.status_code" src="images/promoted-fields-light.webp">
</picture>

## Facet sets

A **facet set** is a saved sidebar layout: which facets the sidebar shows, in what order, and which start expanded. Keep one set for incidents (level and service at the top, everything else hidden) and another for HTTP traffic (endpoint and status code first), and switch between them instead of scrolling past facets you don't need right now.

Sets only change how the sidebar is laid out. They don't change which facets exist, and hidden facets are still computed with every search.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/facet-sets-dark.webp">
  <img alt="The Customize facets panel open under the facet set picker in the sidebar, with Level moved above Service, Host and Source unticked, Service set to start collapsed and the set named Incidents" src="images/facet-sets-light.webp">
</picture>

### Making a set

At the top of the sidebar, under **Facets**, a button shows the active set's name (**All facets** when no set is active). Click it to open the **Customize facets** panel, which lists every facet, built-in and custom:

- Tick or untick a facet to show or hide it.
- Reorder by dragging a row by its handle, or with the up and down arrow buttons (they work from the keyboard: Tab to a button and press Enter or Space).
- The chevron button sets whether a facet starts expanded or collapsed.

Type a name under **Set name** and click **Save set**. The panel closes and the sidebar takes the new layout. **Cancel**, the close button or Escape closes the panel without saving.

### Switching, renaming and deleting

The **Facet set** picker at the top of the panel switches sets. Picking one applies it to the sidebar right away; pick **All facets (default)** to go back to every facet in its usual order. With [sign-in](authentication.md) on, the picker groups sets under **Yours**, **Others** (with "by <name>") and **Before sign-in**; anyone signed in can use and change any set. The button at the top of the sidebar shows the active set's full name, wrapping onto more lines when it is long.

With a set picked, the panel edits it: change the facets or the name and click **Save set** to update it, or click **Save as new** to keep the original and save a copy under the new name. **Delete set** removes it.

### Where sets are stored

Sets are stored in the catalog, like UI-managed facets and saved queries, so every browser sees the same sets and they survive restarts. Names are unique. Scripts can manage them with the [facet set endpoints](api-reference.md#get-apifacet-sets).

Which set is active is remembered per browser, in local storage, so it stays in place across searches, reloads and new tabs. It is not part of the search URL: a shared search link opens with the reader's own facet layout. If someone deletes or edits the active set from another browser, the change is picked up on the next page load.

### When a facet is deleted

If a custom facet in a set is deleted, applying the set skips it and shows the rest. The panel notes which facets are gone, and the next **Save set** drops them from the set. If a ticked facet is deleted while the panel is open, **Save set** doesn't save yet: the panel removes that facet's row and shows the same note, and the next **Save set** saves the rest. A new custom facet is not added to existing sets; tick it in the panel to add it.

## How facets are computed

When you run a query, Logpond computes the result list and each enabled facet on each segment of the sample. How a facet is counted depends on its field:

- **`service`, `level` and `source`** have few values and are counted exactly: one `GROUP BY` per segment.
- **Every other field** is first estimated on each segment: how many distinct values it has, and its top values (`approx_count_distinct` and `approx_top_k`, the top 200, or the facet's cap plus one when that is larger). When no segment has more than 10,000 distinct values, the facet is counted exactly, as above. Otherwise it is **approximate**: the top values of all the segments are scored by their rank and their segment's rows, the best 4,096 are counted exactly on every segment, and the sidebar shows the top of those with their exact counts. An approximate facet says so: "Top 25 of at least about 3,600,000 values (approximate)". The estimate is the largest of one segment's, so the time range holds at least about that many values. A value that is frequent overall but never near the top of any one segment may be missing.
- **`message` and `raw`** can't be facets: almost every value is distinct, and even an estimate takes too long and too much memory on a full hour. Creating a facet on either is refused, a facet already stored on one (in config or the catalog) loads with a warning in the log and shows "Message and raw can't be used as facets.", and the search bar suggests no values for them. While such a facet is stored, every search's response carries a `facet_unavailable` warning naming it, and `logpond_facet_unavailable_total{reason="not_supported"}` counts it; delete the facet to stop both.
- **A field that can't be searched** can't be a facet either: an `attributes.` path with a key named `*` or an empty key (`attributes.a.*`, `attributes.a..b`), a path with brackets outside quotes (`attributes.items[0].name`; array elements can't be read, quote the key if it really holds brackets), or a field that is neither a core column nor `attributes.<path>` (`user.id`). Creating such a facet is refused. One already stored, in config or the catalog, loads with a warning in the log and shows "This facet's field can't be searched, so it isn't counted." instead of failing every search, as a facet on an unknown field used to. Its searches carry the `facet_unavailable` warning and `logpond_facet_unavailable_total{reason="invalid_field"}` counts it; delete the UI facet, or fix the config facet's field.

When the search has a term or a filter beyond time, each segment's facets are counted in one statement, and on a segment the search also reads that statement finds the search's page too, so the filter is evaluated once per segment. When more of a segment's events match than that statement holds in memory, a second statement reads the matching events once or twice more. On a sealed segment it also notes which rows matched, and for the next minute the histogram and **Load more** of the same search and time range, and the count when it is sent with that same range (as through the API), use that instead of reading the events again.

A facet whose statements run out of memory, even after a retry, shows "Too many values to count in memory. Narrow the search or the time range." in place of its values; the results and the other facets are complete. Facet statements on sealed segments share `memory_limits.sealed_reads` with every other sealed read, at least 64MB a thread (see [Configuration](configuration.md#full-configuration-reference)).

Facet values are derived from **the N most recent segments overlapping the time range**, where N is `facets.segment_sample_size` (default 24, range 1-168). The active segment and segments that fit entirely inside the time range are always included; older segments contribute up to N total.

This sampling is deliberate. A facet computed across every segment in the time range would be exhaustive but slow on a large time range. With the sample bound, facet derivation stays under the budget that lets sidebar values feel instant.

The flip side: a value that only exists in segments outside the sample window will not appear in the sidebar. It is still queryable - type the value into the search bar manually and the result list will show matching events. The sidebar is a discovery aid, not an index.

## Cardinality overflow

If a facet has more distinct values than its cap, the sidebar shows the top N by count plus an indicator: "+ 1,238 more (showing top 25)." The API response sets `truncated: true` and includes `truncated_count: 1238`. The truncated values are still queryable; they just are not in the sidebar. An approximate facet is always `truncated`, with `approximate: true` and `distinct_estimate` in place of `truncated_count`.

Configuring a facet on a unique-per-row field (a UUID, a request ID with no repeats) is allowed but discouraged - it is approximate, and you will get `cardinality_cap` values that each appear about once, which is rarely useful.

## When changes take effect

- Adding, editing, or deleting a facet via the admin UI / `/api/facets` takes effect for the next query immediately.
- Editing `facets.custom` in config and reloading (`POST /api/admin/reload`) takes effect for the next query.
- Changing a built-in facet's cap on the Facets tab or with `PATCH /api/facets/<name>` takes effect for the next query, unless config sets that cap.
- Built-in facet caps in config (`facets.builtin.<name>.cap`) hot-reload the same way.
- The sample size (`facets.segment_sample_size`) hot-reloads.

## A worked example

You ship Dokku app logs to Logpond. Out of the box the sidebar gives you `service`, `level`, `host`, `source`. You want to filter by container and by HTTP endpoint as well. Add two facets:

```yaml
facets:
  custom:
    - name: container
      field: attributes.container_name
      display_label: Container
      cardinality_cap: 50
    - name: endpoint
      field: attributes.http.endpoint
      display_label: Endpoint
      cardinality_cap: 100
```

Apply with `POST /api/admin/reload`. The Search view's sidebar grows two new sections. Click `Endpoint: /api/users (1,420)` and the search bar shows `@http.endpoint:/api/users`, with the result list filtered.

The autocomplete dropdown also picks up these fields - typing `@end` will suggest `@http.endpoint` because the autocomplete service samples attribute keys from the same N-segment window used for facet computation.

## Inspecting current facets

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" http://localhost:8080/api/facets
```

The `Authorization` header is needed only when sign-in is on; any token works (see [Authentication](authentication.md)).

Each entry's `kind` is `builtin` or `custom`. For a custom facet, `source` tells you whether it came from config (`config`) or the admin UI (`ui`). A config facet that hides a UI facet of the same name has `hidden_ui_facet`, with that facet's `field`, `display_label` and `cardinality_cap`. For a built-in, `cap_source` says where its cap comes from (`default`, `config` or `ui`), and `ui_cardinality_cap` is the cap set from the UI or API, when there is one:

```json
{
  "facets": [
    { "name": "service", "field": "service",    "kind": "builtin", "source": null,    "cardinality_cap": 100, "cap_source": "default" },
    { "name": "level",   "field": "level",      "kind": "builtin", "source": null,    "cardinality_cap": 10,  "cap_source": "config", "ui_cardinality_cap": 25 },
    { "name": "user_id", "field": "attributes.user.id", "kind": "custom",  "source": "ui", "cardinality_cap": 25 }
  ]
}
```

The full endpoint reference is in [API Reference](api-reference.md#post-apifacets).
