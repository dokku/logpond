# #155 Edit built-in facet caps from the Facets tab

**Decisions.** The user picked design "Caps A" (edit the cap in the row, a "config wins, UI N ignored" badge on a conflict) and answered the plan's questions:

- built-in caps take 1-1000 from the UI and API, and a config value above 1000 is used as 1000 with a warning at startup and on reload;
- saving the input empty removes the UI cap;
- the editor shows a placeholder with the fallback ("default 50", "config 10") instead of a value when no UI cap is stored, and the row's current cap stays visible next to it;
- a config cap with no UI cap stored shows no badge, only a one-line hint while editing;
- the custom-facet conflict warning that PRD §7.4.2 promises is out of scope (#185), and so is a 1-1000 range for custom facets (#184).

The lead decided that a `display_label` equal to a built-in's fixed label is accepted and ignored, so a client that sends a facet back unchanged works, while a different label is `409 facet_conflict`.

**Telling "set in config" from the default.** `config.Defaults()` filled the built-in caps with 100/10/50/50, so a cap set in config couldn't be told from none. The defaults now live only in `internal/facets` (`builtinSpecs`, where they already were) and the config caps default to 0 (unset). A value > 0 from YAML or the environment is a config cap and wins, even one equal to the default. The redacted startup log shows `cap: 0` for unset caps.

**Storage.** Migration v8 adds `builtin_facet_caps` (name, cap > 0, updated_at), a table of its own rather than rows in `custom_facets` or a generic settings table. The set of names is checked in Go, so a future built-in needs no migration, and `Load` skips (with a warning) rows that aren't built-ins.

**Divergences from PRD §7.4.1 and §13.18.** §7.4.1 said built-in display labels could be customized via config; nothing ever read a label from config, so the PRD now says labels are fixed. §13.18's 409 for built-ins is replaced by the cap edit.

**Fixes the ticket needed.**

- The Facets tab already showed Edit cap on built-in rows, but saving answered 409, and the form closed and hid the error. Edit mode also showed a Label input on built-ins.
- `facets.Registry.Load` read the catalog before taking its lock, so a write landing in between was lost from memory until the next load. A `writeMu` now serializes `Load` and every write across their catalog I/O. `Load` and `UpdateBuiltinCap` take the readers' RWMutex only for the swap; the custom-facet writes (`CreateUI`, `UpdateUI`, `DeleteUI`) still hold it across their catalog write, as before this ticket, so a query can wait on that SQLite write. A test hook in `Load` (between the catalog read and the swap) makes the lost-write test deterministic; it fails with `writeMu` removed.
- A custom facet's cap set to 0 stored NULL but kept its old cap in memory until the next load, and `CreateUI` used a hard-coded 50 instead of `facets.default_cardinality_cap`. Both now use the configured default.
- The three `/ui/admin/facets` write routes had no audit annotation and were recorded under the route pattern; they now record `facet.create`, `facet.update` and `facet.delete` with before and after, like the API (the shape moved to `facets.AuditChange`). A save that changes nothing records the entry without a before/after.

**The Field column stays.** The Caps A artboard leaves the Field column out of the Facets table. The table keeps it: custom facets need it, and dropping it wasn't part of the design pick.

**Custom rows share the error scope.** Every row, built-in or custom, is a `data-auth-form` scope with an error line in its Actions cell, reusing #157's handler, which shows a 4xx answer's text and cancels the swap. The edit forms lost their `after-request="edit = false"` handler: #157's handler marks a 4xx as successful, so that handler closed the editor over the error. A successful save swaps the table, which closes the editor. Custom rows' edit and delete errors were hidden before and now show, so the UI routes answer plain sentences instead of the error sentinels (`facet_conflict`, `invalid_facet: ...`).

**Reload warnings.** `reloader.Reload` now logs the facet registry's warnings, as startup already did, so the over-1000 warning shows on `POST /api/admin/reload` and `SIGHUP` too.

**`x-show` sits on a wrapper, not on the edit forms.** The browser check found every row's Save and Cancel showing after a save. htmx settles the attributes of elements whose `id` survives a swap, and the `facet-edit-<name>` forms (which need an id for the input's `form=` attribute) got their old inline style back, undoing Alpine's `display: none`. The forms now sit in a `<span x-show="edit">`. Row behavior moved into a small `facetRow155` Alpine component, so Cancel and Escape also hide a stale error line.

**Known gap: 5xx errors on the Facets tab.** A facet write that fails with a 500 answers "Couldn't save the facet. Try again.", but #157's row error handler shows only 4xx answers and htmx doesn't swap a 5xx, so the editor stays open with no message. This was already the case before this ticket and is left as it is.

**Conflict messages.** A create conflict reads "Facet "x" already exists."; an update or delete of a facet that isn't a UI facet reads "Facet "x" can't be changed or removed here: only facets added on this tab can." `facet.create` is annotated before the form is parsed, so a form that doesn't parse is recorded under it too.
