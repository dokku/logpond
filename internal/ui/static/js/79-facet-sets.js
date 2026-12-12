// #79 Saved facet sets: the active set's picker button above the facet
// sidebar (#122) opens a panel to tick facets on or off, reorder them, mark which start
// expanded, and save the layout as a named set. Sets are stored in the
// catalog (/api/facet-sets, PRD §13.28), so every browser sees them; the
// set a browser has active is remembered in its localStorage.

// localStorage key for the active set, stored as {id, name, facets} so
// the first results after a reload are laid out before the list loads.
const FACET_SET_STORAGE_KEY = "logpond.facetSet";

// The layout `set` gives the facets in `names` (sidebar order): one
// {name, shown, expanded} per name. The set's facets come first, in its
// order; the rest follow hidden. A name the set lists that is not in
// `names` (a deleted custom facet) is skipped. With no set, every facet
// is shown and expanded in sidebar order.
function facetSetPlan(names, set) {
  const entries = set && Array.isArray(set.facets) ? set.facets : null;
  if (!entries) return names.map((name) => ({ name, shown: true, expanded: true }));
  const known = new Set(names);
  const seen = new Set();
  const out = [];
  for (const e of entries) {
    if (!e || !known.has(e.name) || seen.has(e.name)) continue;
    seen.add(e.name);
    out.push({ name: e.name, shown: true, expanded: !!e.expanded });
  }
  for (const name of names) {
    if (!seen.has(name)) out.push({ name, shown: false, expanded: true });
  }
  return out;
}

// The names `set` lists that are not in `names`.
function facetSetMissing(names, set) {
  if (!set || !Array.isArray(set.facets)) return [];
  const known = new Set(names);
  return set.facets.map((e) => e && e.name).filter((n) => n && !known.has(n));
}

// The panel's editable rows for `set` over the facet definitions `defs`
// (GET /api/facets): the plan plus each facet's display label.
function facetSetDraft(defs, set) {
  const labels = new Map(defs.map((d) => [d.name, d.display_label || d.name]));
  return facetSetPlan(defs.map((d) => d.name), set).map((row) => ({ ...row, label: labels.get(row.name) }));
}

// A copy of `rows` with the row at `from` moved to `to`. Out-of-range
// indexes leave the order unchanged.
function facetSetMove(rows, from, to) {
  const out = rows.slice();
  if (from < 0 || from >= out.length || to < 0 || to >= out.length || from === to) return out;
  const [row] = out.splice(from, 1);
  out.splice(to, 0, row);
  return out;
}

// `rows` brought up to date with the facet definitions `defs`: rows
// whose facet no longer exists are removed, the rest keep their order,
// ticks and expanded state with fresh labels, and facets with no row
// are added at the end unticked. `dropped` names the removed rows that
// were ticked, the ones a save would have listed. An unticked row that
// is gone is removed without being reported on purpose: it was never
// part of the set being saved.
function facetSetReconcile(rows, defs) {
  const labels = new Map(defs.map((d) => [d.name, d.display_label || d.name]));
  const dropped = [];
  const out = [];
  const seen = new Set();
  for (const row of rows) {
    if (!labels.has(row.name)) {
      if (row.shown) dropped.push(row.name);
      continue;
    }
    seen.add(row.name);
    out.push({ ...row, label: labels.get(row.name) });
  }
  for (const d of defs) {
    if (!seen.has(d.name)) out.push({ name: d.name, shown: false, expanded: true, label: labels.get(d.name) });
  }
  return { rows: out, dropped };
}

// The facets list to save: the shown rows, in order.
function facetSetPayload(rows) {
  return rows.filter((r) => r.shown).map((r) => ({ name: r.name, expanded: !!r.expanded }));
}

// Sets a sidebar facet's expanded state. A section Alpine has not
// started yet (just swapped in) gets its initial x-data rewritten.
function facetSetSetExpanded(section, expanded) {
  if (section._x_dataStack && window.Alpine && typeof Alpine.$data === "function") {
    Alpine.$data(section).expanded = expanded;
    return;
  }
  section.setAttribute("x-data", `{ expanded: ${expanded ? "true" : "false"} }`);
}

// Lays out the facet sections in `container` (#facets) for `set`: order,
// hidden and expanded. Each section keeps the position the server
// rendered it at in data-facet-order, so switching back to no set
// restores the original order. Expanded state is set on sections not
// laid out before, or on every section with `force` (switching sets),
// so a facet the user opened by hand stays open across load-more swaps.
function facetSetApply(container, set, force) {
  if (!container) return;
  const sections = [...container.children].filter((el) => el.dataset && el.dataset.facet);
  sections.forEach((el, i) => {
    if (el.dataset.facetOrder === undefined) el.dataset.facetOrder = String(i);
  });
  sections.sort((a, b) => Number(a.dataset.facetOrder) - Number(b.dataset.facetOrder));
  const byName = new Map(sections.map((el) => [el.dataset.facet, el]));
  facetSetPlan(sections.map((el) => el.dataset.facet), set).forEach((step, i) => {
    const el = byName.get(step.name);
    if (container.children[i] !== el) container.insertBefore(el, container.children[i] || null);
    el.hidden = !step.shown;
    if (force || !el.dataset.facetSetApplied) {
      facetSetSetExpanded(el, step.expanded);
      el.dataset.facetSetApplied = "1";
    }
  });
}

// The active set this browser remembered, or null.
function facetSetStored() {
  try {
    const v = JSON.parse(window.localStorage.getItem(FACET_SET_STORAGE_KEY) || "null");
    return v && typeof v.id === "string" && Array.isArray(v.facets) ? v : null;
  } catch (_) {
    return null;
  }
}

function facetSetStore(set) {
  try {
    if (set) window.localStorage.setItem(FACET_SET_STORAGE_KEY, JSON.stringify({ id: set.id, name: set.name, facets: set.facets }));
    else window.localStorage.removeItem(FACET_SET_STORAGE_KEY);
  } catch (_) {
    // storage disabled: the set stays active for this page only
  }
}

// The message and details.field of an API error envelope, or a
// fallback message with no field.
async function facetSetError(res) {
  try {
    const body = await res.json();
    const err = body && body.error;
    if (err && err.message) return { message: err.message, field: (err.details && err.details.field) || "" };
  } catch (_) {
    // not JSON
  }
  return { message: `Request failed (${res.status}).`, field: "" };
}

// The message of an API error envelope, or a fallback.
async function facetSetErrorMessage(res) {
  return (await facetSetError(res)).message;
}

document.addEventListener("alpine:init", () => {
  // The sidebar header and the Customize facets panel (facets-sidebar slot).
  Alpine.data("facetSets", () => ({
    active: null, // the applied set, or null for every facet
    sets: [],
    defs: [],
    open: false,
    selectedId: "", // the set chosen in the panel's picker
    editId: "", // the set Save set updates; "" creates one
    name: "",
    rows: [],
    missing: [],
    draft: 0, // bumped whenever edit() loads new rows
    dragIndex: -1,
    saving: false,
    error: "",
    status: "",
    // Yours / Others / Before sign-in as <optgroup>s with sign-in on
    // (#157); one plain list with it off.
    setGroups() {
      const groups = authGroupByCreator(this.sets);
      return groups.length === 1 && groups[0].key === "all" ? [] : groups;
    },
    ungroupedSets() {
      return authCurrentUserId() ? [] : this.sets;
    },
    setOptionLabel(s) {
      const note = authCreatorNote(s);
      return note ? s.name + " (" + note + ")" : s.name;
    },
    init() {
      this.active = facetSetStored();
      document.addEventListener("htmx:oobAfterSwap", (e) => {
        const target = e.detail && e.detail.target;
        if (target && target.id === "facets") this.apply(false);
      });
      // Covers a swap whose oob event was missed; a no-op otherwise.
      document.addEventListener("htmx:afterSettle", () => this.apply(false));
      this.loadSets();
    },
    get activeLabel() {
      return this.active ? this.active.name : "All facets";
    },
    // The picker button's accessible name: the set it shows and what it does.
    get pickerLabel() {
      return `Facet set: ${this.activeLabel}, customize`;
    },
    get canSave() {
      return !this.saving && this.name.trim() !== "" && this.rows.some((r) => r.shown);
    },
    get missingText() {
      const n = this.missing.length;
      if (!n) return "";
      return `${n === 1 ? "1 selected facet" : n + " selected facets"} no longer ${n === 1 ? "exists" : "exist"} (${this.missing.join(", ")}) and will be dropped when you save.`;
    },
    apply(force) {
      facetSetApply(document.getElementById("facets"), this.active, force);
    },
    // Makes `set` (or null) the active set for this browser and lays the
    // sidebar out for it.
    activate(set) {
      this.active = set;
      facetSetStore(set);
      this.apply(true);
    },
    async loadSets() {
      try {
        const res = await fetch("/api/facet-sets");
        if (!res.ok) throw new Error(await facetSetErrorMessage(res));
        const body = await res.json();
        this.sets = body.facet_sets || [];
      } catch (err) {
        this.error = "Could not load facet sets: " + err.message;
        return;
      }
      // Pick up a rename, edit or delete made in another browser.
      if (this.active) {
        const fresh = this.sets.find((s) => s.id === this.active.id) || null;
        if (!fresh || JSON.stringify(fresh.facets) !== JSON.stringify(this.active.facets) || fresh.name !== this.active.name) {
          this.activate(fresh);
        }
      }
    },
    // Loads the facet definitions; false (with the error shown) when
    // the request fails.
    async loadDefs() {
      try {
        const res = await fetch("/api/facets");
        if (!res.ok) throw new Error(await facetSetErrorMessage(res));
        const body = await res.json();
        this.defs = body.facets || [];
        return true;
      } catch (err) {
        this.error = "Could not load facets: " + err.message;
        return false;
      }
    },
    // After a save refused for a facet that doesn't exist (deleted since
    // the panel opened), reloads the facets and drops the rows of those
    // that are gone, noting the ticked ones in `missing` (#265). Returns
    // "dropped" when a ticked row was dropped, so the next save can
    // succeed; "none" when nothing ticked is gone; "failed" when the
    // reload failed (its error is shown); "moved" when the panel was
    // closed or switched to another set during the reload, so the rows
    // are left alone.
    async dropDeleted() {
      const draft = this.draft;
      if (!(await this.loadDefs())) return "failed";
      if (!this.open || this.draft !== draft) return "moved";
      const { rows, dropped } = facetSetReconcile(this.rows, this.defs);
      if (!dropped.length) return "none";
      this.rows = rows;
      this.missing = [...new Set([...this.missing, ...dropped])];
      return "dropped";
    },
    async openPanel() {
      this.open = true;
      this.error = "";
      this.status = "";
      const facets = document.getElementById("facets");
      if (facets) facets.hidden = true;
      this.$nextTick(() => this.$refs.picker && this.$refs.picker.focus());
      await Promise.all([this.loadDefs(), this.loadSets()]);
      this.edit(this.active ? this.active.id : "");
    },
    // Escape closes the panel; the event stops here so an outer handler
    // does not also act on it.
    onEscape(event) {
      if (!this.open) return;
      event.stopPropagation();
      this.close();
    },
    close() {
      if (!this.open) return;
      this.open = false;
      this.error = "";
      this.dragIndex = -1;
      const facets = document.getElementById("facets");
      if (facets) facets.hidden = false;
      if (this.$refs.button) this.$refs.button.focus();
    },
    // Loads the set with `id` ("" for none) into the panel's editor.
    edit(id) {
      const set = this.sets.find((s) => s.id === id) || null;
      this.editId = set ? set.id : "";
      this.selectedId = this.editId;
      this.name = set ? set.name : "";
      this.rows = facetSetDraft(this.defs, set);
      this.missing = facetSetMissing(this.defs.map((d) => d.name), set);
      this.draft++;
      this.error = "";
    },
    // The panel's set picker: switching applies the set right away.
    pick(id) {
      const set = this.sets.find((s) => s.id === id) || null;
      this.activate(set);
      this.edit(set ? set.id : "");
      this.status = set ? `Applied the ${set.name} facet set.` : "Showing all facets.";
    },
    move(index, delta) {
      const to = index + delta;
      if (to < 0 || to >= this.rows.length) return;
      const row = this.rows[index];
      this.rows = facetSetMove(this.rows, index, to);
      this.status = `${row.label} moved to position ${to + 1} of ${this.rows.length}.`;
      // Keep focus on the moved row's button, or its other one at an end.
      this.$nextTick(() => {
        const li = this.$refs.rows && this.$refs.rows.querySelectorAll(".fs79-row")[to];
        if (!li) return;
        const want = li.querySelector(delta < 0 ? ".fs79-up" : ".fs79-down");
        const other = li.querySelector(delta < 0 ? ".fs79-down" : ".fs79-up");
        (want && !want.disabled ? want : other).focus();
      });
    },
    dragStart(index, event) {
      this.dragIndex = index;
      if (event.dataTransfer) {
        event.dataTransfer.effectAllowed = "move";
        event.dataTransfer.setData("text/plain", String(index));
      }
    },
    drop(index) {
      if (this.dragIndex < 0) return;
      this.rows = facetSetMove(this.rows, this.dragIndex, index);
      this.dragIndex = -1;
    },
    async save(asNew) {
      if (!this.canSave) return;
      const name = this.name.trim();
      const updating = this.editId !== "" && !asNew;
      this.saving = true;
      this.error = "";
      try {
        const res = await fetch(updating ? "/api/facet-sets/" + encodeURIComponent(this.editId) : "/api/facet-sets", {
          method: updating ? "PATCH" : "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ name, facets: facetSetPayload(this.rows) }),
        });
        if (res.ok) {
          const saved = await res.json();
          await this.loadSets();
          this.activate(this.sets.find((s) => s.id === saved.id) || saved);
          this.close();
          return;
        }
        if (res.status === 409) {
          this.error = `A facet set named "${name}" already exists.`;
          return;
        }
        const err = await facetSetError(res);
        const outcome = res.status === 400 && /^facets\[\d+\]\.name$/.test(err.field) ? await this.dropDeleted() : "none";
        if (outcome === "dropped") {
          // The note above the rows says what was dropped; Save again
          // saves the rest. If nothing is ticked any more, Save stays
          // disabled until the user ticks a facet, on purpose.
          this.error = "";
          this.status = this.missingText;
        } else if (outcome === "none") {
          this.error = err.message;
        }
        // "failed" keeps the reload's error; "moved" shows nothing.
      } catch (err) {
        this.error = "Could not save the facet set: " + err.message;
      } finally {
        this.saving = false;
      }
    },
    async remove() {
      if (!this.editId) return;
      const id = this.editId;
      const set = this.sets.find((s) => s.id === id);
      this.error = "";
      try {
        const res = await fetch("/api/facet-sets/" + encodeURIComponent(id), { method: "DELETE" });
        if (res.status !== 204 && res.status !== 404) throw new Error(await facetSetErrorMessage(res));
      } catch (err) {
        this.error = err.message;
        return;
      }
      this.sets = this.sets.filter((s) => s.id !== id);
      if (this.active && this.active.id === id) this.activate(null);
      this.edit(this.active ? this.active.id : "");
      this.status = `Deleted the ${set ? set.name : ""} facet set.`;
      this.$nextTick(() => this.$refs.picker && this.$refs.picker.focus());
    },
  }));
});
