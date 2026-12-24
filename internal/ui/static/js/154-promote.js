// #154 Promoted attributes from the UI: the Promoted fields card on
// Admin, Facets (promote154Admin), the promote dialog shared with the
// search page (promote154Dialog) and the facet header menu
// (promote154FacetMenu: Promote, Copy field name, Edit facet in Admin).
// All writes go through /api/admin/promoted-attributes.

const promote154API = "/api/admin/promoted-attributes";

// A field the server may accept: attributes. then dot-separated segments,
// each bare or quoted ("com.dokku.process-type", #224). The server checks
// the path itself.
function promote154ValidField(f) {
  return /^attributes\.(?:[^."\s\[\]*\\]+|"(?:[^"\\]|\\.)+")(?:\.(?:[^."\s\[\]*\\]+|"(?:[^"\\]|\\.)+"))*$/.test(f || "");
}

function promote154Num(n) {
  return Number(n || 0).toLocaleString("en-US");
}

// The fit line under a type's radio, from a suggest-type response.
function promote154FitLine(sample, type) {
  if (!sample || !sample.sampled) return "";
  const t = (sample.types || []).find((x) => x.type === type);
  const n = t ? t.wouldnt_fit : 0;
  const total = promote154Num(sample.sampled);
  return n === 0 ? `All ${total} sampled values fit` : `${promote154Num(n)} of ${total} wouldn't fit`;
}

// The sampling status line above the radios.
function promote154SampleStatus(sampling, sample) {
  if (sampling) return "Sampling recent values…";
  if (!sample) return "";
  if (!sample.sampled) {
    return sample.partial ? "Couldn't sample values right now; pick a type or try again" : "No values seen in recent segments";
  }
  return sample.partial ? `Based on a partial sample of ${promote154Num(sample.sampled)} values` : "";
}

// The warning badge under a UI row that isn't applied.
function promote154Badge(e) {
  if (e.status === "config_wins") {
    return e.config_type && e.config_type !== e.type ? `config says ${e.config_type}; config wins` : "also in config; config wins";
  }
  if (e.status === "over_limit") return "not applied: over the 32-field limit";
  return "";
}

// One row per field: a field in both sources shows its UI row (with the
// config-wins badge), not the config entry.
function promote154Rows(entries) {
  const ui = new Set(
    (entries || []).filter((e) => e.source === "ui" && e.status === "config_wins").map((e) => e.field.toLowerCase()),
  );
  return (entries || []).filter((e) => e.source === "ui" || !ui.has(e.field.toLowerCase()));
}

// Why "Promote field" is disabled, or "".
function promote154LimitText(used, limit, entries) {
  const waiting = (entries || []).filter((e) => e.status === "over_limit").length;
  if (waiting > 0) {
    return `${waiting} ${waiting === 1 ? "field is" : "fields are"} waiting for a free slot; removing one applies the oldest waiting field.`;
  }
  return used >= limit ? `All ${limit} in use. Remove one to promote another.` : "";
}

async function promote154Error(res) {
  try {
    const body = await res.json();
    if (body && body.error && body.error.message) return body.error.message;
  } catch (_) {
    // fall through
  }
  return `Request failed (${res.status})`;
}

// Finds the Admin facet table row for ?facet=<name>, by data-facet-name
// when the table has it, else by the name cell.
function promote154FacetRow(doc, name) {
  if (!name) return null;
  const rows = [...doc.querySelectorAll("#facet-table tbody tr")];
  return (
    rows.find((tr) => tr.dataset && tr.dataset.facetName === name) ||
    rows.find((tr) => tr.cells[0] && tr.cells[0].textContent.trim() === name) ||
    null
  );
}

function promote154FocusFacetRow(doc, name) {
  const tr = promote154FacetRow(doc, name);
  if (!tr) return false;
  const btn = [...tr.querySelectorAll("button")].find((b) => /^Edit( cap)?$/.test(b.textContent.trim()));
  tr.scrollIntoView && tr.scrollIntoView({ block: "center" });
  tr.classList.add("pf154-highlight");
  setTimeout(() => tr.classList.remove("pf154-highlight"), 2000);
  if (btn) btn.focus();
  else {
    tr.tabIndex = -1;
    tr.focus();
  }
  return true;
}

// Announces text in the search page's status toast.
function promote154Announce(text) {
  const el = document.getElementById("pf154-status");
  if (!el) return;
  el.textContent = text;
  clearTimeout(promote154Announce.timer);
  promote154Announce.timer = setTimeout(() => (el.textContent = ""), 4000);
}

document.addEventListener("alpine:init", () => {
  Alpine.data("promote154Admin", () => ({
    entries: [],
    used: 0,
    limit: 32,
    loaded: false,
    loading: false,
    error: "",
    init() {
      this.load();
      window.addEventListener("promote154-saved", () => this.load());
    },
    async load() {
      this.loading = true;
      try {
        const res = await fetch(promote154API);
        if (!res.ok) throw new Error(await promote154Error(res));
        const body = await res.json();
        this.entries = body.promoted_attributes || [];
        this.used = body.used || 0;
        this.limit = body.limit || 32;
        this.loaded = true;
        this.error = "";
      } catch (e) {
        this.error = e.message;
      } finally {
        this.loading = false;
      }
    },
    rows() {
      return promote154Rows(this.entries);
    },
    full() {
      return this.used >= this.limit;
    },
    limitText() {
      return promote154LimitText(this.used, this.limit, this.entries);
    },
    badge: promote154Badge,
    add(e) {
      window.dispatchEvent(new CustomEvent("promote154-open", { detail: { opener: e.currentTarget } }));
    },
    edit(row, e) {
      window.dispatchEvent(
        new CustomEvent("promote154-open", {
          detail: { field: row.field, type: row.type, editing: true, readonlyField: true, opener: e.currentTarget },
        }),
      );
    },
  }));

  Alpine.data("promote154Dialog", () => ({
    isOpen: false,
    field: "",
    type: "string",
    types: ["string", "number", "bool"],
    editing: false,
    readonlyField: false,
    picked: false,
    sampling: false,
    sample: null,
    suggested: "",
    error: "",
    saving: false,
    opener: null,
    _ctl: null,
    _timer: null,
    openWith(d) {
      d = d || {};
      this.field = d.field || "";
      this.editing = !!d.editing;
      this.readonlyField = !!(d.readonlyField || d.editing);
      this.type = d.type || "string";
      this.picked = !!d.editing;
      this.sample = null;
      this.suggested = "";
      this.error = "";
      this.opener = d.opener || document.activeElement;
      this.isOpen = true;
      if (promote154ValidField(this.field)) this.runSample();
      this.$nextTick(() => {
        const target = this.readonlyField ? this.$root.querySelector("input[type='radio']:checked") : this.$refs.field;
        if (target) target.focus();
      });
    },
    close() {
      if (!this.isOpen) return;
      this.isOpen = false;
      if (this._ctl) this._ctl.abort();
      clearTimeout(this._timer);
      if (this.opener && this.opener.isConnected) this.opener.focus();
    },
    fieldError() {
      return this.field && !promote154ValidField(this.field) ? "Use attributes. followed by a path, for example attributes.region." : "";
    },
    fieldChanged() {
      clearTimeout(this._timer);
      this.sample = null;
      this.suggested = "";
      if (!promote154ValidField(this.field)) return;
      this._timer = setTimeout(() => this.runSample(), 400);
    },
    async runSample() {
      if (this._ctl) this._ctl.abort();
      const ctl = new AbortController();
      this._ctl = ctl;
      this.sampling = true;
      try {
        const res = await fetch(`${promote154API}/suggest-type?field=${encodeURIComponent(this.field)}`, { signal: ctl.signal });
        if (!res.ok) throw new Error(await promote154Error(res));
        const body = await res.json();
        if (this._ctl !== ctl) return;
        this.sample = body;
        this.suggested = body.sampled ? body.suggested : "";
        if (!this.picked && this.suggested) this.type = this.suggested;
      } catch (e) {
        if (this._ctl === ctl && e.name !== "AbortError") this.sample = { sampled: 0, partial: true };
      } finally {
        if (this._ctl === ctl) this.sampling = false;
      }
    },
    retryable() {
      return !this.sampling && !!this.sample && !this.sample.sampled && this.sample.partial;
    },
    sampleStatus() {
      return promote154SampleStatus(this.sampling, this.sample);
    },
    fitLine(t) {
      return promote154FitLine(this.sample, t);
    },
    trap(e) {
      const els = [...this.$refs.dialog.querySelectorAll("input, button, [href]")].filter(
        (el) => !el.disabled && el.offsetParent !== null && el.tabIndex >= 0,
      );
      if (els.length === 0) return;
      const first = els[0];
      const last = els[els.length - 1];
      if (e.shiftKey && document.activeElement === first) {
        e.preventDefault();
        last.focus();
      } else if (!e.shiftKey && document.activeElement === last) {
        e.preventDefault();
        first.focus();
      }
    },
    async send(method, url, body) {
      this.saving = true;
      this.error = "";
      try {
        const res = await fetch(url, {
          method,
          headers: { "Content-Type": "application/json" },
          body: body ? JSON.stringify(body) : undefined,
        });
        if (!res.ok) throw new Error(await promote154Error(res));
        return res.status === 204 ? {} : await res.json();
      } catch (e) {
        this.error = e.message;
        return null;
      } finally {
        this.saving = false;
      }
    },
    async save() {
      if (!promote154ValidField(this.field)) {
        this.error = this.fieldError() || "Enter a field.";
        return;
      }
      const url = this.editing ? `${promote154API}/${encodeURIComponent(this.field)}` : promote154API;
      const saved = await this.send(this.editing ? "PATCH" : "POST", url, this.editing ? { type: this.type } : { field: this.field, type: this.type });
      if (!saved) return;
      this.done({ field: saved.field, type: saved.type, action: this.editing ? "update" : "create" });
    },
    async remove() {
      if (!window.confirm(`Stop promoting ${this.field}? Sealed segments keep their column.`)) return;
      const ok = await this.send("DELETE", `${promote154API}/${encodeURIComponent(this.field)}`);
      if (ok) this.done({ field: this.field, action: "delete" });
    },
    done(detail) {
      this.close();
      window.dispatchEvent(new CustomEvent("promote154-saved", { detail }));
      if (detail.action === "delete") promote154Announce(`${detail.field} is no longer promoted.`);
      else promote154Announce(`${detail.field} promoted as ${detail.type}. Applies to segments sealed from now on.`);
    },
  }));

  Alpine.data("promote154FacetMenu", () => ({
    open: false,
    promoted: false,
    toggle() {
      this.open ? this.close(true) : this.show(0);
    },
    show(i) {
      this.open = true;
      this.$nextTick(() => this.focusItem(i));
    },
    close(focusButton) {
      if (!this.open) return;
      this.open = false;
      if (focusButton) this.$refs.button.focus();
    },
    items() {
      return [...this.$refs.menu.querySelectorAll("[role='menuitem']")].filter((el) => el.offsetParent !== null);
    },
    focusItem(i) {
      const items = this.items();
      if (items.length) items[((i % items.length) + items.length) % items.length].focus();
    },
    onKeydown(e) {
      if (!this.open) {
        if (e.target === this.$refs.button && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
          e.preventDefault();
          this.show(e.key === "ArrowDown" ? 0 : -1);
        }
        return;
      }
      const cur = this.items().indexOf(document.activeElement);
      const moves = { ArrowDown: cur + 1, ArrowUp: cur < 0 ? -1 : cur - 1, Home: 0, End: -1 };
      if (e.key in moves) {
        e.preventDefault();
        this.focusItem(moves[e.key]);
      } else if (e.key === "Escape") {
        e.preventDefault();
        e.stopPropagation();
        this.close(true);
      } else if (e.key === "Tab") this.close(false);
    },
    onFocusOut(e) {
      if (this.open && e.relatedTarget && !this.$root.contains(e.relatedTarget)) this.close(false);
    },
    promote(field) {
      this.close(false);
      window.dispatchEvent(
        new CustomEvent("promote154-open", { detail: { field, readonlyField: true, opener: this.$refs.button } }),
      );
    },
    onSaved(d) {
      if (d && d.field && this.$el.dataset.promoteField && d.field.toLowerCase() === this.$el.dataset.promoteField.toLowerCase()) {
        this.promoted = d.action !== "delete";
      }
    },
    async copy(text) {
      this.close(true);
      try {
        await quickFilterWriteClipboard(text);
        promote154Announce(`Copied ${text}`);
      } catch (_) {
        promote154Announce(`Couldn't copy; the field is ${text}`);
      }
      // The clipboard fallback selects a hidden textarea; focus returns
      // to the menu button afterwards.
      if (this.$refs.button) this.$refs.button.focus();
    },
  }));
});

document.addEventListener("DOMContentLoaded", () => {
  const name = new URLSearchParams(window.location.search).get("facet");
  if (name && document.getElementById("facet-table")) promote154FocusFacetRow(document, name);
});
