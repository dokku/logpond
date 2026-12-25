// #159: the Sources tab's Extraction rules. The edit form (add, remove,
// move and reset paths), its live preview, the sample JSON's clickable
// keys, Copy as YAML, and the save, restore and delete dialogs. Writes
// go through htmx and answer with the whole pane (#sources-pane); the
// preview is a fetch, so a newer one can cancel an older one.

// extractPath is the rules URL for a source and a sub-path.
function extractPath(source, sub) {
  return "/ui/admin/sources/" + encodeURIComponent(source) + (sub ? "/" + sub : "");
}

// extractSameList reports whether two path lists are equal as written.
function extractSameList(a, b) {
  return a.length === b.length && a.every((p, i) => p === b[i]);
}

// extractYAMLBlock writes rules as an extract block for the config,
// each path in YAML single quotes (a quote inside is doubled). rules is
// a list of { name, paths }.
function extractYAMLBlock(rules) {
  let out = "extract:\n";
  for (const r of rules) {
    if (r.paths.length === 0) {
      out += "  " + r.name + ": []\n";
      continue;
    }
    out += "  " + r.name + ":\n";
    for (const p of r.paths) out += "    - '" + p.replace(/'/g, "''") + "'\n";
  }
  return out;
}

// extractCount is "1 path" or "3 paths".
function extractCount(n, one, many) {
  return n + " " + (n === 1 ? one : many);
}

document.addEventListener("alpine:init", () => {
  Alpine.data("extractRules", (state) => ({
    // mode: "view", "edit" or "version" (looking at a saved version).
    mode: state ? state.mode : "view",
    version: state && state.version ? state.version : 0,
    maxPaths: state ? state.maxPaths : 16,
    // Each field keeps the paths it started with, to tell an edit.
    fields: state
      ? state.fields.map((f) => ({
          ...f,
          paths: f.paths.slice(),
          stored: f.paths.slice(),
          errors: { ...(f.errors || {}) },
          // The stored paths that no longer validate. The server checks
          // only the edited fields, so an untouched field keeps these.
          storedErrors: { ...(f.errors || {}) },
          fieldError: "",
        }))
      : [],

    history: false,
    older: false,
    dialog: "",
    restore: { revision: 0, saved: "", current: 0, next: 0, rows: [], ignored: [] },
    confirm: { title: "", body: "", action: "", sub: "" },
    opener: null,
    copied: false,

    // The preview: which samples are shown, the row filter, the event
    // whose JSON is open, the key picked in it, and the last result.
    view: "stored",
    filter: "top",
    openEvent: 0,
    picked: "",
    pasted: "",
    result: null,
    loading: false,
    // pending: an edit is waiting for its preview, so its paths are
    // not checked yet.
    pending: false,
    // pin is the sample the server last used; sent back so every
    // preview of an edit session reads the same events.
    pin: null,
    repinned: false,
    // stale is the revision someone else saved, after a refused save.
    stale: null,
    message: "",
    _timer: null,
    _abort: null,
    _seq: 0,

    init() {
      if (this.mode !== "view") this.preview();
    },
    destroy() {
      clearTimeout(this._timer);
      if (this._abort) this._abort.abort();
    },

    source() {
      return this.$root.dataset.source || "";
    },
    revision() {
      return Number(this.$root.dataset.revision || 0);
    },

    // ---- the form ----
    edited(f) {
      return !f.readOnly && !extractSameList(f.paths, f.stored);
    },
    editedFields() {
      return this.fields.filter((f) => this.edited(f));
    },
    editableFields() {
      return this.fields.filter((f) => !f.readOnly);
    },
    inputId(f, i) {
      return "ex-path-" + f.name + "-" + i;
    },
    focusPath(f, i) {
      this.$nextTick(() => {
        const el = document.getElementById(this.inputId(f, i));
        if (el) el.focus();
      });
    },
    // changed schedules a preview once typing pauses.
    changed() {
      this.pending = true;
      clearTimeout(this._timer);
      this._timer = setTimeout(() => this.preview(), 400);
    },
    // touched clears a field's errors and hits after its rows moved, so
    // none is shown against the wrong row until the next preview.
    touched(f) {
      f.errors = {};
      f.fieldError = "";
      if (this.result && this.result.fields[f.name]) this.result.fields[f.name].hits = [];
      this.changed();
    },
    add(f, path) {
      if (f.paths.length >= this.maxPaths) return false;
      f.paths.push(path || "");
      this.touched(f);
      this.focusPath(f, f.paths.length - 1);
      return true;
    },
    remove(f, i) {
      f.paths.splice(i, 1);
      this.touched(f);
      if (f.paths.length > 0) this.focusPath(f, Math.min(i, f.paths.length - 1));
    },
    move(f, i, by) {
      const j = i + by;
      if (j < 0 || j >= f.paths.length) return;
      const p = f.paths[i];
      f.paths[i] = f.paths[j];
      f.paths[j] = p;
      this.touched(f);
      this.focusPath(f, j);
    },
    errorAt(f, i) {
      return f.errors[i] || "";
    },
    errorCount() {
      let n = 0;
      for (const f of this.fields) n += Object.keys(f.errors).length + (f.fieldError ? 1 : 0);
      return n;
    },
    errorSummary() {
      const n = this.errorCount();
      return (n === 1 ? "1 path needs" : n + " paths need") + " fixing before you can save.";
    },
    emptyWords(f) {
      if (f.name === "timestamp") return "the ingest time";
      if (f.name === "level") return "info";
      return "empty";
    },
    readOnlyNote(f) {
      if (this.mode === "version") return "";
      return f.ignored ? "read-only · UI rule ignored" : "read-only";
    },
    footerText() {
      const rev = this.revision();
      if (this.mode === "version") return "Looking at version " + this.version + ". Nothing changes until you restore it.";
      const names = this.editedFields().map((f) => f.name);
      const editing = rev > 0 ? " Editing version " + rev + "." : " No rules saved yet.";
      return (names.length ? "Unsaved changes in " + names.join(", ") + "." : "No changes.") + editing;
    },
    // rules is what a save or a preview sends: the edited fields only,
    // so an emptied list can be told from an untouched field.
    rules() {
      const out = {};
      for (const f of this.editedFields()) out[f.name] = f.paths.slice();
      return out;
    },

    // ---- the preview ----
    previewBody(fresh) {
      const body = new URLSearchParams();
      body.set("revision", String(this.revision()));
      if (this.mode === "version") body.set("version", String(this.version));
      else body.set("rules", JSON.stringify(this.rules()));
      if (this.pasted.trim() !== "") body.set("events", this.pasted);
      if (!fresh && this.pin) {
        body.set("sample_to", this.pin.to);
        body.set("sample_window", this.pin.window);
      }
      return body;
    },
    // preview asks the server what the form's rules would do. A newer
    // call cancels an older one, and a late answer is dropped.
    async preview(fresh) {
      clearTimeout(this._timer);
      if (this._abort) this._abort.abort();
      const seq = ++this._seq;
      const hadPin = !fresh && !!this.pin;
      this._abort = typeof AbortController === "function" ? new AbortController() : null;
      this.loading = true;
      let status = 0;
      let text = "";
      try {
        const resp = await fetch(extractPath(this.source(), "extract/preview"), {
          method: "POST",
          headers: { "Content-Type": "application/x-www-form-urlencoded" },
          body: this.previewBody(fresh).toString(),
          credentials: "same-origin",
          signal: this._abort ? this._abort.signal : undefined,
        });
        status = resp.status;
        text = await resp.text();
      } catch (err) {
        if (seq !== this._seq) return;
        this.loading = false;
        this.pending = false;
        this.message = "The preview didn't load. Check the connection and Refresh.";
        return;
      }
      if (seq !== this._seq) return;
      this.loading = false;
      this.pending = false;
      if (status === 401) {
        window.location.href = "/login?next=" + encodeURIComponent(window.location.pathname + window.location.search);
        return;
      }
      if (status !== 200) {
        this.message = text || "The preview didn't load.";
        return;
      }
      this.applyPreview(text, hadPin);
    },
    // applyPreview reads a preview fragment: errors go under their
    // inputs, and a good result replaces the table.
    applyPreview(html, hadPin) {
      const tpl = document.createElement("template");
      tpl.innerHTML = html;
      const root = tpl.content.firstElementChild;
      let res = null;
      try {
        res = JSON.parse(root.dataset.result);
      } catch (err) {
        this.message = "The preview didn't load.";
        return;
      }
      for (const f of this.fields) {
        f.errors = this.edited(f) ? {} : { ...f.storedErrors };
        f.fieldError = "";
      }
      for (const e of res.errors || []) {
        const f = this.fields.find((x) => x.name === e.field);
        if (!f) continue;
        if (e.index < 0) f.fieldError = e.message;
        else f.errors[e.index] = e.message;
      }
      this.message = res.message || "";
      if (!res.ok) return;
      this.result = res;
      this.openEvent = 0;
      this.picked = "";
      this.$refs.preview.innerHTML = html;
      this.repinned = hadPin && !!res.sample.repinned;
      this.pin = res.sample.window ? { to: res.sample.to, window: res.sample.window } : null;
    },
    // refresh drops the pin, so the server samples the latest events.
    refresh() {
      this.pin = null;
      this.repinned = false;
      this.preview(true);
    },
    fieldResult(f) {
      return this.result && this.result.fields ? this.result.fields[f.name] : null;
    },
    hitsAt(f, i) {
      const r = this.fieldResult(f);
      if (!r || !r.hits || r.hits[i] === undefined) return "";
      return extractCount(r.hits[i], "hit", "hits");
    },
    sampleText(f) {
      const r = this.fieldResult(f);
      return r && r.total > 0 ? r.matched + " of " + r.total : "";
    },
    wasText(f) {
      const r = this.fieldResult(f);
      if (!r || r.totalBefore === 0 || f.readOnly || this.mode === "version") return "";
      if (!this.edited(f)) return "";
      if (r.matched === r.matchedBefore && r.total === r.totalBefore) return "same count as now";
      return "was " + r.matchedBefore + " of " + r.totalBefore;
    },
    missText(f) {
      const r = this.fieldResult(f);
      return r ? r.miss || "" : "";
    },
    pastedText(f) {
      const r = this.fieldResult(f);
      return r ? r.pasted || "" : "";
    },
    rowShown(kind, changed, missed, failed) {
      if (kind !== this.view) return false;
      if (kind === "pasted" || this.filter === "all") return true;
      if (this.filter === "changed") return changed;
      if (this.filter === "missed") return missed;
      return changed || missed || failed;
    },
    toggleEvent(n) {
      this.openEvent = this.openEvent === n ? 0 : n;
      this.picked = "";
    },
    pickKey(el) {
      this.picked = el.dataset.path || "";
    },
    addPicked(f) {
      if (!this.picked) return;
      if (!f.paths.includes(this.picked)) this.add(f, this.picked);
      this.picked = "";
    },

    // ---- Copy as YAML ----
    yamlText() {
      if (this.mode === "view") return this.$refs.yaml ? this.$refs.yaml.textContent : "";
      const rules = this.editableFields()
        .filter((f) => f.hasRule || this.edited(f))
        .map((f) => ({ name: f.name, paths: f.paths }));
      return extractYAMLBlock(rules);
    },
    async copyYAML() {
      const text = this.yamlText();
      try {
        await navigator.clipboard.writeText(text);
        this.copied = true;
      } catch (err) {
        this.copied = false;
        window.prompt("Copy the YAML:", text);
      }
    },

    // ---- dialogs ----
    remember(ev) {
      this.opener = ev && ev.currentTarget ? ev.currentTarget : null;
    },
    restoreFocus() {
      const el = this.opener;
      this.opener = null;
      if (el && el.isConnected) el.focus();
    },
    focusRef(name) {
      this.$nextTick(() => this.$refs[name] && this.$refs[name].focus());
    },
    closeDialog() {
      this.dialog = "";
      this.restoreFocus();
    },
    canSave() {
      return this.mode === "edit" && !this.pending && !this.loading && this.errorCount() === 0 && this.editedFields().length > 0;
    },
    openSave(ev) {
      if (!this.canSave()) return;
      this.remember(ev);
      this.dialog = "save";
      this.focusRef("saveConfirm");
    },
    saveLines() {
      return this.editedFields().map((f) => {
        let line = f.name + ": " + extractCount(f.stored.length, "path becomes", "paths become") + " " + f.paths.length + ".";
        if (f.paths.length === f.stored.length) {
          const same = f.paths.slice().sort().join("\n") === f.stored.slice().sort().join("\n");
          line = f.name + ": " + (same ? "the same " + extractCount(f.paths.length, "path", "paths") + " in a new order." : extractCount(f.paths.length, "path", "paths") + ", changed.");
        }
        const r = this.fieldResult(f);
        if (r && r.total > 0) {
          line += " In the sample it matches " + r.matched + " of " + r.total;
          if (r.totalBefore > 0 && r.matchedBefore !== r.matched) line += ", was " + r.matchedBefore + " of " + r.totalBefore;
          line += ".";
        }
        return line;
      });
    },
    saveWarnings() {
      const out = [];
      for (const f of this.editedFields()) {
        const r = this.fieldResult(f);
        if (r && r.miss) out.push(f.name + " matched " + r.matched + " of " + r.total + " sample events: " + r.miss + ".");
      }
      return out;
    },
    // save sends the edited fields. The request comes from the footer's
    // button, so a refusal lands in the form's error line and the form
    // stays as typed.
    save() {
      this.dialog = "";
      this.stale = null;
      return htmx.ajax("PUT", extractPath(this.source(), "extract"), {
        source: this.$refs.saveButton,
        target: "#sources-pane",
        swap: "outerHTML",
        values: { revision: this.revision(), rules: JSON.stringify(this.rules()) },
      });
    },
    // afterRequest notes a save refused because someone else saved.
    afterRequest(ev) {
      const xhr = ev && ev.detail && ev.detail.xhr;
      const rev = xhr && xhr.getResponseHeader ? xhr.getResponseHeader("X-Extract-Stale") : null;
      if (rev !== null && rev !== undefined && rev !== "") this.stale = Number(rev);
    },
    reloadEdit() {
      return htmx.ajax("GET", extractPath(this.source(), "extract/edit"), { target: "#sources-pane", swap: "outerHTML" });
    },
    openRestore(el, ev) {
      this.remember(ev);
      this.restore = JSON.parse(el.dataset.restore);
      this.dialog = "restore";
      this.focusRef("restoreConfirm");
    },
    pathsText(paths, has) {
      if (!has) return "no UI rule";
      return paths.length ? paths.join(", ") : "no paths";
    },
    openConfirm(kind, field, ev) {
      this.remember(ev);
      if (kind === "rule") {
        this.confirm = {
          title: "Delete the UI rule for " + field + "?",
          body: "The config sets " + field + ", so this rule has no effect. Deleting it is saved as a new version.",
          action: "Delete the UI rule",
          sub: "extract/" + field,
        };
      } else if (kind === "reset") {
        const others = this.editedFields().some((f) => f.name !== field);
        this.confirm = {
          title: "Reset " + field + "?",
          body:
            "Its UI rule is removed, so " + field + " goes back to the built-in paths, or to none. It is saved as a new version and applies to new events." +
            (others ? " Your unsaved changes to other fields are lost." : ""),
          action: "Reset " + field,
          sub: "extract/" + field,
        };
      } else {
        this.confirm = {
          title: "Remove these rules?",
          body: "Every UI rule of this source is removed and saved as a new version. Each field goes back to the built-in paths, or to none.",
          action: "Remove rules",
          sub: "extract",
        };
      }
      this.dialog = "confirm";
      this.focusRef("confirmButton");
    },
    // send runs a write; elt is inside the dialog's [data-auth-form], so
    // a 4xx answer lands in its error line instead of the pane.
    send(verb, sub, values, elt) {
      return htmx.ajax(verb, extractPath(this.source(), sub), {
        source: elt,
        target: "#sources-pane",
        swap: "outerHTML",
        values: values,
      });
    },
  }));
});
