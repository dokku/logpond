// #37 Saved queries: a "Save query" popover next to Search and a
// "Saved" picker beside the time range. Both talk to the JSON API
// (/api/saved-queries, PRD §13.13-13.15) and live inside searchView,
// so they read and set its timePreset, customFrom and customTo.

// The time-range presets of the search form, as durations in ms.
const savedQueryPresets = {
  "15m": 15 * 60e3,
  "1h": 60 * 60e3,
  "6h": 6 * 60 * 60e3,
  "24h": 24 * 60 * 60e3,
  "7d": 7 * 24 * 60 * 60e3,
};

// Milliseconds for a duration such as "90s", "15m", "1h30m" or "7d",
// or NaN when it does not parse.
function savedQueryDurationMs(s) {
  const units = { ms: 1, s: 1e3, m: 60e3, h: 3600e3, d: 86400e3 };
  const re = /(\d+(?:\.\d+)?)(ms|s|m|h|d)/y;
  let total = 0;
  let m;
  if (!s) return NaN;
  re.lastIndex = 0;
  while (re.lastIndex < s.length) {
    m = re.exec(s);
    if (!m) return NaN;
    total += parseFloat(m[1]) * units[m[2]];
  }
  return total;
}

// One end of a saved time range as a Date: "now", "now-<duration>" or
// an RFC 3339 time. Null when it does not parse.
function savedQueryResolveTime(s, now) {
  if (s === "now") return new Date(now);
  if (typeof s === "string" && s.startsWith("now-")) {
    const ms = savedQueryDurationMs(s.slice(4));
    return ms > 0 ? new Date(now - ms) : null;
  }
  const d = new Date(s);
  return isNaN(d) ? null : d;
}

// The time_range to save for the form's state. The form's custom
// From/To are datetime-local values that the server reads as UTC, so
// they are saved as UTC RFC 3339 times. Null when a custom end is empty.
function savedQueryTimeRange(preset, customFrom, customTo) {
  if (preset === "custom") {
    const iso = (v) => {
      if (!v) return null;
      if (/^\d{4}-\d\d-\d\dT\d\d:\d\d$/.test(v)) return v + ":00Z";
      if (/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?$/.test(v)) return v + "Z";
      return v;
    };
    const from = iso(customFrom);
    const to = iso(customTo);
    return from && to ? { from, to } : null;
  }
  return { from: "now-" + (savedQueryPresets[preset] ? preset : "1h"), to: "now" };
}

// A UTC Date as a datetime-local value, with seconds only when set.
function savedQueryLocalInput(d) {
  const iso = d.toISOString();
  return d.getUTCSeconds() ? iso.slice(0, 19) : iso.slice(0, 16);
}

// The form state for a saved time_range: { preset, from, to }. A range
// ending "now" whose length matches a preset selects that preset; any
// other range becomes a custom range, resolving relative ends at `now`.
function savedQueryFormState(tr, now) {
  const at = now === undefined ? Date.now() : now;
  tr = tr || {};
  if (tr.to === "now" && typeof tr.from === "string" && tr.from.startsWith("now-")) {
    const ms = savedQueryDurationMs(tr.from.slice(4));
    for (const [preset, presetMs] of Object.entries(savedQueryPresets)) {
      if (ms === presetMs) return { preset, from: "", to: "" };
    }
  }
  const from = savedQueryResolveTime(tr.from, at);
  const to = savedQueryResolveTime(tr.to, at);
  if (!from || !to) return { preset: "1h", from: "", to: "" };
  return { preset: "custom", from: savedQueryLocalInput(from), to: savedQueryLocalInput(to) };
}

// A short label for a saved time_range: "24h" for a range ending now,
// otherwise the UTC window ("Apr 1 10:00-11:00 UTC" within one day,
// "Apr 1 10:00 - Apr 2 10:00 UTC" across days).
function savedQueryRangeLabel(tr) {
  tr = tr || {};
  if (tr.to === "now" && typeof tr.from === "string" && tr.from.startsWith("now-")) {
    return tr.from.slice(4);
  }
  const from = savedQueryResolveTime(tr.from, Date.now());
  const to = savedQueryResolveTime(tr.to, Date.now());
  if (!from || !to) return `${tr.from || "?"} - ${tr.to || "?"}`;
  const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const day = (d) => `${months[d.getUTCMonth()]} ${d.getUTCDate()}`;
  const hm = (d) => d.toISOString().slice(11, 16);
  const year = (d) => (d.getUTCFullYear() === new Date().getUTCFullYear() ? "" : `, ${d.getUTCFullYear()}`);
  if (day(from) === day(to) && from.getUTCFullYear() === to.getUTCFullYear()) {
    return `${day(from)}${year(from)} ${hm(from)}-${hm(to)} UTC`;
  }
  return `${day(from)}${year(from)} ${hm(from)} - ${day(to)}${year(to)} ${hm(to)} UTC`;
}

// The message of an API error envelope, or a fallback.
async function savedQueryErrorMessage(res) {
  try {
    const body = await res.json();
    if (body && body.error && body.error.message) return body.error.message;
  } catch (_) {
    // not JSON
  }
  return `Request failed (${res.status}).`;
}

document.addEventListener("alpine:init", () => {
  // The "Save query" button and its popover (search-toolbar slot).
  Alpine.data("savedQuerySave", () => ({
    open: false,
    name: "",
    freeze: false,
    error: "",
    saving: false,
    toggle() {
      if (this.open) return this.close();
      this.open = true;
      this.name = "";
      this.freeze = false;
      this.error = "";
      this.$nextTick(() => this.$refs.name && this.$refs.name.focus());
    },
    close(refocus = true) {
      if (!this.open) return;
      this.open = false;
      this.error = "";
      if (refocus && this.$refs.button) this.$refs.button.focus();
    },
    async save() {
      const name = this.name.trim();
      if (!name || this.saving) return;
      const input = document.querySelector("input[name='q']");
      const timeRange = savedQueryTimeRange(this.timePreset, this.customFrom, this.customTo);
      if (!timeRange) {
        this.error = "Set the custom From and To times first.";
        return;
      }
      const body = {
        name,
        freeze_times: this.freeze,
        query: { time_range: timeRange, q: input ? input.value.trim() : "" },
      };
      // Sections in the save-query-dialog slot add fields to the request
      // (#80 adds "alert") or stop it by setting detail.error.
      const before = new CustomEvent("saved-query-before-save", { detail: { body, error: "" } });
      if (this.$root) this.$root.dispatchEvent(before);
      if (before.detail.error) {
        this.error = before.detail.error;
        return;
      }
      this.saving = true;
      this.error = "";
      try {
        const res = await fetch("/api/saved-queries", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        });
        if (res.status === 201) {
          document.dispatchEvent(new CustomEvent("saved-queries-changed"));
          this.close();
          return;
        }
        this.error = res.status === 409
          ? `A saved query named "${name}" already exists.`
          : await savedQueryErrorMessage(res);
      } catch (err) {
        this.error = "Could not save the query: " + err.message;
      } finally {
        this.saving = false;
      }
      if (this.$refs.name) this.$refs.name.focus();
    },
  }));

  // The "Saved" picker beside the time range (search-time-row slot).
  Alpine.data("savedQueryPicker", () => ({
    open: false,
    items: [],
    // Saved query ids with an alert, for the bell (#157).
    alertIds: {},
    loaded: false,
    loading: false,
    error: "",
    init() {
      document.addEventListener("saved-queries-changed", () => {
        this.loaded = false;
        if (this.open) this.load();
      });
    },
    async load() {
      this.loading = true;
      this.error = "";
      try {
        const res = await fetch("/api/saved-queries");
        if (!res.ok) throw new Error(await savedQueryErrorMessage(res));
        const body = await res.json();
        this.items = body.saved_queries || [];
        this.loaded = true;
        this.loadAlertIds();
      } catch (err) {
        this.error = err.message;
      } finally {
        this.loading = false;
      }
    },
    // One GET /api/alerts for the bells; a failure just shows none.
    async loadAlertIds() {
      try {
        const res = await fetch("/api/alerts");
        if (!res.ok) return;
        const body = await res.json();
        const ids = {};
        for (const a of body.alerts || []) ids[a.saved_query_id] = true;
        this.alertIds = ids;
      } catch (err) {
        this.alertIds = {};
      }
    },
    // Yours / Others / Before sign-in with sign-in on (#157).
    ordered() {
      return authGroupHeads(this.items).order;
    },
    groupHead(item) {
      return authGroupHeads(this.items).heads[item.id] || "";
    },
    creatorNote(item) {
      return authCreatorNote(item);
    },
    toggle() {
      if (this.open) return this.close();
      this.open = true;
      if (!this.loaded) this.load();
      this.$nextTick(() => this.focusItem(0));
    },
    close(refocus = true) {
      if (!this.open) return;
      this.open = false;
      if (refocus && this.$refs.button) this.$refs.button.focus();
    },
    label(item) {
      const q = (item.query && item.query.q) || "";
      return `${q || "all events"} · ${savedQueryRangeLabel(item.query && item.query.time_range)}`;
    },
    // Moves focus among the panel's load buttons (ArrowUp/ArrowDown).
    focusItem(index) {
      const buttons = this.$refs.panel ? [...this.$refs.panel.querySelectorAll(".sq-load")] : [];
      if (!buttons.length) return;
      buttons[(index + buttons.length) % buttons.length].focus();
    },
    moveFocus(delta) {
      const buttons = this.$refs.panel ? [...this.$refs.panel.querySelectorAll(".sq-load")] : [];
      const i = buttons.indexOf(document.activeElement.closest(".sq-item")?.querySelector(".sq-load"));
      this.focusItem(i < 0 ? 0 : i + delta);
    },
    pick(item) {
      const query = item.query || {};
      const state = savedQueryFormState(query.time_range);
      this.timePreset = state.preset;
      this.customFrom = state.from;
      this.customTo = state.to;
      const input = document.querySelector("input[name='q']");
      if (input) {
        input.value = query.q || "";
        input.dispatchEvent(new Event("input", { bubbles: true }));
      }
      this.close();
      // Let Alpine write the time range into the form before htmx reads it.
      this.$nextTick(() => {
        const form = input ? input.closest("form") : null;
        if (form) htmx.trigger(form, "submit");
      });
    },
    async remove(item, index) {
      this.error = "";
      try {
        const res = await fetch("/api/saved-queries/" + encodeURIComponent(item.id), { method: "DELETE" });
        if (res.status !== 204 && res.status !== 404) throw new Error(await savedQueryErrorMessage(res));
        this.items = this.items.filter((x) => x.id !== item.id);
      } catch (err) {
        this.error = err.message;
        return;
      }
      this.$nextTick(() => {
        if (this.items.length) this.focusItem(Math.min(index, this.items.length - 1));
        else if (this.$refs.button) this.$refs.button.focus();
      });
    },
  }));
});
