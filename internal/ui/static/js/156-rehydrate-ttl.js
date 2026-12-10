// #156: choosing how long a rehydrated segment stays local. One dialog
// (rehydrate156Dialog, fragments/rehydrate_dialog.html) serves three
// modes, opened with a rehydrate156-open window event:
//   rehydrate - an archived row on the Segments tab; posts the choice to
//               POST /ui/admin/segments/{id}/rehydrate
//   extend    - a rehydrated row; adds days (or pins) through
//               PATCH /ui/admin/rehydrated/{id}
//   span      - the Search banner; hands the choice back to the banner,
//               which sends it to POST /api/rehydrate
// All dates are UTC, like the Segments table.

const rehydrate156Day = 24 * 60 * 60 * 1000;
const rehydrate156Months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

// "Dec 16", "Dec 16, 09:12", or with the year ("Mar 3, 2027, 09:12")
// when the date isn't in the current UTC year.
function rehydrate156Date(t, now, withTime) {
  const d = new Date(t);
  let out = `${rehydrate156Months[d.getUTCMonth()]} ${d.getUTCDate()}`;
  if (d.getUTCFullYear() !== new Date(now).getUTCFullYear()) out += `, ${d.getUTCFullYear()}`;
  if (withTime) {
    const pad = (n) => String(n).padStart(2, "0");
    out += `, ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`;
  }
  return out;
}

function rehydrate156Days(n) {
  return n === 1 ? "1 day" : `${n} days`;
}

// What an Extend adds to: the later of the current limit and now, so a
// limit that has passed extends from now (as the server does).
function rehydrate156ExtendBase(evictAfter, now) {
  const cur = evictAfter ? Date.parse(evictAfter) : NaN;
  return Number.isNaN(cur) ? now : Math.max(cur, now);
}

// The choice a dialog opens with: the configured default when it can be
// chosen, else the first day choice that can; never "Until removed", so
// nothing is checked when every day choice is too far away.
function rehydrate156Preselect(choices, disabled) {
  const days = choices.filter((c) => !c.persistent);
  const def = days.find((c) => c.def && !disabled(c));
  if (def) return def.value;
  const first = days.find((c) => !disabled(c));
  return first ? first.value : "";
}

// Whether an element is rendered: not inside anything x-show hid.
function rehydrate156Shown(el) {
  for (let n = el; n && n.style; n = n.parentElement) {
    if (n.style.display === "none") return false;
  }
  return true;
}

// Focuses the element a dialog was opened from, or, when a swap replaced
// it, the first button of the segment's new row.
function rehydrate156Refocus(opener, id) {
  if (opener && opener.isConnected) return opener.focus();
  const row = id && document.getElementById("segment-" + id);
  const btn = row && row.querySelector("button");
  if (btn) btn.focus();
}

// The Segments tab's Rehydrate and Extend buttons open the dialog; rows
// are swapped in by htmx, so the listener is delegated.
document.addEventListener("click", (e) => {
  const btn = e.target.closest && e.target.closest("[data-rh156-open]");
  if (!btn) return;
  const row = btn.closest("tr[data-rh156-id]");
  if (!row) return;
  window.dispatchEvent(
    new CustomEvent("rehydrate156-open", {
      detail: {
        mode: btn.dataset.rh156Open,
        id: row.dataset.rh156Id,
        size: row.dataset.rh156Size || "",
        evictAfter: row.dataset.rh156EvictAfter || "",
        opener: btn,
      },
    }),
  );
});

document.addEventListener("alpine:init", () => {
  Alpine.data("rehydrate156Dialog", () => ({
    isOpen: false,
    mode: "rehydrate",
    id: "",
    label: "",
    size: "",
    evictAfter: "",
    choice: "",
    error: "",
    saving: false,
    opener: null,
    onChoose: null,
    choices: [],
    maxDays: 365,
    backend: "",
    init() {
      const d = this.$el.dataset;
      this.maxDays = +d.maxDays || 365;
      this.backend = d.backend || "the archive";
      this.choices = [...this.$el.querySelectorAll("input[name='rh156-keep']")].map((i) => ({
        value: i.value,
        days: +i.dataset.days || 0,
        persistent: i.dataset.persistent === "true",
        def: i.dataset.default === "true",
      }));
    },
    now() {
      return Date.now();
    },
    openWith(d) {
      d = d || {};
      this.mode = d.mode || "rehydrate";
      this.id = d.id || "";
      this.label = d.label || "";
      this.size = d.size || "";
      this.evictAfter = d.evictAfter || "";
      this.opener = d.opener || document.activeElement;
      this.onChoose = d.onChoose || null;
      this.error = "";
      this.saving = false;
      this.choice = rehydrate156Preselect(this.choices, (c) => this.tooFar(c.days));
      this.isOpen = true;
      this.$nextTick(() => {
        const r = this.$root.querySelector("input[name='rh156-keep']:checked") || this.$root.querySelector("input[name='rh156-keep']:not(:disabled)");
        if (r) r.focus();
      });
    },
    close() {
      if (!this.isOpen) return;
      this.isOpen = false;
      rehydrate156Refocus(this.opener, this.mode === "span" ? "" : this.id);
    },
    // The end of the limit a day choice gives.
    endFor(days) {
      const now = this.now();
      return (this.mode === "extend" ? rehydrate156ExtendBase(this.evictAfter, now) : now) + days * rehydrate156Day;
    },
    tooFar(days) {
      return this.mode === "extend" && this.endFor(days) > this.now() + this.maxDays * rehydrate156Day;
    },
    allTooFar() {
      return this.choices.filter((c) => !c.persistent).every((c) => this.tooFar(c.days));
    },
    choiceLabel(value) {
      const c = this.choices.find((x) => x.value === value);
      if (!c) return value;
      if (c.persistent) return "Until removed";
      const std = c.days === 1 || c.days === 7 || c.days === 30;
      return `${rehydrate156Days(c.days)}${c.def && !std ? " (default)" : ""}, until ${rehydrate156Date(this.endFor(c.days), this.now(), false)}`;
    },
    currentLine() {
      const cur = Date.parse(this.evictAfter);
      if (Number.isNaN(cur) || cur <= this.now()) return "Expired; extending counts from now.";
      return `Kept until ${rehydrate156Date(cur, this.now(), true)} UTC.`;
    },
    downloadLine() {
      return `Downloads ${this.size || "the segment"} from ${this.backend}. The archive copy is kept.`;
    },
    // Keeps Tab inside the dialog. The radios are one tab stop, entered
    // at the checked radio (or the first enabled one), so Shift+Tab from
    // any radio leaves the group backwards and wraps to the last button.
    trap(e) {
      const radios = [...this.$refs.dialog.querySelectorAll("input[name='rh156-keep']")].filter((r) => !r.disabled);
      const entry = radios.find((r) => r.checked) || radios[0];
      const els = [...this.$refs.dialog.querySelectorAll("input, button, [href]")].filter(
        (el) => !el.disabled && el.tabIndex >= 0 && (el.name !== "rh156-keep" || el === entry) && rehydrate156Shown(el),
      );
      if (els.length === 0) return;
      const first = els[0];
      const last = els[els.length - 1];
      const active = document.activeElement;
      const atStart = active === first || (first === entry && radios.includes(active));
      if (e.shiftKey && atStart) {
        e.preventDefault();
        last.focus();
      } else if (!e.shiftKey && active === last) {
        e.preventDefault();
        first.focus();
      }
    },
    async submit() {
      if (!this.choice || this.saving) return;
      if (this.mode === "span") {
        const keep = this.choice;
        const done = this.onChoose;
        this.close();
        if (done) done(keep);
        return;
      }
      if (this.mode === "extend") {
        const values = this.choice === "persistent" ? { keep: "persistent" } : { extend: this.choice };
        return this.request("PATCH", `/ui/admin/rehydrated/${encodeURIComponent(this.id)}`, values, "row");
      }
      return this.request("POST", `/ui/admin/segments/${encodeURIComponent(this.id)}/rehydrate`, { keep: this.choice }, "cell");
    },
    // Sends the dialog's request through htmx with the row as its source,
    // so it goes through the same checks and swaps as the other admin
    // buttons. htmx doesn't swap an error answer and its promise resolves
    // either way, so the row's request events say whether it failed; the
    // dialog stays open with the answer's text.
    async request(verb, url, values, into) {
      const row = document.getElementById("segment-" + this.id);
      if (!row) {
        this.error = "This segment is no longer on the page. Reload and try again.";
        return;
      }
      this.saving = true;
      this.error = "";
      let failed = "";
      const onError = (e) => {
        const x = e.detail.xhr;
        failed = x && x.status ? (x.responseText || "").trim() || `Request failed (${x.status})` : "Couldn't reach the server. Try again.";
      };
      const onAfter = (e) => {
        if (!e.detail.successful && !failed) onError(e);
      };
      row.addEventListener("htmx:responseError", onError);
      row.addEventListener("htmx:afterRequest", onAfter);
      try {
        await htmx.ajax(verb, url, {
          source: row,
          target: into === "row" ? row : row.querySelector("td.actions"),
          swap: into === "row" ? "outerHTML" : "innerHTML",
          values,
        });
      } catch (e) {
        failed = failed || (e && e.message) || "Request failed.";
      } finally {
        row.removeEventListener("htmx:responseError", onError);
        row.removeEventListener("htmx:afterRequest", onAfter);
        this.saving = false;
      }
      if (failed) {
        this.error = failed;
        return;
      }
      this.close();
    },
  }));
});
