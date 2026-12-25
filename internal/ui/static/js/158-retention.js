// #158: the Retention policy section on the Admin Overview tab. One
// row of the settings table is edited at a time; Review swaps in what
// the change does at the next pass, and a save that archives or
// deletes asks first. The checks here mirror the server's, which
// decides.

const retention158Units = {
  max_age: { h: 1, d: 24 },
  max_size: { MB: 1, GB: 1024 },
};

const retention158Text = {
  max_age: {
    grammar: "Max age must be a whole number of hours or days, such as 12h or 30d.",
    floor: "Max age must be at least 1 hour. To keep data until the disk size limit, choose No limit.",
    cap: "Max age must be at most 3650 days.",
  },
  max_size: {
    grammar: "Max disk size must be a whole number of MB or GB, such as 500MB or 20GB.",
    floor: "Max disk size must be at least 100MB.",
    cap: "Max disk size must be at most 999999GB.",
  },
};

// "29" and "d" make "29d", the value the API takes.
function retention158Value(number, unit) {
  return String(number == null ? "" : number).trim() + (unit || "");
}

// "29d" splits into { number: "29", unit: "d" }.
function retention158Split(value) {
  const m = /^([0-9]*)(.*)$/.exec(value || "");
  return { number: m[1], unit: m[2] };
}

// The error for a max_age or max_size the editor holds, or "".
function retention158Check(field, number, unit, noLimit) {
  const text = retention158Text[field];
  const units = retention158Units[field];
  if (!text || noLimit) return "";
  const n = String(number == null ? "" : number).trim();
  if (n === "") return "Enter a number, or choose No limit.";
  if (!(unit in units)) return text.grammar;
  if (/^0+$/.test(n)) return n === "0" ? text.floor : text.grammar;
  if (!/^[1-9][0-9]*$/.test(n)) return text.grammar;
  if (n.length > 6) return text.cap;
  const amount = Number(n) * units[unit];
  if (field === "max_age" && amount > 87600) return text.cap;
  if (field === "max_size" && amount < 100) return text.floor;
  return "";
}

// After a swap of the section, focus goes where the server says: the
// review's heading, the saved or refused line, or a row's Edit.
function retention158Focus(target) {
  const root = target && target.querySelector("[data-r158-focus]");
  if (!root) return false;
  const want = root.getAttribute("data-r158-focus");
  let el = null;
  if (want === "review") el = root.querySelector("#r158-review-heading");
  else if (want === "message") el = root.querySelector("[data-r158-message]");
  else if (want.startsWith("edit:")) {
    const row = [...root.querySelectorAll("[data-r158-row]")].find((r) => r.getAttribute("data-r158-row") === want.slice(5));
    el = row && row.querySelector("[data-r158-edit]");
  }
  if (!el) return false;
  el.focus();
  return true;
}

document.addEventListener("htmx:afterSwap", (e) => {
  const target = e.detail && e.detail.target;
  if (!target || target.id !== "retention-policy") return;
  retention158Focus(target);
});

document.addEventListener("alpine:init", () => {
  Alpine.data("retentionPolicy158", () => ({
    // The field whose row is open, or "".
    open: "",
    // A review is open: every Edit is off.
    locked: false,
    errors: {},
    // The confirm block is open, and its checkbox.
    confirming: false,
    ack: false,
    init() {
      this.locked = this.$el.getAttribute("data-r158-locked") === "true";
    },
    row(field) {
      return [...this.$root.querySelectorAll("[data-r158-row]")].find((r) => r.getAttribute("data-r158-row") === field);
    },
    edit(field) {
      if (this.locked || this.open) return;
      this.clearError();
      this.open = field;
      this.check(field);
      this.$nextTick(() => {
        const row = this.row(field);
        const first = row && row.querySelector(".r158-editor input:not(:disabled)");
        if (first) first.focus();
      });
    },
    // Cancel and Escape: the row's inputs go back to what the page
    // rendered, and focus returns to its Edit.
    cancel() {
      const field = this.open;
      if (!field) return;
      const row = this.row(field);
      if (row) {
        row.querySelectorAll(".r158-editor input, .r158-editor select").forEach((el) => {
          if (el.type === "checkbox") el.checked = el.defaultChecked;
          else if (el.tagName === "SELECT") [...el.options].forEach((o) => (o.selected = o.defaultSelected));
          else el.value = el.defaultValue;
        });
      }
      this.errors = {};
      this.clearError();
      this.open = "";
      this.$nextTick(() => {
        const btn = row && row.querySelector("[data-r158-edit]");
        if (btn) btn.focus();
      });
    },
    escape() {
      if (this.confirming) {
        this.confirming = false;
        this.ack = false;
        return;
      }
      this.cancel();
    },
    // Reads the row's inputs: No limit turns the number and unit off,
    // and a value the server would refuse shows its sentence.
    check(field) {
      const row = this.row(field);
      const num = row && row.querySelector("[data-r158-number]");
      if (!num) return;
      const unit = row.querySelector("[data-r158-unit]");
      const none = row.querySelector("[data-r158-no-limit-box]");
      num.disabled = unit.disabled = none.checked;
      this.errors = { ...this.errors, [field]: retention158Check(field, num.value, unit.value, none.checked) };
    },
    // Enter in the number input reviews, as the button does.
    review(field) {
      this.check(field);
      if (this.errors[field]) return;
      const btn = this.row(field).querySelector("[data-r158-review]");
      if (btn) btn.click();
    },
    confirm() {
      this.confirming = true;
      this.$nextTick(() => {
        const title = this.$root.querySelector("#r158-confirm-title");
        if (title) title.focus();
      });
    },
    runNow() {
      const btn = this.$root.querySelector("[data-r158-run]");
      if (btn) btn.click();
    },
    clearError() {
      const box = this.$root.querySelector("[data-auth-error]");
      if (box) box.hidden = true;
    },
  }));
});
