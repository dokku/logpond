// #78 Display menu in the top bar: row density, saved per browser.
//
// The density is a class on <html>, density-compact (the default, the
// spacing Logpond has always had) or density-comfortable, which swaps
// the spacing custom properties in css/78-density.css. The class is set
// as soon as the bundle runs, before Alpine starts, so a page that loads
// with "comfortable" saved does not first lay out compact rows.

const DENSITY78_KEY = "logpond.density";
const DENSITY78_MODES = ["compact", "comfortable"];

// The stored density, or "compact" when none (or an unknown one) is set.
function density78Get() {
  const v = localStorage.getItem(DENSITY78_KEY);
  return DENSITY78_MODES.includes(v) ? v : "compact";
}

// Sets the root class for `mode` on `root` (<html> by default).
function density78Apply(mode, root) {
  const el = root || document.documentElement;
  for (const m of DENSITY78_MODES) el.classList.toggle(`density-${m}`, m === mode);
}

// Stores `mode`, applies it and returns the mode that was applied.
function density78Set(mode) {
  const m = DENSITY78_MODES.includes(mode) ? mode : "compact";
  localStorage.setItem(DENSITY78_KEY, m);
  density78Apply(m);
  return m;
}

density78Apply(density78Get());

document.addEventListener("alpine:init", () => {
  // The Display button and its panel. The panel is a disclosure, not an
  // ARIA menu, because it holds form controls: Tab moves through the
  // radios, arrow keys pick one, Escape closes and returns focus to the
  // button.
  Alpine.data("density78Menu", () => ({
    open: false,
    density: density78Get(),
    toggle() {
      if (this.open) this.close(true);
      else this.show();
    },
    show() {
      this.open = true;
      this.$nextTick(() => {
        const checked = this.$refs.panel && this.$refs.panel.querySelector("input:checked");
        if (checked) checked.focus();
      });
    },
    close(focusButton) {
      if (!this.open) return;
      this.open = false;
      if (focusButton && this.$refs.button) this.$refs.button.focus();
    },
    setDensity(mode) {
      this.density = density78Set(mode);
    },
    onKeydown(e) {
      if (e.key === "Escape" && this.open) {
        e.preventDefault();
        e.stopPropagation();
        this.close(true);
      }
    },
    // Tabbing out of the control closes the panel.
    onFocusOut(e) {
      if (this.open && e.relatedTarget && !this.$el.contains(e.relatedTarget)) this.close(false);
    },
  }));
});
