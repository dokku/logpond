// Theme toggle: cycles auto / light / dark and persists the choice.
//
// The server concatenates every js/*.js file in name order into
// /static/js/app.js (see internal/ui/static.go and
// docs/internals/ui-layout.md). Each file registers its Alpine
// components from its own alpine:init listener. HTMX handles all server
// round-trips; these files only manage local state.

document.addEventListener("alpine:init", () => {
  Alpine.data("themeController", () => ({
    theme: localStorage.getItem("logpond.theme") || "auto",
    // Timestamp mode, "local" or "utc" (see 06-timestamps.js).
    tz: timestampMode(),
    setTz(mode) {
      this.tz = mode === "utc" ? "utc" : "local";
      localStorage.setItem("logpond.tz", this.tz);
      renderLocalTimes(document);
    },
    apply() {
      this._sync();
      this.$el.addEventListener("theme-cycle", () => this.cycle());
    },
    cycle() {
      const order = ["auto", "light", "dark"];
      const i = order.indexOf(this.theme);
      this.theme = order[(i + 1) % order.length];
      localStorage.setItem("logpond.theme", this.theme);
      this._sync();
    },
    _sync() {
      if (this.theme === "auto") {
        this.$el.removeAttribute("data-theme");
      } else {
        this.$el.setAttribute("data-theme", this.theme);
      }
    },
  }));
});
