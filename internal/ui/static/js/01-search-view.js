// Search view: facet checkbox clicks rewrite the search bar and
// resubmit, and facet boxes are re-ticked from the query after a swap.

document.addEventListener("alpine:init", () => {
  Alpine.data("searchView", () => ({
    timePreset: "1h",
    customFrom: "",
    customTo: "",
    init() {
      // Start from the range the server rendered from the URL (#43).
      const f = this.$el && this.$el.querySelector("form");
      if (f && f.time_preset) Object.assign(this, { timePreset: f.time_preset.value, customFrom: f.from.value, customTo: f.to.value });
      document.addEventListener("facet-toggle", (e) => this.onFacetToggle(e.detail));
      // Each search re-renders the sidebar with every box unticked; tick
      // the ones whose token is in the query, so a ticked value stays
      // ticked (and can be unticked) after the search it triggered.
      document.addEventListener("htmx:afterSettle", () => {
        const input = document.querySelector("input[name='q']");
        const facets = document.getElementById("facets");
        if (input && facets) syncFacetChecks(facets, input.value);
      });
    },
    onFacetToggle(detail) {
      const input = document.querySelector("input[name='q']");
      if (!input) return;
      const current = input.value.trim();
      const token = composeFacetToken(detail.field, detail.value, detail.valueType);
      let next;
      if (detail.checked) {
        next = current ? current + " " + token : token;
      } else {
        next = stripFacetToken(current, token);
      }
      input.value = next;
      input.dispatchEvent(new Event("input", { bubbles: true }));
      const form = input.closest("form");
      if (form) htmx.trigger(form, "submit");
    },
  }));
});
