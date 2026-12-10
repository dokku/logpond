// #155: the Admin Facets table. A save from a row's edit form
// (facet-edit-<name>) swaps the whole table; put focus back on that
// row's Edit or Edit cap button. Add and Delete swaps are left alone.

function facetCaps155RestoreFocus(table, elt) {
  const id = (elt && elt.id) || "";
  if (!table || !id.startsWith("facet-edit-")) return false;
  const name = id.slice("facet-edit-".length);
  const tr = [...table.querySelectorAll("tr[data-facet-name]")].find((r) => r.dataset.facetName === name);
  if (!tr) return false;
  const btn = [...tr.querySelectorAll("button")].find((b) => /^Edit( cap)?$/.test(b.textContent.trim()));
  if (!btn) return false;
  btn.focus();
  return true;
}

document.addEventListener("htmx:afterSwap", (e) => {
  const target = e.detail && e.detail.target;
  if (!target || target.id !== "facet-table") return;
  facetCaps155RestoreFocus(target, e.detail.requestConfig && e.detail.requestConfig.elt);
});

// One Facets table row: Edit opens the editor, Cancel and Escape close
// it and return focus to Edit; both clear the row's error line.
document.addEventListener("alpine:init", () => {
  Alpine.data("facetRow155", () => ({
    edit: false,
    open() {
      this.clearError();
      this.edit = true;
    },
    cancel() {
      this.clearError();
      this.edit = false;
      this.$nextTick(() => this.$refs.editBtn && this.$refs.editBtn.focus());
    },
    clearError() {
      const box = this.$root.querySelector("[data-auth-error]");
      if (box) box.hidden = true;
    },
  }));
});
