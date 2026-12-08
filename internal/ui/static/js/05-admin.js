// Admin view: modal visibility.

document.addEventListener("alpine:init", () => {
  Alpine.data("adminView", () => ({
    facetModal: false,
    importModal: false,
  }));
});
