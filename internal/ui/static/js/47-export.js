// Export menu in the results header (#47, PRD §7.12.6). The menu items
// are plain download links built by the server for the search that
// produced the results; this file only opens, closes and moves focus
// through the menu.

document.addEventListener("alpine:init", () => {
  Alpine.data("export47Menu", () => ({
    open: false,
    toggle() {
      this.open ? this.close(true) : this.show(0);
    },
    // Opens the menu and focuses item `index` (-1 for the last one).
    show(index) {
      this.open = true;
      this.$nextTick(() => this.focusItem(index));
    },
    close(focusButton) {
      if (!this.open) return;
      this.open = false;
      if (focusButton && this.$refs.button) this.$refs.button.focus();
    },
    focusItem(index) {
      const items = [...this.$refs.menu.querySelectorAll("[role='menuitem']")];
      if (items.length === 0) return;
      items[((index % items.length) + items.length) % items.length].focus();
    },
    onKeydown(e) {
      if (!this.open) {
        if (e.target === this.$refs.button && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
          e.preventDefault();
          this.show(e.key === "ArrowDown" ? 0 : -1);
        }
        return;
      }
      const items = [...this.$refs.menu.querySelectorAll("[role='menuitem']")];
      const current = items.indexOf(document.activeElement);
      const moves = { ArrowDown: current + 1, ArrowUp: current < 0 ? -1 : current - 1, Home: 0, End: -1 };
      if (e.key === "Escape") {
        e.preventDefault();
        e.stopPropagation();
        this.close(true);
      } else if (e.key in moves) {
        e.preventDefault();
        this.focusItem(moves[e.key]);
      } else if (e.key === "Tab") {
        this.close(false);
      }
    },
    // Tabbing or clicking away from the menu closes it.
    onFocusOut(e) {
      if (this.open && e.relatedTarget && !this.$root.contains(e.relatedTarget)) this.close(false);
    },
    // Choosing a format starts the download and closes the menu.
    onItemClick(e) {
      if (e.target.closest && e.target.closest("[role='menuitem']")) this.close(true);
    },
  }));
});
