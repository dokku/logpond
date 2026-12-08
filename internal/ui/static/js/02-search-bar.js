// Search bar shared by the search view and the live tail: clear
// button, suggestion keyboard navigation and suggestion insertion.

document.addEventListener("alpine:init", () => {
  Alpine.data("searchBar", () => ({
    q: "",
    focused: false,
    activeIndex: 0,
    init() {
      this.q = this.$refs.input ? this.$refs.input.value : "";
    },
    cursorPos() {
      return this.$refs.input ? this.$refs.input.selectionStart : 0;
    },
    clear() {
      this.q = "";
      if (this.$refs.input) {
        this.$refs.input.value = "";
        this.$refs.input.dispatchEvent(new Event("input", { bubbles: true }));
        this.$refs.input.focus();
      }
    },
    onKeydown(e) {
      if (e.key === "Escape") {
        this.focused = false;
        return;
      }
      // Each search bar (search view, live tail) owns its own dropdown.
      const list = this.$root.querySelector(".suggestions .suggestion-list");
      if (!list) return;
      const items = list.querySelectorAll(".suggestion");
      switch (e.key) {
        case "ArrowDown":
          e.preventDefault();
          this.activeIndex = Math.min(this.activeIndex + 1, items.length - 1);
          break;
        case "ArrowUp":
          e.preventDefault();
          this.activeIndex = Math.max(this.activeIndex - 1, 0);
          break;
        case "Enter":
        case "Tab":
          if (items.length > 0 && this.focused) {
            e.preventDefault();
            const sel = items[this.activeIndex];
            if (sel) this.applySuggestion(sel);
          }
          break;
      }
    },
    applySuggestion(el) {
      const text = el.getAttribute("data-text");
      const kind = el.getAttribute("data-kind");
      const input = this.$refs.input;
      if (!input || !text) return;
      const before = input.value.slice(0, input.selectionStart);
      const after = input.value.slice(input.selectionStart);
      // Replace the partial token at the cursor with the suggestion.
      const partial = before.match(/[A-Za-z0-9_.\-@]*$/)[0];
      const head = before.slice(0, before.length - partial.length);
      const suffix = kind === "field" || kind === "core" || kind === "custom" ? ":" : " ";
      input.value = head + text + suffix + after;
      const newPos = (head + text + suffix).length;
      input.setSelectionRange(newPos, newPos);
      this.q = input.value;
      // Let listeners such as the live tail's filter tracking see the change.
      input.dispatchEvent(new Event("input", { bubbles: true }));
      this.focused = false;
      input.focus();
    },
    select(text, kind) {
      const items = this.$root.querySelectorAll(".suggestions .suggestion");
      for (const el of items) {
        if (el.getAttribute("data-text") === text) {
          this.applySuggestion(el);
          return;
        }
      }
    },
  }));
});
