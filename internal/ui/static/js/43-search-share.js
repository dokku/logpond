// Shareable search links and the search to live tail handoff (#43).
//
// share43Menu drives the "More" menu next to Search: "Copy link to this
// search" copies the address bar, which every search keeps current, and
// "Tail this query" opens the live tail with the search bar's query. On
// /tail, a `q` parameter fills the filter and starts the tail.

document.addEventListener("alpine:init", () => {
  Alpine.data("share43Menu", () => ({
    open: false,
    status: "",
    tailHref: "/tail",
    toggle() {
      this.open ? this.close(true) : this.show(0);
    },
    // Opens the menu and focuses item `index` (-1 for the last one).
    show(index) {
      const input = document.querySelector("form input[name='q']");
      this.tailHref = share43TailHref(input ? input.value : "");
      this.open = true;
      this.$nextTick(() => this.focusItem(index));
    },
    close(focusButton) {
      if (!this.open) return;
      this.open = false;
      if (focusButton && this.$refs.button) this.$refs.button.focus();
    },
    items() {
      return [...this.$refs.menu.querySelectorAll("[role='menuitem']")];
    },
    focusItem(index) {
      const items = this.items();
      if (items.length === 0) return;
      const i = ((index % items.length) + items.length) % items.length;
      items[i].focus();
    },
    onKeydown(e) {
      if (!this.open) {
        if (e.target === this.$refs.button && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
          e.preventDefault();
          this.show(e.key === "ArrowDown" ? 0 : -1);
        }
        return;
      }
      const current = this.items().indexOf(document.activeElement);
      switch (e.key) {
        case "Escape":
          e.preventDefault();
          e.stopPropagation();
          this.close(true);
          break;
        case "ArrowDown":
          e.preventDefault();
          this.focusItem(current + 1);
          break;
        case "ArrowUp":
          e.preventDefault();
          this.focusItem(current < 0 ? -1 : current - 1);
          break;
        case "Home":
          e.preventDefault();
          this.focusItem(0);
          break;
        case "End":
          e.preventDefault();
          this.focusItem(-1);
          break;
        case "Tab":
          this.close(false);
          break;
      }
    },
    // Tabbing or clicking away from the menu closes it.
    onFocusOut(e) {
      if (this.open && e.relatedTarget && !this.$root.contains(e.relatedTarget)) this.close(false);
    },
    // Any item closes the menu once activated, including items other
    // features add through the search-more-menu slot.
    onItemClick(e) {
      if (e.target.closest && e.target.closest("[role='menuitem']")) this.close(true);
    },
    async copyLink() {
      const ok = await share43Copy(window.location.href);
      this.status = ok ? "Link copied" : "Copy failed - copy the address bar instead";
      clearTimeout(this._statusTimer);
      this._statusTimer = setTimeout(() => (this.status = ""), 2500);
    },
  }));
});

// The live tail URL for a search bar query.
function share43TailHref(q) {
  q = (q || "").trim();
  return q ? "/tail?q=" + encodeURIComponent(q) : "/tail";
}

// Copies `text`, falling back to a hidden textarea where the async
// clipboard API is missing, such as plain http on a non-localhost host.
async function share43Copy(text) {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch (_) {
    // Fall through to the textarea copy.
  }
  const area = document.createElement("textarea");
  area.value = text;
  area.setAttribute("readonly", "");
  area.style.position = "fixed";
  area.style.opacity = "0";
  document.body.appendChild(area);
  area.select();
  let ok = false;
  try {
    ok = document.execCommand("copy");
  } catch (_) {
    ok = false;
  }
  area.remove();
  return ok;
}

// On /tail?q=..., fills the filter before the search bar reads it, then
// starts the tail once Alpine has set the view up.
function share43TailQuery(loc) {
  if (loc.pathname !== "/tail") return "";
  return (new URLSearchParams(loc.search).get("q") || "").trim();
}

document.addEventListener("alpine:init", () => {
  const q = share43TailQuery(window.location);
  const input = q && document.querySelector(".tail input[name='q']");
  if (input) input.value = q;
});

document.addEventListener("alpine:initialized", () => {
  const el = share43TailQuery(window.location) && document.querySelector(".tail");
  if (el) share43StartTail(Alpine.$data(el), el);
});

// Starts the live tail `view` with the filter its search bar holds.
function share43StartTail(view, root) {
  const input = root.querySelector("input[name='q']");
  if (!view || !input || !input.value.trim()) return;
  view.filter = input.value;
  view.start();
}
