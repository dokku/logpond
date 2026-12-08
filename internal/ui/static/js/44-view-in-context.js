// View in context (PRD §7.12.2). "View in context" on an expanded row
// opens a drawer with the events around that one from the same service
// and host (GET /ui/context). "Open in results" shows that list in the
// results area under a banner; "Back to results" brings the search
// results back without re-running the search.

// Hides every element child of `results` and adds `inline` after them.
// Returns the hidden elements so vicRestoreResults can show them again.
// The results stay in the page, expanded rows and scroll included,
// rather than being re-fetched.
function vicSwapResults(results, inline) {
  const hidden = [];
  for (const el of Array.from(results.children)) {
    if (el.hidden) continue;
    el.hidden = true;
    hidden.push(el);
  }
  results.appendChild(inline);
  return hidden;
}

// Undoes vicSwapResults: removes `inline` and shows `hidden` again.
function vicRestoreResults(inline, hidden) {
  if (inline) inline.remove();
  for (const el of hidden) el.hidden = false;
}

// The drawer title the context fragment carries, or a plain fallback.
function vicTitle(root) {
  const el = root && root.querySelector("[data-vic-title]");
  return (el && el.getAttribute("data-vic-title")) || "Context";
}

document.addEventListener("alpine:init", () => {
  Alpine.data("viewContext", () => ({
    open: false,
    loading: false,
    title: "Context",
    url: "",
    // Plain fields, not reactive state: DOM nodes stay out of Alpine's
    // proxies.
    init() {
      this._trigger = null;
      this._backTo = null;
      this._inline = null;
      this._hidden = [];
      document.addEventListener("click", (e) => this.onClick(e));
      // A new search (or Load more) replaces #results, and with it the
      // hidden results and the context list.
      document.addEventListener("htmx:beforeSwap", (e) => {
        const target = e.detail && e.detail.target;
        if (target && target.id === "results") {
          this._inline = null;
          this._hidden = [];
          this._backTo = null;
        }
      });
    },
    onClick(e) {
      const target = e.target instanceof Element ? e.target : null;
      if (!target) return;
      const opener = target.closest("[data-vic-url]");
      if (opener) {
        this.show(opener.getAttribute("data-vic-url"), opener);
        return;
      }
      const more = target.closest("[data-vic-more]");
      if (more) {
        const container = more.closest(".vic-body, .vic-inline");
        if (container) this.load(more.getAttribute("data-vic-more"), container);
        return;
      }
      if (target.closest("[data-vic-back]")) this.backToResults();
    },
    body() {
      return document.getElementById("vic-body");
    },
    // Opens the drawer on `url`, moving focus into it. `trigger` gets
    // focus back when the drawer closes.
    show(url, trigger) {
      // Re-centring from a row inside the drawer keeps the first trigger.
      if (!trigger || !this.$el.contains(trigger)) this._trigger = trigger || null;
      this.open = true;
      this.title = "Context";
      const body = this.body();
      body.innerHTML = '<p class="placeholder muted">Loading…</p>';
      this.$nextTick(() => this.$el.focus());
      return this.load(url, body);
    },
    // Fetches `url` into `container` (the drawer body or the inline list).
    load(url, container) {
      this.url = url;
      this.loading = true;
      return htmx.ajax("GET", url, { target: container, swap: "innerHTML" }).then(
        () => {
          this.loading = false;
          if (container === this.body()) this.title = vicTitle(container);
        },
        () => {
          this.loading = false;
        },
      );
    },
    close() {
      if (!this.open) return;
      this.open = false;
      this.body().innerHTML = "";
      const trigger = this._trigger;
      this._trigger = null;
      if (trigger && trigger.isConnected && !trigger.closest("[hidden]")) trigger.focus();
    },
    // Shows the drawer's list in the results area under the banner, and
    // closes the drawer. The search results are hidden, not discarded.
    openInResults() {
      const results = document.getElementById("results");
      if (!results || !this.url) return Promise.resolve();
      const url = this.url;
      if (this._inline) {
        vicRestoreResults(this._inline, []);
        this._inline = null;
      }
      const inline = document.createElement("div");
      inline.className = "vic-inline";
      if (!this._hidden.length) {
        this._hidden = vicSwapResults(results, inline);
        this._backTo = this._trigger;
      } else {
        results.appendChild(inline);
      }
      this._inline = inline;
      this.open = false;
      this.body().innerHTML = "";
      this._trigger = null;
      return this.load(url, inline).then(() => {
        const back = inline.querySelector("[data-vic-back]");
        if (back) back.focus();
      });
    },
    // Removes the context list and shows the search results again.
    backToResults() {
      vicRestoreResults(this._inline, this._hidden);
      this._inline = null;
      this._hidden = [];
      const trigger = this._backTo;
      this._backTo = null;
      if (trigger && trigger.isConnected && !trigger.closest("[hidden]")) trigger.focus();
    },
  }));
});
