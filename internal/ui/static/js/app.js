// Logpond browser-side glue.
//
// Alpine components consumed by the three views. The pattern: each
// component is a small factory returning an Alpine x-data block. HTMX
// handles all server round-trips; this file only manages local state
// (theme, focus, pause, etc.).

document.addEventListener("alpine:init", () => {
  Alpine.data("themeController", () => ({
    theme: localStorage.getItem("logpond.theme") || "auto",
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

  Alpine.data("searchView", () => ({
    timePreset: "1h",
    customFrom: "",
    customTo: "",
    init() {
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

  Alpine.data("adminView", () => ({
    facetModal: false,
    importModal: false,
  }));

  Alpine.data("tailView", () => {
    // The htmx-ws extension owns the WebSocket on #tail-events (ws-connect)
    // and swaps each incoming oob fragment into the list. We only need its
    // socket wrapper to send the subscription frame. Kept outside Alpine's
    // reactive state so it is not wrapped in a Proxy.
    let socket = null;

    return {
      running: false,
      paused: false,
      status: "idle",
      dropped: 0,
      filter: "",
      connected: false,
      init() {
        // The filter input dispatches this on every keystroke; tracking it
        // here keeps the Start button's :disabled binding reactive.
        this.$el.addEventListener("tail-filter-change", (e) => {
          this.filter = e.target && "value" in e.target ? e.target.value : String(e.detail || "");
        });

        const el = this.$refs.events;
        el.addEventListener("htmx:wsOpen", (e) => {
          socket = e.detail.socketWrapper;
          this.connected = true;
          // htmx-ws reconnects on abnormal closes; a new connection has no
          // subscription, so re-send it if a tail is running.
          if (this.running) this.subscribe();
        });
        el.addEventListener("htmx:wsClose", () => {
          this.connected = false;
          if (this.running) this.status = "error";
        });
        // The server has no unsubscribe frame: while stopped, drop frames
        // instead of swapping them in.
        el.addEventListener("htmx:wsBeforeMessage", (e) => {
          if (!this.running) e.preventDefault();
        });
      },
      canStart() {
        return this.filter.trim().length > 0;
      },
      subscribe() {
        if (!socket) return;
        // The WS endpoint expects a JSON subscription frame: {"q": "..."}.
        // send() queues the frame until the socket is open.
        socket.send(JSON.stringify({ q: this.filter.trim() }));
        this.status = this.connected ? "live" : "connecting";
      },
      start() {
        if (!this.canStart()) return;
        this.running = true;
        this.status = "connecting";
        this.subscribe();
      },
      stop() {
        this.running = false;
        this.status = "idle";
      },
      togglePause() {
        this.paused = !this.paused;
      },
      clearEvents() {
        const el = this.$refs.events;
        if (el) {
          // Keep the placeholder; remove appended rows.
          el.querySelectorAll(".tail-row").forEach((n) => n.remove());
        }
      },
    };
  });
});

// Mirrors the query lexer: a bare value may only hold these characters
// (`*` and `?` are left out because bare they act as wildcards).
const BARE_VALUE = /^[A-Za-z0-9_.\-\/+]+$/;
// Bare tokens the parser coerces to numbers (strconv.ParseInt/ParseFloat).
const NUMERIC_VALUE = /^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$|^[+-]?(inf|infinity|nan)$/i;
const KEYWORD_VALUE = /^(AND|OR|NOT|TO)$/;

function composeFacetToken(field, value, valueType) {
  // A number facet filters on the bare value. Anything else is quoted
  // unless it is a plain token that the parser would read back as the
  // same string, so a string "42" becomes `@user.id:"42"`.
  const bare =
    BARE_VALUE.test(value) &&
    !KEYWORD_VALUE.test(value) &&
    (valueType === "number" || !NUMERIC_VALUE.test(value));
  if (bare) {
    return field + ":" + value;
  }
  return field + ':"' + value.replace(/\\/g, "\\\\").replace(/"/g, '\\"') + '"';
}

// Index of `token` in `query` as a whole term: bounded by the start or
// end of the query, whitespace or a parenthesis, so `level:error` is not
// found inside `level:errors`. -1 when absent.
function findFacetToken(query, token) {
  const boundary = /[\s()]/;
  for (let idx = query.indexOf(token); idx !== -1; idx = query.indexOf(token, idx + 1)) {
    const before = idx === 0 ? "" : query[idx - 1];
    const after = query[idx + token.length] || "";
    if ((before === "" || boundary.test(before)) && (after === "" || boundary.test(after))) {
      return idx;
    }
  }
  return -1;
}

function stripFacetToken(query, token) {
  const idx = findFacetToken(query, token);
  if (idx === -1) return query;
  let next = query.slice(0, idx) + query.slice(idx + token.length);
  next = next.replace(/\s{2,}/g, " ").trim();
  return next;
}

// Ticks each facet checkbox under `root` whose token is in `query`, and
// unticks the rest.
function syncFacetChecks(root, query) {
  root.querySelectorAll("input[type=checkbox][data-field]").forEach((box) => {
    const token = composeFacetToken(box.dataset.field, box.dataset.value, box.dataset.valueType);
    box.checked = findFacetToken(query, token) !== -1;
  });
}

// Render data-ts attributes into local-time on the user's clock. The
// timestamp ISO sits in the DOM; this helper rewrites the visible text
// after the page parses. Re-runs on htmx:afterSwap so newly-inserted
// rows pick up the same treatment.
function renderLocalTimes(root) {
  (root || document).querySelectorAll("time[data-ts]").forEach((el) => {
    const iso = el.getAttribute("data-ts");
    if (!iso) return;
    const d = new Date(iso);
    if (isNaN(d.getTime())) return;
    const hh = String(d.getHours()).padStart(2, "0");
    const mm = String(d.getMinutes()).padStart(2, "0");
    const ss = String(d.getSeconds()).padStart(2, "0");
    const ms = String(d.getMilliseconds()).padStart(3, "0");
    el.textContent = `${hh}:${mm}:${ss}.${ms}`;
    if (!el.title) el.title = iso + " (UTC)";
  });
}

document.addEventListener("DOMContentLoaded", () => renderLocalTimes(document));
document.body && document.body.addEventListener("htmx:afterSwap", (e) => renderLocalTimes(e.target));
