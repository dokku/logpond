// Spike #76: 04-tail.js with its own WebSocket instead of the htmx-ws
// extension, to size the swap. Replaces both static/js/04-tail.js and
// vendor/htmx-ws.js; tail.html would drop hx-ext, ws-connect and ws-send.
// Not wired into the page.

document.addEventListener("alpine:init", () => {
  Alpine.data("tailView", () => {
    // Kept outside Alpine's reactive state so it is not wrapped in a Proxy.
    let ws = null;
    let retry = 0;
    let closed = false;

    return {
      running: false,
      paused: false,
      status: "idle",
      dropped: 0,
      filter: "",
      connected: false,
      init() {
        this.$el.addEventListener("tail-filter-change", (e) => {
          this.filter = e.target && "value" in e.target ? e.target.value : String(e.detail || "");
        });
        this.connect();
      },
      destroy() {
        closed = true;
        if (ws) ws.close();
      },
      // Opens the socket and reconnects with capped exponential backoff on
      // an abnormal close, like htmx-ws does.
      connect() {
        const url = (location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ui/query/stream";
        ws = new WebSocket(url);
        ws.onopen = () => {
          retry = 0;
          this.connected = true;
          if (this.running) this.subscribe();
        };
        ws.onclose = (e) => {
          this.connected = false;
          if (this.running) this.status = "error";
          if (!closed && e.code !== 1000) setTimeout(() => this.connect(), Math.min(1000 * 2 ** retry++, 30000));
        };
        ws.onmessage = (e) => {
          // The server has no unsubscribe frame: while stopped, drop frames.
          if (!this.running || typeof e.data !== "string") return;
          this.insert(e.data);
        };
      },
      // Each frame is a fragment wrapped in <div hx-swap-oob="afterbegin:
      // #tail-events">; only that one swap style is sent.
      insert(html) {
        const t = document.createElement("template");
        t.innerHTML = html;
        const list = this.$refs.events;
        for (const wrap of [...t.content.children]) {
          const nodes = [...wrap.childNodes];
          list.prepend(...nodes);
          nodes.forEach((n) => n.nodeType === 1 && renderLocalTimes(n));
        }
      },
      canStart() {
        return this.filter.trim().length > 0;
      },
      subscribe() {
        if (!ws || ws.readyState !== 1) return;
        ws.send(JSON.stringify({ q: this.filter.trim() }));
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
        if (el) el.querySelectorAll(".tail-row").forEach((n) => n.remove());
      },
    };
  });
});
