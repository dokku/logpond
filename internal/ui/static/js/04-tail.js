// Live tail view: start, stop and pause over the htmx-ws socket.

document.addEventListener("alpine:init", () => {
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
