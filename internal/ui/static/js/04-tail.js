// Live tail view: start, stop and pause over the htmx-ws socket.

document.addEventListener("alpine:init", () => {
  Alpine.data("tailView", () => {
    // The htmx-ws extension owns the WebSocket on #tail-events (ws-connect)
    // and swaps each incoming oob fragment into the list. We only need its
    // socket wrapper to send frames. Kept outside Alpine's reactive state
    // so it is not wrapped in a Proxy.
    let socket = null;

    return {
      running: false,
      paused: false,
      status: "idle",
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
          // subscription and is not paused, so re-send both (#142).
          if (this.running) this.subscribe();
        });
        el.addEventListener("htmx:wsClose", () => {
          this.connected = false;
          if (this.running) this.status = "error";
        });
        // Stop ends the server's subscription, but frames already on
        // their way are dropped instead of swapped in.
        el.addEventListener("htmx:wsBeforeMessage", (e) => {
          if (!this.running) e.preventDefault();
        });
        // The list keeps the newest rows only (#142).
        el.addEventListener("htmx:wsAfterMessage", () => this.trim());
      },
      send(frame) {
        // send() queues the frame until the socket is open.
        if (socket) socket.send(JSON.stringify(frame));
      },
      canStart() {
        return this.filter.trim().length > 0;
      },
      subscribe() {
        if (!socket) return;
        // The WS endpoint expects a JSON subscription frame: {"q": "..."}.
        this.send({ q: this.filter.trim() });
        if (this.paused) {
          this.send({ type: "pause" });
          this.status = "paused";
        } else {
          this.status = this.connected ? "live" : "connecting";
        }
      },
      start() {
        if (!this.canStart()) return;
        this.running = true;
        this.paused = false;
        this.status = "connecting";
        // Stop ended the server's subscription, so a new one streams
        // from now, unpaused.
        this.subscribe();
      },
      stop() {
        this.running = false;
        this.paused = false;
        this.status = "idle";
        // Ends the server's subscription, so it neither matches nor sends
        // anything this tab would throw away (#142).
        this.send({ type: "stop" });
        const banner = document.getElementById("tail-banner");
        if (banner) banner.replaceChildren();
      },
      togglePause() {
        if (this.paused) this.resume();
        else this.pause();
      },
      pause() {
        if (!this.running) return;
        this.paused = true;
        this.status = "paused";
        this.send({ type: "pause" });
      },
      resume() {
        if (!this.running) return;
        this.paused = false;
        this.status = this.connected ? "live" : "connecting";
        this.send({ type: "resume" });
      },
      trim() {
        const list = this.$refs.rows;
        if (!list) return;
        const keep = Number(list.dataset.keep) || 500;
        while (list.children.length > keep) list.lastElementChild.remove();
      },
      clearEvents() {
        const el = this.$refs.events;
        // Keep the placeholder; remove the rows.
        if (el) el.querySelectorAll(".tail-row").forEach((n) => n.remove());
      },
    };
  });
});
