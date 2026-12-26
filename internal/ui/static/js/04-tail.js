// Live tail view: start, stop and pause over the htmx-ws socket.

document.addEventListener("alpine:init", () => {
  Alpine.data("tailView", () => {
    // The htmx-ws extension owns the WebSocket on #tail-events (ws-connect)
    // and swaps each incoming oob fragment into the list. We only need its
    // socket wrapper to send frames. Kept outside Alpine's reactive state
    // so it is not wrapped in a Proxy.
    let socket = null;
    // Set when the server closed the connection for good: htmx-ws opens a
    // new one only after an abnormal close (#416).
    let closed = false;
    let connects = 0;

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
          closed = false;
          this.connected = true;
          // htmx-ws reconnects on abnormal closes; a new connection has no
          // subscription and is not paused, so re-send both (#142).
          if (this.running) this.subscribe();
        });
        el.addEventListener("htmx:wsClose", (e) => {
          this.connected = false;
          if (this.running) this.status = "error";
          const { code, reason } = (e.detail && e.detail.event) || {};
          // The codes htmx-ws reconnects after.
          if (!code || [1006, 1012, 1013].includes(code)) return;
          closed = true;
          socket = null;
          // No filter, a refused filter, too many clients.
          if (![4001, 4002, 4004].includes(code)) return;
          this.running = false;
          this.paused = false;
          this.status = "error";
          this.showClosed(reason);
        });
        // Stop ends the server's subscription, but frames already on
        // their way are dropped instead of swapped in.
        el.addEventListener("htmx:wsBeforeMessage", (e) => {
          if (!this.running) e.preventDefault();
        });
        // The list keeps the newest rows only (#142).
        el.addEventListener("htmx:wsAfterMessage", () => this.trim());
      },
      // Says why the server closed the connection, as text: the reason can
      // quote the filter.
      showClosed(reason) {
        const banner = document.getElementById("tail-banner");
        const tmpl = document.getElementById("tail-closed");
        if (!banner || !tmpl) return;
        const box = tmpl.content.cloneNode(true);
        box.querySelector(".rh39-msg").textContent = "The live tail was refused: " + (reason || "no reason given");
        banner.replaceChildren(box);
      },
      clearBanner() {
        const banner = document.getElementById("tail-banner");
        if (banner) banner.replaceChildren();
      },
      // Opens a new connection. htmx processes an element again only when
      // its attributes changed; wsOpen then subscribes.
      reconnect() {
        const el = this.$refs.events;
        closed = false;
        connects++;
        el.setAttribute("ws-connect", el.getAttribute("ws-connect").replace(/\?.*/, "") + "?connect=" + connects);
        htmx.process(el);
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
        this.clearBanner();
        // Stop ended the server's subscription, so a new one streams
        // from now, unpaused.
        if (closed) this.reconnect();
        else this.subscribe();
      },
      stop() {
        this.running = false;
        this.paused = false;
        this.status = "idle";
        // Ends the server's subscription, so it neither matches nor sends
        // anything this tab would throw away (#142).
        this.send({ type: "stop" });
        this.clearBanner();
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
