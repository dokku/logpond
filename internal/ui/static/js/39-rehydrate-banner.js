// #39 Rehydrate banner: when a search reaches archived time, the
// banner above the results starts a rehydrate through the JSON API
// (POST /api/rehydrate, PRD §13.10), polls the job (GET /api/jobs/:id,
// §13.23) and then offers to run the search again.

// The message of a failed job or an API error envelope.
function rehydrate39Error(body) {
  const e = body && body.error;
  if (!e) return "";
  return typeof e === "string" ? e : e.message || e.code || JSON.stringify(e);
}

// The POST /api/rehydrate body for a span and the dialog's choice
// (#156): a number of days, "persistent", or empty for the default.
function rehydrate39Body(from, to, keep) {
  const body = { time_range: { from, to } };
  if (keep === "persistent") body.persistent = true;
  else if (keep) body.ttl_days = +keep;
  return body;
}

document.addEventListener("alpine:init", () => {
  Alpine.data("rehydrate39", () => ({
    state: "offer",
    from: "",
    to: "",
    jobId: "",
    done: 0,
    total: 0,
    error: "",
    busy: false,
    timer: 0,
    keep: "",
    init() {
      const d = this.$el.dataset;
      Object.assign(this, { state: d.state, from: d.from, to: d.to, jobId: d.job, done: +d.done || 0, total: +d.total || 0 });
      if (this.state === "running" && this.jobId) this.poll();
    },
    destroy() {
      clearTimeout(this.timer);
    },
    percent() {
      return this.total > 0 ? Math.min(100, Math.round((this.done * 100) / this.total)) : 0;
    },
    // #156: the button opens the rehydrate dialog for the span; the
    // choice is kept so Retry sends it again. Without the dialog (no
    // admin copy on the page) it starts with the default.
    choose(e) {
      if (!document.querySelector(".rh156-overlay")) return this.start();
      // $root: inside the button's handler, $el is the button.
      const d = this.$root.dataset;
      window.dispatchEvent(
        new CustomEvent("rehydrate156-open", {
          detail: {
            mode: "span",
            label: d.span || "",
            size: d.size || "",
            opener: e && e.currentTarget,
            onChoose: (keep) => {
              this.keep = keep;
              this.start();
            },
          },
        }),
      );
    },
    async start() {
      this.busy = true;
      try {
        const res = await fetch("/api/rehydrate", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(rehydrate39Body(this.from, this.to, this.keep)),
        });
        const body = await res.json().catch(() => ({}));
        if (res.status === 501) return (this.state = "unsupported");
        if (!res.ok) return this.fail(rehydrate39Error(body) || res.statusText);
        Object.assign(this, { jobId: body.job_id, done: 0, total: body.segment_count || 0, state: "running" });
        this.poll();
      } catch (e) {
        this.fail(e.message);
      } finally {
        this.busy = false;
      }
    },
    async poll() {
      clearTimeout(this.timer);
      try {
        const res = await fetch("/api/jobs/" + encodeURIComponent(this.jobId));
        const job = await res.json();
        if (!res.ok) return this.fail(rehydrate39Error(job) || res.statusText);
        const p = job.progress || {};
        this.done = p.completed || 0;
        this.total = p.total || this.total;
        if (job.state === "completed") return (this.state = "done");
        if (job.state === "failed") {
          const msg = rehydrate39Error(job);
          return msg.includes("rehydrate_unsupported") ? (this.state = "unsupported") : this.fail(msg);
        }
      } catch (e) {
        return this.fail(e.message);
      }
      if (this.$root.isConnected) this.timer = setTimeout(() => this.poll(), 1000);
    },
    fail(msg) {
      this.error = msg || "unknown error";
      this.state = "failed";
    },
    rerun() {
      const form = document.querySelector("form.search-form");
      if (form) htmx.trigger(form, "submit");
    },
  }));
});
