// Unit tests for internal/ui/static/js/39-rehydrate-banner.js: starting a
// rehydrate from the banner, following the job, and the unsupported and
// failed outcomes.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const BANNER = `
<form class="search-form"></form>
<section id="b" data-state="offer" data-from="2026-04-01T00:00:01Z" data-to="2026-04-14T23:59:59Z"
  data-job="" data-done="0" data-total="0"></section>`;

// A fetch stub that answers each call with the next [status, body].
function fetchStub(...replies) {
  return vi.fn(async () => {
    const [status, body] = replies.shift();
    return { ok: status >= 200 && status < 300, status, statusText: "x", json: async () => body };
  });
}

// Loads the app with the banner and returns a rehydrate39 instance whose
// timers are recorded instead of run.
function banner(replies, dataset = {}) {
  const app = loadApp(BANNER);
  const el = app.document.getElementById("b");
  Object.assign(el.dataset, dataset);
  app.window.fetch = fetchStub(...replies);
  const timers = [];
  app.window.setTimeout = (fn) => timers.push(fn);
  const c = app.component("rehydrate39", { $el: el, $root: el });
  return { ...app, c, timers };
}

describe("rehydrate39", () => {
  it("registers", () => {
    expect(Object.keys(loadApp().factories)).toContain("rehydrate39");
  });

  it("reads the server-rendered state", () => {
    const { c } = banner([]);
    c.init();
    expect(c.state).toBe("offer");
    expect(c.from).toBe("2026-04-01T00:00:01Z");
    expect(c.to).toBe("2026-04-14T23:59:59Z");
  });

  it("posts the span to /api/rehydrate, then follows the job to done", async () => {
    const { c, window, timers } = banner([
      [202, { job_id: "reh-1", segment_count: 14 }],
      [200, { state: "running", progress: { completed: 4, total: 14 } }],
      [200, { state: "completed", progress: { completed: 14, total: 14 } }],
    ]);
    c.init();
    await c.start();
    const [url, opts] = window.fetch.mock.calls[0];
    expect(url).toBe("/api/rehydrate");
    expect(JSON.parse(opts.body)).toEqual({ time_range: { from: "2026-04-01T00:00:01Z", to: "2026-04-14T23:59:59Z" } });
    await vi.waitFor(() => expect(c.done).toBe(4));
    expect(window.fetch.mock.calls[1][0]).toBe("/api/jobs/reh-1");
    expect(c.state).toBe("running");
    expect(c.percent()).toBe(29);
    expect(timers).toHaveLength(1);
    await timers[0]();
    expect(c.state).toBe("done");
    expect(c.done).toBe(14);
  });

  it("resumes polling a job the server says is running", async () => {
    const { c, window } = banner([[200, { state: "running", progress: { completed: 2, total: 5 } }]], {
      state: "running",
      job: "reh-9",
      done: "1",
      total: "5",
    });
    c.init();
    expect(c.done).toBe(1);
    await vi.waitFor(() => expect(c.done).toBe(2));
    expect(window.fetch.mock.calls[0][0]).toBe("/api/jobs/reh-9");
  });

  it("switches to the unsupported notice on 501 rehydrate_unsupported", async () => {
    const { c } = banner([[501, { error: { code: "rehydrate_unsupported", message: "backend does not support retrieve" } }]]);
    c.init();
    await c.start();
    expect(c.state).toBe("unsupported");
    expect(c.busy).toBe(false);
  });

  it("treats a job that failed as unsupported like the 501", async () => {
    const { c } = banner([
      [202, { job_id: "reh-1", segment_count: 1 }],
      [200, { state: "failed", error: { message: "rehydrate_unsupported" } }],
    ]);
    c.init();
    await c.start();
    await vi.waitFor(() => expect(c.state).toBe("unsupported"));
  });

  it("shows other failures with their message", async () => {
    const { c } = banner([
      [202, { job_id: "reh-1", segment_count: 1 }],
      [200, { state: "failed", error: { message: "segment 1: script retrieve: failed (exit 1)" } }],
    ]);
    c.init();
    await c.start();
    await vi.waitFor(() => expect(c.state).toBe("failed"));
    expect(c.error).toBe("segment 1: script retrieve: failed (exit 1)");
  });

  it("shows an API error from the start request", async () => {
    const { c } = banner([[404, { error: { code: "not_found", message: "no archived segments overlap the requested range" } }]]);
    c.init();
    await c.start();
    expect(c.state).toBe("failed");
    expect(c.error).toBe("no archived segments overlap the requested range");
  });

  // #156: the button opens the rehydrate dialog; the choice goes in the
  // body, and Retry sends it again.
  it("opens the dialog and sends the chosen time limit, again on Retry", async () => {
    const { c, window, document } = banner([
      [500, { error: { code: "internal_error", message: "boom" } }],
      [202, { job_id: "reh-2", segment_count: 1 }],
      [200, { state: "running", progress: { completed: 0, total: 1 } }],
    ]);
    document.body.insertAdjacentHTML("beforeend", `<div class="rh156-overlay"></div>`);
    Object.assign(c.$root.dataset, { span: "Apr 1-14", size: "~2.6 GB" });
    c.init();
    const opened = [];
    window.addEventListener("rehydrate156-open", (e) => opened.push(e.detail));
    // In the button's handler Alpine's $el is the button, not the banner.
    c.$el = document.createElement("button");
    c.choose({ currentTarget: null });
    expect(opened).toHaveLength(1);
    expect(opened[0]).toMatchObject({ mode: "span", label: "Apr 1-14", size: "~2.6 GB" });
    expect(window.fetch).not.toHaveBeenCalled();
    opened[0].onChoose("30");
    await vi.waitFor(() => expect(c.state).toBe("failed"));
    expect(JSON.parse(window.fetch.mock.calls[0][1].body).ttl_days).toBe(30);
    await c.start();
    expect(JSON.parse(window.fetch.mock.calls[1][1].body)).toEqual({
      time_range: { from: "2026-04-01T00:00:01Z", to: "2026-04-14T23:59:59Z" },
      ttl_days: 30,
    });
  });

  it("starts with the default when the page has no dialog", async () => {
    const { c, window } = banner([[202, { job_id: "reh-3", segment_count: 1 }], [200, { state: "running" }]]);
    c.init();
    await c.choose({ currentTarget: null });
    expect(JSON.parse(window.fetch.mock.calls[0][1].body)).toEqual({
      time_range: { from: "2026-04-01T00:00:01Z", to: "2026-04-14T23:59:59Z" },
    });
  });

  it("re-runs the search form", () => {
    const { c, window, document } = banner([]);
    c.rerun();
    expect(window.htmx.trigger).toHaveBeenCalledWith(document.querySelector("form.search-form"), "submit");
  });
});

describe("rehydrate39Body", () => {
  const { window } = loadApp();
  it("adds the dialog's choice", () => {
    const tr = { time_range: { from: "a", to: "b" } };
    expect(window.rehydrate39Body("a", "b", "")).toEqual(tr);
    expect(window.rehydrate39Body("a", "b", "7")).toEqual({ ...tr, ttl_days: 7 });
    expect(window.rehydrate39Body("a", "b", "persistent")).toEqual({ ...tr, persistent: true });
  });
});

describe("rehydrate39Error", () => {
  const { window } = loadApp();
  it("reads API envelopes and job errors", () => {
    expect(window.rehydrate39Error({ error: { code: "x", message: "boom" } })).toBe("boom");
    expect(window.rehydrate39Error({ error: "plain" })).toBe("plain");
    expect(window.rehydrate39Error({ error: null })).toBe("");
    expect(window.rehydrate39Error(undefined)).toBe("");
  });
});
