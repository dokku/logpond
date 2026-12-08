// #80: alerts on saved queries. The helpers and the savedQueryAlert and
// alertsAdmin components live in 80-alerts.js.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

function jsonResponse(status, body) {
  return { status, ok: status >= 200 && status < 300, json: async () => body };
}

const FORM = { enabled: true, comparator: "above", threshold: "50", window: "5m", delivery: "webhook", target: "https://hooks.example.com/x" };

describe("alert helpers", () => {
  it("registers its components", () => {
    const { factories } = loadApp();
    expect(factories.savedQueryAlert).toBeTypeOf("function");
    expect(factories.alertsAdmin).toBeTypeOf("function");
  });

  it("checks a form", () => {
    const { window } = loadApp();
    const err = (patch) => window.alertsFormError({ ...FORM, ...patch });
    expect(err({})).toBe("");
    expect(err({ threshold: "" })).toMatch(/whole number/);
    expect(err({ threshold: "1.5" })).toMatch(/whole number/);
    expect(err({ threshold: "-1" })).toMatch(/whole number/);
    expect(err({ comparator: "below", threshold: "0" })).toMatch(/never below 0/);
    expect(err({ comparator: "below", threshold: "1" })).toBe("");
    expect(err({ target: "" })).toMatch(/webhook URL/);
    expect(err({ target: "ftp://x" })).toMatch(/http:\/\/ or https:\/\//);
    expect(err({ delivery: "script", target: "alert.sh" })).toMatch(/absolute/);
    expect(err({ delivery: "script", target: "/etc/logpond/alert.sh" })).toBe("");
  });

  it("builds the request body", () => {
    const { window } = loadApp();
    expect(window.alertsRequestBody({ ...FORM, threshold: " 50 ", target: " https://h.example.com " }, true)).toEqual({
      enabled: true,
      comparator: "above",
      threshold: 50,
      window: "5m",
      delivery: "webhook",
      target: "https://h.example.com",
    });
    expect(window.alertsRequestBody({ ...FORM, enabled: false }).enabled).toBe(false);
  });

  it("labels rules, states, checks and deliveries", () => {
    const { window } = loadApp();
    expect(window.alertsRuleLabel({ comparator: "above", threshold: 50, window: "5m" })).toBe("> 50 in 5m");
    expect(window.alertsRuleLabel({ comparator: "below", threshold: 1, window: "10m" })).toBe("< 1 in 10m");
    expect(window.alertsStateLabel({ enabled: true, state: "triggered" })).toBe("Triggered");
    expect(window.alertsStateLabel({ enabled: true, state: "ok" })).toBe("OK");
    expect(window.alertsStateLabel({ enabled: false, state: "triggered" })).toBe("Off");
    expect(window.alertsStateLabel({ enabled: true, state: "ok", last_error: "boom" })).toBe("Error");
    expect(window.alertsLastCheckLabel({})).toBe("Never");
    expect(window.alertsLastCheckLabel({ last_checked_at: "2026-12-08T10:00:00Z", last_count: 73, last_count_exact: true })).toMatch(/ · 73$/);
    expect(window.alertsLastCheckLabel({ last_checked_at: "2026-12-08T10:00:00Z", last_count: 10000, last_count_exact: false })).toMatch(/ · ≥ 10000$/);
    expect(window.alertsDeliveryLabel({ delivery: "webhook", target: "https://user:pw@hooks.slack.com/services/T/B/secret" })).toBe("Webhook · hooks.slack.com");
    expect(window.alertsDeliveryLabel({ delivery: "script", target: "/etc/logpond/alert.sh" })).toBe("Script · alert.sh");
    expect(window.alertsIntervalText("1m")).toBe("minute");
    expect(window.alertsIntervalText("30s")).toBe("30s");
  });

  it("links to the search over the alert's window", () => {
    const { window } = loadApp();
    expect(window.alertsSearchLink({ q: "level:error", window: "15m" })).toBe("/?q=level%3Aerror&range=15m&sort=desc");
    const now = Date.parse("2026-12-08T10:00:00Z");
    expect(window.alertsSearchLink({ q: "", window: "5m" }, now)).toBe(
      "/?range=custom&from=2026-12-08T09%3A55%3A00Z&to=2026-12-08T10%3A00%3A00Z&sort=desc",
    );
  });

  it("keeps an unlisted window as an option", () => {
    const { window } = loadApp();
    expect(window.alertsWindowOptions("5m")).not.toContain("2h");
    expect(window.alertsWindowOptions("2h")).toContain("2h");
  });

  it("summarizes test results", () => {
    const { window } = loadApp();
    expect(window.alertsTestSummary({ results: [] })).toMatch(/No enabled alerts/);
    expect(window.alertsTestSummary({ results: [{ ok: true }] })).toBe("Test sent.");
    expect(window.alertsTestSummary({ results: [{ ok: false, error: "webhook returned HTTP 500" }] })).toBe(
      "Test failed: webhook returned HTTP 500",
    );
    expect(
      window.alertsTestSummary({ results: [{ ok: true, name: "a" }, { ok: false, name: "b", error: "timeout" }] }),
    ).toBe("Sent 1 of 2 tests. Failed: b (timeout)");
  });
});

describe("savedQueryAlert in the save dialog", () => {
  function setup(fetchImpl) {
    const app = loadApp(
      '<form><input name="q" value="service:worker level:error"><div class="sq-anchor" id="anchor"><div id="alert"></div></div></form>',
    );
    app.window.fetch = vi.fn(fetchImpl);
    const anchor = app.document.getElementById("anchor");
    const save = app.component("savedQuerySave", {
      timePreset: "1h",
      customFrom: "",
      customTo: "",
      $root: anchor,
      $refs: { button: { focus: vi.fn() }, name: { focus: vi.fn() } },
      $nextTick: (fn) => fn(),
    });
    const alert = app.component("savedQueryAlert", { $el: app.document.getElementById("alert") });
    alert.init();
    return { ...app, save, alert };
  }

  it("leaves the request alone when off", async () => {
    const { window, save } = setup(async () => jsonResponse(201, { id: "sq-1" }));
    save.toggle();
    save.name = "x";
    await save.save();
    expect(JSON.parse(window.fetch.mock.calls[0][1].body).alert).toBeUndefined();
  });

  it("adds the alert to the save request", async () => {
    const { window, save, alert } = setup(async () => jsonResponse(201, { id: "sq-1" }));
    save.toggle();
    save.name = "Worker errors";
    Object.assign(alert.form, FORM);
    await save.save();
    const body = JSON.parse(window.fetch.mock.calls[0][1].body);
    expect(body.alert).toEqual({
      enabled: true,
      comparator: "above",
      threshold: 50,
      window: "5m",
      delivery: "webhook",
      target: "https://hooks.example.com/x",
    });
    expect(body.query.q).toBe("service:worker level:error");
  });

  it("stops the save with the form's error", async () => {
    const { window, save, alert } = setup(async () => jsonResponse(201, {}));
    save.toggle();
    save.name = "x";
    Object.assign(alert.form, { ...FORM, target: "" });
    await save.save();
    expect(window.fetch).not.toHaveBeenCalled();
    expect(save.error).toMatch(/webhook URL/);
    expect(save.open).toBe(true);
  });

  it("sends a test with the unsaved rule", async () => {
    const { window, alert } = setup(async () => jsonResponse(200, { results: [{ ok: true }], sent: 1, failed: 0 }));
    alert.name = "Worker errors";
    Object.assign(alert.form, FORM);
    await alert.sendTest();
    const [url, opts] = window.fetch.mock.calls[0];
    expect(url).toBe("/api/alerts/test");
    expect(JSON.parse(opts.body)).toMatchObject({ name: "Worker errors", q: "service:worker level:error", alert: { threshold: 50 } });
    expect(alert.testOK).toBe(true);
    expect(alert.testResult).toBe("Test sent.");
  });

  it("shows a failed test and a form error without sending", async () => {
    const { window, alert } = setup(async () => jsonResponse(200, { results: [{ ok: false, error: "webhook returned HTTP 404" }] }));
    Object.assign(alert.form, FORM);
    await alert.sendTest();
    expect(alert.testOK).toBe(false);
    expect(alert.testResult).toBe("Test failed: webhook returned HTTP 404");
    window.fetch.mockClear();
    alert.form.threshold = "x";
    await alert.sendTest();
    expect(window.fetch).not.toHaveBeenCalled();
    expect(alert.testResult).toMatch(/whole number/);
  });
});

describe("alertsAdmin", () => {
  const ALERTS = [
    { saved_query_id: "sq-1", name: "Worker errors", q: "level:error", enabled: true, comparator: "above", threshold: 50, window: "5m", delivery: "webhook", target: "https://h.example.com/x", state: "triggered" },
    { saved_query_id: "sq-2", name: "Heartbeat", q: "", enabled: false, comparator: "below", threshold: 1, window: "10m", delivery: "script", target: "/etc/a.sh", state: "ok" },
  ];

  function setup(fetchImpl) {
    const app = loadApp();
    app.window.fetch = vi.fn(fetchImpl);
    app.window.setInterval = vi.fn(() => 1);
    const c = app.component("alertsAdmin", {});
    return { ...app, c };
  }

  it("loads alerts and the interval", async () => {
    const { c } = setup(async () => jsonResponse(200, { alerts: ALERTS, check_interval: "1m" }));
    await c.load();
    expect(c.items).toHaveLength(2);
    expect(c.intervalText).toBe("minute");
    expect(c.enabledCount()).toBe(1);
  });

  it("edits an alert and puts the rule", async () => {
    const saved = { ...ALERTS[0], threshold: 80 };
    const { window, c } = setup(async () => jsonResponse(200, saved));
    c.items = [...ALERTS];
    c.edit(ALERTS[0]);
    expect(c.editing).toBe("sq-1");
    expect(c.form.threshold).toBe("50");
    c.form.threshold = "80";
    await c.saveEdit(ALERTS[0]);
    const [url, opts] = window.fetch.mock.calls[0];
    expect(url).toBe("/api/saved-queries/sq-1/alert");
    expect(opts.method).toBe("PUT");
    expect(JSON.parse(opts.body)).toMatchObject({ enabled: true, threshold: 80 });
    expect(c.items[0].threshold).toBe(80);
    expect(c.editing).toBe("");
  });

  it("keeps the editor open with the API error", async () => {
    const { c } = setup(async () => jsonResponse(400, { error: { code: "bad_request", message: "alert script path does not exist or cannot be read" } }));
    c.items = [...ALERTS];
    c.edit(ALERTS[1]);
    await c.saveEdit(ALERTS[1]);
    expect(c.editing).toBe("sq-2");
    expect(c.editError).toMatch(/script path/);
  });

  it("deletes an alert after confirming", async () => {
    const { window, c } = setup(async () => ({ status: 204, ok: true }));
    window.confirm = vi.fn(() => true);
    c.items = [...ALERTS];
    await c.removeAlert(ALERTS[0]);
    expect(window.fetch.mock.calls[0][1].method).toBe("DELETE");
    expect(c.items.map((a) => a.saved_query_id)).toEqual(["sq-2"]);
  });

  it("sends a test to all", async () => {
    const { window, c } = setup(async () => jsonResponse(200, { results: [{ ok: true }, { ok: true }] }));
    await c.testAll();
    expect(window.fetch.mock.calls[0][0]).toBe("/api/alerts/test");
    expect(c.summary).toBe("Sent 2 tests.");
  });
});
