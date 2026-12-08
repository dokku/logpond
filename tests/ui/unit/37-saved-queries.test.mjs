// #37: saved queries. The helpers and the savedQuerySave and
// savedQueryPicker components live in 37-saved-queries.js.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const NOW = Date.parse("2026-05-12T14:35:00Z");

describe("saved query helpers", () => {
  it("registers its components", () => {
    const { factories } = loadApp();
    expect(factories.savedQuerySave).toBeTypeOf("function");
    expect(factories.savedQueryPicker).toBeTypeOf("function");
  });

  it("parses durations", () => {
    const { window } = loadApp();
    expect(window.savedQueryDurationMs("15m")).toBe(15 * 60e3);
    expect(window.savedQueryDurationMs("1h30m")).toBe(90 * 60e3);
    expect(window.savedQueryDurationMs("7d")).toBe(7 * 86400e3);
    expect(window.savedQueryDurationMs("banana")).toBeNaN();
    expect(window.savedQueryDurationMs("")).toBeNaN();
  });

  it("saves presets as relative ranges and custom ranges as UTC times", () => {
    const { window } = loadApp();
    expect(window.savedQueryTimeRange("24h", "", "")).toEqual({ from: "now-24h", to: "now" });
    expect(window.savedQueryTimeRange("15m", "", "")).toEqual({ from: "now-15m", to: "now" });
    expect(window.savedQueryTimeRange("custom", "2026-04-01T10:00", "2026-04-02T10:00:30")).toEqual({
      from: "2026-04-01T10:00:00Z",
      to: "2026-04-02T10:00:30Z",
    });
    expect(window.savedQueryTimeRange("custom", "", "2026-04-02T10:00")).toBeNull();
  });

  it("loads a preset-length relative range as that preset", () => {
    const { window } = loadApp();
    expect(window.savedQueryFormState({ from: "now-24h", to: "now" }, NOW)).toEqual({ preset: "24h", from: "", to: "" });
    expect(window.savedQueryFormState({ from: "now-60m", to: "now" }, NOW)).toEqual({ preset: "1h", from: "", to: "" });
    expect(window.savedQueryFormState({ from: "now-7d", to: "now" }, NOW)).toEqual({ preset: "7d", from: "", to: "" });
  });

  it("loads other ranges as custom From and To in UTC", () => {
    const { window } = loadApp();
    expect(window.savedQueryFormState({ from: "2026-04-01T10:00:00Z", to: "2026-04-02T10:00:30Z" }, NOW)).toEqual({
      preset: "custom",
      from: "2026-04-01T10:00",
      to: "2026-04-02T10:00:30",
    });
    // A relative range with no matching preset resolves at load time.
    expect(window.savedQueryFormState({ from: "now-2h", to: "now" }, NOW)).toEqual({
      preset: "custom",
      from: "2026-05-12T12:35",
      to: "2026-05-12T14:35",
    });
    expect(window.savedQueryFormState({ from: "nope", to: "now" }, NOW).preset).toBe("1h");
  });

  it("labels ranges", () => {
    const { window } = loadApp();
    expect(window.savedQueryRangeLabel({ from: "now-24h", to: "now" })).toBe("24h");
    expect(window.savedQueryRangeLabel({ from: "2026-04-01T10:00:00Z", to: "2026-04-01T11:30:00Z" })).toMatch(
      /^Apr 1(, 2026)? 10:00-11:30 UTC$/,
    );
    expect(window.savedQueryRangeLabel({ from: "2026-04-01T00:00:00Z", to: "2026-04-02T00:00:00Z" })).toMatch(
      /^Apr 1(, 2026)? 00:00 - Apr 2(, 2026)? 00:00 UTC$/,
    );
  });
});

const FORM = '<form><input name="q" value="service:api level:error"></form>';

function jsonResponse(status, body) {
  return { status, ok: status >= 200 && status < 300, json: async () => body };
}

describe("savedQuerySave", () => {
  function setup(fetchImpl, state = {}) {
    const app = loadApp(FORM);
    app.window.fetch = vi.fn(fetchImpl);
    const button = { focus: vi.fn() };
    const name = { focus: vi.fn() };
    const c = app.component("savedQuerySave", {
      timePreset: "24h",
      customFrom: "",
      customTo: "",
      $refs: { button, name },
      $nextTick: (fn) => fn(),
      ...state,
    });
    return { ...app, c, button, name };
  }

  it("posts the query and time range, then closes and announces the change", async () => {
    const { window, document, c, button } = setup(async () => jsonResponse(201, { id: "sq-1" }));
    const changed = vi.fn();
    document.addEventListener("saved-queries-changed", changed);
    c.toggle();
    c.name = " API errors ";
    c.freeze = true;
    await c.save();
    const [url, opts] = window.fetch.mock.calls[0];
    expect(url).toBe("/api/saved-queries");
    expect(opts.method).toBe("POST");
    expect(JSON.parse(opts.body)).toEqual({
      name: "API errors",
      freeze_times: true,
      query: { time_range: { from: "now-24h", to: "now" }, q: "service:api level:error" },
    });
    expect(c.open).toBe(false);
    expect(changed).toHaveBeenCalledOnce();
    expect(button.focus).toHaveBeenCalled();
  });

  it("shows an inline error on a name collision and stays open", async () => {
    const { c, name } = setup(async () => jsonResponse(409, { error: { code: "saved_query_conflict", message: "x" } }));
    c.toggle();
    c.name = "API errors";
    await c.save();
    expect(c.open).toBe(true);
    expect(c.error).toBe('A saved query named "API errors" already exists.');
    expect(name.focus).toHaveBeenCalled();
  });

  it("shows the API message for other errors", async () => {
    const { c } = setup(async () => jsonResponse(400, { error: { code: "invalid_time_range", message: "bad range" } }));
    c.toggle();
    c.name = "x";
    await c.save();
    expect(c.error).toBe("bad range");
  });

  it("asks for custom times before saving an empty custom range", async () => {
    const { window, c } = setup(async () => jsonResponse(201, {}), { timePreset: "custom" });
    c.toggle();
    c.name = "x";
    await c.save();
    expect(window.fetch).not.toHaveBeenCalled();
    expect(c.error).toMatch(/custom From and To/);
  });

  it("does nothing without a name", async () => {
    const { window, c } = setup(async () => jsonResponse(201, {}));
    c.toggle();
    c.name = "   ";
    await c.save();
    expect(window.fetch).not.toHaveBeenCalled();
  });
});

describe("savedQueryPicker", () => {
  const ITEMS = [
    { id: "sq-1", name: "API errors", query: { time_range: { from: "now-24h", to: "now" }, q: "service:api level:error" } },
    { id: "sq-2", name: "Window", query: { time_range: { from: "2026-04-01T10:00:00Z", to: "2026-04-02T10:00:00Z" }, q: "" } },
  ];

  function setup(fetchImpl) {
    const app = loadApp('<form><input name="q" value="old"></form>');
    app.window.fetch = vi.fn(fetchImpl);
    const button = { focus: vi.fn() };
    const c = app.component("savedQueryPicker", {
      timePreset: "1h",
      customFrom: "",
      customTo: "",
      $refs: { button, panel: null },
      $nextTick: (fn) => fn(),
    });
    return { ...app, c, button };
  }

  it("loads the list on first open", async () => {
    const { window, c } = setup(async () => jsonResponse(200, { saved_queries: ITEMS }));
    c.toggle();
    await vi.waitFor(() => expect(c.loaded).toBe(true));
    expect(window.fetch).toHaveBeenCalledWith("/api/saved-queries");
    expect(c.items).toHaveLength(2);
    expect(c.label(ITEMS[0])).toBe("service:api level:error · 24h");
    expect(c.label(ITEMS[1])).toMatch(/^all events · Apr 1/);
  });

  it("loads a relative query into the form and runs it", () => {
    const { window, document, c, button } = setup(async () => jsonResponse(200, { saved_queries: [] }));
    const input = document.querySelector("input[name='q']");
    const typed = vi.fn();
    input.addEventListener("input", typed);
    c.open = true;
    c.pick(ITEMS[0]);
    expect(c.timePreset).toBe("24h");
    expect(input.value).toBe("service:api level:error");
    expect(typed).toHaveBeenCalled();
    expect(c.open).toBe(false);
    expect(button.focus).toHaveBeenCalled();
    expect(window.htmx.trigger).toHaveBeenCalledWith(document.querySelector("form"), "submit");
  });

  it("loads an absolute query as a custom range", () => {
    const { document, c } = setup(async () => jsonResponse(200, { saved_queries: [] }));
    c.pick(ITEMS[1]);
    expect(c.timePreset).toBe("custom");
    expect(c.customFrom).toBe("2026-04-01T10:00");
    expect(c.customTo).toBe("2026-04-02T10:00");
    expect(document.querySelector("input[name='q']").value).toBe("");
  });

  it("deletes an entry", async () => {
    const { window, c, button } = setup(async () => ({ status: 204, ok: true }));
    c.items = [ITEMS[0]];
    await c.remove(ITEMS[0], 0);
    expect(window.fetch).toHaveBeenCalledWith("/api/saved-queries/sq-1", { method: "DELETE" });
    expect(c.items).toEqual([]);
    expect(button.focus).toHaveBeenCalled();
  });

  it("reloads after a save while open", async () => {
    const { document, window, c } = setup(async () => jsonResponse(200, { saved_queries: ITEMS }));
    c.init();
    c.open = true;
    document.dispatchEvent(new window.CustomEvent("saved-queries-changed"));
    await vi.waitFor(() => expect(c.items).toHaveLength(2));
  });
});
