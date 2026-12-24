// #154: promoted attributes from the UI. The helpers and the
// promote154Admin, promote154Dialog and promote154FacetMenu components
// live in 154-promote.js.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

function jsonResponse(status, body) {
  return { status, ok: status >= 200 && status < 300, json: async () => body };
}

const SAMPLE = {
  sampled: 2400,
  partial: false,
  suggested: "number",
  types: [
    { type: "string", wouldnt_fit: 0 },
    { type: "number", wouldnt_fit: 0 },
    { type: "bool", wouldnt_fit: 2400 },
  ],
};

describe("promote helpers", () => {
  it("registers its components", () => {
    const { factories } = loadApp();
    expect(factories.promote154Admin).toBeTypeOf("function");
    expect(factories.promote154Dialog).toBeTypeOf("function");
    expect(factories.promote154FacetMenu).toBeTypeOf("function");
  });

  it("checks fields", () => {
    const { window } = loadApp();
    expect(window.promote154ValidField("attributes.region")).toBe(true);
    expect(window.promote154ValidField("attributes.http.status_code")).toBe(true);
    expect(window.promote154ValidField("region")).toBe(false);
    expect(window.promote154ValidField("attributes.")).toBe(false);
    expect(window.promote154ValidField("attributes.a b")).toBe(false);
    // #224: quoted segments for keys holding dots.
    expect(window.promote154ValidField('attributes.label."com.dokku.process-type"')).toBe(true);
    expect(window.promote154ValidField('attributes.label."app.kubernetes.io/name"')).toBe(true);
    expect(window.promote154ValidField('attributes."q\\"k".x')).toBe(true);
    expect(window.promote154ValidField('attributes.label."unclosed')).toBe(false);
    expect(window.promote154ValidField("attributes.a.*")).toBe(false);
  });

  it("writes fit lines", () => {
    const { window } = loadApp();
    expect(window.promote154FitLine(SAMPLE, "number")).toBe("All 2,400 sampled values fit");
    expect(window.promote154FitLine(SAMPLE, "bool")).toBe("2,400 of 2,400 wouldn't fit");
    expect(window.promote154FitLine({ ...SAMPLE, sampled: 0 }, "string")).toBe("");
    expect(window.promote154FitLine(null, "string")).toBe("");
  });

  it("writes the sampling status", () => {
    const { window } = loadApp();
    const s = window.promote154SampleStatus;
    expect(s(true, null)).toBe("Sampling recent values…");
    expect(s(false, { sampled: 0, partial: false })).toBe("No values seen in recent segments");
    expect(s(false, { sampled: 0, partial: true })).toBe("Couldn't sample values right now; pick a type or try again");
    expect(s(false, { sampled: 12, partial: true })).toBe("Based on a partial sample of 12 values");
    expect(s(false, SAMPLE)).toBe("");
  });

  it("writes badges and the limit text", () => {
    const { window } = loadApp();
    expect(window.promote154Badge({ status: "config_wins", type: "string", config_type: "number" })).toBe("config says number; config wins");
    expect(window.promote154Badge({ status: "config_wins", type: "number", config_type: "number" })).toBe("also in config; config wins");
    expect(window.promote154Badge({ status: "over_limit" })).toBe("not applied: over the 32-field limit");
    expect(window.promote154Badge({ status: "applied" })).toBe("");
    expect(window.promote154LimitText(31, 32, [])).toBe("");
    expect(window.promote154LimitText(32, 32, [])).toBe("All 32 in use. Remove one to promote another.");
    expect(window.promote154LimitText(32, 32, [{ status: "over_limit" }, { status: "over_limit" }])).toBe(
      "2 fields are waiting for a free slot; removing one applies the oldest waiting field.",
    );
    expect(window.promote154LimitText(32, 32, [{ status: "over_limit" }])).toMatch(/^1 field is waiting/);
  });

  it("shows one row per field", () => {
    const { window } = loadApp();
    const rows = window.promote154Rows([
      { field: "attributes.status", source: "config", status: "applied" },
      { field: "attributes.region", source: "config", status: "applied" },
      { field: "attributes.Region", source: "ui", status: "config_wins" },
      { field: "attributes.x", source: "ui", status: "applied" },
    ]);
    expect(rows.map((r) => `${r.source}:${r.field}`)).toEqual(["config:attributes.status", "ui:attributes.Region", "ui:attributes.x"]);
  });

  it("finds the facet row for ?facet=", () => {
    const table = `<div id="facet-table"><table><tbody>
      <tr><td>level</td><td><button>Edit cap</button></td></tr>
      <tr data-facet-name="endpoint"><td>endpoint <span>config wins</span></td><td><button>Edit</button><button>Del</button></td></tr>
    </tbody></table></div>`;
    const { window, document } = loadApp(table);
    expect(window.promote154FacetRow(document, "level").cells[0].textContent).toBe("level");
    expect(window.promote154FacetRow(document, "endpoint").dataset.facetName).toBe("endpoint");
    expect(window.promote154FacetRow(document, "none")).toBe(null);
    expect(window.promote154FocusFacetRow(document, "endpoint")).toBe(true);
    expect(document.activeElement.textContent).toBe("Edit");
  });
});

describe("promote154Dialog", () => {
  it("pre-selects the suggestion and aborts a superseded sample", async () => {
    const { window, component } = loadApp();
    const calls = [];
    window.fetch = vi.fn((url, opts) => {
      calls.push({ url, signal: opts && opts.signal });
      return Promise.resolve(jsonResponse(200, SAMPLE));
    });
    const d = component("promote154Dialog", { $nextTick: (fn) => fn(), $refs: { field: { focus() {} } }, $root: window.document.body });
    d.openWith({ field: "attributes.duration_ms" });
    d.field = "attributes.other";
    const second = d.runSample();
    expect(calls[0].signal.aborted).toBe(true);
    await second;
    expect(calls[1].url).toContain("field=attributes.other");
    expect(d.type).toBe("number");
    expect(d.suggested).toBe("number");
  });

  it("keeps a picked type and the current type when editing", async () => {
    const { window, component } = loadApp();
    window.fetch = vi.fn(() => Promise.resolve(jsonResponse(200, SAMPLE)));
    const d = component("promote154Dialog", { $nextTick: () => {}, $refs: {}, $root: window.document.body });
    d.openWith({ field: "attributes.a", type: "string", editing: true });
    await d.runSample();
    expect(d.type).toBe("string");
    expect(d.suggested).toBe("number");
    expect(d.readonlyField).toBe(true);
  });

  it("doesn't sample an invalid field", () => {
    const { window, component } = loadApp();
    window.fetch = vi.fn();
    const d = component("promote154Dialog", { $nextTick: () => {}, $refs: {}, $root: window.document.body });
    d.openWith({});
    d.field = "region";
    d.fieldChanged();
    expect(d.fieldError()).toMatch(/attributes\./);
    expect(window.fetch).not.toHaveBeenCalled();
  });

  it("shows the API's error message", async () => {
    const { window, component } = loadApp();
    window.fetch = vi.fn(() =>
      Promise.resolve(jsonResponse(409, { error: { code: "promoted_attribute_limit", message: "all slots are in use" } })),
    );
    const d = component("promote154Dialog", { $nextTick: () => {}, $refs: {}, $root: window.document.body });
    d.isOpen = true;
    d.field = "attributes.a";
    await d.save();
    expect(d.error).toBe("all slots are in use");
    expect(d.isOpen).toBe(true);
  });
});

describe("promote154FacetMenu", () => {
  it("copies the search-bar spelling", async () => {
    const { window, component } = loadApp(`<p id="pf154-status"></p>`);
    window.quickFilterWriteClipboard = vi.fn(() => Promise.resolve());
    const m = component("promote154FacetMenu", { $refs: { button: { focus() {} } } });
    await m.copy("@http.endpoint");
    expect(window.document.getElementById("pf154-status").textContent).toBe("Copied @http.endpoint");
    await m.copy("service");
    expect(window.document.getElementById("pf154-status").textContent).toBe("Copied service");
  });
});
