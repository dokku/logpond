// #79: saved facet sets. The helpers and the facetSets component live
// in 79-facet-sets.js.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const NAMES = ["service", "level", "host", "source", "endpoint"];
const DEFS = [
  { name: "service", display_label: "Service" },
  { name: "level", display_label: "Level" },
  { name: "host", display_label: "Host" },
  { name: "source", display_label: "Source" },
  { name: "endpoint", display_label: "Endpoint" },
];
const INCIDENTS = {
  id: "fs-1",
  name: "Incidents",
  facets: [
    { name: "level", expanded: true },
    { name: "gone", expanded: true },
    { name: "service", expanded: false },
  ],
};

const SIDEBAR = `<div id="facets">${NAMES.map(
  (n) => `<section class="facet" data-facet="${n}" x-data="{ expanded: true }"></section>`,
).join("")}</div>`;

function order(document) {
  return [...document.querySelectorAll("#facets > [data-facet]")].map((el) => el.dataset.facet);
}

function shown(document) {
  return [...document.querySelectorAll("#facets > [data-facet]")].filter((el) => !el.hidden).map((el) => el.dataset.facet);
}

function jsonResponse(status, body) {
  return { ok: status >= 200 && status < 300, status, json: async () => body };
}

describe("facet set helpers", () => {
  it("registers its component", () => {
    const { factories } = loadApp();
    expect(factories.facetSets).toBeTypeOf("function");
  });

  it("shows every facet expanded with no set", () => {
    const { window } = loadApp();
    expect(window.facetSetPlan(["a", "b"], null)).toEqual([
      { name: "a", shown: true, expanded: true },
      { name: "b", shown: true, expanded: true },
    ]);
  });

  it("puts the set's facets first, hides the rest and skips deleted facets", () => {
    const { window } = loadApp();
    expect(window.facetSetPlan(NAMES, INCIDENTS)).toEqual([
      { name: "level", shown: true, expanded: true },
      { name: "service", shown: true, expanded: false },
      { name: "host", shown: false, expanded: true },
      { name: "source", shown: false, expanded: true },
      { name: "endpoint", shown: false, expanded: true },
    ]);
    expect(window.facetSetMissing(NAMES, INCIDENTS)).toEqual(["gone"]);
    expect(window.facetSetMissing(NAMES, null)).toEqual([]);
  });

  it("builds panel rows with labels and saves the shown ones in order", () => {
    const { window } = loadApp();
    const rows = window.facetSetDraft(DEFS, INCIDENTS);
    expect(rows.map((r) => r.label)).toEqual(["Level", "Service", "Host", "Source", "Endpoint"]);
    rows[2].shown = true;
    rows[2].expanded = false;
    expect(window.facetSetPayload(rows)).toEqual([
      { name: "level", expanded: true },
      { name: "service", expanded: false },
      { name: "host", expanded: false },
    ]);
  });

  it("reconciles panel rows with reloaded facets", () => {
    const { window } = loadApp();
    const rows = [
      { name: "level", shown: true, expanded: false, label: "Level" },
      { name: "gone", shown: true, expanded: true, label: "Gone" },
      { name: "old", shown: false, expanded: true, label: "Old" },
      { name: "service", shown: false, expanded: true, label: "Service" },
    ];
    const defs = [
      { name: "service", display_label: "Svc" },
      { name: "level", display_label: "Level" },
      { name: "fresh" },
    ];
    expect(window.facetSetReconcile(rows, defs)).toEqual({
      rows: [
        { name: "level", shown: true, expanded: false, label: "Level" },
        { name: "service", shown: false, expanded: true, label: "Svc" },
        { name: "fresh", shown: false, expanded: true, label: "fresh" },
      ],
      dropped: ["gone"],
    });
  });

  it("moves rows and ignores moves past either end", () => {
    const { window } = loadApp();
    const rows = ["a", "b", "c"].map((name) => ({ name }));
    expect(window.facetSetMove(rows, 0, 2).map((r) => r.name)).toEqual(["b", "c", "a"]);
    expect(window.facetSetMove(rows, 2, 1).map((r) => r.name)).toEqual(["a", "c", "b"]);
    expect(window.facetSetMove(rows, 0, -1).map((r) => r.name)).toEqual(["a", "b", "c"]);
    expect(window.facetSetMove(rows, 2, 3).map((r) => r.name)).toEqual(["a", "b", "c"]);
    expect(rows.map((r) => r.name)).toEqual(["a", "b", "c"]);
  });

  it("lays out the sidebar and restores it with no set", () => {
    const { window, document } = loadApp(SIDEBAR);
    const facets = document.getElementById("facets");
    window.facetSetApply(facets, INCIDENTS, true);
    expect(order(document)).toEqual(["level", "service", "host", "source", "endpoint"]);
    expect(shown(document)).toEqual(["level", "service"]);
    // Not started by Alpine yet: the initial state is rewritten.
    expect(facets.querySelector("[data-facet=service]").getAttribute("x-data")).toBe("{ expanded: false }");

    window.facetSetApply(facets, null, true);
    expect(order(document)).toEqual(NAMES);
    expect(shown(document)).toEqual(NAMES);
    expect(facets.querySelector("[data-facet=service]").getAttribute("x-data")).toBe("{ expanded: true }");
  });

  it("leaves a laid-out facet's expanded state alone unless forced", () => {
    const { window, document } = loadApp(SIDEBAR);
    const facets = document.getElementById("facets");
    window.facetSetApply(facets, INCIDENTS, false);
    const service = facets.querySelector("[data-facet=service]");
    service.setAttribute("x-data", "{ expanded: true }"); // opened by hand
    window.facetSetApply(facets, INCIDENTS, false);
    expect(service.getAttribute("x-data")).toBe("{ expanded: true }");
    window.facetSetApply(facets, INCIDENTS, true);
    expect(service.getAttribute("x-data")).toBe("{ expanded: false }");
  });

  it("sets expanded through Alpine once a facet has started", () => {
    const { window, document } = loadApp(SIDEBAR);
    const data = { expanded: true };
    window.Alpine.$data = () => data;
    const facets = document.getElementById("facets");
    facets.querySelector("[data-facet=service]")._x_dataStack = [data];
    window.facetSetApply(facets, INCIDENTS, true);
    expect(data.expanded).toBe(false);
  });
});

describe("facetSets component", () => {
  function setup(fetchImpl, stored) {
    const app = loadApp(`<button id="customize"></button><select id="picker"></select>${SIDEBAR}`);
    const { window, document } = app;
    if (stored) window.localStorage.setItem("logpond.facetSet", JSON.stringify(stored));
    window.fetch = vi.fn(fetchImpl);
    const c = app.component("facetSets", {
      $refs: { button: document.getElementById("customize"), picker: document.getElementById("picker") },
      $nextTick: (fn) => fn(),
    });
    return { ...app, c };
  }

  // A fake API over `sets` and the facet definitions `defs`. Like the
  // server, a save naming a facet not in `defs` is refused with a 400.
  function api(sets, defs = DEFS) {
    return async (url, opts = {}) => {
      const method = opts.method || "GET";
      if (url === "/api/facets") return jsonResponse(200, { facets: defs.slice() });
      if (url === "/api/facet-sets" && method === "GET") return jsonResponse(200, { facet_sets: sets });
      if (method === "POST" || method === "PATCH") {
        const facets = JSON.parse(opts.body).facets || [];
        const i = facets.findIndex((f) => !defs.some((d) => d.name === f.name));
        if (i >= 0) {
          return jsonResponse(400, {
            error: { code: "bad_request", message: `no facet named "${facets[i].name}"`, details: { field: `facets[${i}].name` } },
          });
        }
      }
      if (url === "/api/facet-sets" && method === "POST") {
        const body = JSON.parse(opts.body);
        if (sets.some((s) => s.name === body.name)) return jsonResponse(409, { error: { code: "facet_set_conflict", message: "taken" } });
        const created = { id: "fs-new", ...body };
        sets.push(created);
        return jsonResponse(201, created);
      }
      const id = decodeURIComponent(url.split("/").pop());
      const i = sets.findIndex((s) => s.id === id);
      if (method === "PATCH") {
        sets[i] = { ...sets[i], ...JSON.parse(opts.body) };
        return jsonResponse(200, sets[i]);
      }
      if (method === "DELETE") {
        sets.splice(i, 1);
        return { ok: false, status: 204, json: async () => ({}) };
      }
      throw new Error("unexpected " + method + " " + url);
    };
  }

  it("applies the remembered set before the list loads, then refreshes it", async () => {
    const renamed = { ...INCIDENTS, name: "On call" };
    const { c, document, window } = setup(api([renamed]), INCIDENTS);
    c.init();
    expect(c.activeLabel).toBe("Incidents");
    expect(c.pickerLabel).toBe("Facet set: Incidents, customize");
    c.apply(true);
    expect(shown(document)).toEqual(["level", "service"]);
    await vi.waitFor(() => expect(c.activeLabel).toBe("On call"));
    expect(JSON.parse(window.localStorage.getItem("logpond.facetSet")).name).toBe("On call");
  });

  it("forgets a remembered set deleted in another browser", async () => {
    const { c, document, window } = setup(api([]), INCIDENTS);
    c.init();
    await vi.waitFor(() => expect(c.active).toBeNull());
    expect(window.localStorage.getItem("logpond.facetSet")).toBeNull();
    expect(shown(document)).toEqual(NAMES);
  });

  it("creates a set from the panel and makes it active", async () => {
    const sets = [];
    const { c, document, window } = setup(api(sets));
    c.init();
    await c.openPanel();
    expect(c.open).toBe(true);
    expect(document.getElementById("facets").hidden).toBe(true);
    expect(c.rows.map((r) => r.name)).toEqual(NAMES);
    expect(c.canSave).toBe(false); // no name yet

    c.rows[1].shown = false; // level
    c.move(2, -2); // host to the top
    c.rows[0].expanded = false;
    c.name = "  Hosts ";
    expect(c.status).toBe("Host moved to position 1 of 5.");
    await c.save(false);

    const post = window.fetch.mock.calls.find(([, o]) => o && o.method === "POST");
    expect(JSON.parse(post[1].body)).toEqual({
      name: "Hosts",
      facets: [
        { name: "host", expanded: false },
        { name: "service", expanded: true },
        { name: "source", expanded: true },
        { name: "endpoint", expanded: true },
      ],
    });
    expect(c.open).toBe(false);
    expect(document.getElementById("facets").hidden).toBe(false);
    expect(c.activeLabel).toBe("Hosts");
    expect(order(document).slice(0, 4)).toEqual(["host", "service", "source", "endpoint"]);
    expect(shown(document)).toEqual(["host", "service", "source", "endpoint"]);
    expect(document.activeElement).toBe(document.getElementById("customize"));
  });

  it("reports a name collision", async () => {
    const { c } = setup(api([{ ...INCIDENTS }]));
    c.init();
    await c.openPanel();
    c.name = "Incidents";
    await c.save(false);
    expect(c.error).toBe('A facet set named "Incidents" already exists.');
    expect(c.open).toBe(true);
  });

  it("switches, renames and deletes sets", async () => {
    const sets = [{ ...INCIDENTS }];
    const { c, document, window } = setup(api(sets));
    c.init();
    await c.openPanel();
    expect(c.missing).toEqual([]);

    c.pick("fs-1");
    expect(c.activeLabel).toBe("Incidents");
    expect(shown(document)).toEqual(["level", "service"]);
    expect(c.missing).toEqual(["gone"]);
    expect(c.missingText).toContain("gone");
    expect(c.name).toBe("Incidents");

    c.name = "On call";
    await c.save(false);
    const patch = window.fetch.mock.calls.find(([, o]) => o && o.method === "PATCH");
    expect(patch[0]).toBe("/api/facet-sets/fs-1");
    // The deleted facet is dropped from the saved list.
    expect(JSON.parse(patch[1].body).facets.map((f) => f.name)).toEqual(["level", "service"]);
    expect(c.activeLabel).toBe("On call");
    expect(c.pickerLabel).toBe("Facet set: On call, customize");

    await c.openPanel();
    expect(c.editId).toBe("fs-1");
    await c.remove();
    expect(c.active).toBeNull();
    expect(c.pickerLabel).toBe("Facet set: All facets, customize");
    expect(c.sets).toEqual([]);
    expect(c.editId).toBe("");
    expect(shown(document)).toEqual(NAMES);
    expect(window.localStorage.getItem("logpond.facetSet")).toBeNull();
  });

  it("saves an edited set as a new one", async () => {
    const sets = [{ ...INCIDENTS }];
    const { c, window } = setup(api(sets));
    c.init();
    await c.openPanel();
    c.pick("fs-1");
    c.name = "Incidents copy";
    await c.save(true);
    expect(window.fetch.mock.calls.some(([, o]) => o && o.method === "PATCH")).toBe(false);
    expect(sets.map((s) => s.name)).toEqual(["Incidents", "Incidents copy"]);
    expect(c.active.id).toBe("fs-new");
  });

  it("closes on Escape and Cancel discards edits", async () => {
    const { c, document } = setup(api([]));
    c.init();
    await c.openPanel();
    c.rows[0].shown = false;
    const event = new document.defaultView.KeyboardEvent("keydown", { key: "Escape" });
    const stop = vi.spyOn(event, "stopPropagation");
    c.onEscape(event);
    expect(c.open).toBe(false);
    expect(stop).toHaveBeenCalled();
    expect(shown(document)).toEqual(NAMES);
    await c.openPanel();
    expect(c.rows[0].shown).toBe(true);
  });

  // #265: a ticked facet deleted while the panel is open.
  it("drops a facet deleted while the panel is open after the save is refused", async () => {
    const sets = [];
    const defs = DEFS.slice();
    const { c, window } = setup(api(sets, defs));
    c.init();
    await c.openPanel();
    c.move(4, -4); // endpoint to the top
    c.rows[2].shown = false; // level
    c.name = "Without endpoint";
    defs.splice(defs.findIndex((d) => d.name === "endpoint"), 1);

    await c.save(false);
    expect(c.open).toBe(true);
    expect(c.error).toBe("");
    expect(c.rows.map((r) => r.name)).toEqual(["service", "level", "host", "source"]);
    expect(c.rows.map((r) => r.shown)).toEqual([true, false, true, true]);
    expect(c.missing).toEqual(["endpoint"]);
    expect(c.missingText).toContain("endpoint");
    expect(c.status).toBe(c.missingText);
    expect(sets).toEqual([]);

    await c.save(false);
    expect(c.open).toBe(false);
    const posts = window.fetch.mock.calls.filter(([, o]) => o && o.method === "POST");
    expect(JSON.parse(posts[1][1].body).facets.map((f) => f.name)).toEqual(["service", "host", "source"]);
    expect(c.activeLabel).toBe("Without endpoint");
  });

  it("drops every deleted facet from one refused save", async () => {
    const defs = DEFS.slice();
    const { c } = setup(api([], defs));
    c.init();
    await c.openPanel();
    c.name = "Two gone";
    defs.splice(3, 2); // source and endpoint; the server names only the first
    await c.save(false);
    expect(c.rows.map((r) => r.name)).toEqual(["service", "level", "host"]);
    expect(c.missing).toEqual(["source", "endpoint"]);
    expect(c.missingText).toBe("2 selected facets no longer exist (source, endpoint) and will be dropped when you save.");
    await c.save(false);
    expect(c.open).toBe(false);
  });

  it("leaves Save disabled when every ticked facet was deleted", async () => {
    const defs = DEFS.slice();
    const { c } = setup(api([], defs));
    c.init();
    await c.openPanel();
    c.rows.forEach((r) => (r.shown = r.name === "endpoint"));
    c.name = "Only endpoint";
    defs.pop();
    await c.save(false);
    expect(c.missingText).toBe("1 selected facet no longer exists (endpoint) and will be dropped when you save.");
    expect(c.rows.some((r) => r.shown)).toBe(false);
    expect(c.canSave).toBe(false);
  });

  it("keeps the rows and shows the reload's error when the facets can't be reloaded", async () => {
    const defs = DEFS.slice();
    const base = api([], defs);
    let facetsDown = false;
    const { c } = setup(async (url, opts) =>
      url === "/api/facets" && facetsDown ? jsonResponse(500, { error: { code: "internal_error", message: "boom" } }) : base(url, opts),
    );
    c.init();
    await c.openPanel();
    c.name = "Down";
    defs.pop();
    facetsDown = true;
    await c.save(false);
    expect(c.error).toBe("Could not load facets: boom");
    expect(c.rows.map((r) => r.name)).toEqual(NAMES);
    expect(c.missing).toEqual([]);
    expect(c.open).toBe(true);
  });

  it("leaves the panel alone if it switched sets or closed during the reload", async () => {
    const sets = [{ ...INCIDENTS }];
    const defs = DEFS.slice();
    const base = api(sets, defs);
    let during = null;
    const { c } = setup(async (url, opts) => {
      if (url === "/api/facets" && during) {
        const fn = during;
        during = null;
        fn();
      }
      return base(url, opts);
    });
    c.init();
    await c.openPanel();
    c.name = "Switched";
    defs.pop();
    during = () => c.pick("fs-1");
    await c.save(false);
    expect(c.editId).toBe("fs-1");
    expect(c.missing).toEqual(["gone"]);
    // Laid out from the facets known when it was picked; not reconciled.
    expect(c.rows.map((r) => r.name)).toEqual(["level", "service", "host", "source", "endpoint"]);
    expect(c.error).toBe("");

    c.pick("");
    c.name = "Closed";
    defs.pop(); // source
    during = () => c.close();
    await c.save(false);
    expect(c.open).toBe(false);
    expect(c.missing).toEqual([]);
    expect(c.error).toBe("");
  });

  it("keeps the server's message for a refused facet that still exists", async () => {
    const { c } = setup(async (url, opts = {}) => {
      if (url === "/api/facets") return jsonResponse(200, { facets: DEFS });
      if (url === "/api/facet-sets" && !opts.method) return jsonResponse(200, { facet_sets: [] });
      return jsonResponse(400, { error: { code: "bad_request", message: 'facet "level" is listed twice', details: { field: "facets[1].name" } } });
    });
    c.init();
    await c.openPanel();
    c.name = "Twice";
    await c.save(false);
    expect(c.error).toBe('facet "level" is listed twice');
    expect(c.missing).toEqual([]);
    expect(c.rows.map((r) => r.name)).toEqual(NAMES);
  });

  it("reorders by drag and drop", async () => {
    const { c } = setup(api([]));
    c.init();
    await c.openPanel();
    c.dragStart(4, { dataTransfer: { setData() {} } });
    c.drop(0);
    expect(c.rows.map((r) => r.name)).toEqual(["endpoint", "service", "level", "host", "source"]);
    expect(c.dragIndex).toBe(-1);
  });
});
