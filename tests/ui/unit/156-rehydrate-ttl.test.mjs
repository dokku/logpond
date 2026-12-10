// #156: the rehydrate and Extend dialog (rehydrate156Dialog in
// 156-rehydrate-ttl.js). Dates are UTC.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const DAY = 24 * 60 * 60 * 1000;
const NOW = Date.parse("2026-12-09T12:00:00Z");

// The dialog's radios as fragments/rehydrate_dialog.html renders them
// for a configured default.
function dialogHTML(def = 7) {
  const days = [1, 7, 30];
  if (!days.includes(def)) days.push(def);
  days.sort((a, b) => a - b);
  const radios = days
    .map((d) => `<input type="radio" name="rh156-keep" value="${d}" data-days="${d}"${d === def ? ' data-default="true"' : ""}>`)
    .join("");
  return `<div id="dlg" data-max-days="365" data-backend="s3://logs/">
    <div id="box">${radios}<input type="radio" name="rh156-keep" value="persistent" data-days="0" data-persistent="true">
      <button id="cancel">Cancel</button><button id="primary">Rehydrate</button></div></div>
    <table><tr id="segment-s1" data-rh156-id="s1" data-rh156-size="412 MB" data-rh156-evict-after="2026-12-16T09:12:00Z">
      <td class="actions"><button id="ext" data-rh156-open="extend">Extend</button></td></tr></table>`;
}

function dialog(def = 7) {
  const app = loadApp(dialogHTML(def));
  const el = app.document.getElementById("dlg");
  const c = app.component("rehydrate156Dialog", {
    $el: el,
    $root: el,
    $refs: { dialog: app.document.getElementById("box") },
    $nextTick: (fn) => fn(),
  });
  c.init();
  c.now = () => NOW;
  return { ...app, c };
}

describe("rehydrate156 helpers", () => {
  const { window } = loadApp();
  it("formats UTC dates, with the year only outside this year", () => {
    expect(window.rehydrate156Date(Date.parse("2026-12-16T09:12:00Z"), NOW, false)).toBe("Dec 16");
    expect(window.rehydrate156Date(Date.parse("2026-12-16T09:12:00Z"), NOW, true)).toBe("Dec 16, 09:12");
    expect(window.rehydrate156Date(Date.parse("2027-03-03T09:12:00Z"), NOW, true)).toBe("Mar 3, 2027, 09:12");
  });
  it("extends from the later of the limit and now", () => {
    expect(window.rehydrate156ExtendBase("2026-12-16T00:00:00Z", NOW)).toBe(Date.parse("2026-12-16T00:00:00Z"));
    expect(window.rehydrate156ExtendBase("2026-12-01T00:00:00Z", NOW)).toBe(NOW);
    expect(window.rehydrate156ExtendBase("", NOW)).toBe(NOW);
  });
});

describe("rehydrate156Dialog", () => {
  it("registers", () => {
    expect(Object.keys(loadApp().factories)).toContain("rehydrate156Dialog");
  });

  it("opens in rehydrate mode with the default checked and end dates from now", () => {
    const { c } = dialog();
    c.openWith({ mode: "rehydrate", id: "s0", size: "412 MB" });
    expect(c.isOpen).toBe(true);
    expect(c.choice).toBe("7");
    expect(c.choiceLabel("1")).toBe("1 day, until Dec 10");
    expect(c.choiceLabel("7")).toBe("7 days, until Dec 16");
    expect(c.choiceLabel("30")).toBe("30 days, until Jan 8, 2027");
    expect(c.choiceLabel("persistent")).toBe("Until removed");
    expect(c.downloadLine()).toBe("Downloads 412 MB from s3://logs/. The archive copy is kept.");
    expect(c.tooFar(30)).toBe(false);
  });

  it("marks a default that isn't a preset", () => {
    const { c } = dialog(14);
    c.openWith({ mode: "rehydrate", id: "s0" });
    expect(c.choice).toBe("14");
    expect(c.choiceLabel("14")).toBe("14 days (default), until Dec 23");
    expect(c.choiceLabel("7")).toBe("7 days, until Dec 16");
  });

  it("adds Extend days to the current limit, or to now when it has passed", () => {
    const { c } = dialog();
    c.openWith({ mode: "extend", id: "s1", evictAfter: "2026-12-16T09:12:00Z" });
    expect(c.currentLine()).toBe("Kept until Dec 16, 09:12 UTC.");
    expect(c.choiceLabel("7")).toBe("7 days, until Dec 23");
    c.openWith({ mode: "extend", id: "s1", evictAfter: "2026-12-01T00:00:00Z" });
    expect(c.currentLine()).toBe("Expired; extending counts from now.");
    expect(c.choiceLabel("1")).toBe("1 day, until Dec 10");
  });

  it("disables choices past 365 days and falls back to the first enabled day", () => {
    const { c } = dialog();
    const limit = new Date(NOW + 340 * DAY).toISOString();
    c.openWith({ mode: "extend", id: "s1", evictAfter: limit });
    expect(c.tooFar(1)).toBe(false);
    expect(c.tooFar(7)).toBe(false);
    expect(c.tooFar(30)).toBe(true);
    expect(c.choice).toBe("7");
    const late = new Date(NOW + 360 * DAY).toISOString();
    c.openWith({ mode: "extend", id: "s1", evictAfter: late });
    expect(c.tooFar(7)).toBe(true);
    expect(c.choice).toBe("1");
  });

  it("checks nothing when every day is too far, and never preselects Until removed", () => {
    const { c } = dialog();
    c.openWith({ mode: "extend", id: "s1", evictAfter: new Date(NOW + 365 * DAY).toISOString() });
    expect(c.allTooFar()).toBe(true);
    expect(c.choice).toBe("");
    c.submit();
    expect(c.saving).toBe(false);
  });

  it("hands the span choice to the banner and closes", async () => {
    const { c } = dialog();
    const chosen = vi.fn();
    c.openWith({ mode: "span", label: "Apr 1-14", onChoose: chosen });
    c.choice = "30";
    await c.submit();
    expect(chosen).toHaveBeenCalledWith("30");
    expect(c.isOpen).toBe(false);
  });

  it("sends an Extend through htmx with the row as source and closes on success", async () => {
    const { c, window, document } = dialog();
    window.htmx.ajax = vi.fn(async () => {});
    c.openWith({ mode: "extend", id: "s1", evictAfter: "2026-12-16T09:12:00Z", opener: document.getElementById("ext") });
    c.choice = "7";
    await c.submit();
    const [verb, url, opts] = window.htmx.ajax.mock.calls[0];
    expect(verb).toBe("PATCH");
    expect(url).toBe("/ui/admin/rehydrated/s1");
    expect(opts.source).toBe(document.getElementById("segment-s1"));
    expect(opts.swap).toBe("outerHTML");
    expect(opts.values).toEqual({ extend: "7" });
    expect(c.isOpen).toBe(false);
    expect(document.activeElement).toBe(document.getElementById("ext"));
  });

  it("pins with keep=persistent and rehydrates into the action cell", async () => {
    const { c, window, document } = dialog();
    window.htmx.ajax = vi.fn(async () => {});
    c.openWith({ mode: "extend", id: "s1", evictAfter: "2026-12-16T09:12:00Z" });
    c.choice = "persistent";
    await c.submit();
    expect(window.htmx.ajax.mock.calls[0][2].values).toEqual({ keep: "persistent" });
    c.openWith({ mode: "rehydrate", id: "s1" });
    c.choice = "1";
    await c.submit();
    const [verb, url, opts] = window.htmx.ajax.mock.calls[1];
    expect([verb, url]).toEqual(["POST", "/ui/admin/segments/s1/rehydrate"]);
    expect(opts.target).toBe(document.querySelector("#segment-s1 td.actions"));
    expect(opts.values).toEqual({ keep: "1" });
  });

  it("keeps the dialog open with the server's message on an error", async () => {
    const { c, window, document } = dialog();
    const row = document.getElementById("segment-s1");
    window.htmx.ajax = vi.fn(async () => {
      const detail = { xhr: { status: 409, responseText: "segment is kept until removed\n" }, successful: false };
      row.dispatchEvent(new window.CustomEvent("htmx:responseError", { detail }));
      row.dispatchEvent(new window.CustomEvent("htmx:afterRequest", { detail }));
    });
    c.openWith({ mode: "extend", id: "s1", evictAfter: "2026-12-16T09:12:00Z" });
    c.choice = "7";
    await c.submit();
    expect(c.isOpen).toBe(true);
    expect(c.error).toBe("segment is kept until removed");
    expect(c.saving).toBe(false);
  });

  it("reports a network failure", async () => {
    const { c, window, document } = dialog();
    const row = document.getElementById("segment-s1");
    window.htmx.ajax = vi.fn(async () => {
      row.dispatchEvent(new window.CustomEvent("htmx:afterRequest", { detail: { xhr: { status: 0 }, successful: false } }));
    });
    c.openWith({ mode: "extend", id: "s1", evictAfter: "2026-12-16T09:12:00Z" });
    c.choice = "1";
    await c.submit();
    expect(c.error).toBe("Couldn't reach the server. Try again.");
  });

  it("opens from a row's Extend button", () => {
    const { window, document } = dialog();
    const opened = [];
    window.addEventListener("rehydrate156-open", (e) => opened.push(e.detail));
    document.getElementById("ext").click();
    expect(opened[0]).toMatchObject({ mode: "extend", id: "s1", size: "412 MB", evictAfter: "2026-12-16T09:12:00Z" });
  });

  // A keydown stand-in: trap() only reads shiftKey and calls preventDefault.
  function tab(shiftKey) {
    return { shiftKey, defaultPrevented: false, preventDefault() { this.defaultPrevented = true; } };
  }

  it("treats the radios as one tab stop in the focus trap", () => {
    const { c, document } = dialog();
    c.openWith({ mode: "rehydrate", id: "s0" });
    const seven = document.querySelector("input[value='7']");
    const one = document.querySelector("input[value='1']");
    seven.checked = true;
    // Shift+Tab from the checked radio (not the first) wraps to the last button.
    seven.focus();
    let e = tab(true);
    c.trap(e);
    expect(e.defaultPrevented).toBe(true);
    expect(document.activeElement).toBe(document.getElementById("primary"));
    // From any radio in the group too.
    one.focus();
    e = tab(true);
    c.trap(e);
    expect(document.activeElement).toBe(document.getElementById("primary"));
    // Tab from the last button wraps to the group's checked radio.
    e = tab(false);
    c.trap(e);
    expect(e.defaultPrevented).toBe(true);
    expect(document.activeElement).toBe(seven);
    // Tab inside the dialog is left alone.
    document.getElementById("cancel").focus();
    e = tab(false);
    c.trap(e);
    expect(e.defaultPrevented).toBe(false);
  });
});
