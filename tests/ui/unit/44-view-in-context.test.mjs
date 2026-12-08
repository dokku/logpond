// #44: View in context. vicSwapResults, vicRestoreResults, vicTitle and
// the viewContext component live in 44-view-in-context.js.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const PAGE = `
<section id="results">
  <header class="result-header">3 matches</header>
  <ul class="result-rows"><li class="result-row"><button data-vic-url="/ui/context?ts=a&key=k" id="opener">View in context</button></li></ul>
  <p class="already" hidden>kept hidden</p>
</section>
<aside id="vic-drawer" tabindex="-1"><div id="vic-body" class="vic-body"></div></aside>`;

const FRAGMENT = `<div class="vic-context" data-vic-title="Context · worker · dokku-02">
  <div class="vic-banner"><button data-vic-back>Back to results</button></div>
  <ul class="result-rows vic-rows vic-original"><li class="result-row">x</li></ul>
  <div class="vic-more"><button data-vic-more="/ui/context?ts=a&key=k&n=20">Show more around</button></div>
</div>`;

// A viewContext component bound to the drawer, with htmx.ajax swapping
// FRAGMENT into its target the way htmx would.
function setup() {
  const app = loadApp(PAGE);
  const { window, document, component } = app;
  window.htmx.ajax = vi.fn((method, url, opts) => {
    opts.target.innerHTML = FRAGMENT;
    return Promise.resolve();
  });
  const drawer = document.getElementById("vic-drawer");
  const c = component("viewContext", { $el: drawer, $nextTick: (fn) => fn() });
  c.init();
  return { ...app, c, drawer };
}

describe("vicSwapResults and vicRestoreResults", () => {
  it("hides the visible results, adds the list, and restores only what it hid", () => {
    const { window, document } = loadApp(PAGE);
    const results = document.getElementById("results");
    const inline = document.createElement("div");
    const hidden = window.vicSwapResults(results, inline);
    expect(hidden.length).toBe(2);
    expect(results.lastElementChild).toBe(inline);
    expect(results.querySelector(".result-header").hidden).toBe(true);
    window.vicRestoreResults(inline, hidden);
    expect(inline.isConnected).toBe(false);
    expect(results.querySelector(".result-header").hidden).toBe(false);
    expect(results.querySelector(".already").hidden).toBe(true);
  });
});

describe("vicTitle", () => {
  it("reads the fragment's title and falls back to Context", () => {
    const { window, document } = loadApp(FRAGMENT);
    expect(window.vicTitle(document.body)).toBe("Context · worker · dokku-02");
    expect(window.vicTitle(document.createElement("div"))).toBe("Context");
  });
});

describe("viewContext", () => {
  it("registers", () => {
    const { factories } = loadApp();
    expect(factories.viewContext).toBeTypeOf("function");
  });

  it("opens from a row's button, loads the context and takes focus", async () => {
    const { window, document, c, drawer } = setup();
    const opener = document.getElementById("opener");
    opener.click();
    expect(c.open).toBe(true);
    expect(window.htmx.ajax).toHaveBeenCalledWith("GET", "/ui/context?ts=a&key=k", expect.objectContaining({ swap: "innerHTML" }));
    expect(document.activeElement).toBe(drawer);
    await Promise.resolve();
    expect(c.title).toBe("Context · worker · dokku-02");
  });

  it("closes and returns focus to the button that opened it", async () => {
    const { document, c } = setup();
    const opener = document.getElementById("opener");
    await c.show(opener.getAttribute("data-vic-url"), opener);
    c.close();
    expect(c.open).toBe(false);
    expect(document.getElementById("vic-body").innerHTML).toBe("");
    expect(document.activeElement).toBe(opener);
  });

  it("keeps the first trigger when re-centred from a row in the drawer", async () => {
    const { document, c } = setup();
    const opener = document.getElementById("opener");
    await c.show("/ui/context?ts=a&key=k", opener);
    const inner = document.createElement("button");
    document.getElementById("vic-body").appendChild(inner);
    await c.show("/ui/context?ts=b&key=j", inner);
    c.close();
    expect(document.activeElement).toBe(opener);
  });

  it("shows more around in the container it was clicked in", async () => {
    const { window, document, c } = setup();
    await c.show("/ui/context?ts=a&key=k", document.getElementById("opener"));
    document.querySelector("[data-vic-more]").click();
    const call = window.htmx.ajax.mock.calls.at(-1);
    expect(call[1]).toBe("/ui/context?ts=a&key=k&n=20");
    expect(call[2].target).toBe(document.getElementById("vic-body"));
  });

  it("opens in results and goes back without re-running the search", async () => {
    const { window, document, c } = setup();
    const opener = document.getElementById("opener");
    const results = document.getElementById("results");
    await c.show(opener.getAttribute("data-vic-url"), opener);
    await c.openInResults();
    expect(c.open).toBe(false);
    const inline = results.querySelector(".vic-inline");
    expect(inline.querySelector(".vic-original")).not.toBeNull();
    expect(results.querySelector(".result-header").hidden).toBe(true);
    expect(document.activeElement).toBe(inline.querySelector("[data-vic-back]"));

    const calls = window.htmx.ajax.mock.calls.length;
    inline.querySelector("[data-vic-back]").click();
    expect(window.htmx.ajax.mock.calls.length).toBe(calls);
    expect(results.querySelector(".vic-inline")).toBeNull();
    expect(results.querySelector(".result-header").hidden).toBe(false);
    expect(document.activeElement).toBe(opener);
  });

  it("forgets the hidden results when a new search replaces them", async () => {
    const { window, document, c } = setup();
    const opener = document.getElementById("opener");
    const results = document.getElementById("results");
    await c.show(opener.getAttribute("data-vic-url"), opener);
    await c.openInResults();
    document.dispatchEvent(new window.CustomEvent("htmx:beforeSwap", { detail: { target: results } }));
    results.innerHTML = "<p class='fresh'>new results</p>";
    c.backToResults();
    expect(results.querySelector(".fresh")).not.toBeNull();
  });
});
