// #78: the top bar's Display menu and row density (78-density.js).
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const html = (document) => document.documentElement.classList;

describe("density persistence", () => {
  it("defaults to compact and marks the root before Alpine starts", () => {
    const { window, document } = loadApp();
    expect(window.localStorage.getItem("logpond.density")).toBeNull();
    expect(window.density78Get()).toBe("compact");
    expect(html(document).contains("density-compact")).toBe(true);
    expect(html(document).contains("density-comfortable")).toBe(false);
  });

  it("stores the choice and swaps the root class", () => {
    const { window, document } = loadApp();
    expect(window.density78Set("comfortable")).toBe("comfortable");
    expect(window.localStorage.getItem("logpond.density")).toBe("comfortable");
    expect(html(document).contains("density-comfortable")).toBe(true);
    expect(html(document).contains("density-compact")).toBe(false);

    window.density78Set("compact");
    expect(window.localStorage.getItem("logpond.density")).toBe("compact");
    expect(html(document).contains("density-compact")).toBe(true);
    expect(html(document).contains("density-comfortable")).toBe(false);
  });

  it("reads the stored choice back", () => {
    const { window } = loadApp();
    window.localStorage.setItem("logpond.density", "comfortable");
    expect(window.density78Get()).toBe("comfortable");
  });

  it("falls back to compact for an unknown stored or requested value", () => {
    const { window } = loadApp();
    window.localStorage.setItem("logpond.density", "spacious");
    expect(window.density78Get()).toBe("compact");
    expect(window.density78Set("bogus")).toBe("compact");
    expect(window.localStorage.getItem("logpond.density")).toBe("compact");
  });
});

describe("density78Menu", () => {
  const PANEL = `<div id="wrap"><button id="btn"></button><div id="panel">
    <input type="radio" name="d" value="compact">
    <input type="radio" name="d" value="comfortable" checked>
  </div></div><button id="outside"></button>`;

  function menu(document) {
    return {
      $el: document.getElementById("wrap"),
      $refs: { button: document.getElementById("btn"), panel: document.getElementById("panel") },
      $nextTick: (fn) => fn(),
    };
  }

  it("registers and starts closed with the stored density", () => {
    const { window, document, component } = loadApp(PANEL);
    window.localStorage.setItem("logpond.density", "comfortable");
    const m = component("density78Menu", menu(document));
    expect(m.open).toBe(false);
    expect(m.density).toBe("comfortable");
  });

  it("opens on the checked radio and Escape closes it back onto the button", () => {
    const { window, document, component } = loadApp(PANEL);
    const m = component("density78Menu", menu(document));
    m.toggle();
    expect(m.open).toBe(true);
    expect(document.activeElement).toBe(document.querySelector("input[value='comfortable']"));

    const e = { key: "Escape", preventDefault: vi.fn(), stopPropagation: vi.fn() };
    m.onKeydown(e);
    expect(m.open).toBe(false);
    expect(e.preventDefault).toHaveBeenCalled();
    expect(document.activeElement).toBe(document.getElementById("btn"));
    expect(window.localStorage.getItem("logpond.density")).toBeNull();
  });

  it("setDensity stores and applies without closing", () => {
    const { window, document, component } = loadApp(PANEL);
    const m = component("density78Menu", menu(document));
    m.show();
    m.setDensity("comfortable");
    expect(m.density).toBe("comfortable");
    expect(m.open).toBe(true);
    expect(window.localStorage.getItem("logpond.density")).toBe("comfortable");
    expect(html(document).contains("density-comfortable")).toBe(true);
  });

  it("closes when focus leaves the control", () => {
    const { document, component } = loadApp(PANEL);
    const m = component("density78Menu", menu(document));
    m.show();
    m.onFocusOut({ relatedTarget: document.querySelector("input[value='compact']") });
    expect(m.open).toBe(true);
    m.onFocusOut({ relatedTarget: document.getElementById("outside") });
    expect(m.open).toBe(false);
  });
});
