// Unit tests for internal/ui/static/js/47-export.js: the Export menu on
// the results summary line.
import { describe, expect, it } from "vitest";
import { loadApp } from "./load-app.mjs";

const MENU_HTML = `
  <div class="export-menu">
    <button type="button" class="export-menu-button">Export</button>
    <div class="export-menu-list" role="menu">
      <a role="menuitem" tabindex="-1" href="/api/query/export?format=ndjson">NDJSON</a>
      <a role="menuitem" tabindex="-1" href="/api/query/export?format=csv">CSV</a>
      <span class="export-menu-cap">Stops at 10,000 rows</span>
    </div>
  </div>
  <button type="button" id="elsewhere">Elsewhere</button>`;

function newMenu() {
  const app = loadApp(MENU_HTML);
  const root = app.document.querySelector(".export-menu");
  const button = app.document.querySelector(".export-menu-button");
  const menu = app.document.querySelector(".export-menu-list");
  const view = app.component("export47Menu", {
    $root: root,
    $refs: { button, menu },
    $nextTick: (fn) => fn(),
  });
  const items = [...menu.querySelectorAll("[role='menuitem']")];
  const key = (k, target = app.document.activeElement) => {
    const e = new app.window.KeyboardEvent("keydown", { key: k, cancelable: true });
    Object.defineProperty(e, "target", { value: target });
    view.onKeydown(e);
    return e;
  };
  return { ...app, view, button, items, key };
}

describe("registration", () => {
  it("registers export47Menu on alpine:init", () => {
    expect(Object.keys(loadApp().factories)).toContain("export47Menu");
  });
});

describe("export47Menu", () => {
  it("opens on the first item and toggles closed back to the button", () => {
    const { view, button, items, document } = newMenu();
    view.toggle();
    expect(view.open).toBe(true);
    expect(document.activeElement).toBe(items[0]);
    view.toggle();
    expect(view.open).toBe(false);
    expect(document.activeElement).toBe(button);
  });

  it("opens from the button with the arrow keys", () => {
    const { view, button, items, key, document } = newMenu();
    const e = key("ArrowUp", button);
    expect(e.defaultPrevented).toBe(true);
    expect(view.open).toBe(true);
    expect(document.activeElement).toBe(items[1]);
  });

  it("ignores keys on a closed menu other than arrows on the button", () => {
    const { view, button, key } = newMenu();
    key("Enter", button);
    key("ArrowDown", null);
    expect(view.open).toBe(false);
  });

  it("moves focus with arrows, Home and End, wrapping around", () => {
    const { view, items, key, document } = newMenu();
    view.show(0);
    key("ArrowDown");
    expect(document.activeElement).toBe(items[1]);
    key("ArrowDown");
    expect(document.activeElement).toBe(items[0]);
    key("ArrowUp");
    expect(document.activeElement).toBe(items[1]);
    key("Home");
    expect(document.activeElement).toBe(items[0]);
    key("End");
    expect(document.activeElement).toBe(items[1]);
  });

  it("closes on Escape and returns focus to the button", () => {
    const { view, button, key, document } = newMenu();
    view.show(0);
    const e = key("Escape");
    expect(e.defaultPrevented).toBe(true);
    expect(view.open).toBe(false);
    expect(document.activeElement).toBe(button);
  });

  it("closes on Tab without stealing focus", () => {
    const { view, items, key, document } = newMenu();
    view.show(0);
    key("Tab");
    expect(view.open).toBe(false);
    expect(document.activeElement).toBe(items[0]);
  });

  it("closes when focus leaves the menu, not when it moves inside", () => {
    const { view, items, document } = newMenu();
    view.show(0);
    view.onFocusOut({ relatedTarget: items[1] });
    expect(view.open).toBe(true);
    view.onFocusOut({ relatedTarget: document.getElementById("elsewhere") });
    expect(view.open).toBe(false);
  });

  it("closes after a format is chosen", () => {
    const { view, items, document } = newMenu();
    view.show(0);
    view.onItemClick({ target: document.querySelector(".export-menu-cap") });
    expect(view.open).toBe(true);
    view.onItemClick({ target: items[1] });
    expect(view.open).toBe(false);
  });
});
