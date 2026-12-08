// Unit tests for internal/ui/static/js/43-search-share.js: the "More"
// menu next to Search, the copy link action and the live tail handoff.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const MENU_HTML = `
  <form><input name="q" value=""></form>
  <div class="more-menu">
    <button type="button" class="more-menu-button">More</button>
    <div class="more-menu-list" role="menu">
      <button type="button" role="menuitem" tabindex="-1">Copy link to this search</button>
      <a role="menuitem" tabindex="-1" href="/tail">Tail this query</a>
      <button type="button" role="menuitem" tabindex="-1" class="extra">Added by another feature</button>
    </div>
  </div>
  <button type="button" id="elsewhere">Elsewhere</button>`;

function newMenu() {
  const app = loadApp(MENU_HTML);
  const root = app.document.querySelector(".more-menu");
  const button = app.document.querySelector(".more-menu-button");
  const menu = app.document.querySelector(".more-menu-list");
  const menuView = app.component("share43Menu", {
    $root: root,
    $refs: { button, menu },
    $nextTick: (fn) => fn(),
  });
  const items = [...menu.querySelectorAll("[role='menuitem']")];
  const key = (k, target = app.document.activeElement) => {
    const e = new app.window.KeyboardEvent("keydown", { key: k, cancelable: true });
    Object.defineProperty(e, "target", { value: target });
    menuView.onKeydown(e);
    return e;
  };
  return { ...app, menuView, button, menu, items, key };
}

describe("registration", () => {
  it("registers share43Menu on alpine:init", () => {
    expect(Object.keys(loadApp().factories)).toContain("share43Menu");
  });
});

describe("share43TailHref", () => {
  const { window } = loadApp();
  it("carries the query, encoded", () => {
    expect(window.share43TailHref('service:api "conn refused" a&b')).toBe(
      "/tail?q=service%3Aapi%20%22conn%20refused%22%20a%26b",
    );
  });
  it("opens a plain live tail for an empty query", () => {
    expect(window.share43TailHref("   ")).toBe("/tail");
    expect(window.share43TailHref(undefined)).toBe("/tail");
  });
});

describe("share43TailQuery", () => {
  const { window } = loadApp();
  it("reads q on /tail only", () => {
    expect(window.share43TailQuery(new URL("http://x/tail?q=level%3Aerror+"))).toBe("level:error");
    expect(window.share43TailQuery(new URL("http://x/tail"))).toBe("");
    expect(window.share43TailQuery(new URL("http://x/?q=level%3Aerror"))).toBe("");
  });
});

describe("share43Menu", () => {
  it("opens on click with the tail link built from the search bar and focuses the first item", () => {
    const { menuView, items, document } = newMenu();
    document.querySelector("input[name='q']").value = "level:error";
    menuView.toggle();
    expect(menuView.open).toBe(true);
    expect(menuView.tailHref).toBe("/tail?q=level%3Aerror");
    expect(document.activeElement).toBe(items[0]);
  });

  it("opens from the keyboard and moves through every item, wrapping", () => {
    const { menuView, button, items, key, document } = newMenu();
    key("ArrowUp", button);
    expect(menuView.open).toBe(true);
    expect(document.activeElement).toBe(items[2]);
    key("ArrowDown");
    expect(document.activeElement).toBe(items[0]);
    key("ArrowDown");
    expect(document.activeElement).toBe(items[1]);
    key("ArrowUp");
    expect(document.activeElement).toBe(items[0]);
    key("End");
    expect(document.activeElement).toBe(items[2]);
    key("Home");
    expect(document.activeElement).toBe(items[0]);
  });

  it("ignores arrow keys while closed unless they come from the button", () => {
    const { menuView, items, key } = newMenu();
    const e = key("ArrowDown", items[0]);
    expect(menuView.open).toBe(false);
    expect(e.defaultPrevented).toBe(false);
  });

  it("closes on Escape and gives focus back to the button", () => {
    const { menuView, button, key, document } = newMenu();
    menuView.toggle();
    const e = key("Escape");
    expect(e.defaultPrevented).toBe(true);
    expect(menuView.open).toBe(false);
    expect(document.activeElement).toBe(button);
  });

  it("closes when focus leaves it, but not when it moves inside", () => {
    const { menuView, items, document } = newMenu();
    menuView.toggle();
    menuView.onFocusOut({ relatedTarget: items[1] });
    expect(menuView.open).toBe(true);
    menuView.onFocusOut({ relatedTarget: document.getElementById("elsewhere") });
    expect(menuView.open).toBe(false);
  });

  it("closes after any item is activated, including items from other features", () => {
    const { menuView, items } = newMenu();
    menuView.toggle();
    menuView.onItemClick({ target: items[2] });
    expect(menuView.open).toBe(false);
  });

  it("copies the address bar and confirms for a moment", async () => {
    const { menuView, window } = newMenu();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(window.navigator, "clipboard", { value: { writeText }, configurable: true });
    Object.defineProperty(window, "isSecureContext", { value: true, configurable: true });
    const timers = [];
    window.setTimeout = (fn, ms) => timers.push({ fn, ms });
    await menuView.copyLink();
    expect(writeText).toHaveBeenCalledWith(window.location.href);
    expect(menuView.status).toBe("Link copied");
    expect(timers).toHaveLength(1);
    timers[0].fn();
    expect(menuView.status).toBe("");
  });

  it("falls back to a textarea copy without the clipboard API", async () => {
    const { menuView, window, document } = newMenu();
    Object.defineProperty(window, "isSecureContext", { value: false, configurable: true });
    document.execCommand = vi.fn().mockReturnValue(true);
    await menuView.copyLink();
    expect(document.execCommand).toHaveBeenCalledWith("copy");
    expect(menuView.status).toBe("Link copied");
    expect(document.querySelector("textarea")).toBeNull();
  });

  it("says so when copying fails", async () => {
    const { menuView, window, document } = newMenu();
    Object.defineProperty(window, "isSecureContext", { value: false, configurable: true });
    document.execCommand = vi.fn().mockReturnValue(false);
    await menuView.copyLink();
    expect(menuView.status).toMatch(/^Copy failed/);
  });
});

describe("live tail handoff", () => {
  it("fills the filter from /tail?q= on alpine:init", () => {
    const app = loadApp('<div class="tail"><input name="q"></div>');
    app.window.happyDOM.setURL("http://localhost:8080/tail?q=service%3Aapi");
    app.document.dispatchEvent(new app.window.Event("alpine:init"));
    expect(app.document.querySelector("input[name='q']").value).toBe("service:api");
  });

  it("leaves the filter alone on a plain /tail", () => {
    const app = loadApp('<div class="tail"><input name="q" value="kept"></div>');
    app.window.happyDOM.setURL("http://localhost:8080/tail");
    app.document.dispatchEvent(new app.window.Event("alpine:init"));
    expect(app.document.querySelector("input[name='q']").value).toBe("kept");
  });

  it("starts the tail with the prefilled filter", () => {
    const app = loadApp('<div class="tail"><input name="q" value="level:error"></div>');
    const view = { filter: "", start: vi.fn() };
    app.window.share43StartTail(view, app.document.querySelector(".tail"));
    expect(view.filter).toBe("level:error");
    expect(view.start).toHaveBeenCalled();
  });

  it("does not start with an empty filter", () => {
    const app = loadApp('<div class="tail"><input name="q" value=" "></div>');
    const view = { filter: "", start: vi.fn() };
    app.window.share43StartTail(view, app.document.querySelector(".tail"));
    expect(view.start).not.toHaveBeenCalled();
  });
});

describe("searchView initial range", () => {
  it("starts from the range the server rendered from the URL", () => {
    const app = loadApp(`
      <div class="search"><form>
        <select name="time_preset"><option value="1h">1h</option><option value="custom" selected>Custom</option></select>
        <input name="from" value="2026-05-12T13:35"><input name="to" value="2026-05-12T14:35">
        <input name="q">
      </form></div>`);
    const view = app.component("searchView", { $el: app.document.querySelector(".search") });
    view.init();
    expect(view.timePreset).toBe("custom");
    expect(view.customFrom).toBe("2026-05-12T13:35");
    expect(view.customTo).toBe("2026-05-12T14:35");
  });
});
