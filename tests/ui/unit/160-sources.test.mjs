// #160: the Sources tab's dialogs and the show-once secret
// (160-sources.js).
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

function pane(showNew = false) {
  const app = loadApp(`
    <div id="sources-pane" data-source="web app">
      <div class="token-new" id="secret-box"><code>lpk_live_x</code></div>
      <input id="label">
      <button id="opener">Open</button>
      <button id="done">Done</button>
    </div>`);
  const doc = app.document;
  const root = doc.getElementById("sources-pane");
  app.window.htmx.ajax = vi.fn(() => Promise.resolve());
  const c = Object.assign(app.factories.sourcesPane(showNew), {
    $root: root,
    $refs: {
      createLabel: doc.getElementById("label"),
      renameLabel: doc.getElementById("label"),
      revokeConfirm: doc.getElementById("done"),
      switchConfirm: doc.getElementById("done"),
      done: doc.getElementById("done"),
    },
    $nextTick: (fn) => fn(),
  });
  return { ...app, c, doc, root };
}

describe("sourcesPane", () => {
  it("opens in the show-once state after a create, and Done drops the secret", () => {
    const { c, doc } = pane(true);
    expect(c.flyout).toBe("done");
    c.init();
    expect(doc.activeElement.id).toBe("done");
    c.closeFlyout();
    expect(c.flyout).toBe("");
    expect(doc.getElementById("secret-box")).toBeNull();
  });

  it("drops the secret on pagehide", () => {
    const { c, doc, window } = pane(true);
    c.init();
    window.dispatchEvent(new window.Event("pagehide"));
    expect(doc.getElementById("secret-box")).toBeNull();
    c.destroy();
  });

  it("opens the create form and returns focus to the opener", () => {
    const { c, doc } = pane();
    const opener = doc.getElementById("opener");
    c.openCreate({ currentTarget: opener });
    expect(c.flyout).toBe("form");
    expect(doc.activeElement.id).toBe("label");
    c.closeFlyout();
    expect(doc.activeElement).toBe(opener);
  });

  it("fills the revoke and rename dialogs from the row's data", () => {
    const { c } = pane();
    c.openRevoke({ id: "t1", label: "vector", prefix: "lpk_live_4f8a", note: "Last used 6 days ago.", last: "true" }, null);
    expect(c.dialog).toBe("revoke");
    expect(c.current).toEqual({ id: "t1", label: "vector", prefix: "lpk_live_4f8a", note: "Last used 6 days ago.", last: true });
    c.closeDialog();
    c.openRename({ id: "t2", label: "fluent" }, null);
    expect(c.dialog).toBe("rename");
    expect(c.label).toBe("fluent");
  });

  it("sends writes to the source's pane URL", () => {
    const { c, window } = pane();
    const elt = {};
    c.send("PATCH", "tokens/t1", { label: "x" }, elt);
    expect(window.htmx.ajax).toHaveBeenCalledWith("PATCH", "/ui/admin/sources/web%20app/tokens/t1", {
      source: elt, target: "#sources-pane", swap: "outerHTML", values: { label: "x" },
    });
    c.openSwitch("on", null);
    c.send("PATCH", "", { require_token: "true" }, elt);
    expect(window.htmx.ajax).toHaveBeenLastCalledWith("PATCH", "/ui/admin/sources/web%20app", expect.anything());
  });
});
