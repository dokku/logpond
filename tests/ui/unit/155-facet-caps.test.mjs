// #155: after a save from a row's edit form swaps the Admin Facets
// table, focus goes back to that row's Edit cap (or Edit) button. The
// helper lives in 155-facet-caps.js.
import { describe, expect, it } from "vitest";
import { loadApp } from "./load-app.mjs";

const TABLE = `<div id="facet-table"><table><tbody>
  <tr data-facet-name="level"><td>level</td><td><button aria-label="Edit cap for level">Edit cap</button></td></tr>
  <tr data-facet-name="rid"><td>rid</td><td><button>Edit</button><button>Del</button></td></tr>
</tbody></table></div>`;

function formWithId(document, id) {
  const f = document.createElement("form");
  f.id = id;
  return f;
}

describe("facetCaps155RestoreFocus", () => {
  it("focuses the saved row's button", () => {
    const { window, document } = loadApp(TABLE);
    const table = document.getElementById("facet-table");
    expect(window.facetCaps155RestoreFocus(table, formWithId(document, "facet-edit-level"))).toBe(true);
    expect(document.activeElement.textContent).toBe("Edit cap");
    expect(window.facetCaps155RestoreFocus(table, formWithId(document, "facet-edit-rid"))).toBe(true);
    expect(document.activeElement.textContent).toBe("Edit");
  });

  it("ignores Add and Delete swaps and unknown rows", () => {
    const { window, document } = loadApp(TABLE);
    const table = document.getElementById("facet-table");
    const del = document.createElement("button");
    expect(window.facetCaps155RestoreFocus(table, del)).toBe(false);
    expect(window.facetCaps155RestoreFocus(table, formWithId(document, "add-facet"))).toBe(false);
    expect(window.facetCaps155RestoreFocus(table, formWithId(document, "facet-edit-gone"))).toBe(false);
    expect(window.facetCaps155RestoreFocus(table, null)).toBe(false);
  });

  it("runs on an afterSwap of the facet table", () => {
    const { window, document } = loadApp(TABLE);
    const table = document.getElementById("facet-table");
    const ev = new window.CustomEvent("htmx:afterSwap", {
      bubbles: true,
      detail: { target: table, requestConfig: { elt: formWithId(document, "facet-edit-level") } },
    });
    table.dispatchEvent(ev);
    expect(document.activeElement.textContent).toBe("Edit cap");
  });
});

describe("facetRow155", () => {
  it("opens and cancels the editor, clearing the error line and refocusing Edit", () => {
    const { document, component } = loadApp(TABLE);
    const tr = document.querySelector('tr[data-facet-name="level"]');
    const box = document.createElement("p");
    box.setAttribute("data-auth-error", "");
    tr.appendChild(box);
    const btn = tr.querySelector("button");
    const row = component("facetRow155", { $root: tr, $refs: { editBtn: btn }, $nextTick: (fn) => fn() });
    expect(row.edit).toBe(false);
    box.hidden = false;
    row.open();
    expect(row.edit).toBe(true);
    expect(box.hidden).toBe(true);
    box.hidden = false;
    row.cancel();
    expect(row.edit).toBe(false);
    expect(box.hidden).toBe(true);
    expect(document.activeElement).toBe(btn);
  });
});
