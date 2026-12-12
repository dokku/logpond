// #276: Load more turns #results' live region off while it loads, drops
// a stale answer, shows an error answer in place of the button, and
// moves focus to the first row added. The listeners live in
// 276-load-more.js; the events are dispatched the way htmx 2 does.
import { describe, expect, it } from "vitest";
import { loadApp } from "./load-app.mjs";

const row = (n) => `<li class="result-row"><button class="row-toggle">row ${n}</button></li>`;
const PAGE = `<section id="results" aria-live="polite">
  <ul class="result-rows" id="result-rows">${row(1)}${row(2)}</ul>
  <div id="load-more"><button data-load-more>Load more</button></div>
</section>
<p id="results-status" role="status">50 more events loaded.</p>
<form id="search"></form>`;

function setup() {
  const app = loadApp(PAGE);
  const { window, document } = app;
  const fire = (target, name, detail) => {
    target.dispatchEvent(new window.CustomEvent(name, { bubbles: true, detail }));
    return detail;
  };
  return {
    ...app,
    results: document.getElementById("results"),
    list: document.getElementById("result-rows"),
    button: document.querySelector("[data-load-more]"),
    fire,
    xhr: (status, retarget) => ({ status, getResponseHeader: (h) => (h === "HX-Retarget" ? retarget : null) }),
  };
}

// A Load more request from the button up to its beforeSwap on the list.
function request(t, status = 200, retarget = null) {
  t.fire(t.button, "htmx:beforeRequest", { elt: t.button, target: t.list });
  return t.fire(t.list, "htmx:beforeSwap", { shouldSwap: status < 400, isError: status >= 400, xhr: t.xhr(status, retarget), target: t.list });
}

describe("Load more (#276)", () => {
  it("turns the live region off, and the next search turns it back on", () => {
    const t = setup();
    request(t);
    expect(t.results.getAttribute("aria-live")).toBe("off");
    // Cleared at the start, so an identical line for this page is new.
    expect(t.document.getElementById("results-status").textContent).toBe("");
    const form = t.document.getElementById("search");
    t.fire(form, "htmx:beforeRequest", { elt: form, target: t.results });
    expect(t.results.getAttribute("aria-live")).toBe("polite");
  });

  it("focuses the first row added, once", () => {
    const t = setup();
    request(t);
    t.list.insertAdjacentHTML("beforeend", row(3) + row(4));
    t.fire(t.list, "htmx:afterSwap", { target: t.list, requestConfig: { elt: t.button } });
    expect(t.document.activeElement.textContent).toBe("row 3");
    // htmx fires afterSwap on the added rows too; they must not move it.
    t.fire(t.list.lastElementChild, "htmx:afterSwap", { target: t.list, requestConfig: { elt: t.button } });
    expect(t.document.activeElement.textContent).toBe("row 3");
  });

  it("falls back to the last row when nothing was added", () => {
    const t = setup();
    request(t);
    t.fire(t.list, "htmx:afterSwap", { target: t.list, requestConfig: { elt: t.button } });
    expect(t.document.activeElement.textContent).toBe("row 2");
  });

  it("shows a 4xx or 5xx answer marked with HX-Retarget, and focuses the last row", () => {
    const t = setup();
    const d = request(t, 410, "this");
    expect(d.shouldSwap).toBe(true);
    expect(d.isError).toBe(false);
    const err = t.document.createElement("div");
    t.button.replaceWith(err);
    t.fire(err, "htmx:afterSwap", { target: t.button, requestConfig: { elt: t.button } });
    expect(t.document.activeElement.textContent).toBe("row 2");
  });

  it("leaves an error without HX-Retarget (sign-in, password change) alone", () => {
    const t = setup();
    const d = request(t, 401, null);
    expect(d.shouldSwap).toBe(false);
    expect(d.isError).toBe(true);
  });

  it("drops an answer whose list a newer search replaced", () => {
    const t = setup();
    t.fire(t.button, "htmx:beforeRequest", { elt: t.button, target: t.list });
    t.results.innerHTML = "<ul id='result-rows'></ul>";
    // The detached list's own listener still runs; document's do not.
    const d = { shouldSwap: true, isError: false, xhr: t.xhr(200, null), target: t.list };
    t.list.dispatchEvent(new t.window.CustomEvent("htmx:beforeSwap", { bubbles: true, detail: d }));
    expect(d.shouldSwap).toBe(false);
  });

  it("ignores swaps that are not Load more", () => {
    const t = setup();
    const other = t.document.createElement("button");
    t.document.body.appendChild(other);
    t.fire(other, "htmx:beforeRequest", { elt: other, target: other });
    expect(t.results.getAttribute("aria-live")).toBe("polite");
    t.fire(t.list, "htmx:afterSwap", { target: t.list, requestConfig: { elt: other } });
    t.fire(t.list, "htmx:afterSwap", { target: t.list });
    expect(t.document.activeElement).toBe(t.document.body);
  });
});
