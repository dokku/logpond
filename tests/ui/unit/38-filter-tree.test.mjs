// Unit tests for internal/ui/static/js/38-filter-tree.js: writing a filter
// tree back as search-bar text, the tree edits, rendering and the
// component's two-way binding with the search bar.
//
// 38-filter-tree.roundtrip.json holds trees the Go parser returns for
// each `q` and the `text` the editor must write for them;
// TestFilterTreeRoundTrip in internal/ui/filter_tree_test.go checks that
// each text parses back to the same tree.
import { readFileSync } from "node:fs";
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const CASES = JSON.parse(readFileSync(new URL("./38-filter-tree.roundtrip.json", import.meta.url), "utf8"));

const leaf = (field, op, value) => (value === undefined ? { field, op } : { field, op, value });
const and = (...children) => ({ op: "and", children });
const or = (...children) => ({ op: "or", children });
const not = (child) => ({ op: "and", not: true, children: [child] });

describe("filterTreeQuery", () => {
  const { window } = loadApp();

  it.each(CASES.map((c) => [c.q, c]))("writes the tree of %s so it parses back", (_, c) => {
    expect(window.filterTreeQuery(c.filter, c.search)).toBe(c.text);
  });

  it("covers quoting, @paths, ranges, negation and nested groups", () => {
    const qs = CASES.map((c) => c.q);
    for (const q of ['@path:"C:\\\\tmp \\"x\\""', "@a.b.c:\"x y\"", "@duration_ms:[1000 TO 5000]", "@http.status_code:>=500", "-(level:error OR level:warn)", "service:api AND (level:error OR (level:warn AND @duration_ms:>1000))"]) {
      expect(qs).toContain(q);
    }
  });

  it("writes operators the parser never returns as negations", () => {
    expect(window.filterTreeQuery(and(leaf("host", "neq", "a")), null)).toBe("-host:a");
    expect(window.filterTreeQuery(and(leaf("level", "not_in", ["a", "b"])), null)).toBe("-level:(a OR b)");
    expect(window.filterTreeQuery(and(not(leaf("host", "neq", "a"))), null)).toBe("NOT (-host:a)");
  });

  it("returns null for trees the syntax cannot write", () => {
    expect(window.filterTreeQuery(and(leaf("host", "contains", "a b")), null)).toBeNull();
    expect(window.filterTreeQuery(and(leaf("host", "starts_with", "a*")), null)).toBe("host:a\\**");
    expect(window.filterTreeQuery(and(leaf("bad field", "eq", "x")), null)).toBeNull();
    // #224: a quoted segment has to hold a key; the server refuses "".
    expect(window.filterTreeQuery(and(leaf('attributes.a."".b', "eq", "x")), null)).toBeNull();
    expect(window.filterTreeQuery(and(leaf('attributes.a."b.c"', "eq", "x")), null)).toBe('@a."b.c":x');
    expect(window.filterTreeQuery(and(leaf("level", "in", [])), null)).toBeNull();
    expect(window.filterTreeQuery(and(leaf("level", "eq", null)), null)).toBeNull();
  });

  // #321: a word or phrase under OR or NOT is a search leaf, which reads
  // message and raw; a message contains leaf stays a field wildcard.
  it("writes search leaves as their term and message contains as a field wildcard", () => {
    const search = (value) => ({ op: "search", value });
    expect(window.filterTreeQuery(and(or(leaf("level", "eq", "error"), search('"a b"'))), null)).toBe('level:error OR "a b"');
    expect(window.filterTreeQuery(and(or(leaf("level", "eq", "error"), search("err*"))), null)).toBe("level:error OR err*");
    expect(window.filterTreeQuery(and(not(search("a\\*b"))), null)).toBe('-"a*b"');
    expect(window.filterTreeQuery(and(or(leaf("level", "eq", "error"), search(""))), null)).toBe("level:error OR *");
    expect(window.filterTreeQuery(and(or(leaf("level", "eq", "error"), search("a b"))), null)).toBeNull();
    expect(window.filterTreeQuery(and(or(leaf("level", "eq", "error"), leaf("message", "contains", "abc"))), null)).toBe("level:error OR message:*abc*");
    expect(window.filterTreeQuery(and(or(leaf("level", "eq", "error"), leaf("message", "contains", "a b"))), null)).toBeNull();
    expect(window.filterTreeQuery(and(leaf("message", "contains", "abc")), null)).toBe("message:*abc*");
  });

  it("quotes strings that would read as numbers, keywords or wildcards", () => {
    const s = (v) => window.filterTreeScalar(v);
    expect([s("42"), s("-1"), s(".5"), s("Inf"), s("to"), s("a*"), s("a b")]).toEqual(['"42"', '"-1"', '".5"', '"Inf"', '"to"', '"a*"', '"a b"']);
    expect([s(42), s(-1.5), s("api-1"), s("/x/y"), s(true), s("info"), s("nano")]).toEqual(["42", "-1.5", "api-1", "/x/y", "true", "info", "nano"]);
  });
});

describe("tree edits", () => {
  const { window } = loadApp();
  const w = window;
  const tree = and(leaf("service", "eq", "api"), or(leaf("level", "eq", "error"), leaf("level", "eq", "warn")), not(leaf("host", "eq", "h")));

  it("removes a leaf and drops groups left empty", () => {
    expect(w.filterTreeRemove(tree, [2, 0])).toEqual(and(leaf("service", "eq", "api"), tree.children[1]));
    const one = w.filterTreeRemove(tree, [1, 0]);
    expect(one.children[1]).toEqual(or(leaf("level", "eq", "warn")));
    expect(w.filterTreeRemove(and(leaf("a", "eq", 1)), [0])).toBeNull();
  });

  it("adds a leaf or a group, also to an empty tree", () => {
    expect(w.filterTreeAdd(null, [], leaf("a", "exists"))).toEqual(and(leaf("a", "exists")));
    expect(w.filterTreeAdd(tree, [1], leaf("level", "eq", "info")).children[1].children).toHaveLength(3);
    expect(w.filterTreeAdd(tree, [], or(leaf("b", "eq", 1))).children[3]).toEqual(or(leaf("b", "eq", 1)));
  });

  it("changes a group's operator, keeping the root an AND", () => {
    expect(w.filterTreeToggleOp(tree, [1]).children[1].op).toBe("and");
    const r = w.filterTreeToggleOp(tree, []);
    expect(r.op).toBe("and");
    expect(r.children).toHaveLength(1);
    expect(r.children[0].op).toBe("or");
    expect(w.filterTreeQuery(r, null)).toBe("service:api OR (level:error OR level:warn) OR -host:h");
  });

  it("negates and un-negates leaves and groups the way the parser writes NOT", () => {
    expect(w.filterTreeNegated(tree, [2, 0])).toBe(true);
    expect(w.filterTreeNegated(tree, [0])).toBe(false);
    const un = w.filterTreeSetNegated(tree, [2, 0], false);
    expect(un.children[2]).toEqual(leaf("host", "eq", "h"));
    const neg = w.filterTreeSetNegated(tree, [1], true);
    expect(neg.children[1]).toEqual(not(tree.children[1]));
    expect(w.filterTreeQuery(neg, null)).toBe("service:api -(level:error OR level:warn) -host:h");
    expect(w.filterTreeSetNegated(neg, [1, 0], false)).toEqual(tree);
  });

  it("does not change the tree it was given", () => {
    const before = JSON.stringify(tree);
    w.filterTreeRemove(tree, [0]);
    w.filterTreeToggleOp(tree, [1]);
    w.filterTreeSetNegated(tree, [0], true);
    expect(JSON.stringify(tree)).toBe(before);
  });

  it("reads popover values as the search bar would", () => {
    expect(w.filterTreeValue(" 500 ", "eq")).toBe(500);
    expect(w.filterTreeValue('"500"', "eq")).toBe("500");
    expect(w.filterTreeValue("api", "eq")).toBe("api");
    expect(w.filterTreeValue("500", "contains")).toBe("500");
    expect(w.filterTreeValue("error, warn, 5", "in")).toEqual(["error", "warn", 5]);
  });

  it("labels leaves", () => {
    expect(w.filterTreeLabel(leaf("attributes.http.status_code", "gte", 500))).toBe("@http.status_code >= 500");
    expect(w.filterTreeLabel(leaf("level", "in", ["a", "b"]))).toBe("level in a, b");
    expect(w.filterTreeLabel(leaf("attributes.trace", "exists"))).toBe("@trace exists");
  });
});

describe("filterTreeRender", () => {
  it("renders pills, bracketed groups and AND / OR / NOT connectors", () => {
    const { window, document } = loadApp('<div id="t"></div>');
    const el = document.getElementById("t");
    const tree = and(leaf("service", "eq", "api"), or(leaf("level", "eq", "error"), leaf("attributes.code", "gte", 500)), not(leaf("host", "eq", "h")));
    window.filterTreeRender(el, tree, "boom");
    const leaves = [...el.querySelectorAll(".ft38-leaf")].map((b) => [b.textContent, b.dataset.path]);
    expect(leaves).toEqual([
      ["service = api", "0"],
      ["level = error", "1.0"],
      ["@code >= 500", "1.1"],
      ["host = h", "2.0"],
    ]);
    expect([...el.children].filter((c) => c.classList.contains("ft38-op")).map((c) => c.textContent)).toEqual(["AND", "AND NOT", "AND"]);
    const group = el.querySelector(".ft38-group");
    expect(group.getAttribute("role")).toBe("group");
    expect(group.querySelector(".ft38-op").textContent).toBe("OR");
    expect(group.querySelector('[data-act="menu"]').dataset.path).toBe("1");
    expect(el.querySelector(".ft38-text").textContent).toContain('"boom"');
    expect(el.querySelector(".ft38-add-root").textContent).toBe("+ add");
    for (const b of el.querySelectorAll("button")) expect(b.type).toBe("button");
  });

  // #321: each free-text word or phrase is its own term, so its own pill.
  it("renders one pill per free-text term", () => {
    const { window, document } = loadApp('<div id="t"></div>');
    const el = document.getElementById("t");
    window.filterTreeRender(el, and(leaf("service", "eq", "api")), 'timeout "connection refused"');
    expect([...el.querySelectorAll(".ft38-text span")].map((s) => s.textContent)).toEqual(['"timeout"', '"connection refused"']);
    expect([...el.querySelectorAll('[data-act="text"]')].map((b) => b.dataset.term)).toEqual(["0", "1"]);
    expect([...el.children].filter((c) => c.classList.contains("ft38-op")).map((c) => c.textContent)).toEqual(["AND", "AND"]);
  });
});

describe("filterTreeSearchTerms", () => {
  const { window } = loadApp();

  const p = (text) => ({ text, wildcard: false });
  const w = (text) => ({ text, wildcard: true });

  // The same cases as TestSearchTerms in internal/query/search_terms_test.go.
  it.each([
    ["", []],
    ["connection refused", [p("connection"), p("refused")]],
    ['"connection refused" timeout', [p("connection refused"), p("timeout")]],
    ['timeout"connection refused"', [p("timeout"), p("connection refused")]],
    ['"say \\"hi\\"" "C:\\\\temp" "a\\nb"', [p('say "hi"'), p("C:\\temp"), p("a\\nb")]],
    ["C:\\temp", [p("C:\\temp")]],
    ['"" "  " x', [p("x")]],
    ["\u00a0 x", [p("x")]],
    ['"unclosed phrase', [p("unclosed phrase")]],
    ['"trailing\\', [p("trailing\\")]],
    ["err* conn?ction", [w("err*"), w("conn?ction")]],
    ["a\\*b a\\?b a\\\\b", [p("a*b"), p("a?b"), p("a\\b")]],
    ["a\\*b* C:\\temp*", [w("a\\*b*"), w("C:\\temp*")]],
    ["* ** *** x", [p("x")]],
    ['"a*b"', [p("a*b")]],
  ])("reads %j", (search, want) => {
    expect(window.filterTreeSearchTerms(search)).toEqual(want);
  });

  it("writes terms back so each stays its own term", () => {
    expect(window.filterTreeSearchText([p("café"), p("connection refused"), p("user=alice"), p("OR"), p("-x"), p("a*b")])).toBe('café "connection refused" "user=alice" "OR" "-x" "a*b"');
    expect(window.filterTreeSearchText([w("err*"), w("a\\*b*"), w("x**y")])).toBe("err* a\\*b* x**y");
    // A wildcard word the search bar can't hold can't be quoted.
    expect(window.filterTreeSearchText([w("C:\\temp*")])).toBeNull();
    expect(window.filterTreeSearchText([w("-x*")])).toBeNull();
  });

  it("formats terms as the server does", () => {
    const f = window.filterTreeFormatTerm;
    expect([f(p("x")), f(p("a b")), f(p("a*b")), f(p("C:\\temp")), f(w("C:\\temp*")), f(w("a\\*b*"))]).toEqual(["x", '"a b"', '"a*b"', '"C:\\\\temp"', "C:\\temp*", "a\\*b*"]);
  });
});

describe("filterTree component", () => {
  function setup(q) {
    const app = loadApp(`<form><input name="q" value='${q}'></form><div><div id="tree"></div></div><div id="pop"><div class="ft38-menu"><button>x</button></div></div><input id="field">`);
    const { document, window } = app;
    const c = app.component("filterTree", {
      $refs: { tree: document.getElementById("tree"), pop: document.getElementById("pop"), field: document.getElementById("field") },
      $nextTick: (fn) => fn(),
    });
    c.init();
    return { ...app, c, input: document.querySelector("input[name='q']"), w: window };
  }

  it("registers", () => {
    const { factories } = loadApp();
    expect(factories.filterTree).toBeTypeOf("function");
  });

  it("parses the search bar into the tree when opened", async () => {
    const { c, w, document } = setup("service:api");
    const filter = and(leaf("service", "eq", "api"));
    w.fetch = vi.fn(async () => ({ ok: true, json: async () => ({ filter, search: null }) }));
    c.toggle();
    await vi.waitFor(() => expect(c.root).toEqual(filter));
    expect(w.fetch).toHaveBeenCalledWith("/api/parse-query", expect.objectContaining({ method: "POST", body: JSON.stringify({ q: "service:api" }) }));
    expect(document.querySelector(".ft38-leaf").textContent).toBe("service = api");
  });

  it("keeps the last good tree and shows the error on a parse error", async () => {
    const { c, w, input } = setup("service:api");
    const filter = and(leaf("service", "eq", "api"));
    w.fetch = vi.fn(async () => ({ ok: true, json: async () => ({ filter, search: null }) }));
    c.toggle();
    await vi.waitFor(() => expect(c.root).toEqual(filter));
    input.value = "service:(";
    w.fetch = vi.fn(async () => ({ ok: false, json: async () => ({ error: { message: "expected value in list", details: { column: 10 } } }) }));
    await c.parse();
    expect(c.root).toEqual(filter);
    expect(c.error).toContain("expected value in list (column 10)");
  });

  it("writes tree edits to the search bar and re-runs the search", async () => {
    const { c, w, input } = setup("");
    const seen = [];
    input.addEventListener("input", () => seen.push(input.value));
    c.open = true;
    c.root = and(leaf("service", "eq", "api"), leaf("level", "eq", "error"));
    c.sent = "service:api level:error";
    c.render();
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="remove"][data-path="1"]') });
    expect(input.value).toBe("service:api");
    expect(seen).toEqual(["service:api"]);
    expect(w.htmx.trigger).toHaveBeenCalledWith(input.closest("form"), "submit");
    // The input event for its own text does not re-parse.
    w.fetch = vi.fn();
    await c.parse();
    expect(w.fetch).not.toHaveBeenCalled();
  });

  // #317: a non-ASCII attribute path is writable, so removing the pill
  // beside it keeps it in the search bar.
  it("removes a pill next to a non-ASCII attribute", () => {
    const { c, input } = setup("");
    c.root = and(leaf("attributes.café", "eq", "x"), leaf("level", "eq", "error"));
    c.render();
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="remove"][data-path="1"]') });
    expect(input.value).toBe("@café:x");
  });

  // #321: removing one free-text pill keeps the other terms as terms.
  it("removes one free-text term", () => {
    const { c, input } = setup("");
    c.root = and(leaf("level", "eq", "error"));
    c.search = 'timeout "connection refused" café';
    c.render();
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="text"][data-term="0"]') });
    expect(input.value).toBe('level:error "connection refused" café');
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="text"][data-term="1"]') });
    expect(input.value).toBe('level:error "connection refused"');
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="text"][data-term="0"]') });
    expect(input.value).toBe("level:error");
  });

  it("leaves the search bar alone when an edit can't be written", () => {
    const { c, w, input } = setup("keep");
    c.root = and(leaf("bad field", "eq", "x"), leaf("level", "eq", "error"));
    c.render();
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="remove"][data-path="1"]') });
    expect(input.value).toBe("keep");
    // The tree is current, so it is not shown as stale like a parse error.
    expect(c.notice).toMatch(/can't be written/);
    expect(c.error).toBe("");
    expect(w.htmx.trigger).not.toHaveBeenCalled();
  });

  it("applies the condition popover, wrapping in NOT when asked", () => {
    const { c, input } = setup("");
    c.root = and(leaf("service", "eq", "api"));
    c.render();
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="edit"]') });
    expect(c.pop.mode).toBe("leaf");
    expect([c.fField, c.fOp, c.fValue, c.fNot]).toEqual(["service", "eq", "api", false]);
    c.fField = "@http.status_code";
    c.fOp = "gte";
    c.fValue = "500";
    c.fNot = true;
    c.apply();
    expect(input.value).toBe("-@http.status_code:>=500");
    expect(c.pop).toBeNull();
  });

  it("adds a condition in a new group from the + menu", () => {
    const { c, input } = setup("");
    c.root = and(leaf("service", "eq", "api"));
    c.render();
    c.onClick({ target: c.$refs.tree.querySelector(".ft38-add-root") });
    expect(c.pop.mode).toBe("menu");
    c.menuAdd(true);
    c.fField = "level";
    c.fOp = "in";
    c.fValue = "error, warn";
    c.apply();
    expect(input.value).toBe("service:api (level:(error OR warn))");
    expect(c.root.children[1]).toEqual(or(leaf("level", "in", ["error", "warn"])));
  });

  // #321: a free-text condition is a search leaf, edited as its term.
  it("adds and edits a free-text condition", () => {
    const { c, input } = setup("");
    c.root = and(leaf("service", "eq", "api"));
    c.render();
    c.onClick({ target: c.$refs.tree.querySelector(".ft38-add-root") });
    c.menuAdd(true);
    c.fOp = "search";
    c.fValue = '"connection refused"';
    c.apply();
    expect(c.root.children[1]).toEqual(or({ op: "search", value: '"connection refused"' }));
    expect(input.value).toBe('service:api ("connection refused")');
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="edit"][data-path="1.0"]') });
    expect([c.fOp, c.fValue]).toEqual(["search", '"connection refused"']);
    c.fValue = "two words";
    c.apply();
    expect(c.fError).toBe("Enter one word or one quoted phrase.");
    c.fValue = "err*";
    c.fNot = true;
    c.apply();
    expect(input.value).toBe("service:api (-err*)");
  });

  it("refuses a condition the syntax cannot write", () => {
    const { c, input } = setup("x");
    c.root = and(leaf("service", "eq", "api"));
    c.render();
    c.onClick({ target: c.$refs.tree.querySelector('[data-act="edit"]') });
    c.fOp = "contains";
    c.fValue = "two words";
    c.apply();
    expect(c.fError).toMatch(/can't be written/);
    expect(input.value).toBe("x");
    c.fValue = "";
    c.fOp = "eq";
    c.apply();
    expect(c.fError).toBe("Enter a value.");
  });
});
