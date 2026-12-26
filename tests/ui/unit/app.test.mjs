// Unit tests for the core files in internal/ui/static/js/ (00-*.js to
// 09-*.js). The browser behaviour as a whole is covered by the Playwright
// e2e project; these pin the logic in each helper and component method.
// A feature's tests go in their own unit/<issue>-<feature>.test.mjs file.
import { describe, expect, it, vi } from "vitest";
import { JS_FILES, loadApp } from "./load-app.mjs";

describe("registration", () => {
  it("registers every core component on alpine:init", () => {
    const { factories } = loadApp();
    // Feature files register their own components and check them in
    // their own test file, so this lists only the core ones.
    expect(Object.keys(factories)).toEqual(
      expect.arrayContaining(["adminView", "searchBar", "searchView", "tailView", "themeController"]),
    );
  });

  it("loads the js files in name order, core files first", () => {
    expect(JS_FILES.slice(0, 7)).toEqual([
      "00-theme.js",
      "01-search-view.js",
      "02-search-bar.js",
      "03-facets.js",
      "04-tail.js",
      "05-admin.js",
      "06-timestamps.js",
    ]);
  });
});

describe("composeFacetToken", () => {
  const { window } = loadApp();
  const compose = (...args) => window.composeFacetToken(...args);

  it("leaves plain tokens bare", () => {
    expect(compose("level", "error", "string")).toBe("level:error");
    expect(compose("@http.endpoint", "/api/orders", "string")).toBe("@http.endpoint:/api/orders");
  });

  it("quotes values the lexer would split or treat as syntax", () => {
    expect(compose("@msg", "connection refused", "string")).toBe('@msg:"connection refused"');
    expect(compose("@http.endpoint", "/api/orders/:id", "string")).toBe('@http.endpoint:"/api/orders/:id"');
    expect(compose("@q", "say \"hi\"", "string")).toBe('@q:"say \\"hi\\""');
    expect(compose("@path", "C:\\tmp", "string")).toBe('@path:"C:\\\\tmp"');
    expect(compose("@glob", "a*b", "string")).toBe('@glob:"a*b"');
    expect(compose("@kw", "OR", "string")).toBe('@kw:"OR"');
    expect(compose("@empty", "", "string")).toBe('@empty:""');
  });

  it("quotes numeric-looking strings but not numbers", () => {
    expect(compose("@user.id", "42", "string")).toBe('@user.id:"42"');
    expect(compose("@user.id", "42", undefined)).toBe('@user.id:"42"');
    expect(compose("@ratio", "1.5e3", "string")).toBe('@ratio:"1.5e3"');
    expect(compose("@user.id", "42", "number")).toBe("@user.id:42");
    expect(compose("@http.status_code", "500", "number")).toBe("@http.status_code:500");
  });

  // #317: a bare word may hold letters and digits in any script.
  it("leaves words in any script bare", () => {
    expect(compose("service", "café", "string")).toBe("service:café");
    expect(compose("@city", "東京", "string")).toBe("@city:東京");
    expect(compose("@n", "٤٢", "string")).toBe("@n:٤٢");
    expect(compose("@e", "½", "string")).toBe('@e:"½"');
    expect(compose("@e", "a🔥", "string")).toBe('@e:"a🔥"');
  });

  it("finds a typed non-ASCII value as the facet's token", () => {
    expect(window.findFacetToken("service:café level:error", compose("service", "café", "string"))).toBe(0);
  });
});

describe("stripFacetToken", () => {
  const { window } = loadApp();
  const strip = (...args) => window.stripFacetToken(...args);

  it("removes the token and collapses the whitespace it leaves", () => {
    expect(strip("service:api level:error host:a", "level:error")).toBe("service:api host:a");
    expect(strip("level:error", "level:error")).toBe("");
    expect(strip("  level:error   service:api ", "level:error")).toBe("service:api");
  });

  it("leaves the query alone when the token is absent", () => {
    expect(strip("service:api", "level:error")).toBe("service:api");
  });

  it("only removes the token as a whole term", () => {
    expect(strip("level:errors level:error", "level:error")).toBe("level:errors");
    expect(strip("level:errors", "level:error")).toBe("level:errors");
    expect(strip("(level:error OR level:warn)", "level:error")).toBe("( OR level:warn)");
  });
});

describe("findFacetToken", () => {
  const { window } = loadApp();
  const find = (...args) => window.findFacetToken(...args);

  it("matches at term boundaries only", () => {
    expect(find("level:error", "level:error")).toBe(0);
    expect(find("service:api level:error", "level:error")).toBe(12);
    expect(find("(level:error)", "level:error")).toBe(1);
    expect(find("xlevel:error", "level:error")).toBe(-1);
    expect(find("level:errors", "level:error")).toBe(-1);
    expect(find("level:errors level:error", "level:error")).toBe(13);
  });
});

describe("syncFacetChecks", () => {
  it("ticks exactly the boxes whose token is in the query", () => {
    const { window, document } = loadApp(`
      <div id="facets">
        <input type="checkbox" data-field="level" data-value="error" data-value-type="string">
        <input type="checkbox" data-field="level" data-value="warn" data-value-type="string" checked>
        <input type="checkbox" data-field="@http.status_code" data-value="500" data-value-type="number">
        <input type="checkbox" data-field="@user.id" data-value="42" data-value-type="string">
        <input type="checkbox" data-field="@http.endpoint" data-value="/api/orders/:id" data-value-type="string">
      </div>`);
    window.syncFacetChecks(
      document.getElementById("facets"),
      'level:error @http.status_code:500 @user.id:42 @http.endpoint:"/api/orders/:id"',
    );
    const checked = [...document.querySelectorAll("#facets input")].map((b) => b.checked);
    // @user.id:42 is the number 42, not the string facet value "42".
    expect(checked).toEqual([true, false, true, false, true]);
  });

  // #317: a non-ASCII value is written bare now, but saved queries and
  // URLs hold the quoted form; both tick the box.
  it.each(["service:café", 'service:"café"'])("ticks a non-ASCII value written as %s", (query) => {
    const { window, document } = loadApp(`
      <div id="facets">
        <input type="checkbox" data-field="service" data-value="café" data-value-type="string">
        <input type="checkbox" data-field="service" data-value="東京" data-value-type="string">
      </div>`);
    window.syncFacetChecks(document.getElementById("facets"), query + " level:error");
    expect([...document.querySelectorAll("#facets input")].map((b) => b.checked)).toEqual([true, false]);
  });
});

// #224: a facet on a key holding dots writes the quoted path; the box
// ticks for that token and unticking strips it. (Ticks are text matching:
// a typed non-canonical form such as @"label"."com.dokku.process-type"
// filters the same events but doesn't tick.)
describe("facets on quoted paths", () => {
  it("ticks and strips the token for a quoted field", () => {
    const field = '@label."com.dokku.process-type"';
    const { window, document } = loadApp(`
      <div id="facets">
        <input type="checkbox" data-field='${field}' data-value="web" data-value-type="string">
        <input type="checkbox" data-field='${field}' data-value="worker" data-value-type="string">
      </div>`);
    const token = window.composeFacetToken(field, "web", "string");
    expect(token).toBe('@label."com.dokku.process-type":web');
    const query = "service:api " + token;
    window.syncFacetChecks(document.getElementById("facets"), query);
    expect([...document.querySelectorAll("#facets input")].map((b) => b.checked)).toEqual([true, false]);
    expect(window.stripFacetForms(query, window.facetTokenForms(field, "web", "string"))).toBe("service:api");
  });
});

describe("renderLocalTimes", () => {
  it("rewrites time[data-ts] with the zone and the other zone as the title", () => {
    const { window, document } = loadApp(
      '<time data-ts="2026-05-12T14:55:33.882Z">raw</time><time data-ts="nonsense">keep</time>',
    );
    window.renderLocalTimes(document);
    const [good, bad] = document.querySelectorAll("time");
    // Vitest runs in TZ=UTC, so local time is UTC here; the #40 tests
    // cover other zones.
    expect(good.textContent).toBe("14:55:33.882 UTC");
    expect(good.title).toBe("2026-05-12 14:55:33.882 UTC");
    expect(bad.textContent).toBe("keep");
  });
});

// A search bar with its dropdown, as the templates render it.
function searchBarDOM(items = []) {
  const list = items.length
    ? `<ul class="suggestion-list">${items
        .map(([text, kind]) => `<li class="suggestion" data-text="${text}" data-kind="${kind}"></li>`)
        .join("")}</ul>`
    : "";
  return `<div class="search-bar"><input name="q"><div class="suggestions">${list}</div></div>`;
}

function newSearchBar(items, value = "", cursor = value.length) {
  const app = loadApp(searchBarDOM(items));
  const root = app.document.querySelector(".search-bar");
  const input = root.querySelector("input");
  input.value = value;
  input.setSelectionRange(cursor, cursor);
  const bar = app.component("searchBar", { $refs: { input }, $root: root, $el: root });
  bar.init();
  return { ...app, bar, input, root };
}

const key = (k) => ({ key: k, preventDefault: vi.fn() });

describe("searchBar.applySuggestion", () => {
  it.each([
    ["field", "service", "service:"],
    ["core", "level", "level:"],
    ["custom", "@http.endpoint", "@http.endpoint:"],
    ["value", "error", "error "],
  ])("a %s suggestion replaces the partial token", (kind, text, inserted) => {
    const { bar, input, root } = newSearchBar([[text, kind]], "host:a " + text.slice(0, 3));
    bar.focused = true;
    const onInput = vi.fn();
    input.addEventListener("input", onInput);

    bar.applySuggestion(root.querySelector(".suggestion"));

    expect(input.value).toBe("host:a " + inserted);
    expect(input.selectionStart).toBe(input.value.length);
    expect(bar.q).toBe(input.value);
    expect(bar.focused).toBe(false);
    expect(onInput).toHaveBeenCalledTimes(1);
  });

  it("keeps the text after the cursor", () => {
    const { bar, input, root } = newSearchBar([["service", "field"]], "serv level:error", 4);
    bar.applySuggestion(root.querySelector(".suggestion"));
    expect(input.value).toBe("service: level:error");
    expect(input.selectionStart).toBe("service:".length);
  });

  // #317: a word may hold letters outside ASCII.
  it.each([
    ["@city:東京", "東京駅", "@city:東京駅 "],
    ["service:café", "cafés", "service:cafés "],
    ["service:Прив", "Привет", "service:Привет "],
  ])("replaces the non-ASCII partial of %s", (typed, text, want) => {
    const { bar, input, root } = newSearchBar([[text, "value"]], typed);
    bar.applySuggestion(root.querySelector(".suggestion"));
    expect(input.value).toBe(want);
  });
});

describe("searchBar suggest requests", () => {
  const configRequest = (input) => {
    const e = new input.ownerDocument.defaultView.CustomEvent("htmx:configRequest", {
      detail: { parameters: { q: input.value } },
    });
    input.dispatchEvent(e);
    return e.detail.parameters;
  };

  it("sends the cursor as it is when the request is built", () => {
    const { input } = newSearchBar([], "");
    expect(configRequest(input).cursor_pos).toBe("0");

    input.value = "service:ap";
    input.setSelectionRange(10, 10);
    expect(configRequest(input).cursor_pos).toBe("10");

    input.setSelectionRange(4, 4);
    expect(configRequest(input).cursor_pos).toBe("4");
  });

  it("counts the cursor in UTF-8 bytes, as the server slices the query", () => {
    const { input } = newSearchBar([], "héllo serv");
    expect(configRequest(input).cursor_pos).toBe("11");
  });

  it("typing reopens the dropdown at its first item", () => {
    const { bar, input } = newSearchBar([["service", "field"]], "s");
    input.focus();
    bar.focused = false;
    bar.activeIndex = 3;
    input.value = "se";
    input.dispatchEvent(new input.ownerDocument.defaultView.Event("input", { bubbles: true }));
    expect(bar.focused).toBe(true);
    expect(bar.activeIndex).toBe(0);
  });

  it("a query rewritten by other code leaves the dropdown closed", () => {
    const { bar, input } = newSearchBar([["service", "field"]], "s");
    input.blur();
    bar.focused = false;
    input.value = "level:error";
    input.dispatchEvent(new input.ownerDocument.defaultView.Event("input", { bubbles: true }));
    expect(bar.focused).toBe(false);
  });
});

describe("searchBar.onKeydown", () => {
  const items = [
    ["service", "field"],
    ["source", "field"],
    ["status", "field"],
  ];

  it("Escape closes the dropdown with or without a list", () => {
    for (const list of [[], items]) {
      const { bar } = newSearchBar(list, "s");
      bar.focused = true;
      bar.onKeydown(key("Escape"));
      expect(bar.focused).toBe(false);
    }
  });

  it("arrow keys move the active item and clamp at both ends", () => {
    const { bar } = newSearchBar(items, "s");
    const down = key("ArrowDown");
    for (let i = 0; i < 5; i++) bar.onKeydown(down);
    expect(bar.activeIndex).toBe(2);
    expect(down.preventDefault).toHaveBeenCalled();
    for (let i = 0; i < 5; i++) bar.onKeydown(key("ArrowUp"));
    expect(bar.activeIndex).toBe(0);
  });

  it("arrow keys do nothing without a list", () => {
    const { bar } = newSearchBar([], "s");
    const down = key("ArrowDown");
    bar.onKeydown(down);
    expect(bar.activeIndex).toBe(0);
    expect(down.preventDefault).not.toHaveBeenCalled();
  });

  it("Enter applies the active suggestion only while the dropdown is open", () => {
    const { bar, input } = newSearchBar(items, "s");
    const closed = key("Enter");
    bar.onKeydown(closed);
    expect(closed.preventDefault).not.toHaveBeenCalled();
    expect(input.value).toBe("s");

    bar.focused = true;
    bar.onKeydown(key("ArrowDown"));
    const open = key("Enter");
    bar.onKeydown(open);
    expect(open.preventDefault).toHaveBeenCalled();
    expect(input.value).toBe("source:");
  });
});

describe("searchView.onFacetToggle", () => {
  function newSearchView(query = "") {
    const app = loadApp('<form><input name="q"></form>');
    const input = app.document.querySelector("input[name='q']");
    input.value = query;
    const view = app.component("searchView");
    return { ...app, view, input };
  }

  it("appends the token for the facet's field and value type, then re-runs the search", () => {
    const { view, input, window, document } = newSearchView("service:api");
    view.onFacetToggle({ field: "@http.status_code", value: "500", valueType: "number", checked: true });
    expect(input.value).toBe("service:api @http.status_code:500");
    expect(window.htmx.trigger).toHaveBeenCalledWith(document.querySelector("form"), "submit");
  });

  it("removes the token when unticked", () => {
    const { view, input } = newSearchView('service:api @user.id:"42"');
    view.onFacetToggle({ field: "@user.id", value: "42", valueType: "string", checked: false });
    expect(input.value).toBe("service:api");
  });

  // #317: the value's term may be bare or quoted; unticking removes it in
  // either form and ticking never adds a second copy.
  it.each(["service:café", 'service:"café"'])("toggles the existing term %s", (term) => {
    const { view, input } = newSearchView("level:error " + term);
    view.onFacetToggle({ field: "service", value: "café", valueType: "string", checked: true });
    expect(input.value).toBe("level:error " + term);
    view.onFacetToggle({ field: "service", value: "café", valueType: "string", checked: false });
    expect(input.value).toBe("level:error");
    view.onFacetToggle({ field: "service", value: "café", valueType: "string", checked: true });
    expect(input.value).toBe("level:error service:café");
  });

  it("re-ticks the sidebar from the query after each htmx swap", () => {
    const app = loadApp(`
      <form><input name="q" value="level:error"></form>
      <div id="facets">
        <input type="checkbox" data-field="level" data-value="error" data-value-type="string">
        <input type="checkbox" data-field="level" data-value="info" data-value-type="string">
      </div>`);
    app.component("searchView").init();
    app.document.body.dispatchEvent(new app.window.Event("htmx:afterSettle", { bubbles: true }));
    const checked = [...app.document.querySelectorAll("#facets input")].map((b) => b.checked);
    expect(checked).toEqual([true, false]);
  });
});

describe("tailView", () => {
  function newTail() {
    const app = loadApp(
      '<div class="tail"><input name="q"><div id="tail-banner"><p>banner</p></div><div id="tail-events"><ul id="tail-rows" data-keep="3"></ul></div></div>',
    );
    const root = app.document.querySelector(".tail");
    const events = app.document.querySelector("#tail-events");
    const rows = app.document.querySelector("#tail-rows");
    const tail = app.component("tailView", { $el: root, $refs: { events, rows } });
    tail.init();
    const fire = (type, detail) =>
      events.dispatchEvent(new app.window.CustomEvent(type, { detail, cancelable: true, bubbles: true }));
    const open = () => {
      const socket = { send: vi.fn() };
      fire("htmx:wsOpen", { socketWrapper: socket });
      return socket;
    };
    const setFilter = (q) => {
      const input = root.querySelector("input");
      input.value = q;
      input.dispatchEvent(new app.window.CustomEvent("tail-filter-change", { detail: q, bubbles: true }));
    };
    const sent = (socket) => socket.send.mock.calls.map(([frame]) => JSON.parse(frame));
    return { ...app, tail, root, events, rows, fire, open, setFilter, sent };
  }

  it("canStart follows tail-filter-change", () => {
    const { tail, setFilter } = newTail();
    expect(tail.canStart()).toBe(false);
    setFilter("service:api");
    expect(tail.canStart()).toBe(true);
    setFilter("   ");
    expect(tail.canStart()).toBe(false);
  });

  it("start() sends the subscription frame alone", () => {
    const { tail, open, setFilter, sent } = newTail();
    const socket = open();
    setFilter("  service:api ");
    tail.start();
    expect(sent(socket)).toEqual([{ q: "service:api" }]);
    expect(tail.running).toBe(true);
    expect(tail.status).toBe("live");
  });

  it("start() does nothing without a filter", () => {
    const { tail, open } = newTail();
    const socket = open();
    tail.start();
    expect(socket.send).not.toHaveBeenCalled();
    expect(tail.running).toBe(false);
  });

  it("a start before the socket opens subscribes once it opens", () => {
    const { tail, open, setFilter } = newTail();
    setFilter("service:api");
    tail.start();
    expect(tail.status).toBe("connecting");
    const socket = open();
    expect(socket.send).toHaveBeenCalledTimes(1);
    expect(socket.send).toHaveBeenCalledWith(JSON.stringify({ q: "service:api" }));
    expect(tail.status).toBe("live");
  });

  it("a reconnect while running re-sends the subscription", () => {
    const { tail, open, fire, setFilter } = newTail();
    open();
    setFilter("service:api");
    tail.start();
    fire("htmx:wsClose", {});
    expect(tail.status).toBe("error");
    const second = open();
    expect(second.send).toHaveBeenCalledWith(JSON.stringify({ q: "service:api" }));
    expect(tail.status).toBe("live");
  });

  // #416: the server's reason for refusing a filter.
  describe("a connection the server closed", () => {
    function refused(code, reason) {
      const t = newTail();
      const tmpl = t.document.createElement("template");
      tmpl.id = "tail-closed";
      tmpl.innerHTML = '<section class="rh39"><span class="rh39-msg"></span></section>';
      t.root.append(tmpl);
      t.events.setAttribute("ws-connect", "/ui/query/stream");
      t.window.htmx.process = vi.fn();
      t.first = t.open();
      t.setFilter("service:>5");
      t.tail.start();
      t.fire("htmx:wsClose", { event: { code, reason } });
      t.banner = t.document.querySelector("#tail-banner");
      return t;
    }

    it.each([4001, 4002, 4004])("%i shows the reason as text", (code) => {
      const { tail, banner } = refused(code, "bad <img src=x>");
      expect(banner.querySelector(".rh39-msg").textContent).toBe("The live tail was refused: bad <img src=x>");
      expect(banner.querySelector("img")).toBe(null);
      expect(tail.status).toBe("error");
      expect(tail.running).toBe(false);
    });

    it("another close leaves the banner", () => {
      const { banner, tail } = refused(1006, "");
      expect(banner.textContent).toBe("");
      expect(tail.running).toBe(true);
    });

    it("start() opens a new connection and subscribes on it", () => {
      const { tail, banner, first, events, window, open, setFilter, sent } = refused(4002, "no");
      first.send.mockClear();
      setFilter("service:api");
      tail.start();
      expect(banner.textContent).toBe("");
      expect(first.send).not.toHaveBeenCalled();
      expect(window.htmx.process).toHaveBeenCalledWith(events);
      expect(events.getAttribute("ws-connect")).toBe("/ui/query/stream?connect=1");
      expect(tail.status).toBe("connecting");
      expect(sent(open())).toEqual([{ q: "service:api" }]);
      expect(tail.status).toBe("live");
    });
  });

  it("a reconnect while stopped does not subscribe", () => {
    const { open } = newTail();
    open();
    const second = open();
    expect(second.send).not.toHaveBeenCalled();
  });

  it("drops incoming frames only while stopped", () => {
    const { tail, open, fire, setFilter } = newTail();
    open();
    expect(fire("htmx:wsBeforeMessage", {})).toBe(false);
    setFilter("service:api");
    tail.start();
    expect(fire("htmx:wsBeforeMessage", {})).toBe(true);
    tail.stop();
    expect(tail.status).toBe("idle");
    expect(fire("htmx:wsBeforeMessage", {})).toBe(false);
  });

  it("clearEvents removes rows but keeps the placeholder", () => {
    const { tail, events, document } = newTail();
    events.innerHTML = '<p class="placeholder"></p><div class="tail-row"></div><div class="tail-row"></div>';
    tail.clearEvents();
    expect(document.querySelectorAll("#tail-events .tail-row")).toHaveLength(0);
    expect(document.querySelectorAll("#tail-events .placeholder")).toHaveLength(1);
  });

  // #142: pause and resume are server-side; Stop ends the subscription.
  it("pause and resume send frames and set the status", () => {
    const { tail, open, setFilter, sent } = newTail();
    const socket = open();
    tail.togglePause();
    expect(tail.paused).toBe(false);
    setFilter("service:api");
    tail.start();
    socket.send.mockClear();
    tail.togglePause();
    expect(tail.paused).toBe(true);
    expect(tail.status).toBe("paused");
    tail.resume();
    expect(tail.paused).toBe(false);
    expect(tail.status).toBe("live");
    expect(sent(socket)).toEqual([{ type: "pause" }, { type: "resume" }]);
  });

  it("a reconnect while paused re-sends the subscription and the pause", () => {
    const { tail, open, fire, setFilter, sent } = newTail();
    open();
    setFilter("service:api");
    tail.start();
    tail.pause();
    fire("htmx:wsClose", {});
    const second = open();
    expect(sent(second)).toEqual([{ q: "service:api" }, { type: "pause" }]);
    expect(tail.status).toBe("paused");
  });

  it("stop() ends the server's subscription and clears the banner", () => {
    const { tail, open, setFilter, sent, document } = newTail();
    const socket = open();
    setFilter("service:api");
    tail.start();
    socket.send.mockClear();
    tail.stop();
    expect(sent(socket)).toEqual([{ type: "stop" }]);
    expect(tail.paused).toBe(false);
    expect(document.querySelector("#tail-banner").children).toHaveLength(0);
  });

  it("keeps the newest rows after each message", () => {
    const { rows, fire } = newTail();
    rows.innerHTML = '<li class="tail-row">5</li><li class="tail-row">4</li><li class="tail-row">3</li><li class="tail-row">2</li><li class="tail-row">1</li>';
    fire("htmx:wsAfterMessage", {});
    expect([...rows.children].map((n) => n.textContent)).toEqual(["5", "4", "3"]);
  });
});

describe("themeController", () => {
  it("cycles auto, light, dark and stores the choice", () => {
    const { component, document, window } = loadApp();
    const html = document.documentElement;
    const theme = component("themeController", { $el: html });
    theme.apply();
    expect(theme.theme).toBe("auto");
    expect(html.hasAttribute("data-theme")).toBe(false);

    theme.cycle();
    expect(html.getAttribute("data-theme")).toBe("light");
    html.dispatchEvent(new window.Event("theme-cycle"));
    expect(html.getAttribute("data-theme")).toBe("dark");
    expect(window.localStorage.getItem("logpond.theme")).toBe("dark");
    theme.cycle();
    expect(html.hasAttribute("data-theme")).toBe(false);
  });
});
