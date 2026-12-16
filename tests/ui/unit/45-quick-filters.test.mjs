// Unit tests for internal/ui/static/js/45-quick-filters.js: the search-bar
// rewrite behind "Filter to value" and "Exclude", and "Copy raw JSON".
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

describe("quickFilterQuery", () => {
  const { window } = loadApp();
  const q = (...args) => window.quickFilterQuery(...args);

  it("appends field:value, or -field:value to exclude", () => {
    expect(q("", "@dokku.app", "shop-web", "string", false)).toBe("@dokku.app:shop-web");
    expect(q("level:error", "@dokku.app", "shop-web", "string", false)).toBe("level:error @dokku.app:shop-web");
    expect(q("level:error ", "@dokku.app", "shop-web", "string", true)).toBe("level:error -@dokku.app:shop-web");
  });

  // #317: a non-ASCII value already in the query bare or quoted counts.
  it("finds a non-ASCII value in either form", () => {
    expect(q('service:"café"', "service", "café", "string", false)).toBe('service:"café"');
    expect(q("service:café", "service", "café", "string", false)).toBe("service:café");
    expect(q('service:"café"', "service", "café", "string", true)).toBe("-service:café");
    expect(q('-service:"café" level:error', "service", "café", "string", false)).toBe("level:error service:café");
  });

  it("uses bare names for core fields", () => {
    expect(q("", "host", "app-1", "string", false)).toBe("host:app-1");
    expect(q("", "source", "default", "string", true)).toBe("-source:default");
  });

  it("quotes values the way facet checkboxes do", () => {
    expect(q("", "@msg", "connection refused", "string", false)).toBe('@msg:"connection refused"');
    expect(q("", "@path", 'C:\\tmp "x"', "string", true)).toBe('-@path:"C:\\\\tmp \\"x\\""');
    expect(q("", "@http.endpoint", "/api/orders/:id", "string", false)).toBe('@http.endpoint:"/api/orders/:id"');
    expect(q("", "@user.id", "42", "string", false)).toBe('@user.id:"42"');
    expect(q("", "@http.status_code", "500", "number", false)).toBe("@http.status_code:500");
    expect(q("", "@ok", "true", "bool", false)).toBe("@ok:true");
    expect(q("", "@kw", "OR", "string", false)).toBe('@kw:"OR"');
  });

  it("does not add a token that is already there", () => {
    expect(q("host:app-1 level:error", "host", "app-1", "string", false)).toBe("host:app-1 level:error");
    expect(q("-host:app-1", "host", "app-1", "string", true)).toBe("-host:app-1");
  });

  it("swaps a filter for its exclusion and back", () => {
    expect(q("level:error host:app-1", "host", "app-1", "string", true)).toBe("level:error -host:app-1");
    expect(q("-host:app-1 level:error", "host", "app-1", "string", false)).toBe("level:error host:app-1");
  });

  it("leaves tokens inside groups, quotes and boolean operators alone", () => {
    expect(q("(host:app-1 OR host:app-2)", "host", "app-1", "string", true)).toBe(
      "(host:app-1 OR host:app-2) -host:app-1",
    );
    expect(q("level:error OR host:app-1", "host", "app-1", "string", true)).toBe(
      "level:error OR host:app-1 -host:app-1",
    );
    expect(q("NOT host:app-1", "host", "app-1", "string", false)).toBe("NOT host:app-1 host:app-1");
    expect(q('"x host:app-1"', "host", "app-1", "string", true)).toBe('"x host:app-1" -host:app-1');
    expect(q("host:app-10", "host", "app-1", "string", false)).toBe("host:app-10 host:app-1");
  });
});

const ROW = `
<form id="f"><input name="q" value="level:error"></form>
<div class="row-detail">
  <dl class="attrs"><dt>dokku.app</dt><dd>shop-web<span class="qf-actions">
    <button type="button" data-qf-action="filter" data-field="@dokku.app" data-value="shop-web" data-value-type="string" id="filter">+</button>
    <button type="button" data-qf-action="exclude" data-field="@dokku.app" data-value="shop-web" data-value-type="string" id="exclude">-</button>
  </span></dd></dl>
  <details class="raw"><summary>raw</summary><pre>{"msg":"hi"}</pre></details>
  <div class="qf-copy"><button type="button" data-qf-copy id="copy"><span data-qf-copy-label>Copy raw JSON</span></button><span data-qf-copy-status></span></div>
</div>`;

describe("filter and exclude buttons", () => {
  it("rewrite the search bar and resubmit the search form", () => {
    const { window, document } = loadApp(ROW);
    const input = document.querySelector("input[name='q']");
    const seen = [];
    input.addEventListener("input", () => seen.push(input.value));

    document.getElementById("filter").click();
    expect(input.value).toBe("level:error @dokku.app:shop-web");
    expect(seen).toEqual(["level:error @dokku.app:shop-web"]);
    expect(window.htmx.trigger).toHaveBeenCalledWith(document.getElementById("f"), "submit");

    document.getElementById("exclude").click();
    expect(input.value).toBe("level:error -@dokku.app:shop-web");
    expect(window.htmx.trigger).toHaveBeenCalledTimes(2);
  });
});

describe("copy raw JSON", () => {
  it("copies the raw payload and confirms", async () => {
    const { window, document } = loadApp(ROW);
    const writeText = vi.fn(() => Promise.resolve());
    Object.defineProperty(window, "isSecureContext", { value: true, configurable: true });
    Object.defineProperty(window.navigator, "clipboard", { value: { writeText }, configurable: true });

    const btn = document.getElementById("copy");
    await window.quickFilterCopy(btn);
    expect(writeText).toHaveBeenCalledWith('{"msg":"hi"}');
    expect(btn.querySelector("[data-qf-copy-label]").textContent).toBe("Copied");
    expect(document.querySelector("[data-qf-copy-status]").textContent).toBe("Raw JSON copied to the clipboard");
  });

  it("says so when the copy fails", async () => {
    const { window, document } = loadApp(ROW);
    Object.defineProperty(window, "isSecureContext", { value: true, configurable: true });
    Object.defineProperty(window.navigator, "clipboard", {
      value: { writeText: () => Promise.reject(new Error("denied")) },
      configurable: true,
    });
    const btn = document.getElementById("copy");
    await window.quickFilterCopy(btn);
    expect(btn.querySelector("[data-qf-copy-label]").textContent).toBe("Copy failed");
  });

  it("falls back to execCommand outside a secure context", async () => {
    const { window, document } = loadApp(ROW);
    Object.defineProperty(window, "isSecureContext", { value: false, configurable: true });
    let copied = null;
    document.execCommand = vi.fn(() => {
      copied = document.querySelector("textarea").value;
      return true;
    });
    const btn = document.getElementById("copy");
    await window.quickFilterCopy(btn);
    expect(document.execCommand).toHaveBeenCalledWith("copy");
    expect(copied).toBe('{"msg":"hi"}');
    expect(document.querySelector("textarea")).toBeNull();
    expect(btn.querySelector("[data-qf-copy-label]").textContent).toBe("Copied");
  });
});
