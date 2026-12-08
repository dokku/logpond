// #40: the Local | UTC timestamp toggle. renderLocalTimes and
// timestampMode live in 06-timestamps.js, tz and setTz on
// themeController in 00-theme.js.
import { describe, expect, it } from "vitest";
import { loadApp } from "./load-app.mjs";

const ROW = '<time data-ts="2026-05-12T14:55:33.882Z">14:55:33.882</time>';
// Vitest runs in TZ=UTC; renderLocalTimes takes a zone to stand in for
// the browser's so local time differs from UTC here.
const NY = "America/New_York";

describe("renderLocalTimes modes", () => {
  it("renders local time with its zone and UTC as the tooltip", () => {
    const { window, document } = loadApp(ROW);
    window.renderLocalTimes(document, "local", NY);
    const el = document.querySelector("time");
    expect(el.textContent).toBe("10:55:33.882 EDT");
    expect(el.title).toBe("2026-05-12 14:55:33.882 UTC");
  });

  it("renders UTC with local time as the tooltip", () => {
    const { window, document } = loadApp(ROW);
    window.renderLocalTimes(document, "utc", NY);
    const el = document.querySelector("time");
    expect(el.textContent).toBe("14:55:33.882 UTC");
    expect(el.title).toBe("2026-05-12 10:55:33.882 EDT");
  });

  it("switches back and forth on the same element", () => {
    const { window, document } = loadApp(ROW);
    const el = document.querySelector("time");
    window.renderLocalTimes(document, "utc", NY);
    window.renderLocalTimes(document, "local", NY);
    expect(el.textContent).toBe("10:55:33.882 EDT");
    expect(el.title).toBe("2026-05-12 14:55:33.882 UTC");
  });

  it("follows the stored mode when none is given", () => {
    const { window, document } = loadApp(ROW);
    const el = document.querySelector("time");
    window.renderLocalTimes(document, undefined, NY);
    expect(el.textContent).toBe("10:55:33.882 EDT");
    window.localStorage.setItem("logpond.tz", "utc");
    window.renderLocalTimes(document, undefined, NY);
    expect(el.textContent).toBe("14:55:33.882 UTC");
  });

  it("renders rows that htmx adds later", () => {
    const { window, document } = loadApp("<ul id='rows'></ul>");
    const li = document.createElement("li");
    li.innerHTML = ROW;
    document.getElementById("rows").appendChild(li);
    li.dispatchEvent(new window.Event("htmx:load", { bubbles: true }));
    expect(li.querySelector("time").textContent).toBe("14:55:33.882 UTC");
  });
});

describe("themeController.setTz", () => {
  it("defaults to local, stores the choice and re-renders", () => {
    const { window, document, component } = loadApp(ROW);
    const html = document.documentElement;
    const theme = component("themeController", { $el: html });
    expect(theme.tz).toBe("local");
    expect(window.timestampMode()).toBe("local");

    theme.setTz("utc");
    expect(theme.tz).toBe("utc");
    expect(window.localStorage.getItem("logpond.tz")).toBe("utc");
    expect(document.querySelector("time").textContent).toBe("14:55:33.882 UTC");

    // A fresh controller, as after a reload, picks the stored choice up.
    expect(component("themeController", { $el: html }).tz).toBe("utc");

    theme.setTz("local");
    expect(window.localStorage.getItem("logpond.tz")).toBe("local");
    expect(component("themeController", { $el: html }).tz).toBe("local");
  });

  it("treats unknown modes as local", () => {
    const { window, document, component } = loadApp(ROW);
    const theme = component("themeController", { $el: document.documentElement });
    theme.setTz("mars");
    expect(theme.tz).toBe("local");
    window.localStorage.setItem("logpond.tz", "mars");
    expect(window.timestampMode()).toBe("local");
  });
});
