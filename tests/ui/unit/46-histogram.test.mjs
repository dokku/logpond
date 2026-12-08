// Unit tests for internal/ui/static/js/46-histogram.js: bucket and pixel
// mapping, drag-to-range, labels, and zooming through the search form.
// The runner's TZ is UTC (vitest.config.mjs), so Local reads as UTC.
import { describe, expect, it } from "vitest";
import { loadApp } from "./load-app.mjs";

const T = (s) => Date.parse(s);
// 14:00:30 to 14:04:00 by 1 minute: a clipped first bucket, then whole ones.
const FROM = T("2026-05-12T14:00:30Z");
const TO = T("2026-05-12T14:04:00Z");
const IV = 60000;

const FORM_HTML = `
  <form class="search-form">
    <select name="time_preset"><option value="1h" selected>1h</option><option value="custom">Custom</option></select>
    <input type="datetime-local" name="from" value=""><input type="datetime-local" name="to" value="">
  </form>`;

const STRIP_HTML = `
  <div class="hist46" data-from="${FROM}" data-to="${TO}" data-iv="${IV}" data-counts="2,0,10,1">
    <div class="hist46-plot" tabindex="0"><svg>
      <rect data-i="0"></rect><rect data-i="2"></rect><rect data-i="3"></rect>
    </svg><div class="hist46-sel" hidden></div><div class="hist46-tip" hidden></div></div>
    <div class="hist46-axis"><span></span><span></span><span></span></div>
    <p class="hist46-sr"></p>
  </div>`;

describe("registration", () => {
  it("registers eventHistogram on alpine:init", () => {
    expect(Object.keys(loadApp().factories)).toContain("eventHistogram");
  });
});

describe("hist46Buckets", () => {
  const { window } = loadApp();
  it("aligns buckets to the interval and clips them to the range", () => {
    expect(window.hist46Buckets(FROM, TO, IV, 4)).toEqual([
      [FROM, T("2026-05-12T14:01:00Z")],
      [T("2026-05-12T14:01:00Z"), T("2026-05-12T14:02:00Z")],
      [T("2026-05-12T14:02:00Z"), T("2026-05-12T14:03:00Z")],
      [T("2026-05-12T14:03:00Z"), TO],
    ]);
  });
});

describe("hist46Index (pixel to bucket)", () => {
  const { window } = loadApp();
  const at = (x) => window.hist46Index(x, 210, FROM, TO, IV, 4);
  it("maps pixels linearly in time, so the clipped first bucket is narrower", () => {
    // 210px for 210s: 1px per second, the first bucket is 30px wide.
    expect(at(0)).toBe(0);
    expect(at(29)).toBe(0);
    expect(at(30)).toBe(1);
    expect(at(89)).toBe(1);
    expect(at(90)).toBe(2);
    expect(at(209)).toBe(3);
  });
  it("clamps outside the strip", () => {
    expect(at(-50)).toBe(0);
    expect(at(210)).toBe(3);
    expect(at(999)).toBe(3);
  });
});

describe("hist46Span (drag to range)", () => {
  const { window } = loadApp();
  const span = (a, b) => window.hist46Span(a, b, 210, FROM, TO, IV, 4);
  it("covers every bucket the drag touches, in either direction", () => {
    expect(span(40, 100)).toEqual([1, 2]);
    expect(span(100, 40)).toEqual([1, 2]);
    expect(span(10, 10)).toEqual([0, 0]);
    expect(span(-20, 400)).toEqual([0, 3]);
  });
});

describe("hist46Input", () => {
  const { window } = loadApp();
  it("writes UTC datetime-local values, with seconds only when needed", () => {
    expect(window.hist46Input(T("2026-05-12T14:01:00Z"))).toBe("2026-05-12T14:01");
    expect(window.hist46Input(T("2026-05-12T14:00:30Z"))).toBe("2026-05-12T14:00:30");
  });
});

describe("labels", () => {
  const { window } = loadApp();
  it("formats times with or without the date and seconds", () => {
    const ms = T("2026-04-14T04:05:06Z");
    expect(window.hist46Time(ms, "utc", true, false)).toBe("Apr 14 04:05");
    expect(window.hist46Time(ms, "utc", false, true)).toBe("04:05:06");
    expect(window.hist46Day(ms, "utc")).toBe("Apr 14");
  });
  it("labels a bucket with its range and count", () => {
    const a = T("2026-04-14T18:30:00Z");
    expect(window.hist46Label(a, a + 18e5, 412, "utc", false, false)).toBe("18:30 - 19:00 · 412 events");
    expect(window.hist46Label(a, a + 18e5, 1, "utc", false, false)).toBe("18:30 - 19:00 · 1 event");
    expect(window.hist46Label(a, a + 18e5, 1234, "utc", true, false)).toBe("Apr 14 18:30 - 19:00 · 1,234 events");
    const late = T("2026-04-14T21:00:00Z");
    expect(window.hist46Label(late, late + 3 * 36e5, 5, "utc", true, false)).toBe("Apr 14 21:00 - Apr 15 00:00 · 5 events");
  });
  it("names the interval", () => {
    expect(window.hist46Every(15000)).toBe("15 seconds");
    expect(window.hist46Every(60000)).toBe("1 minute");
    expect(window.hist46Every(3 * 36e5)).toBe("3 hours");
    expect(window.hist46Every(864e5)).toBe("1 day");
  });
});

describe("hist46Zoom", () => {
  it("sets a custom range through the form and re-runs the search", () => {
    const { window, document } = loadApp(FORM_HTML);
    const form = document.querySelector("form");
    const seen = [];
    form.addEventListener("change", (e) => seen.push("change:" + e.target.name));
    form.addEventListener("input", (e) => seen.push("input:" + e.target.name));
    window.hist46Zoom(T("2026-05-12T14:00:30Z"), T("2026-05-12T14:02:00Z"));
    expect(form.time_preset.value).toBe("custom");
    expect(form.from.value).toBe("2026-05-12T14:00:30");
    expect(form.from.step).toBe("1");
    expect(form.to.value).toBe("2026-05-12T14:02");
    expect(form.to.getAttribute("step")).toBe(null);
    // x-model listens to change on the select and input on the inputs.
    expect(seen).toEqual(["change:time_preset", "input:from", "input:to"]);
    expect(window.htmx.trigger).toHaveBeenCalledWith(form, "submit");
  });
});

function newStrip() {
  const app = loadApp(FORM_HTML + STRIP_HTML);
  const el = app.document.querySelector(".hist46");
  const plot = el.querySelector(".hist46-plot");
  plot.getBoundingClientRect = () => ({ left: 100, width: 210 });
  Object.defineProperty(plot, "clientWidth", { value: 210 });
  const strip = app.component("eventHistogram", { $el: el });
  strip.init();
  strip.render("utc");
  const tip = el.querySelector(".hist46-tip");
  const key = (k) => strip.key(new app.window.KeyboardEvent("keydown", { key: k, cancelable: true }));
  const ptr = (type, x) => strip[type]({ clientX: 100 + x, button: 0, pointerId: 1, preventDefault() {} });
  return { ...app, el, plot, strip, tip, key, ptr, form: app.document.querySelector("form") };
}

describe("eventHistogram", () => {
  it("renders the axis and the text alternative", () => {
    const { el, plot } = newStrip();
    const axis = [...el.querySelectorAll(".hist46-axis span")].map((s) => s.textContent);
    expect(axis).toEqual(["May 12 14:00", "14:02", "14:04"]);
    expect(el.querySelector(".hist46-sr").textContent).toBe(
      "Matching events per 1 minute, May 12 14:00 to May 12 14:04 UTC: 13 in total, most in May 12 14:02 - 14:03 · 10 events.",
    );
    expect(plot.getAttribute("aria-valuemax")).toBe("3");
  });

  it("shows a bucket's range and count on hover", () => {
    const { strip, tip, el, ptr } = newStrip();
    ptr("move", 100);
    expect(strip.i).toBe(2);
    expect(tip.hidden).toBe(false);
    expect(tip.textContent).toBe("14:02 - 14:03 · 10 events");
    expect(el.querySelector("rect[data-i='2']").classList.contains("on")).toBe(true);
    strip.show(-1);
    expect(tip.hidden).toBe(true);
  });

  it("moves between buckets with the keyboard and zooms with Enter", () => {
    const { strip, plot, key, form, window } = newStrip();
    strip.show(0);
    key("ArrowRight");
    expect(strip.i).toBe(1);
    expect(plot.getAttribute("aria-valuetext")).toBe("14:01 - 14:02 · 0 events");
    key("End");
    expect(strip.i).toBe(3);
    key("ArrowRight");
    expect(strip.i).toBe(3);
    key("Home");
    expect(strip.i).toBe(0);
    key("Enter");
    expect(form.from.value).toBe("2026-05-12T14:00:30");
    expect(form.to.value).toBe("2026-05-12T14:01");
    expect(window.htmx.trigger).toHaveBeenCalledWith(form, "submit");
  });

  it("selects while dragging and zooms to the covered buckets on release", () => {
    const { strip, el, tip, ptr, form } = newStrip();
    ptr("down", 40);
    ptr("move", 100);
    const sel = el.querySelector(".hist46-sel");
    expect(sel.hidden).toBe(false);
    // Buckets 1 and 2: 14:01 to 14:03, from 30s into a 210s strip.
    expect(parseFloat(sel.style.left)).toBeCloseTo((30 / 210) * 100, 5);
    expect(parseFloat(sel.style.width)).toBeCloseTo((120 / 210) * 100, 5);
    expect(tip.textContent).toBe("14:01 - 14:03 · 10 events · release to zoom");
    ptr("up", 100);
    expect(sel.hidden).toBe(true);
    expect(strip.drag).toBe(null);
    expect(form.time_preset.value).toBe("custom");
    expect(form.from.value).toBe("2026-05-12T14:01");
    expect(form.to.value).toBe("2026-05-12T14:03");
  });

  it("zooms to one bucket on a click", () => {
    const { ptr, form } = newStrip();
    ptr("down", 200);
    ptr("up", 202);
    expect(form.from.value).toBe("2026-05-12T14:03");
    expect(form.to.value).toBe("2026-05-12T14:04");
  });

  it("follows the Local/UTC mode", () => {
    const { strip, el } = newStrip();
    strip.render("local");
    expect(el.querySelector(".hist46-sr").textContent).toContain("local time");
  });
});
