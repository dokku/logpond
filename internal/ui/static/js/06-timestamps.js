// Timestamps: render data-ts times in the browser's local time or UTC.

// The stored timestamp mode: "local" (the default) or "utc". The top
// bar's Local | UTC control sets it through themeController.setTz.
function timestampMode() {
  return localStorage.getItem("logpond.tz") === "utc" ? "utc" : "local";
}

// One formatter per zone ("" is the browser's own), built on first use:
// rendering a page of rows would otherwise build hundreds.
const timestampFormats = {};

// "14:55:33.882 UTC" for `d` in `timeZone`, or with the date in front
// ("2026-05-12 14:55:33.882 UTC") when `withDate` is set.
function timestampFormat(d, timeZone, withDate) {
  const key = timeZone || "";
  timestampFormats[key] ||= new Intl.DateTimeFormat("en-US", {
    timeZone,
    hourCycle: "h23",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    fractionalSecondDigits: 3,
    timeZoneName: "short",
  });
  const p = {};
  for (const part of timestampFormats[key].formatToParts(d)) p[part.type] = part.value;
  const time = `${p.hour}:${p.minute}:${p.second}.${p.fractionalSecond} ${p.timeZoneName}`;
  return withDate ? `${p.year}-${p.month}-${p.day} ${time}` : time;
}

// Renders each time[data-ts] under `root` in `mode` (the stored mode by
// default), with the full date and time in the other zone as its
// tooltip. The server emits the UTC ISO in data-ts. `localZone` stands
// in for the browser's zone in tests.
function renderLocalTimes(root, mode, localZone) {
  const zones = { local: localZone, utc: "UTC" };
  const shown = mode === "utc" || mode === "local" ? mode : timestampMode();
  const other = shown === "utc" ? "local" : "utc";
  (root || document).querySelectorAll("time[data-ts]").forEach((el) => {
    const d = new Date(el.getAttribute("data-ts"));
    if (isNaN(d.getTime())) return;
    el.textContent = timestampFormat(d, zones[shown], false);
    el.title = timestampFormat(d, zones[other], true);
  });
}

document.addEventListener("DOMContentLoaded", () => renderLocalTimes(document));
// htmx fires htmx:load on every element it adds, so rows that arrive
// later (load more, the live tail's out-of-band rows, which
// htmx:afterSwap does not cover) render in the current mode too.
document.addEventListener("htmx:load", (e) => renderLocalTimes(e.target));
