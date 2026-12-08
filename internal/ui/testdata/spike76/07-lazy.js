// Spike #76: loader for lazily loaded feature bundles, sized as it would
// sit in app.js. Not wired into the page.
//
// A feature's root element carries x-ignore and data-lazy="<file>", for
// example <div class="ft38" x-ignore data-lazy="38-filter-tree"
// x-data="filterTree()">. Alpine skips it until the feature's JS and CSS
// (served one minified file each from static/js/lazy/ and
// static/css/lazy/) have loaded; then x-ignore comes off and Alpine
// initializes the element. data-lazy-on says when to load:
//   "now"   (default) as soon as the element is in the page, which is
//           right for fragments that arrive with results (histogram,
//           export, rehydrate banner);
//   "idle"  after first paint, for widgets visible on load;
//   "hover" on the first pointerenter or focusin on the element, for
//           widgets that only matter once used (Advanced, Saved, More).
// A click that arrives before the file has loaded is replayed after.

const lazyFeatures = {};

function lazyLoad(name) {
  return (lazyFeatures[name] ||= new Promise((resolve, reject) => {
    const css = document.createElement("link");
    css.rel = "stylesheet";
    css.href = `/static/css/lazy/${name}.css`;
    const js = document.createElement("script");
    js.src = `/static/js/lazy/${name}.js`;
    js.onload = resolve;
    js.onerror = reject;
    document.head.append(css, js);
  }));
}

function lazyStart(el) {
  if (el.lazyStarted) return;
  el.lazyStarted = true;
  lazyLoad(el.dataset.lazy).then(() => {
    el.removeAttribute("x-ignore");
    delete el._x_ignore;
    Alpine.initTree(el);
    if (el.lazyClick) el.lazyClick.click();
  });
}

function lazyScan(root) {
  for (const el of root.querySelectorAll("[data-lazy]")) {
    const on = el.dataset.lazyOn || "now";
    if (on === "now") lazyStart(el);
    else if (on === "idle") (window.requestIdleCallback || setTimeout)(() => lazyStart(el));
    else {
      const go = () => lazyStart(el);
      el.addEventListener("pointerenter", go, { once: true });
      el.addEventListener("focusin", go, { once: true });
      el.addEventListener("click", (e) => {
        if (el.lazyStarted && !el._x_dataStack) el.lazyClick = e.target.closest("button") || e.target;
        go();
      });
    }
  }
}

// A lazy file registers its components the usual way, from an
// alpine:init listener. That event has already fired by the time it
// loads, so later registrations run at once.
document.addEventListener("alpine:initialized", () => {
  const add = document.addEventListener.bind(document);
  document.addEventListener = (type, fn, opts) => (type === "alpine:init" ? fn() : add(type, fn, opts));
  lazyScan(document);
});
document.addEventListener("htmx:load", (e) => lazyScan(e.target));
