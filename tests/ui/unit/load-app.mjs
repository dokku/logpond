// Loads internal/ui/static/js/app.js into a fresh happy-dom Window, the
// way the browser does, without changing app.js.
//
// app.js registers its components from an `alpine:init` listener through
// the global `Alpine.data`, so a recording fake stands in for Alpine and
// the test dispatches `alpine:init` itself. Its top-level helpers
// (composeFacetToken, ...) are plain function declarations and so become
// globals on the window.
import { readFileSync } from "node:fs";
import { Window } from "happy-dom";
import { vi } from "vitest";

const APP_JS = readFileSync(new URL("../../../internal/ui/static/js/app.js", import.meta.url), "utf8");

export function loadApp(bodyHTML = "") {
  const window = new Window({
    url: "http://localhost:8080/",
    settings: {
      // Off by default since happy-dom v20. app.js is this repo's own code.
      enableJavaScriptEvaluation: true,
      suppressInsecureJavaScriptEnvironmentWarning: true,
    },
  });
  window.document.body.innerHTML = bodyHTML;

  const factories = {};
  window.Alpine = {
    data(name, factory) {
      factories[name] = factory;
    },
  };
  window.htmx = { trigger: vi.fn() };

  window.eval(APP_JS);
  window.document.dispatchEvent(new window.Event("alpine:init"));

  // Instantiates a component the way Alpine would: the factory's object
  // with the magics its methods use bound onto it.
  function component(name, magics = {}) {
    if (!factories[name]) throw new Error(`component ${name} was not registered`);
    return Object.assign(factories[name](), magics);
  }

  return { window, document: window.document, factories, component };
}
