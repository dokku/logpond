// Loads the /static/js/app.js bundle into a fresh happy-dom Window, the
// way the browser does, without changing it.
//
// The server builds app.js by concatenating every internal/ui/static/js/*.js
// file in name order, adding a newline after a file that lacks one
// (buildBundle in internal/ui/static.go), then minifies it. APP_JS is
// built the same way but left readable, so a new feature file is picked
// up here with no edit and failures point at source lines.
//
// Each file registers its components from an `alpine:init` listener
// through the global `Alpine.data`, so a recording fake stands in for
// Alpine and the test dispatches `alpine:init` itself. Top-level helpers
// (composeFacetToken, ...) are plain function declarations and so become
// globals on the window.
import { readdirSync, readFileSync } from "node:fs";
import { Window } from "happy-dom";
import { vi } from "vitest";

const JS_DIR = new URL("../../../internal/ui/static/js/", import.meta.url);

export const JS_FILES = readdirSync(JS_DIR)
  .filter((name) => name.endsWith(".js") && name !== "app.js")
  .sort();

const APP_JS = JS_FILES.map((name) => {
  const src = readFileSync(new URL(name, JS_DIR), "utf8");
  return src === "" || src.endsWith("\n") ? src : src + "\n";
}).join("");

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
