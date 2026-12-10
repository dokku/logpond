// Every page loads without console errors (the auto fixture) and every
// named Alpine component on it registered. An unregistered component
// still inherits its parent's scope, so check for a key the component
// itself defines rather than for non-empty data.
import { expect, test } from "../fixtures.mjs";

const OWN_KEY = {
  themeController: "cycle",
  searchView: "onFacetToggle",
  searchBar: "applySuggestion",
  tailView: "start",
  adminView: "facetModal",
  alertsAdmin: "testAll",
};

for (const [path, expected] of [
  ["/", ["themeController", "searchView", "searchBar"]],
  ["/tail", ["themeController", "tailView", "searchBar"]],
  ["/admin", ["themeController", "adminView"]],
  ["/alerts", ["themeController", "alertsAdmin"]],
  ["/admin/audit", ["themeController", "adminView"]],
  ["/admin/segments", ["themeController", "adminView"]],
  ["/admin/facets", ["themeController", "adminView"]],
]) {
  test(`${path} registers its Alpine components`, async ({ page }) => {
    await page.goto(path);
    await page.waitForFunction(() => window.Alpine && document.documentElement.hasAttribute("x-data"));
    const components = await page.evaluate((ownKey) => {
      const out = {};
      for (const el of document.querySelectorAll("[x-data]")) {
        const m = /^\s*(\w+)\([^()]*\)\s*$/.exec(el.getAttribute("x-data"));
        if (!m) continue;
        const data = window.Alpine.$data(el);
        out[m[1]] = Boolean(data) && ownKey[m[1]] in data;
      }
      return out;
    }, OWN_KEY);
    for (const name of expected) {
      expect(components[name], `${name} on ${path}`).toBe(true);
    }
  });
}
