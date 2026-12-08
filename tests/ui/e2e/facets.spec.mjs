// Click-to-filter from the facet sidebar. Ticking a value appends the
// documented search-syntax token and re-runs the search; unticking
// removes it again.
import { expect, search, test, waitForSwap } from "../fixtures.mjs";

const input = (page) => page.locator("input[name='q']");
const box = (page, field, value) =>
  page.locator(`#facets input[type=checkbox][data-field="${field}"]` + (value ? `[data-value="${value}"]` : ""));

test("ticking and unticking a built-in facet value", async ({ page }) => {
  await search(page, "");
  await waitForSwap(page, "#results", () => box(page, "level", "error").check());
  await expect(input(page)).toHaveValue("level:error");
  const labels = await page.locator("#results .result-row .row-toggle .level-chip").allTextContents();
  expect(labels.length).toBeGreaterThan(0);
  expect(new Set(labels.map((s) => s.trim()))).toEqual(new Set(["ERROR"]));

  // The re-run search re-renders the sidebar; the value stays ticked.
  await expect(box(page, "level", "error")).toBeChecked();
  await waitForSwap(page, "#results", () => box(page, "level", "error").uncheck());
  await expect(input(page)).toHaveValue("");
});

test("a custom string facet filters on its attribute path", async ({ page }) => {
  await search(page, "");
  await waitForSwap(page, "#results", () => box(page, "@http.endpoint", "/api/orders").check());
  await expect(input(page)).toHaveValue("@http.endpoint:/api/orders");
  await expect(page.locator("#results .result-row").first()).toBeVisible();
});

test("a custom number facet filters on the bare value", async ({ page }) => {
  await search(page, "");
  const first = box(page, "@http.status_code").first();
  const value = await first.getAttribute("data-value");
  expect(value).toMatch(/^\d+$/);
  await waitForSwap(page, "#results", () => first.check());
  await expect(input(page)).toHaveValue(`@http.status_code:${value}`);
  await expect(page.locator("#results .result-row").first()).toBeVisible();
});
