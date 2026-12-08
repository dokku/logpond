// Quick filter actions on expanded result rows (PRD §7.12.3): filter to
// or exclude an attribute's value from its row, and copy the raw JSON.
// dokku.app (`shop-<service>`) is a nested attribute that is not a facet.
import { expect, openRow, search, test, waitForSwap } from "../fixtures.mjs";

const input = (page) => page.locator("input[name='q']");

// The dd holding the value of the attribute labelled `key` in `row`.
function attrValue(row, key) {
  return row.locator(".attrs dt", { hasText: new RegExp(`^${key.replace(/\./g, "\\.")}$`) }).locator("xpath=following-sibling::dd[1]");
}

async function attrText(row, key) {
  return (await attrValue(row, key).evaluate((dd) => dd.firstChild.textContent)).trim();
}

async function services(page) {
  return (await page.locator("#results .result-row .row-toggle .svc").allTextContents()).map((s) => s.trim());
}

test("filter to a nested attribute that is not a facet", async ({ page }) => {
  await search(page, "");
  const row = await openRow(page, 0);
  const app = await attrText(row, "dokku.app");
  expect(app).toMatch(/^shop-/);
  const dd = attrValue(row, "dokku.app");
  await dd.hover();
  const btn = dd.getByRole("button", { name: `Filter to dokku.app:${app}` });
  await expect(btn).toBeVisible();
  await waitForSwap(page, "#results", () => btn.click());
  await expect(input(page)).toHaveValue(`@dokku.app:${app}`);
  const svcs = await services(page);
  expect(svcs.length).toBeGreaterThan(0);
  expect(new Set(svcs)).toEqual(new Set([app.replace(/^shop-/, "")]));
});

test("exclude a nested attribute's value, keeping the existing query", async ({ page }) => {
  await search(page, "-level:debug");
  const row = await openRow(page, 0);
  const app = await attrText(row, "dokku.app");
  const dd = attrValue(row, "dokku.app");
  await dd.hover();
  await waitForSwap(page, "#results", () => dd.getByRole("button", { name: `Exclude dokku.app:${app}` }).click());
  await expect(input(page)).toHaveValue(`-level:debug -@dokku.app:${app}`);
  const svcs = await services(page);
  expect(svcs.length).toBeGreaterThan(0);
  expect(svcs).not.toContain(app.replace(/^shop-/, ""));
});

test("core fields filter on their bare name", async ({ page }) => {
  await search(page, "");
  const row = await openRow(page, 0);
  const host = await attrText(row, "host");
  const dd = attrValue(row, "host");
  await dd.hover();
  await waitForSwap(page, "#results", () => dd.getByRole("button", { name: `Filter to host:${host}` }).click());
  await expect(input(page)).toHaveValue(`host:${host}`);
  const hosts = await page.locator("#results .result-row .row-toggle .host").allTextContents();
  expect(new Set(hosts.map((h) => h.trim()))).toEqual(new Set([host]));
});

test("the actions show on hover or keyboard focus only", async ({ page }) => {
  await search(page, "");
  const row = await openRow(page, 0);
  const app = await attrText(row, "dokku.app");
  const actions = attrValue(row, "dokku.app").locator(".qf-actions");
  await page.mouse.move(0, 0);
  await expect(actions).toHaveCSS("opacity", "0");
  await attrValue(row, "dokku.app").getByRole("button", { name: `Filter to dokku.app:${app}` }).focus();
  await expect(actions).toHaveCSS("opacity", "1");
});

test("copy raw JSON puts the raw payload on the clipboard", async ({ page }) => {
  // Record what is copied on either path the page may take: the async
  // Clipboard API (secure contexts) or the execCommand fallback (plain
  // http, as in the compose harness).
  await page.addInitScript(() => {
    Object.defineProperty(Navigator.prototype, "clipboard", {
      configurable: true,
      get: () => ({
        writeText: (text) => {
          window.__copied = text;
          return Promise.resolve();
        },
      }),
    });
    Document.prototype.execCommand = function (cmd) {
      if (cmd !== "copy") return false;
      window.__copied = document.activeElement && document.activeElement.value;
      return true;
    };
  });
  await search(page, "");
  const row = await openRow(page, 0);
  const btn = row.locator("[data-qf-copy]");
  await expect(btn).toHaveAccessibleName("Copy raw JSON");
  await btn.click();
  await expect(btn).toHaveText("Copied");
  await expect(row.getByRole("status")).toHaveText("Raw JSON copied to the clipboard");
  const copied = await page.evaluate(() => window.__copied);
  expect(copied).toBe(await row.locator("details.raw pre").textContent());
  expect(() => JSON.parse(copied)).not.toThrow();
  await expect(btn).toHaveText("Copy raw JSON");
});
