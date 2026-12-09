// #102: the search page, live tail and admin fit a phone-width screen
// with no horizontal page scroll. The facet sidebar folds behind a
// Facets button above the results, and result rows wrap.
import { expect, openRow, search, startTail, test } from "../fixtures.mjs";

const fits = (page) =>
  page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth);

const facetsButton = (page) => page.getByRole("button", { name: "Facets", exact: true });

for (const width of [390, 360]) {
  for (const theme of ["light", "dark"]) {
    for (const density of ["compact", "comfortable"]) {
      test.describe(`${width}px ${theme} ${density}`, () => {
        test.use({ theme, viewport: { width, height: 844 } });

        test("search, live tail and admin have no horizontal scroll", async ({ page }) => {
          await page.addInitScript((d) => window.localStorage.setItem("logpond.density", d), density);
          await search(page, "");
          await expect(page.locator("html")).toHaveClass(new RegExp(`\\bdensity-${density}\\b`));
          expect(await fits(page)).toBe(true);

          await facetsButton(page).click();
          await expect(page.locator("#facets .facet").first()).toBeVisible();
          expect(await fits(page)).toBe(true);

          await page.goto("/tail");
          await expect(page.getByRole("button", { name: "Start tail" })).toBeVisible();
          expect(await fits(page)).toBe(true);

          // #124: every Admin tab, and the tab strip itself, fits.
          await page.goto("/admin");
          await expect(page.locator("#storage-pane")).toBeVisible();
          await expect(page.getByRole("navigation", { name: "Admin sections" }).getByRole("link", { name: "Facets" })).toBeInViewport();
          expect(await fits(page)).toBe(true);
          await page.goto("/admin/segments");
          await expect(page.locator("#segment-table .meta-table")).toBeVisible();
          expect(await fits(page)).toBe(true);
          await page.goto("/admin/facets");
          await expect(page.locator("#facet-table .meta-table")).toBeVisible();
          expect(await fits(page)).toBe(true);
          await page.goto("/admin/audit");
          await expect(page.locator("#audit-pane")).toBeVisible();
          expect(await fits(page)).toBe(true);
          // #157: Alerts is a top-level page.
          await page.goto("/alerts");
          await expect(page.locator("#alerts-pane")).toBeVisible();
          expect(await fits(page)).toBe(true);
        });
      });
    }
  }
}

test.describe("390px", () => {
  test.use({ viewport: { width: 390, height: 844 } });

  test("the Facets button opens the sidebar and the Customize panel", async ({ page }) => {
    await search(page, "");
    const button = facetsButton(page);
    await expect(button).toHaveAttribute("aria-expanded", "false");
    await expect(button).toHaveAttribute("aria-controls", "facets");
    await expect(page.locator("#facets")).toBeHidden();
    await expect(page.getByRole("button", { name: "Facet set: All facets, customize" })).toBeHidden();

    // Keyboard: focus and Enter open it, Space closes it again.
    await button.focus();
    await page.keyboard.press("Enter");
    await expect(button).toHaveAttribute("aria-expanded", "true");
    await expect(page.locator("#facets .facet").first()).toBeVisible();
    await page.keyboard.press("Space");
    await expect(button).toHaveAttribute("aria-expanded", "false");
    await expect(page.locator("#facets")).toBeHidden();

    await button.click();
    const customize = page.getByRole("button", { name: "Facet set: All facets, customize" });
    await customize.click();
    const panel = page.getByRole("region", { name: "Customize facets" });
    await expect(panel).toBeVisible();
    const box = await panel.boundingBox();
    expect(box.x).toBeGreaterThanOrEqual(0);
    expect(box.x + box.width).toBeLessThanOrEqual(390);
    expect(await fits(page)).toBe(true);
    await panel.getByRole("button", { name: "Cancel" }).click();
    await expect(panel).toBeHidden();
  });

  test("result rows wrap within the screen and still open their detail", async ({ page }) => {
    await search(page, "");
    const toggle = page.locator("#results .row-toggle").first();
    const box = await toggle.boundingBox();
    expect(box.x + box.width).toBeLessThanOrEqual(390);
    // The host moves to the detail; the message sits on its own line.
    await expect(toggle.locator(".host")).toBeHidden();
    const ts = await toggle.locator(".ts").boundingBox();
    const msg = await toggle.locator(".msg").boundingBox();
    expect(msg.y).toBeGreaterThan(ts.y);

    const row = await openRow(page, 0);
    await expect(row.locator(".attrs")).toContainText("host");
    expect(await fits(page)).toBe(true);
  });

  test("live tail rows fit the screen", async ({ page }) => {
    await startTail(page, "service:(api OR web)");
    await expect(page.locator(".tail-row").first()).toBeVisible({ timeout: 15000 });
    expect(await fits(page)).toBe(true);
    const box = await page.locator(".tail-row").first().boundingBox();
    expect(box.x + box.width).toBeLessThanOrEqual(390);
    await page.getByRole("button", { name: "Stop tail" }).click();
  });
});

test("desktop keeps the sidebar beside the results with no Facets button", async ({ page }) => {
  await search(page, "");
  await expect(facetsButton(page)).toBeHidden();
  await expect(page.locator("#facets .facet").first()).toBeVisible();
  const sidebar = await page.locator(".sidebar").boundingBox();
  const results = await page.locator("#results").boundingBox();
  expect(sidebar.width).toBeCloseTo(240, 0);
  expect(results.x).toBeGreaterThan(sidebar.x + sidebar.width);
});

// #157: with sign-in on, the masthead (Alerts link and user menu) and
// the Account page fit. Signed in through the trusted proxy header, so
// no password is spent.
test.describe("390px signed in", () => {
  const AUTH_URL = (process.env.AUTH_URL || "").replace(/\/$/, "");
  test.skip(!AUTH_URL, "AUTH_URL is not set");
  test.use({
    viewport: { width: 390, height: 844 },
    baseURL: AUTH_URL,
    extraHTTPHeaders: { "X-Forwarded-User": `phone-${Date.now().toString(36)}`, "X-Forwarded-Groups": "logpond-admins" },
  });

  test("the masthead and Account page have no horizontal scroll", async ({ page }) => {
    await search(page, "");
    await expect(page.getByRole("banner").getByRole("button", { name: /^Account menu for / })).toBeInViewport();
    expect(await fits(page)).toBe(true);
    await page.goto("/account");
    await expect(page.locator(".tokens-card")).toBeVisible();
    expect(await fits(page)).toBe(true);
    await page.goto("/admin/users");
    await expect(page.locator("#users-pane")).toBeVisible();
    expect(await fits(page)).toBe(true);
  });
});
