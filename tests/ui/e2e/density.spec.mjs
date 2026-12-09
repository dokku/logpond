// #78: the top bar's Display menu switches row density without a
// reload, and the choice survives a reload, in light and dark.
import { expect, search, test } from "../fixtures.mjs";

const displayButton = (page) => page.getByRole("button", { name: "Display" });
const panel = (page) => page.getByRole("group", { name: "Display options" });
const radio = (page, name) => panel(page).getByRole("radio", { name });

// Height of the first result row's toggle, in CSS px.
const rowHeight = (page) =>
  page.locator("#results .row-toggle").first().evaluate((el) => el.getBoundingClientRect().height);

for (const theme of ["light", "dark"]) {
  test.describe(`${theme} theme`, () => {
    test.use({ theme });

    test("switching density changes row spacing and persists across reload", async ({ page }) => {
      await search(page, "");
      const html = page.locator("html");
      await expect(html).toHaveAttribute("data-theme", theme);
      await expect(html).toHaveClass(/\bdensity-compact\b/);
      const compact = await rowHeight(page);
      expect(compact).toBeGreaterThanOrEqual(28);
      expect(compact).toBeLessThan(34);

      await expect(panel(page)).toBeHidden();
      await displayButton(page).click();
      await expect(displayButton(page)).toHaveAttribute("aria-expanded", "true");
      await expect(panel(page)).toBeVisible();
      await expect(radio(page, "Compact")).toBeChecked();
      await expect(radio(page, "Compact")).toBeFocused();
      await expect(panel(page)).toContainText("Saved in this browser");

      // Arrow keys move between the radios and apply the choice at once.
      await page.keyboard.press("ArrowDown");
      await expect(radio(page, "Comfortable")).toBeChecked();
      await expect(html).toHaveClass(/\bdensity-comfortable\b/);
      await expect(html).not.toHaveClass(/\bdensity-compact\b/);
      await expect.poll(() => rowHeight(page)).toBeGreaterThanOrEqual(36);
      await expect(panel(page)).toBeVisible();

      await page.keyboard.press("Escape");
      await expect(panel(page)).toBeHidden();
      await expect(displayButton(page)).toBeFocused();
      await expect(displayButton(page)).toHaveAttribute("aria-expanded", "false");

      // The class is on <html> by the time the document is parsed, before
      // Alpine starts, so the page never lays out compact rows first.
      await page.reload({ waitUntil: "domcontentloaded" });
      expect(await page.evaluate(() => document.documentElement.className)).toMatch(/\bdensity-comfortable\b/);
      await search(page, "");
      await expect.poll(() => rowHeight(page)).toBeGreaterThanOrEqual(36);
      await displayButton(page).click();
      await expect(radio(page, "Comfortable")).toBeChecked();

      // Picking Compact with the mouse switches back.
      await radio(page, "Compact").click();
      await expect(html).toHaveClass(/\bdensity-compact\b/);
      await expect.poll(() => rowHeight(page)).toBeLessThan(34);
      await page.reload();
      await expect(html).toHaveClass(/\bdensity-compact\b/);
    });
  });
}

test("the density applies to the live tail and admin views", async ({ page }) => {
  await page.goto("/admin/segments");
  await displayButton(page).click();
  await radio(page, "Comfortable").check();
  const cell = page.locator(".meta-table td").first();
  await expect.poll(() => cell.evaluate((el) => getComputedStyle(el).paddingTop)).toBe("8px");

  await page.goto("/tail");
  await expect(page.locator("html")).toHaveClass(/\bdensity-comfortable\b/);
  await displayButton(page).click();
  await expect(radio(page, "Comfortable")).toBeChecked();
});

test("clicking outside closes the panel and it fits a phone-width screen", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/");
  await displayButton(page).click();
  await expect(panel(page)).toBeVisible();
  const box = await panel(page).boundingBox();
  expect(box.x).toBeGreaterThanOrEqual(0);
  expect(box.x + box.width).toBeLessThanOrEqual(390);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);

  await page.locator("main").click({ position: { x: 5, y: 5 } });
  await expect(panel(page)).toBeHidden();
});
