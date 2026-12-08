// Search-bar autocomplete, on both views that have a search bar.
import { expect, test } from "../fixtures.mjs";

for (const { path, dropdown } of [
  { path: "/", dropdown: "#suggestions" },
  { path: "/tail", dropdown: "#tail-suggestions" },
]) {
  test.describe(path, () => {
    test("arrow keys move the active suggestion and Escape closes the list", async ({ page }) => {
      await page.goto(path);
      const input = page.locator("input[name='q']");
      await input.pressSequentially("s");
      const items = page.locator(`${dropdown} .suggestion`);
      await expect(items.nth(1)).toBeVisible();
      await expect(items.nth(0)).toHaveClass(/\bactive\b/);

      await input.press("ArrowDown");
      await expect(items.nth(1)).toHaveClass(/\bactive\b/);
      await expect(items.nth(0)).not.toHaveClass(/\bactive\b/);
      await input.press("ArrowUp");
      await input.press("ArrowUp");
      await expect(items.nth(0)).toHaveClass(/\bactive\b/);

      await input.press("Escape");
      await expect(page.locator(dropdown)).toBeHidden();
    });

    test("the list follows the token under the cursor while typing", async ({ page }) => {
      await page.goto(path);
      const input = page.locator("input[name='q']");
      const list = page.locator(dropdown);
      const item = (text) => list.locator(`.suggestion[data-text="${text}"]`);
      await input.focus();
      await expect(item("level")).toBeVisible();

      await input.pressSequentially("serv");
      await expect(item("level")).toHaveCount(0);
      await expect(item("service")).toBeVisible();

      await input.pressSequentially("ice:");
      await expect(item("api")).toBeVisible();
      await expect(item("service")).toHaveCount(0);

      // fill and paste fire input but no key events.
      await input.fill("level:");
      await expect(item("error")).toBeVisible();
      await expect(item("api")).toHaveCount(0);

      // Typing after Escape reopens the list with fresh suggestions.
      await input.press("Escape");
      await expect(list).toBeHidden();
      await input.pressSequentially("er");
      await expect(list).toBeVisible();
      await expect(item("error")).toBeVisible();
      await expect(item("info")).toHaveCount(0);
    });

    test("Enter inserts the field suggestion", async ({ page }) => {
      await page.goto(path);
      const input = page.locator("input[name='q']");
      await input.pressSequentially("serv");
      await expect(page.locator(`${dropdown} .suggestion[data-text="service"]`)).toBeVisible();
      await input.press("Enter");
      await expect(input).toHaveValue("service:");
    });
  });
}
