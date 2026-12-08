// The theme toggle cycles auto -> light -> dark -> auto and remembers the
// choice across reloads.
import { expect, test } from "../fixtures.mjs";

test("the theme toggle cycles and persists", async ({ page }) => {
  await page.goto("/");
  const html = page.locator("html");
  const toggle = page.getByRole("button", { name: "Toggle theme" });
  await page.waitForFunction(() => window.Alpine && window.Alpine.$data(document.documentElement).cycle);
  await expect(html).not.toHaveAttribute("data-theme");

  await toggle.click();
  await expect(html).toHaveAttribute("data-theme", "light");
  await toggle.click();
  await expect(html).toHaveAttribute("data-theme", "dark");

  await page.reload();
  await expect(html).toHaveAttribute("data-theme", "dark");

  await toggle.click();
  await expect(html).not.toHaveAttribute("data-theme");
  await page.reload();
  await page.waitForFunction(() => window.Alpine && window.Alpine.$data(document.documentElement).cycle);
  await expect(html).not.toHaveAttribute("data-theme");
});
