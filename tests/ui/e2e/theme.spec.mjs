// The theme toggle cycles auto -> light -> dark -> auto and remembers the
// choice across reloads.
import { expect, test } from "../fixtures.mjs";

// The toggle holds one icon per theme, in this order (topbar.html); only
// the current theme's icon shows.
const ICONS = ["light", "dark", "auto"];

async function expectIcon(toggle, theme) {
  const icons = toggle.locator(":scope > span");
  await expect(icons).toHaveCount(ICONS.length);
  for (const [i, t] of ICONS.entries()) {
    if (t === theme) await expect(icons.nth(i)).toBeVisible();
    else await expect(icons.nth(i)).toBeHidden();
  }
}

test("the theme toggle cycles and persists", async ({ page }) => {
  await page.goto("/");
  const html = page.locator("html");
  const toggle = page.getByRole("button", { name: "Toggle theme" });
  await page.waitForFunction(() => window.Alpine && window.Alpine.$data(document.documentElement).cycle);
  await expect(html).not.toHaveAttribute("data-theme");
  await expectIcon(toggle, "auto");

  await toggle.click();
  await expect(html).toHaveAttribute("data-theme", "light");
  await expectIcon(toggle, "light");
  await toggle.click();
  await expect(html).toHaveAttribute("data-theme", "dark");
  await expectIcon(toggle, "dark");

  await page.reload();
  await expect(html).toHaveAttribute("data-theme", "dark");
  await expectIcon(toggle, "dark");

  await toggle.click();
  await expect(html).not.toHaveAttribute("data-theme");
  await page.reload();
  await page.waitForFunction(() => window.Alpine && window.Alpine.$data(document.documentElement).cycle);
  await expect(html).not.toHaveAttribute("data-theme");
});
