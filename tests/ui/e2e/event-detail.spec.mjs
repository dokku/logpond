// The expanded result row: nested attributes flatten to dotted keys, and
// the raw event is the original JSON.
import { expect, openRow, search, test } from "../fixtures.mjs";

test("nested attributes render as dotted keys", async ({ page }) => {
  await search(page, "");
  const row = await openRow(page, 0);
  await expect(row.locator(".attrs dt", { hasText: /^dokku\.app$/ })).toHaveCount(1);
  const values = await row.locator(".attrs dd").allTextContents();
  expect(values.length).toBeGreaterThan(0);
  for (const v of values) expect(v).not.toContain("map[");
});

test("the raw section holds valid JSON", async ({ page }) => {
  await search(page, "");
  const row = await openRow(page, 0);
  await row.locator("details.raw summary").click();
  const pre = row.locator("details.raw pre");
  await expect(pre).toBeVisible();
  const raw = await pre.textContent();
  expect(() => JSON.parse(raw)).not.toThrow();
});
