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

// #142: the page holds only the start of each event; a row's detail
// loads once, on its first open, and closing and opening it again does
// not fetch it again.
test("a row's detail loads on its first open only", async ({ page }) => {
  await search(page, "");
  const row = page.locator("#results .result-row").first();
  await expect(row.locator(".row-detail .attrs")).toHaveCount(0);
  const fetches = [];
  page.on("request", (req) => {
    if (req.url().includes("/ui/event/")) fetches.push(req.url());
  });
  await openRow(page, 0);
  await row.locator(".row-toggle").click();
  await expect(row.locator(".row-detail")).toBeHidden();
  await row.locator(".row-toggle").click();
  await expect(row.locator(".row-detail .attrs")).toBeVisible();
  expect(fetches).toHaveLength(1);
  await expect(row.getByRole("link", { name: "Open raw" })).toHaveAttribute("href", /^\/api\/events\/ev1\..+\?part=raw$/);
});
