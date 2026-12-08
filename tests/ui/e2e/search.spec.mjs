// The Search view: running a query, the live count, paging, and the
// empty state. The seed is fixed but timestamps are relative to the run,
// so assertions are about properties of the results, never exact counts.
import { expect, search, test, waitForSwap } from "../fixtures.mjs";

test("a level filter only returns rows at that level", async ({ page }) => {
  await search(page, "level:error");
  const levels = page.locator("#results .result-row .row-toggle .level-chip");
  await expect(levels.first()).toBeVisible();
  const labels = await levels.allTextContents();
  expect(labels.length).toBeGreaterThan(0);
  expect(new Set(labels.map((s) => s.trim()))).toEqual(new Set(["ERROR"]));
});

test("the count indicator updates while typing", async ({ page }) => {
  await page.goto("/");
  const count = page.locator("#count-indicator");
  await expect(count).toContainText(/events/);
  const input = page.locator("input[name='q']");
  await waitForSwap(page, "#count-indicator", () => input.pressSequentially("level:error"));
  await expect(count).toContainText(/≈ [\d,]+\+? events/);
  await input.press("Escape");
});

test("the count indicator updates after a paste", async ({ page }) => {
  await page.goto("/");
  const count = page.locator("#count-indicator");
  await expect(count).toContainText(/≈ [\d,]+\+? events/);
  await expect(count).not.toContainText(/≈ 0 events/);
  const input = page.locator("input[name='q']");
  await input.focus();
  // insertText changes the value with no key events, like a paste from
  // the context menu, a drop or IME input.
  await waitForSwap(page, "#count-indicator", () => page.keyboard.insertText("service:no-such-service-pw"));
  await expect(count).toContainText(/≈ 0 events/);
  await input.press("Escape");
});

test("load more appends rows", async ({ page }) => {
  await search(page, "");
  const rows = page.locator("#results .result-row");
  await expect(rows.first()).toBeVisible();
  const before = await rows.count();
  await page.getByRole("button", { name: "Load more" }).click();
  await expect.poll(() => rows.count()).toBeGreaterThan(before);
});

test("a query with no matches shows the empty state", async ({ page }) => {
  await search(page, "service:no-such-service-pw");
  await expect(page.locator("#results .empty-state")).toBeVisible();
  await expect(page.locator("#results .result-row")).toHaveCount(0);
});
