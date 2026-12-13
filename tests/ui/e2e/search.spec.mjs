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

// #276: the next page joins the first page's list, with no rows outside
// it, keyboard focus moves to the first row it added, and a screen
// reader hears a short status line instead of every new row.
test("load more rows stay inside the one result list", async ({ page }) => {
  await search(page, "");
  const rows = page.locator("#results .result-row");
  await expect(rows.first()).toBeVisible();
  const before = await rows.count();
  const button = page.locator("#load-more").getByRole("button", { name: "Load more" });
  await button.focus();
  await page.keyboard.press("Enter");
  await expect.poll(() => rows.count()).toBeGreaterThan(before);
  const after = await rows.count();

  await expect(page.locator("#results ul.result-rows")).toHaveCount(1);
  await expect(page.locator("#results ul.result-rows > li.result-row")).toHaveCount(after);
  await expect(page.locator("#load-more .result-row")).toHaveCount(0);
  expect(await rows.evaluateAll((els) => els.every((el) => getComputedStyle(el).listStyleType === "none"))).toBe(true);

  await expect(rows.nth(before).locator(".row-toggle")).toBeFocused();
  // 24h of seed history is more than two pages, so the control stays.
  await expect(button).toBeVisible();
  await expect(page.locator("#results")).toHaveAttribute("aria-live", "off");
  await expect(page.locator("#results-status")).toHaveText(`${after - before} more events loaded.`);

  // The next search, on the same page, makes #results live again.
  await waitForSwap(page, "#results", () => page.getByRole("button", { name: "Search", exact: true }).click());
  await expect(page.locator("#results")).toHaveAttribute("aria-live", "polite");
});

// #276: an error answer to Load more, 4xx included, shows in place of
// the button with the search error display, never inside the list.
test("a load more error replaces the button", async ({ page, consoleErrors }) => {
  await search(page, "");
  const rows = page.locator("#results .result-row");
  await expect(rows.first()).toBeVisible();
  const before = await rows.count();
  // A cursor the server can't use, as after retention removed its hour.
  await page.route("**/ui/load-more?**", (route) => {
    const url = new URL(route.request().url());
    url.searchParams.set("cursor", "bm9wZQ");
    return route.continue({ url: url.toString() });
  });
  const answer = page.waitForResponse("**/ui/load-more?**");
  await page.locator("#load-more").getByRole("button", { name: "Load more" }).click();
  expect((await answer).status()).toBeGreaterThanOrEqual(400);
  await expect(page.locator("#load-more .inline-error[role=alert]")).toBeVisible();
  await expect(page.locator("#load-more").getByRole("button", { name: "Load more" })).toHaveCount(0);
  await expect(page.locator("#results ul.result-rows .inline-error")).toHaveCount(0);
  await expect(rows).toHaveCount(before);
  // Chromium logs the refused request itself; nothing else may log.
  const refused = /Failed to load resource: the server responded with a status of 4\d\d/;
  for (let i = consoleErrors.length - 1; i >= 0; i--) {
    if (refused.test(consoleErrors[i])) consoleErrors.splice(i, 1);
  }
});

test("a query with no matches shows the empty state", async ({ page }) => {
  await search(page, "service:no-such-service-pw");
  await expect(page.locator("#results .empty-state")).toBeVisible();
  await expect(page.locator("#results .result-row")).toHaveCount(0);
});
