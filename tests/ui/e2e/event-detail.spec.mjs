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

// #142: a long message clamps to 12 lines behind "Show all <size>",
// which shows the rest.
test("a long message clamps behind Show all", async ({ page, request }) => {
  const tag = `lp142show${Date.now()}`;
  const lines = Array.from({ length: 40 }, (_, i) => `line ${i} ${"x".repeat(200)}`);
  const message = `${tag}\n${lines.join("\n")}`;
  const res = await request.post("/ingest/default", {
    headers: { "Content-Type": "application/x-ndjson" },
    data: JSON.stringify({ timestamp: new Date().toISOString(), level: "info", service: "api", host: "h1", message }) + "\n",
  });
  expect(res.ok()).toBeTruthy();
  await expect
    .poll(async () => {
      await search(page, tag, "1h");
      return page.locator("#results .result-row").count();
    })
    .toBe(1);
  const row = page.locator("#results .result-row").first();
  await expect(row.locator(".lp142-size")).toHaveText(/KB$/);
  await row.locator(".row-toggle").click();
  const msg = row.locator(".row-detail .row-message");
  await expect(msg).toHaveClass(/lp142-clamp/);
  const clamped = (await msg.boundingBox()).height;
  await row.getByRole("button", { name: /^Show all .*KB$/ }).click();
  await expect(msg).not.toHaveClass(/lp142-clamp/);
  await expect(row.getByRole("button", { name: /^Show all/ })).toBeHidden();
  expect((await msg.boundingBox()).height).toBeGreaterThan(clamped);
});

// The errors the browser and htmx log for the one detail request each
// failure spec fails on purpose; each is dropped once, and anything else
// still fails the spec.
const expectedErrors = {
  status: [
    /^console\.error: Failed to load resource: the server responded with a status of 500 .*\/ui\/event\/ev1\./,
    /^console\.error: Response Status Error Code 500 from \/ui\/event\/ev1\./,
  ],
  network: [
    /^console\.error: htmx:afterRequest, \[object HTMLDivElement\]/,
    /^console\.error: htmx:sendError, \[object HTMLDivElement\]/,
    /^console\.error: Failed to load resource: net::ERR_FAILED .*\/ui\/event\/ev1\./,
  ],
};

// #142: a detail request that fails, by a server error or with no
// answer at all, shows a notice with Retry in the row, and Retry loads
// the event.
for (const failure of ["status", "network"]) {
  test(`a failed detail request (${failure}) offers Retry`, async ({ page, consoleErrors }) => {
    await search(page, "");
    let fail = true;
    await page.route("**/ui/event/**", (route) => {
      if (!fail) return route.continue();
      fail = false;
      return failure === "network" ? route.abort("failed") : route.fulfill({ status: 500, body: "boom" });
    });
    const row = page.locator("#results .result-row").first();
    await row.locator(".row-toggle").click();
    const notice = row.locator(".row-detail .lp142-notice-error");
    await expect(notice).toBeVisible();
    await expect(notice).toContainText(failure === "network" ? "the server could not be reached" : "The event could not be read.");
    await expect(row.locator(".row-detail .lp142-skeleton")).toHaveCount(0);
    await notice.getByRole("button", { name: "Retry" }).click();
    await expect(row.locator(".row-detail .attrs")).toBeVisible();
    await expect(row.locator(".row-detail .lp142-notice-error")).toHaveCount(0);
    for (const re of expectedErrors[failure]) {
      const i = consoleErrors.findIndex((e) => re.test(e));
      expect(i, `expected error ${re}`).toBeGreaterThanOrEqual(0);
      consoleErrors.splice(i, 1);
    }
  });
}
