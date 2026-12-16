// View in context (PRD §7.12.2): from an expanded row, the events around
// it from the same service and host, ignoring the search, in a drawer
// that can be opened in the results area and closed back to them.
import { expect, openRow, search, test } from "../fixtures.mjs";

const drawer = (page) => page.locator("#vic-drawer");

// The service, host and timestamp of the i-th result row.
async function rowIdentity(row) {
  const toggle = row.locator(".row-toggle");
  return {
    service: (await toggle.locator(".svc").textContent()).trim(),
    host: (await toggle.locator(".host").textContent()).trim(),
    ts: await toggle.locator("time").getAttribute("data-ts"),
  };
}

// Opens the drawer from the first error row and returns what it was
// opened on.
async function openContext(page) {
  await search(page, "level:error");
  const row = await openRow(page, 0);
  const id = await rowIdentity(row);
  await row.getByRole("button", { name: "View in context" }).click();
  await expect(drawer(page)).toBeVisible();
  await expect(drawer(page).locator(".vic-original .result-row")).toHaveCount(1);
  return { row, id };
}

test("shows surrounding events from the same service and host, the original highlighted", async ({ page }) => {
  const { id } = await openContext(page);
  const d = drawer(page);
  await expect(d.getByRole("heading")).toHaveText(`Context · ${id.service} · ${id.host}`);
  await expect(d).toBeFocused();

  const rows = d.locator(".result-row");
  expect(await rows.count()).toBeGreaterThan(1);
  for (const svc of await d.locator(".row-toggle .svc").allTextContents()) expect(svc.trim()).toBe(id.service);
  for (const host of await d.locator(".row-toggle .host").allTextContents()) expect(host.trim()).toBe(id.host);
  await expect(d.locator(".vic-original time")).toHaveAttribute("data-ts", id.ts);

  // Rows read oldest to newest around the original.
  const times = (await d.locator(".row-toggle time").evaluateAll((els) => els.map((e) => e.getAttribute("data-ts")))).map((t) => Date.parse(t));
  expect(times).toEqual([...times].sort((a, b) => a - b));

  // Times go through the Local/UTC rendering like the results.
  await expect(d.locator(".vic-original time")).toHaveText(/ UTC$/);
});

test("escape and the close button close the drawer and return focus", async ({ page }) => {
  const { row } = await openContext(page);
  const opener = row.getByRole("button", { name: "View in context" });
  await page.keyboard.press("Escape");
  await expect(drawer(page)).toBeHidden();
  await expect(opener).toBeFocused();

  await opener.click();
  await expect(drawer(page).locator(".vic-original")).toHaveCount(1);
  await drawer(page).getByRole("button", { name: "Close context" }).click();
  await expect(drawer(page)).toBeHidden();
  await expect(opener).toBeFocused();
});

test("open in results, then back to results without searching again", async ({ page }) => {
  const { id } = await openContext(page);
  const results = page.locator("#results");
  const before = await results.locator(".result-rows:not(.vic-rows) .result-row").count();

  const queries = [];
  page.on("request", (req) => {
    if (req.url().includes("/ui/query")) queries.push(req.url());
  });

  await drawer(page).getByRole("button", { name: "Open in results" }).click();
  await expect(drawer(page)).toBeHidden();
  const banner = results.locator(".vic-banner");
  await expect(banner).toBeVisible();
  await expect(banner).toContainText(`from ${id.service} on ${id.host}`);
  await expect(banner).toContainText(/Context: \d+ before/);
  await expect(results.locator(".vic-original .result-row")).toHaveCount(1);
  await expect(results.locator(".result-header")).toBeHidden();
  await expect(banner.getByRole("button", { name: "Back to results" })).toBeFocused();

  const url = page.url();
  await banner.getByRole("button", { name: "Back to results" }).click();
  await expect(results.locator(".vic-banner")).toHaveCount(0);
  await expect(results.locator(".result-header")).toBeVisible();
  await expect(results.locator(".result-rows .result-row")).toHaveCount(before);
  expect(queries).toEqual([]);
  expect(page.url()).toBe(url);
});

test("show more around widens the list", async ({ page }) => {
  await openContext(page);
  const d = drawer(page);
  const n = await d.locator(".result-row").count();
  const more = d.getByRole("button", { name: "Show more around" });
  await more.click();
  await expect(d.locator(".vic-original .result-row")).toHaveCount(1);
  expect(await d.locator(".result-row").count()).toBeGreaterThanOrEqual(n);
});

// #142: the drawer's rows load their details on open like the results.
test("a row inside the drawer expands", async ({ page }) => {
  await openContext(page);
  const row = drawer(page).locator(".vic-original .result-row");
  await row.locator(".row-toggle").click();
  await expect(row.locator(".row-detail .attrs")).toBeVisible();
  await expect(row.getByRole("button", { name: "View in context" })).toBeVisible();
});
