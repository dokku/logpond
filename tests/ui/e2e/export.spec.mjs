// Export of the current results (#47): the Export menu on the results
// summary line downloads the search being shown as NDJSON or CSV.
import { readFile } from "node:fs/promises";
import { expect, search, test } from "../fixtures.mjs";

const exportButton = (page) => page.getByRole("button", { name: "Export", exact: true });
const menuItem = (page, name) => page.getByRole("menuitem", { name });

// Clicks a format in the Export menu and returns the downloaded file's
// name and lines.
async function download(page, format) {
  await exportButton(page).click();
  const [file] = await Promise.all([page.waitForEvent("download"), menuItem(page, format).click()]);
  const text = await readFile(await file.path(), "utf8");
  return { name: file.suggestedFilename(), lines: text.split("\n").filter((l) => l !== "") };
}

// Opens a level:error search over a fixed 24h range that ends two
// minutes ago. The live feed stamps events up to a second before it
// posts them and the server makes them searchable on its next flush, so
// a range ending "now" can gain rows between the search and the
// download. Nothing new lands in a range that closed minutes ago.
async function pinnedErrorSearch(page, sort) {
  const to = new Date(Date.now() - 2 * 60 * 1000);
  to.setUTCSeconds(0, 0);
  const from = new Date(to.getTime() - 24 * 3600 * 1000);
  const local = (d) => d.toISOString().slice(0, 16);
  await page.goto(`/?q=level%3Aerror&range=custom&from=${local(from)}&to=${local(to)}&sort=${sort}`);
  await expect(page.locator("#results .result-row").first()).toBeVisible();
}

test("the Export menu opens from the results header and closes with Escape", async ({ page }) => {
  await search(page, "level:error", "24h");
  const button = exportButton(page);
  await expect(button).toHaveAttribute("aria-expanded", "false");
  await expect(page.getByRole("menu", { name: "Export results" })).toBeHidden();

  await button.click();
  await expect(button).toHaveAttribute("aria-expanded", "true");
  await expect(menuItem(page, /NDJSON/)).toBeFocused();
  await expect(menuItem(page, /CSV/)).toContainText("Core fields plus attributes as columns");
  await expect(page.locator(".export-menu-cap")).toHaveText("Stops at 10,000 rows");

  await page.keyboard.press("ArrowDown");
  await expect(menuItem(page, /CSV/)).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("menu", { name: "Export results" })).toBeHidden();
  await expect(button).toBeFocused();
  await expect(button).toHaveAttribute("aria-expanded", "false");

  // Keyboard only: ArrowUp on the button opens on the last item.
  await page.keyboard.press("ArrowUp");
  await expect(menuItem(page, /CSV/)).toBeFocused();
});

test("NDJSON download holds the shown search, one event per line", async ({ page }) => {
  await pinnedErrorSearch(page, "desc");
  const shown = await page.locator("#results .result-row time[data-ts]").first().getAttribute("data-ts");

  const { name, lines } = await download(page, /NDJSON/);
  expect(name).toMatch(/^logpond-\d{8}T\d{6}Z-\d{8}T\d{6}Z\.ndjson$/);
  expect(lines.length).toBeGreaterThan(0);
  expect(lines.length).toBeLessThanOrEqual(10000);
  const first = JSON.parse(lines[0]);
  expect(Object.keys(first)).toEqual(["timestamp", "service", "level", "message", "host", "source", "attributes", "raw"]);
  // Newest first, like the list: the first line is the first row shown.
  expect(Date.parse(first.timestamp)).toBe(Date.parse(shown));
  for (const line of lines.slice(0, 20)) expect(JSON.parse(line).level).toBe("error");
});

test("CSV download has core columns then attribute columns", async ({ page }) => {
  await search(page, "level:error", "24h");
  const { name, lines } = await download(page, /CSV/);
  expect(name).toMatch(/\.csv$/);
  const header = lines[0].split(",");
  expect(header.slice(0, 6)).toEqual(["timestamp", "level", "service", "host", "source", "message"]);
  for (const col of header.slice(6)) expect(col).toMatch(/^attributes\./);
  expect(lines[1]).toMatch(/^\d{4}-\d{2}-\d{2}T[^,]+Z,error,/);
});

test("the export follows the sort of the results shown", async ({ page }) => {
  await pinnedErrorSearch(page, "asc");
  const shown = await page.locator("#results .result-row time[data-ts]").first().getAttribute("data-ts");
  const { lines } = await download(page, /NDJSON/);
  expect(Date.parse(JSON.parse(lines[0]).timestamp)).toBe(Date.parse(shown));
});

test("no Export menu when nothing matches", async ({ page }) => {
  await search(page, "service:no-such-service-47", "15m");
  await expect(page.locator("#results .empty-state")).toBeVisible();
  await expect(exportButton(page)).toHaveCount(0);
});
