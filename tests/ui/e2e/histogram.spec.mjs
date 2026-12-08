// Event-count histogram (#46): the strip loads after the results, shows a
// bucket's range and count on hover, and dragging across it (or Enter on
// a bar) zooms the search to a custom range that lands in the URL.
import { expect, search, test, waitForSwap } from "../fixtures.mjs";

const plot = (page) => page.locator("#results .hist46-plot");
const preset = (page) => page.locator("select[name='time_preset']");
const fromInput = (page) => page.locator("input[name='from']");
const toInput = (page) => page.locator("input[name='to']");

// Searches and waits for the strip, which loads in its own request.
async function searchWithStrip(page, query, range) {
  await search(page, query, range);
  await expect(plot(page)).toBeVisible();
}

// The custom range inputs as epoch ms (they hold UTC wall-clock times).
async function customRange(page) {
  const ms = (v) => Date.parse(v + (v.length === 16 ? ":00Z" : "Z"));
  return [ms(await fromInput(page).inputValue()), ms(await toInput(page).inputValue())];
}

test("the strip shows counts per bucket with a tooltip", async ({ page }) => {
  await searchWithStrip(page, "", "24h");
  const strip = page.locator("#results .hist46");
  expect(await strip.locator("rect").count()).toBeGreaterThan(10);
  // 24 hours by 30 minute buckets: 48, or 49 when "now" is mid-bucket.
  const max = Number(await plot(page).getAttribute("aria-valuemax"));
  expect(max === 47 || max === 48).toBe(true);
  const axis = await strip.locator(".hist46-axis span").allTextContents();
  expect(axis).toHaveLength(3);
  expect(axis[0]).toMatch(/^[A-Z][a-z]{2} \d{1,2} \d\d:\d\d$/);
  await expect(strip.locator(".hist46-sr")).toContainText("Matching events per 30 minutes");

  const box = await plot(page).boundingBox();
  await page.mouse.move(box.x + box.width * 0.5, box.y + box.height / 2);
  const tip = strip.locator(".hist46-tip");
  await expect(tip).toBeVisible();
  await expect(tip).toHaveText(/^.+ - .+ · [\d,]+ events?$/);
  await expect(strip.locator("rect.on")).toHaveCount(1);
});

test("the strip sits between the result header and the rows", async ({ page }) => {
  await searchWithStrip(page, "level:error", "24h");
  const order = await page.locator("#results").evaluate((el) =>
    [...el.children].map((c) => c.className.split(" ")[0]).filter((c) => c),
  );
  expect(order.indexOf("result-header")).toBeLessThan(order.indexOf("hist46"));
  expect(order.indexOf("hist46")).toBeLessThan(order.indexOf("result-rows"));
});

test("dragging across the strip zooms to the selection and updates the URL", async ({ page }) => {
  await searchWithStrip(page, "level:error", "24h");
  const box = await plot(page).boundingBox();
  const y = box.y + box.height / 2;
  await page.mouse.move(box.x + box.width * 0.2, y);
  await page.mouse.down();
  await page.mouse.move(box.x + box.width * 0.3, y, { steps: 4 });
  await page.mouse.move(box.x + box.width * 0.45, y, { steps: 4 });
  await expect(page.locator("#results .hist46-sel")).toBeVisible();
  await expect(page.locator("#results .hist46-tip")).toContainText("release to zoom");
  await waitForSwap(page, "#results", () => page.mouse.up());

  await expect(preset(page)).toHaveValue("custom");
  await expect(fromInput(page)).toBeVisible();
  const [from, to] = await customRange(page);
  // About a quarter of 24 hours, snapped to 30 minute buckets.
  expect(to - from).toBeGreaterThanOrEqual(5 * 3600e3);
  expect(to - from).toBeLessThanOrEqual(7 * 3600e3);
  expect(from % 1800e3).toBe(0);
  expect(to % 1800e3).toBe(0);
  await expect(page).toHaveURL(
    new RegExp(`[?&]q=level%3Aerror&range=custom&from=${encodeURIComponent(await fromInput(page).inputValue())}&to=`),
  );

  // The results and the new, finer strip cover only the selection.
  const times = await page.locator("#results .result-row time[data-ts]").evaluateAll((els) =>
    els.map((el) => Date.parse(el.getAttribute("data-ts"))),
  );
  expect(times.length).toBeGreaterThan(0);
  for (const t of times) {
    expect(t).toBeGreaterThanOrEqual(from);
    expect(t).toBeLessThanOrEqual(to);
  }
  await expect(page.locator("#results .hist46-sr")).toContainText(/Matching events per (5|10) minutes/);

  // Back returns to the wider range.
  await page.goBack();
  await expect(preset(page)).toHaveValue("24h");
});

test("a bar can be picked and zoomed with the keyboard", async ({ page }) => {
  await searchWithStrip(page, "", "1h");
  await plot(page).focus();
  const tip = page.locator("#results .hist46-tip");
  await expect(tip).toBeVisible();
  await page.keyboard.press("End");
  await expect(plot(page)).toHaveAttribute("aria-valuetext", /· [\d,]+ events?$/);
  const label = await plot(page).getAttribute("aria-valuetext");
  await expect(tip).toHaveText(label);
  await page.keyboard.press("ArrowLeft");
  await expect(plot(page)).not.toHaveAttribute("aria-valuetext", label);

  await waitForSwap(page, "#results", () => page.keyboard.press("Enter"));
  await expect(preset(page)).toHaveValue("custom");
  const [from, to] = await customRange(page);
  // One 1 minute bucket.
  expect(to - from).toBeLessThanOrEqual(60e3);
  expect(to - from).toBeGreaterThan(0);
  await expect(page).toHaveURL(/range=custom&from=.+&to=.+/);
});

test("labels follow the Local/UTC switch", async ({ page }) => {
  await searchWithStrip(page, "", "6h");
  const sr = page.locator("#results .hist46-sr");
  await page.getByRole("button", { name: "UTC", exact: true }).click();
  await expect(sr).toContainText("UTC:");
  await page.getByRole("button", { name: "Local", exact: true }).click();
  await expect(sr).toContainText("local time:");
});
