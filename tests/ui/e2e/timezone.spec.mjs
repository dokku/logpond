// #40: the top bar's Local | UTC toggle switches every timestamp,
// survives a reload and applies to rows that arrive later (load more,
// live tail). The browser runs in New York here so local time and UTC
// differ.
import { expect, search, startTail, test } from "../fixtures.mjs";

test.use({ timezoneId: "America/New_York" });

const LOCAL = /^\d{2}:\d{2}:\d{2}\.\d{3} E[SD]T$/;
const UTC = /^\d{2}:\d{2}:\d{2}\.\d{3} UTC$/;
const ROW_TIMEOUT = 45_000;

const toggle = (page, name) =>
  page.getByRole("group", { name: "Time zone" }).getByRole("button", { name, exact: true });

// Every rendered timestamp under `scope` matches `pattern`.
async function expectAllTimes(page, scope, pattern) {
  await expect
    .poll(async () => {
      const texts = await page.locator(`${scope} time[data-ts]`).allTextContents();
      return texts.length > 0 && texts.every((t) => pattern.test(t.trim()));
    })
    .toBe(true);
}

test("the choice re-renders results, persists across reload and applies to load more", async ({ page }) => {
  await search(page, "");
  await expect(toggle(page, "Local")).toHaveAttribute("aria-pressed", "true");
  await expectAllTimes(page, "#results", LOCAL);
  const first = page.locator("#results time[data-ts]").first();
  await expect(first).toHaveAttribute("title", /UTC$/);

  await toggle(page, "UTC").click();
  await expect(toggle(page, "UTC")).toHaveAttribute("aria-pressed", "true");
  await expect(toggle(page, "Local")).toHaveAttribute("aria-pressed", "false");
  await expectAllTimes(page, "#results", UTC);
  await expect(first).toHaveAttribute("title", /E[SD]T$/);

  await page.reload();
  await expect(toggle(page, "UTC")).toHaveAttribute("aria-pressed", "true");
  await search(page, "");
  await expectAllTimes(page, "#results", UTC);

  const rows = page.locator("#results .result-row");
  const before = await rows.count();
  await page.getByRole("button", { name: "Load more" }).click();
  await expect.poll(() => rows.count()).toBeGreaterThan(before);
  await expectAllTimes(page, "#results", UTC);
});

test("live tail rows render in the selected mode", async ({ page }) => {
  await page.goto("/tail");
  await toggle(page, "UTC").click();
  await startTail(page, "service:(api OR web OR worker)");
  const rows = page.locator("#tail-events .tail-row");
  await expect.poll(() => rows.count(), { timeout: ROW_TIMEOUT }).toBeGreaterThanOrEqual(2);
  await expectAllTimes(page, "#tail-events", UTC);

  await toggle(page, "Local").click();
  await expectAllTimes(page, "#tail-events", LOCAL);
  const seen = await rows.count();
  await expect.poll(() => rows.count(), { timeout: ROW_TIMEOUT }).toBeGreaterThan(seen);
  await expectAllTimes(page, "#tail-events", LOCAL);
});
