// Rehydrate banner (#39): a search that reaches archived segments with no
// local copy says so above the results and offers to rehydrate them.
//
// The main stack has no archive backend, so these specs run against the
// logpond-archive service (tests/ui/archive/): ARCHIVE_URL can retrieve,
// NO_RETRIEVE_URL can't. Both hold seeded history whose older part was
// archived and deleted locally before the tests start.
import { expect, test, waitForSwap } from "../fixtures.mjs";

const ARCHIVE_URL = process.env.ARCHIVE_URL;
const NO_RETRIEVE_URL = process.env.NO_RETRIEVE_URL;

test.skip(!ARCHIVE_URL || !NO_RETRIEVE_URL, "needs the logpond-archive service (make ui-test)");

const banner = (page) => page.locator("#results .rh39");
// Opens a 7-day search on `base`; a link with a range runs it on load.
async function searchWeek(page, base) {
  await page.goto(`${base}/?range=7d`);
  await expect(page.locator("#results .result-header")).toBeVisible();
}

// Puts every segment the test rehydrated back in the archive, so a retry
// (or a later run against the same stack) sees the banner again.
async function evictRehydrated(request) {
  const res = await request.get(`${ARCHIVE_URL}/api/segments?state=rehydrated&limit=1000`);
  for (const seg of (await res.json()).segments) {
    await request.delete(`${ARCHIVE_URL}/api/rehydrated/${seg.id}`);
  }
}

test("a range with archived time shows the banner with the span and size", async ({ page }) => {
  await searchWeek(page, ARCHIVE_URL);
  await expect(banner(page)).toBeVisible();
  await expect(banner(page).getByText("Older than 3d not in local storage.", { exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: /^Rehydrate \w{3} \d+.* \(~[\d.]+ [KMG]?B\)$/ })).toBeVisible();
  await expect(banner(page)).not.toHaveClass(/rh39-warn/);
});

test("a range that is all local shows no banner", async ({ page }) => {
  await page.goto(`${ARCHIVE_URL}/?range=1h`);
  await expect(page.locator("#results .result-header")).toBeVisible();
  await expect(banner(page)).toHaveCount(0);
});

test("rehydrating from the banner shows progress and makes the events searchable", async ({ page, request }) => {
  try {
    // Search only the archived span: nothing local matches yet.
    await searchWeek(page, ARCHIVE_URL);
    const from = await banner(page).getAttribute("data-from");
    const to = await banner(page).getAttribute("data-to");
    const params = new URLSearchParams({ range: "custom", from, to });
    await page.goto(`${ARCHIVE_URL}/?${params}`);
    await expect(page.locator("#results .empty-state")).toBeVisible();
    await page.getByRole("button", { name: /^Rehydrate / }).click();

    // The archive script sleeps per segment, so the job is seen running.
    const bar = page.getByRole("progressbar", { name: /^Rehydrating / });
    await expect(bar).toBeVisible();
    await expect(banner(page).getByText(/^\d+ of [1-9]\d* segments$/)).toBeVisible();
    await expect(bar).toHaveAttribute("aria-valuemax", /^[1-9]\d*$/);

    const again = page.getByRole("button", { name: "Search again" });
    await expect(again).toBeVisible({ timeout: 45_000 });
    await expect(banner(page).getByRole("status")).toHaveText(/^Rehydrated .+\. Search again to include its events\.$/);

    await waitForSwap(page, "#results", () => again.click());
    await expect(banner(page)).toHaveCount(0);
    await expect(page.locator("#results .result-row").first()).toBeVisible();
  } finally {
    await evictRehydrated(request);
  }
});

test("a backend that can't retrieve gets a notice instead of the button", async ({ page }) => {
  await searchWeek(page, NO_RETRIEVE_URL);
  await expect(banner(page)).toBeVisible();
  await expect(banner(page)).toHaveClass(/rh39-warn/);
  await expect(
    banner(page).getByText("Older than 1d not in local storage. This archive backend can't retrieve segments."),
  ).toBeVisible();
  await expect(page.getByRole("button", { name: /^Rehydrate / })).toHaveCount(0);
});
