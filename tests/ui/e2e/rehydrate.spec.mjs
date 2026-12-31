// Rehydrating archived segments, against the logpond-archive service
// (tests/ui/archive/): ARCHIVE_URL can retrieve, NO_RETRIEVE_URL can't.
// Both hold seeded history whose older part was archived and deleted
// locally before the tests start.
//
// #39: a search that reaches archived segments with no local copy says
// so above the results and offers to rehydrate them. #156: rehydrating
// asks how long to keep the copy, and the Segments tab shows and extends
// that limit.
//
// Every archived segment here is inside the banner's 7-day span, so the
// tests run in order in one file: the banner cases first, while nothing
// is rehydrated, and each test evicts exactly the segments it rehydrated
// once their jobs are done.
import { expect, test, waitForSwap } from "../fixtures.mjs";

const ARCHIVE_URL = process.env.ARCHIVE_URL;
const NO_RETRIEVE_URL = process.env.NO_RETRIEVE_URL;
const DAY = 24 * 60 * 60 * 1000;

test.skip(!ARCHIVE_URL || !NO_RETRIEVE_URL, "needs the logpond-archive service (make ui-test)");
test.describe.configure({ mode: "serial" });

const banner = (page) => page.locator("#results .rh39");
const dialog = (page) => page.getByRole("dialog");
// Opens a 7-day search on `base`; a link with a range runs it on load.
async function searchWeek(page, base) {
  await page.goto(`${base}/?range=7d`);
  await expect(page.locator("#results .result-header")).toBeVisible();
}

// Fails with the request, status and body when res isn't 2xx, rather
// than with whatever reading an error body as the answer would throw.
async function expectOK(res, what) {
  if (!res.ok()) {
    throw new Error(`${what}: ${res.status()} ${res.statusText()}: ${await res.text()}`);
  }
  return res;
}

async function segmentsIn(request, state) {
  const res = await request.get(`${ARCHIVE_URL}/api/segments?state=${state}&limit=1000`);
  await expectOK(res, `GET /api/segments?state=${state}`);
  return (await res.json()).segments;
}

// Evicts the given segments once they are rehydrated (evicting while the
// job still runs would leave them rehydrated), so later tests see them
// archived again.
async function evictWhenRehydrated(request, ids) {
  for (const id of ids) {
    await expect
      .poll(async () => (await segmentsIn(request, "rehydrated")).some((s) => s.id === id), { timeout: 30_000 })
      .toBe(true);
    await expectOK(await request.delete(`${ARCHIVE_URL}/api/rehydrated/${id}`), `DELETE /api/rehydrated/${id}`);
  }
}

// Confirms the open rehydrate dialog on the Segments tab and fails
// clearly if the server refuses it.
async function confirmSegmentRehydrate(page, id) {
  const started = page.waitForResponse(
    (r) => r.url().endsWith(`/ui/admin/segments/${id}/rehydrate`) && r.request().method() === "POST",
  );
  await dialog(page).getByRole("button", { name: "Rehydrate", exact: true }).click();
  await expectOK(await started, `POST /ui/admin/segments/${id}/rehydrate`);
}

// Lists the archived segments on the Segments tab.
async function archivedRows(page) {
  await page.goto(`${ARCHIVE_URL}/admin/segments`);
  await waitForSwap(page, "#segment-table", () => page.locator(".segments-filter select").selectOption("archived"));
  return page.locator("#segment-table tbody tr");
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

test("a backend that can't retrieve gets a notice instead of the button", async ({ page }) => {
  await searchWeek(page, NO_RETRIEVE_URL);
  await expect(banner(page)).toBeVisible();
  await expect(banner(page)).toHaveClass(/rh39-warn/);
  await expect(
    banner(page).getByText("Older than 1d not in local storage. This archive backend can't retrieve segments."),
  ).toBeVisible();
  await expect(page.getByRole("button", { name: /^Rehydrate / })).toHaveCount(0);
});

test("rehydrating from the banner asks for a time limit, shows progress and makes the events searchable", async ({ page, request }) => {
  let ids = [];
  try {
    // Search only the archived span: nothing local matches yet.
    await searchWeek(page, ARCHIVE_URL);
    const from = await banner(page).getAttribute("data-from");
    const to = await banner(page).getAttribute("data-to");
    const params = new URLSearchParams({ range: "custom", from, to });
    await page.goto(`${ARCHIVE_URL}/?${params}`);
    await expect(page.locator("#results .empty-state")).toBeVisible();
    await page.getByRole("button", { name: /^Rehydrate / }).click();

    // #156: the dialog offers the presets with the default checked.
    await expect(dialog(page)).toBeVisible();
    await expect(dialog(page).getByRole("radio", { name: /^7 days, until / })).toBeChecked();
    await expect(dialog(page).getByText(/^Downloads ~[\d.]+ [KMG]?B from the archive script\. The archive copy is kept\.$/)).toBeVisible();
    await dialog(page).getByRole("radio", { name: /^30 days, until / }).check();
    const started = page.waitForResponse((r) => r.url().endsWith("/api/rehydrate") && r.request().method() === "POST");
    const before = Date.now();
    await dialog(page).getByRole("button", { name: "Rehydrate", exact: true }).click();
    const res = await expectOK(await started, "POST /api/rehydrate");
    ids = (await res.json()).segments;
    expect(ids.length).toBeGreaterThan(0);
    await expect(dialog(page)).toBeHidden();

    // The archive script sleeps per segment, so the job is seen running.
    const bar = page.getByRole("progressbar", { name: /^Rehydrating / });
    await expect(bar).toBeVisible();
    await expect(banner(page).getByText(/^\d+ of [1-9]\d* segments$/)).toBeVisible();
    await expect(bar).toHaveAttribute("aria-valuemax", /^[1-9]\d*$/);

    const again = page.getByRole("button", { name: "Search again" });
    await expect(again).toBeVisible({ timeout: 45_000 });
    await expect(banner(page).getByRole("status")).toHaveText(/^Rehydrated .+\. Search again to include its events\.$/);

    // Every segment is kept for the chosen 30 days.
    const rehydrated = (await segmentsIn(request, "rehydrated")).filter((s) => ids.includes(s.id));
    expect(rehydrated).toHaveLength(ids.length);
    for (const s of rehydrated) {
      expect(s.persistent).toBe(false);
      const left = Date.parse(s.evict_after) - before;
      expect(left).toBeGreaterThan(30 * DAY - 60_000);
      expect(left).toBeLessThan(30 * DAY + 120_000);
    }

    await waitForSwap(page, "#results", () => again.click());
    await expect(banner(page)).toHaveCount(0);
    await expect(page.locator("#results .result-row").first()).toBeVisible();
  } finally {
    await evictWhenRehydrated(request, ids);
  }
});

test("a segment rehydrated from the Segments tab shows its limit, extends and evicts", async ({ page, request }) => {
  const rows = await archivedRows(page);
  const id = await rows.first().getAttribute("data-rh156-id");
  const row = page.locator(`#segment-${id}`);
  let rehydrating = false;
  try {
    const open = row.getByRole("button", { name: `Rehydrate ${id}` });
    await open.click();
    await expect(dialog(page)).toBeVisible();
    await expect(dialog(page).getByRole("group", { name: "Keep it for" })).toBeVisible();
    // Keyboard: focus starts on the checked default; move up to 1 day.
    await expect(dialog(page).getByRole("radio", { name: /^7 days/ })).toBeFocused();
    await page.keyboard.press("ArrowUp");
    await expect(dialog(page).getByRole("radio", { name: /^1 day, until / })).toBeChecked();
    await confirmSegmentRehydrate(page, id);
    rehydrating = true;
    await expect(dialog(page)).toBeHidden();

    // The job finishes and the whole row is replaced, not nested.
    await expect(row.locator(".rh156-limit")).toHaveText(/^until \w{3} \d+(, \d{4})?, \d\d:\d\d$/, { timeout: 30_000 });
    await expect(page.locator(`#segment-${id}`)).toHaveCount(1);
    await expect(page.locator("tr tr")).toHaveCount(0);
    const first = Date.parse(await row.locator(".rh156-limit time").getAttribute("datetime"));

    // Extend by the default 7 days: the limit moves by exactly 7 days.
    await row.getByRole("button", { name: `Extend ${id}` }).click();
    await expect(dialog(page).getByRole("group", { name: "Add" })).toBeVisible();
    await expect(dialog(page).getByRole("radio", { name: /^7 days, until / })).toBeChecked();
    await expect(dialog(page).getByRole("radio", { name: "Until removed" })).not.toBeChecked();
    await dialog(page).getByRole("button", { name: "Extend", exact: true }).click();
    await expect(dialog(page)).toBeHidden();
    await expect
      .poll(async () => Date.parse(await page.locator(`#segment-${id} .rh156-limit time`).getAttribute("datetime")))
      .toBe(first + 7 * DAY);

    // Evict puts it back in the archive.
    page.once("dialog", (d) => d.accept());
    await page.locator(`#segment-${id}`).getByRole("button", { name: "Evict" }).click();
    await expect(page.locator(`#segment-${id}`).getByRole("button", { name: `Rehydrate ${id}` })).toBeVisible();
    rehydrating = false;
  } finally {
    if (rehydrating) await evictWhenRehydrated(request, [id]);
  }
});

test("a segment kept until removed has no Extend", async ({ page, request }) => {
  const rows = await archivedRows(page);
  const id = await rows.nth(1).getAttribute("data-rh156-id");
  const row = page.locator(`#segment-${id}`);
  let rehydrating = false;
  try {
    await row.getByRole("button", { name: `Rehydrate ${id}` }).click();
    await dialog(page).getByRole("radio", { name: "Until removed" }).check();
    await confirmSegmentRehydrate(page, id);
    rehydrating = true;
    await expect(row.locator(".rh156-limit")).toHaveText("kept until removed", { timeout: 30_000 });
    await expect(row.getByRole("button", { name: `Extend ${id}` })).toHaveCount(0);
    await expect(row.getByRole("button", { name: "Evict" })).toBeVisible();
  } finally {
    if (rehydrating) await evictWhenRehydrated(request, [id]);
  }
});
