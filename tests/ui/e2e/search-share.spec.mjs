// Shareable search URLs and the search to live tail handoff (#43): each
// search lands in the address bar, a reload or a pasted link runs the
// same search, back/forward steps through searches, and the More menu
// copies the link or opens the live tail with the query.
import { expect, search, test, waitForSwap } from "../fixtures.mjs";

const qInput = (page) => page.locator("form input[name='q']");
const preset = (page) => page.locator("select[name='time_preset']");
const moreButton = (page) => page.getByRole("button", { name: "More", exact: true });
const menuItem = (page, name) => page.getByRole("menuitem", { name });

// Runs another search from the current page, without navigating first.
async function searchHere(page, query) {
  await qInput(page).fill(query);
  await qInput(page).press("Escape");
  await waitForSwap(page, "#results", () => page.getByRole("button", { name: "Search", exact: true }).click());
}

async function expectOnlyLevel(page, label) {
  const levels = page.locator("#results .result-row .row-toggle .level-chip");
  await expect(levels.first()).toBeVisible();
  expect(new Set((await levels.allTextContents()).map((s) => s.trim()))).toEqual(new Set([label]));
}

test("a search lands in the URL and survives a reload", async ({ page }) => {
  await search(page, "level:error", "24h");
  await expect(page).toHaveURL(/\/\?q=level%3Aerror&range=24h&sort=desc$/);

  await page.reload();
  await expect(qInput(page)).toHaveValue("level:error");
  await expect(preset(page)).toHaveValue("24h");
  await expectOnlyLevel(page, "ERROR");
});

test("a pasted link runs its search on load without adding history", async ({ page }) => {
  await page.goto("/");
  await page.goto("/?q=level%3Awarn&range=6h");
  await expect(qInput(page)).toHaveValue("level:warn");
  await expect(preset(page)).toHaveValue("6h");
  await expectOnlyLevel(page, "WARN");
  // The URL is rewritten to its canonical form in place.
  await expect(page).toHaveURL(/\/\?q=level%3Awarn&range=6h&sort=desc$/);
  // Back skips straight past the search instead of landing on it again.
  await page.goBack();
  await expect(page).toHaveURL(/\/$/);
});

test("a custom range and an oldest-first sort come back from the URL", async ({ page }) => {
  const to = new Date();
  const from = new Date(to.getTime() - 24 * 3600 * 1000);
  const local = (d) => d.toISOString().slice(0, 16);
  await page.goto(`/?q=level%3Aerror&range=custom&from=${local(from)}&to=${local(to)}&sort=asc`);
  await expect(preset(page)).toHaveValue("custom");
  await expect(page.locator("input[name='from']")).toBeVisible();
  await expect(page.locator("input[name='from']")).toHaveValue(local(from));
  await expect(page.locator("input[name='to']")).toHaveValue(local(to));
  await expectOnlyLevel(page, "ERROR");
  const times = await page.locator("#results .result-row time[data-ts]").evaluateAll((els) =>
    els.map((el) => el.getAttribute("data-ts")),
  );
  expect(times.length).toBeGreaterThan(1);
  expect([...times].sort()).toEqual(times);
});

test("back and forward step through searches", async ({ page }) => {
  await search(page, "level:error", "24h");
  await searchHere(page, "level:warn");
  await expect(page).toHaveURL(/q=level%3Awarn/);

  await page.goBack();
  await expect(page).toHaveURL(/q=level%3Aerror/);
  await expect(qInput(page)).toHaveValue("level:error");
  await expectOnlyLevel(page, "ERROR");

  await page.goForward();
  await expect(page).toHaveURL(/q=level%3Awarn/);
  await expect(qInput(page)).toHaveValue("level:warn");
  await expectOnlyLevel(page, "WARN");

  // Each step reloads the page from its URL; let it settle before the next.
  await page.goBack();
  await expectOnlyLevel(page, "ERROR");
  await page.goBack();
  await expect(page).toHaveURL(/\/$/);
  await expect(qInput(page)).toHaveValue("");
  await expect(page.locator("#results .placeholder")).toBeVisible();
});

test("the More menu works from the keyboard and copies the link", async ({ page }) => {
  await search(page, "level:error", "24h");
  await moreButton(page).focus();
  await page.keyboard.press("ArrowDown");
  await expect(moreButton(page)).toHaveAttribute("aria-expanded", "true");
  await expect(menuItem(page, "Copy link to this search")).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await expect(menuItem(page, "Tail this query")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("menu")).toBeHidden();
  await expect(moreButton(page)).toBeFocused();
  await expect(moreButton(page)).toHaveAttribute("aria-expanded", "false");

  await moreButton(page).click();
  await menuItem(page, "Copy link to this search").click();
  await expect(page.getByRole("status").filter({ hasText: "Link copied" })).toBeVisible();
  await expect(page.getByRole("menu")).toBeHidden();
});

test("Tail this query opens the live tail with the query, streaming", async ({ page }) => {
  await search(page, "service:(api OR web)", "1h");
  await moreButton(page).click();
  await menuItem(page, "Tail this query").click();
  await expect(page).toHaveURL(/\/tail\?q=service%3A\(api%20OR%20web\)$/);
  await expect(page.locator("input[name='q']")).toHaveValue("service:(api OR web)");
  await expect(page.locator(".status-line")).toContainText("live");
  await expect
    .poll(() => page.locator("#tail-events .tail-row").count(), { timeout: 45_000 })
    .toBeGreaterThan(0);
  for (const s of await page.locator("#tail-events .tail-row .svc").allTextContents()) {
    expect(["api", "web"]).toContain(s.trim());
  }
});
