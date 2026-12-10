// The admin view. Only the facet test changes server state, and it
// cleans up after itself. Nothing here clicks the destructive Run now or
// Archive buttons.
import { expect, search, test, waitForSwap } from "../fixtures.mjs";

test("retention dry run reports a result", async ({ page }) => {
  await page.goto("/admin");
  await waitForSwap(page, "#retention-result", () => page.getByRole("button", { name: "Dry run" }).click());
  await expect(page.locator("#retention-result")).toContainText("Dry run");
  await expect(page.locator("#retention-result .inline-error")).toHaveCount(0);
});

test("the segment state filter shows only that state", async ({ page }) => {
  await page.goto("/admin/segments");
  await waitForSwap(page, "#segment-table", () =>
    page.locator("#segments-pane select[name='state']").selectOption("sealed"),
  );
  const states = await page.locator("#segment-table .state-badge").allTextContents();
  expect(states.length).toBeGreaterThan(0);
  expect(new Set(states.map((s) => s.trim()))).toEqual(new Set(["sealed"]));
});

test("adding and deleting a facet", async ({ page }, testInfo) => {
  const name = `pw_method_${Date.now()}_${testInfo.workerIndex}`;
  const label = `PW method ${Date.now()}`;

  await page.goto("/admin/facets");
  await page.getByRole("button", { name: "+ Add facet" }).click();
  const modal = page.getByRole("dialog", { name: "Add facet" });
  await modal.getByLabel("Name").fill(name);
  await modal.getByLabel("Field").fill("attributes.http.method");
  await modal.getByLabel("Display label").fill(label);
  await waitForSwap(page, "#facet-table", () => modal.getByRole("button", { name: "Add" }).click());
  await expect(modal).toBeHidden();
  const row = page.locator("#facet-table tbody tr", { has: page.locator("td", { hasText: new RegExp(`^${name}$`) }) });
  await expect(row).toHaveCount(1);

  // The new facet shows up in the Search view's sidebar.
  await search(page, "");
  await expect(page.locator("#facets .facet-label", { hasText: label })).toHaveCount(1);

  // Delete goes through hx-confirm's window.confirm.
  await page.goto("/admin/facets");
  page.once("dialog", (d) => d.accept());
  await waitForSwap(page, "#facet-table", () => row.getByRole("button", { name: "Del" }).click());
  await expect(row).toHaveCount(0);
});

// #124: each Admin tab is a link to its own page, which shows only that
// tab's sections and marks the tab as current.
const TABS = [
  { name: "Overview", path: "/admin", panes: ["#storage-pane", "#retention-pane", "#archive-pane"] },
  { name: "Segments", path: "/admin/segments", panes: ["#segments-pane"] },
  { name: "Facets", path: "/admin/facets", panes: ["#facets-pane"] },
  // #157: Alerts moved to /alerts; the Audit log tab shows with sign-in
  // off, and Users only with it on.
  { name: "Audit log", path: "/admin/audit", panes: ["#audit-pane"] },
];
const ALL_PANES = TABS.flatMap((t) => t.panes);

async function walkTabs(page) {
  await page.goto("/admin");
  const nav = page.getByRole("navigation", { name: "Admin sections" });
  for (const tab of [...TABS.slice(1), TABS[0]]) {
    const link = nav.getByRole("link", { name: new RegExp(`^${tab.name}`) });
    await link.click();
    await expect(page).toHaveURL(new RegExp(`${tab.path.replace(/\//g, "\\/")}$`));
    await expect(link).toHaveAttribute("aria-current", "page");
    await expect(nav.locator("[aria-current]")).toHaveCount(1);
    for (const pane of ALL_PANES) {
      await expect(page.locator(pane)).toHaveCount(tab.panes.includes(pane) ? 1 : 0);
    }
  }
}

test("the Admin tabs each open their own page", async ({ page }) => {
  await walkTabs(page);
});

test.describe("without JavaScript", () => {
  test.use({ javaScriptEnabled: false });

  test("the Admin tabs still work", async ({ page }) => {
    await walkTabs(page);
  });
});
