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

// #158: tests/ui/demo.yaml sets all three retention values, so every
// row is read-only here; tests/ui/e2e/retention158.spec.mjs edits them.
test("retention values set in config can't be edited", async ({ page }) => {
  await page.goto("/admin");
  const rows = page.locator("#retention-policy tr[data-r158-row]");
  await expect(rows).toHaveCount(3);
  await expect(rows.filter({ hasText: "set in config file" })).toHaveCount(3);
  await expect(page.locator("#retention-policy").getByRole("button", { name: /^Edit/ })).toHaveCount(0);
  await expect(rows.nth(0)).toContainText("7d");
  await expect(rows.nth(1)).toContainText("5GB");
  await expect(rows.nth(2)).toContainText("no");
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

// #155: built-in facet caps, edited in the row (design Caps A). The
// stack's config sets level's cap to 10 (LOGPOND_FACETS_BUILTIN_LEVEL_CAP
// in docker-compose.yml); host's cap comes from its default.
test.describe("built-in facet caps", () => {
  test.describe.configure({ mode: "serial" });

  const capRow = (page, name) => page.locator(`#facet-table tbody tr[data-facet-name="${name}"]`);
  const builtin = async (request, name) => {
    const body = await (await request.get("/api/facets")).json();
    return body.facets.find((f) => f.name === name);
  };

  test.afterEach(async ({ request }) => {
    for (const name of ["host", "level"]) {
      await request.patch(`/api/facets/${name}`, { data: { cardinality_cap: 0 } });
    }
  });

  test("an untouched save stores nothing", async ({ page, request }) => {
    await page.goto("/admin/facets");
    const row = capRow(page, "level");
    await row.getByRole("button", { name: "Edit cap for level" }).click();
    const input = row.getByRole("spinbutton", { name: "Cap for level" });
    await expect(input).toBeFocused();
    await expect(input).toHaveValue("");
    await expect(input).toHaveAttribute("placeholder", "config 10");
    await expect(row.locator(".fc155-hint")).toHaveText("Config sets 10 and wins. Your value applies once that's removed.");
    await waitForSwap(page, "#facet-table", () => row.getByRole("button", { name: "Save" }).click());
    await expect(row.locator(".fc155-badge")).toHaveCount(0);
    await expect(row.getByRole("button", { name: "Edit cap for level" })).toBeFocused();
    expect((await builtin(request, "level")).ui_cardinality_cap).toBeUndefined();
  });

  test("sets, overrides and clears caps", async ({ page, request }) => {
    await page.goto("/admin/facets");
    const host = capRow(page, "host");
    await host.getByRole("button", { name: "Edit cap for host" }).click();
    await expect(host.getByRole("spinbutton", { name: "Cap for host" })).toHaveAttribute("placeholder", "default 50");
    await host.getByRole("spinbutton", { name: "Cap for host" }).fill("7");
    await waitForSwap(page, "#facet-table", () => host.getByRole("button", { name: "Save" }).click());
    await expect(host.locator(".fc155-cap-value")).toHaveText("7");
    expect((await builtin(request, "host")).cap_source).toBe("ui");

    // Config sets level's cap: the UI value is saved and ignored.
    const level = capRow(page, "level");
    await level.getByRole("button", { name: "Edit cap for level" }).click();
    await level.getByRole("spinbutton", { name: "Cap for level" }).fill("25");
    await waitForSwap(page, "#facet-table", () => level.getByRole("button", { name: "Save" }).click());
    await expect(level.locator(".fc155-cap-value")).toHaveText("10");
    await expect(level.locator(".fc155-badge")).toHaveText("config wins, UI 25 ignored");

    // The editor starts at the stored value; emptying it removes it.
    await level.getByRole("button", { name: "Edit cap for level" }).click();
    const input = level.getByRole("spinbutton", { name: "Cap for level" });
    await expect(input).toHaveValue("25");
    await input.fill("");
    await waitForSwap(page, "#facet-table", () => level.getByRole("button", { name: "Save" }).click());
    await expect(level.locator(".fc155-badge")).toHaveCount(0);
    expect((await builtin(request, "level")).ui_cardinality_cap).toBeUndefined();
  });

  // The refused saves answer 400, which the browser logs as a console error.
  const dropRefused = (errors) => {
    for (let i = errors.length - 1; i >= 0; i--) {
      if (/status of 400 .*\/ui\/admin\/facets\//.test(errors[i])) errors.splice(i, 1);
    }
  };

  test("a refused value keeps the editor open; Escape cancels", async ({ page, consoleErrors }) => {
    await page.goto("/admin/facets");
    const host = capRow(page, "host");
    await host.getByRole("button", { name: "Edit cap for host" }).click();
    const input = host.getByRole("spinbutton", { name: "Cap for host" });
    // Let the server refuse it rather than the browser.
    await input.evaluate((el) => el.removeAttribute("min"));
    await input.fill("0");
    await host.getByRole("button", { name: "Save" }).click();
    await expect(host.getByRole("alert")).toHaveText("Cap must be a whole number from 1 to 1000, or empty to remove it.");
    await expect(input).toBeVisible();
    await input.press("Escape");
    await expect(input).toHaveCount(0);
    await expect(host.locator("[data-auth-error]")).toBeHidden();
    await expect(host.getByRole("button", { name: "Edit cap for host" })).toBeFocused();
    dropRefused(consoleErrors);
  });

  test("the conflict badge and an error fit at 390px", async ({ page, request, consoleErrors }) => {
    await request.patch("/api/facets/level", { data: { cardinality_cap: 25 } });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto("/admin/facets");
    const level = capRow(page, "level");
    await expect(level.locator(".fc155-badge")).toBeVisible();
    await level.getByRole("button", { name: "Edit cap for level" }).click();
    const input = level.getByRole("spinbutton", { name: "Cap for level" });
    await input.evaluate((el) => el.removeAttribute("max"));
    await input.fill("5000");
    await level.getByRole("button", { name: "Save" }).click();
    await expect(level.getByRole("alert")).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    dropRefused(consoleErrors);
  });
});
