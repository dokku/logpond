// #79: saved facet sets. The picker button with the active set's name
// under the Facets caption (#122) opens a to tick facets on or off, reorder them (drag, or the move
// buttons), mark which start expanded and save the layout as a named
// set. Sets live in the catalog; the active one is remembered per
// browser. The stack is shared by every spec and worker, so each test
// uses its own names and removes what it created.
import { expect, search, test } from "../fixtures.mjs";

const createdSets = [];
const createdFacets = [];

function uniqueName(label) {
  return `${label} ${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
}

async function apiSets(request) {
  const res = await request.get("/api/facet-sets");
  expect(res.ok()).toBe(true);
  return (await res.json()).facet_sets;
}

async function apiCreateSet(request, name, facets) {
  const res = await request.post("/api/facet-sets", { data: { name, facets } });
  expect(res.status()).toBe(201);
  const set = await res.json();
  createdSets.push(set.id);
  return set;
}

// The header's set picker; its name is "Facet set: <name>, customize".
const customize = (page) => page.getByRole("button", { name: /^Facet set: .*, customize$/ });
const panel = (page) => page.getByRole("region", { name: "Customize facets" });
const picker = (page) => panel(page).getByRole("combobox", { name: "Facet set" });
const nameInput = (page) => panel(page).getByRole("textbox", { name: "Set name" });
const row = (page, label) => panel(page).locator(".fs79-row").filter({ has: page.getByRole("checkbox", { name: label, exact: true }) });
const saveSet = (page) => panel(page).getByRole("button", { name: "Save set", exact: true });
const activeLabel = (page) => page.locator(".fs79-active");

// The demo's facets. Other specs may add a custom facet for a moment
// (admin.spec.mjs adds and deletes one); the order checks leave those
// out, and so do the saves (onlyKnown): a set that names one is refused
// with a 400 if that spec deletes it before Save (#261).
const KNOWN = new Set(["service", "level", "host", "source", "endpoint", "status_code"]);

// Unticks every panel row that isn't a demo facet, so the set saved
// next names only facets that nothing deletes. Rows are found by facet
// name, since another spec's display label isn't known here. Facets in
// `keep` stay as they are.
async function onlyKnown(page, keep = []) {
  const names = await panel(page).locator(".fs79-row").evaluateAll((rows) => rows.map((r) => r.dataset.facetRow));
  for (const name of names.filter((n) => !KNOWN.has(n) && !keep.includes(n))) {
    await panel(page).locator(`[data-facet-row="${name}"] input[type=checkbox]`).uncheck();
  }
}

// The facets the sidebar shows, in order.
async function sidebarOrder(page) {
  const names = await page.locator("#facets").evaluate((el) =>
    [...el.children].filter((s) => s.dataset.facet && !s.hidden).map((s) => s.dataset.facet),
  );
  return names.filter((n) => KNOWN.has(n));
}

async function rowOrder(page) {
  const names = await panel(page).locator(".fs79-row").evaluateAll((rows) => rows.map((r) => r.dataset.facetRow));
  return names.filter((n) => KNOWN.has(n));
}

async function openPanel(page) {
  await customize(page).click();
  await expect(panel(page)).toBeVisible();
  await expect(picker(page)).toBeFocused();
  await expect(row(page, "Service")).toBeVisible();
}

test.afterEach(async ({ request }) => {
  while (createdSets.length) await request.delete(`/api/facet-sets/${createdSets.pop()}`);
  while (createdFacets.length) await request.delete(`/api/facets/${createdFacets.pop()}`);
});

for (const theme of ["light", "dark"]) {
  test.describe(`${theme} theme`, () => {
    test.use({ theme });

    test("creates a set with the keyboard and keeps it across a reload", async ({ page, request }) => {
      const name = uniqueName("Incidents");
      await search(page, "");
      await expect(activeLabel(page)).toHaveText("All facets");
      await expect(customize(page)).toHaveAccessibleName("Facet set: All facets, customize");
      await expect(customize(page)).toHaveAttribute("aria-controls", "fs79-panel");
      await expect(customize(page)).toHaveAttribute("aria-expanded", "false");
      expect((await sidebarOrder(page)).slice(0, 4)).toEqual(["service", "level", "host", "source"]);

      await openPanel(page);
      await onlyKnown(page);
      await expect(customize(page)).toHaveAttribute("aria-expanded", "true");
      await expect(page.locator("#facets")).toBeHidden();
      await row(page, "Host").getByRole("checkbox", { name: "Host" }).uncheck();
      await row(page, "Source").getByRole("checkbox", { name: "Source" }).uncheck();
      // Move Level above Service without a mouse.
      const up = panel(page).getByRole("button", { name: "Move Level up" });
      await up.focus();
      await page.keyboard.press("Enter");
      expect((await rowOrder(page)).slice(0, 2)).toEqual(["level", "service"]);
      await expect(panel(page).getByRole("button", { name: "Move Level down" })).toBeFocused();
      // Service starts collapsed.
      const expand = panel(page).getByRole("button", { name: "Expand Service by default" });
      await expect(expand).toHaveAttribute("aria-pressed", "true");
      await expand.click();
      await expect(expand).toHaveAttribute("aria-pressed", "false");
      await nameInput(page).fill(name);
      await saveSet(page).click();

      await expect(panel(page)).toBeHidden();
      await expect(customize(page)).toBeFocused();
      await expect(customize(page)).toHaveAttribute("aria-expanded", "false");
      await expect(activeLabel(page)).toHaveText(name);
      await expect(customize(page)).toHaveAccessibleName(`Facet set: ${name}, customize`);
      expect(await sidebarOrder(page)).toEqual(["level", "service", "endpoint", "status_code"]);
      await expect(page.locator("#facets [data-facet=host]")).toBeHidden();
      await expect(page.locator("#facets [data-facet=service] .facet-values")).toBeHidden();
      await expect(page.locator("#facets [data-facet=level] .facet-values")).toBeVisible();

      const saved = (await apiSets(request)).find((s) => s.name === name);
      expect(saved).toBeTruthy();
      createdSets.push(saved.id);
      expect(saved.facets.filter((f) => KNOWN.has(f.name))).toEqual([
        { name: "level", expanded: true },
        { name: "service", expanded: false },
        { name: "endpoint", expanded: true },
        { name: "status_code", expanded: true },
      ]);

      // A new page load in this browser keeps the set.
      await search(page, "level:error");
      await expect(activeLabel(page)).toHaveText(name);
      expect(await sidebarOrder(page)).toEqual(["level", "service", "endpoint", "status_code"]);
      await expect(page.locator("#facets [data-facet=service] .facet-values")).toBeHidden();
    });

    test("reorders by dragging", async ({ page }) => {
      await search(page, "");
      await openPanel(page);
      await row(page, "Endpoint").dragTo(row(page, "Service"));
      expect((await rowOrder(page)).slice(0, 2)).toEqual(["endpoint", "service"]);
      // Cancel leaves the sidebar as it was and saves nothing.
      await panel(page).getByRole("button", { name: "Cancel", exact: true }).click();
      await expect(panel(page)).toBeHidden();
      expect((await sidebarOrder(page)).slice(0, 2)).toEqual(["service", "level"]);

      await openPanel(page);
      await onlyKnown(page);
      expect((await rowOrder(page)).slice(0, 2)).toEqual(["service", "level"]);
      await row(page, "Status code").dragTo(row(page, "Service"));
      const name = uniqueName("Dragged");
      await nameInput(page).fill(name);
      await saveSet(page).click();
      await expect(activeLabel(page)).toHaveText(name);
      expect((await sidebarOrder(page)).slice(0, 2)).toEqual(["status_code", "service"]);
      createdSets.push((await page.evaluate(() => JSON.parse(localStorage.getItem("logpond.facetSet")))).id);
    });

    test("switches, renames and deletes sets from the panel", async ({ page, request }) => {
      const name = uniqueName("HTTP");
      const set = await apiCreateSet(request, name, [
        { name: "status_code", expanded: true },
        { name: "endpoint", expanded: false },
      ]);
      await search(page, "");
      await openPanel(page);
      await picker(page).selectOption(set.id);
      await expect(nameInput(page)).toHaveValue(name);
      await expect(activeLabel(page)).toHaveText(name);
      await page.keyboard.press("Escape");
      await expect(panel(page)).toBeHidden();
      await expect(customize(page)).toBeFocused();
      expect(await sidebarOrder(page)).toEqual(["status_code", "endpoint"]);
      await expect(page.locator("#facets [data-facet=endpoint] .facet-values")).toBeHidden();

      // Rename.
      const renamed = uniqueName("Web");
      await openPanel(page);
      await expect(picker(page)).toHaveValue(set.id);
      await nameInput(page).fill(renamed);
      await saveSet(page).click();
      await expect(activeLabel(page)).toHaveText(renamed);
      const after = (await apiSets(request)).find((s) => s.id === set.id);
      expect(after.name).toBe(renamed);
      expect(after.facets.map((f) => f.name)).toEqual(["status_code", "endpoint"]);

      // Delete: the sidebar goes back to every facet.
      await openPanel(page);
      await panel(page).getByRole("button", { name: "Delete set" }).click();
      await expect(picker(page)).toHaveValue("");
      await expect(activeLabel(page)).toHaveText("All facets");
      expect((await apiSets(request)).some((s) => s.id === set.id)).toBe(false);
      await page.keyboard.press("Escape");
      expect((await sidebarOrder(page)).slice(0, 4)).toEqual(["service", "level", "host", "source"]);

      await search(page, "");
      await expect(activeLabel(page)).toHaveText("All facets");
    });
  });
}

test("skips a custom facet deleted after the set was saved", async ({ page, request }) => {
  const facet = `fs79_${Date.now().toString(36)}`;
  const res = await request.post("/api/facets", { data: { name: facet, field: "attributes.http.method", display_label: "Method" } });
  expect(res.status()).toBe(201);
  createdFacets.push(facet);
  const name = uniqueName("Stale");
  const set = await apiCreateSet(request, name, [
    { name: facet, expanded: true },
    { name: "level", expanded: true },
  ]);
  expect((await request.delete(`/api/facets/${facet}`)).status()).toBe(204);
  createdFacets.pop();

  await search(page, "");
  await openPanel(page);
  await picker(page).selectOption(set.id);
  await expect(panel(page).locator(".fs79-note")).toContainText(facet);
  await expect(panel(page).locator(`[data-facet-row="${facet}"]`)).toHaveCount(0);
  await page.keyboard.press("Escape");
  expect(await sidebarOrder(page)).toEqual(["level"]);
});

// #265: a ticked facet deleted while the panel is open makes Save fail
// once; the panel then drops its row and shows the note, and the next
// Save saves the rest.
test("drops a facet deleted while the panel is open", async ({ page, request, consoleErrors }) => {
  const facet = `fs265_${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
  const res = await request.post("/api/facets", { data: { name: facet, field: "attributes.http.method", display_label: "Method" } });
  expect(res.status()).toBe(201);
  createdFacets.push(facet);

  await search(page, "");
  await openPanel(page);
  const facetRow = panel(page).locator(`[data-facet-row="${facet}"]`);
  await expect(facetRow.getByRole("checkbox")).toBeChecked();
  await onlyKnown(page, [facet]);
  const name = uniqueName("Deleted");
  await nameInput(page).fill(name);

  expect((await request.delete(`/api/facets/${facet}`)).status()).toBe(204);
  createdFacets.pop();
  await saveSet(page).click();
  await expect(facetRow).toHaveCount(0);
  await expect(panel(page)).toBeVisible();
  await expect(panel(page).locator(".fs79-note")).toContainText(facet);
  await expect(panel(page).locator("#fs79-error")).toBeHidden();

  await saveSet(page).click();
  await expect(panel(page)).toBeHidden();
  await expect(activeLabel(page)).toHaveText(name);
  const saved = (await apiSets(request)).find((s) => s.name === name);
  expect(saved).toBeTruthy();
  createdSets.push(saved.id);
  expect(saved.facets.some((f) => f.name === facet)).toBe(false);
  expect(saved.facets.map((f) => f.name)).toContain("service");

  // The one refused save is expected; Chromium logs it as a console
  // error. A second 400 would still fail the test.
  const refused = consoleErrors.filter((e) => /status of 400 .*\/api\/facet-sets/.test(e));
  expect(refused).toHaveLength(1);
  consoleErrors.splice(consoleErrors.indexOf(refused[0]), 1);
});

// #122: a long set name is shown in full, wrapping inside the sidebar
// rather than cut short, and the picker opens the panel.
test("shows a long set name in full", async ({ page, request }) => {
  const name = uniqueName("Payments on-call triage for the checkout and billing services");
  await apiCreateSet(request, name, [{ name: "service", expanded: true }]);
  await search(page, "");
  await openPanel(page);
  await picker(page).selectOption({ label: name });
  await page.keyboard.press("Escape");
  await expect(customize(page)).toBeFocused();
  await expect(activeLabel(page)).toHaveText(name);
  const fit = await customize(page).evaluate((el) => {
    const label = el.querySelector(".fs79-active");
    const sidebar = el.closest(".sidebar").getBoundingClientRect();
    const box = el.getBoundingClientRect();
    return {
      clipped: label.scrollWidth > label.clientWidth,
      inside: box.left >= sidebar.left && box.right <= sidebar.right,
      wraps: box.height > 40,
    };
  });
  expect(fit).toEqual({ clipped: false, inside: true, wraps: true });
});
