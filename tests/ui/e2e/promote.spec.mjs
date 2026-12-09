// #154: promoted attributes from the UI. The Promoted fields card on
// Admin, Facets, its dialog with the type suggestion, and the facet
// header menu on Search (Promote, Copy field name, Edit facet in Admin).
// The stack is shared, so the tests run in order and afterAll removes
// every UI promotion this spec made, even after a failure.
import { expect, search, test, waitForSwap } from "../fixtures.mjs";

const API = "/api/admin/promoted-attributes";
test.describe.configure({ mode: "serial" });

test.afterAll(async ({ request }) => {
  const res = await request.get(API);
  if (!res.ok()) return;
  for (const e of (await res.json()).promoted_attributes) {
    if (e.source === "ui") await request.delete(`${API}/${encodeURIComponent(e.field)}`);
  }
});

const card = (page) => page.locator("#promoted-pane");
const dialog = (page) => page.locator("#promoted-pane [role='dialog']");

test("the card lists config promotions and promotes a field with the suggested type", async ({ page }) => {
  await page.goto("/admin/facets");
  await expect(card(page).locator("h2")).toContainText("1 of 32");
  const configRow = card(page).locator("tr[data-promoted-field='attributes.http.status_code']");
  await expect(configRow).toContainText("config");
  await expect(configRow.getByRole("button", { name: /Edit/ })).toHaveCount(0);

  const add = card(page).getByRole("button", { name: "+ Promote field" });
  await add.click();
  await expect(dialog(page)).toBeVisible();
  await dialog(page).getByRole("textbox").fill("attributes.duration_ms");
  // Every sampled duration is a number: number is suggested and picked.
  await expect(dialog(page).locator(".pf154-badge-ok:visible")).toBeVisible();
  await expect(dialog(page).getByRole("radio", { name: /number/ })).toBeChecked();
  await expect(dialog(page)).toContainText(/All [\d,]+ sampled values fit/);
  await expect(dialog(page)).toContainText(/wouldn't fit/);

  // Escape closes it and focus returns to the button.
  await page.keyboard.press("Escape");
  await expect(dialog(page)).toBeHidden();
  await expect(add).toBeFocused();

  await add.click();
  await dialog(page).getByRole("textbox").fill("attributes.duration_ms");
  await expect(dialog(page).getByRole("radio", { name: /number/ })).toBeChecked();
  await dialog(page).getByRole("radio", { name: /string/ }).check();
  await dialog(page).getByRole("button", { name: "Promote" }).click();
  await expect(dialog(page)).toBeHidden();
  const row = card(page).locator("tr[data-promoted-field='attributes.duration_ms']");
  await expect(row).toContainText("UI");
  await expect(row).toContainText("string");
  await expect(card(page).locator("h2")).toContainText("2 of 32");

  // Edit the type, then remove it.
  await row.getByRole("button", { name: "Edit attributes.duration_ms" }).click();
  await expect(dialog(page).getByRole("heading")).toHaveText("Edit promoted field");
  await dialog(page).getByRole("radio", { name: /number/ }).check();
  await dialog(page).getByRole("button", { name: "Save" }).click();
  await expect(row).toContainText("number");
  await row.getByRole("button", { name: "Edit attributes.duration_ms" }).click();
  page.once("dialog", (d) => d.accept());
  await dialog(page).getByRole("button", { name: "Remove" }).click();
  await expect(row).toHaveCount(0);
});

test("the facet menu promotes a field, copies its name and links to Admin", async ({ page }) => {
  await search(page, "");
  const endpoint = page.locator("#facets .facet[data-facet='endpoint']");
  const button = endpoint.getByRole("button", { name: "Endpoint facet options" });

  // Built-in facets and the promoted Status code facet have no Promote.
  await page.locator("#facets .facet[data-facet='level']").getByRole("button", { name: /facet options/ }).click();
  await expect(page.getByRole("menuitem", { name: "Copy field name" }).first()).toBeVisible();
  await expect(page.locator("#facets .facet[data-facet='level']").getByRole("menuitem", { name: "Promote this field" })).toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(page.locator("#facets .facet[data-facet='status_code']").getByRole("menuitem", { name: "Promote this field" })).toHaveCount(0);

  // Copy field name announces the search-bar spelling.
  await button.click();
  await endpoint.getByRole("menuitem", { name: "Copy field name" }).click();
  await expect(page.locator("#pf154-status")).toHaveText("Copied @http.endpoint");
  await expect(button).toBeFocused();

  // Keyboard: open with ArrowDown, the first item is Promote.
  await page.keyboard.press("ArrowDown");
  const promoteItem = endpoint.getByRole("menuitem", { name: "Promote this field" });
  await expect(promoteItem).toBeFocused();
  await page.keyboard.press("End");
  await expect(endpoint.getByRole("menuitem", { name: "Edit facet in Admin" })).toBeFocused();
  await page.keyboard.press("Home");
  await page.keyboard.press("Enter");

  const dlg = page.locator(".pf154-overlay [role='dialog']");
  await expect(dlg).toBeVisible();
  await expect(dlg.getByRole("textbox")).toHaveValue("attributes.http.endpoint");
  await expect(dlg.getByRole("textbox")).toHaveJSProperty("readOnly", true);
  await expect(dlg.getByRole("radio", { name: /string/ })).toBeChecked();
  await dlg.getByRole("button", { name: "Promote" }).click();
  await expect(dlg).toBeHidden();
  await expect(page.locator("#pf154-status")).toContainText("attributes.http.endpoint promoted as string");
  await expect(button).toBeFocused();

  // After a new search the item is gone.
  await waitForSwap(page, "#results", () => page.getByRole("button", { name: "Search", exact: true }).click());
  await page.locator("#facets .facet[data-facet='endpoint']").getByRole("button", { name: "Endpoint facet options" }).click();
  await expect(page.locator("#facets .facet[data-facet='endpoint']").getByRole("menuitem", { name: "Promote this field" })).toHaveCount(0);

  // Edit facet in Admin opens the Facets tab with the row focused.
  await page.locator("#facets .facet[data-facet='endpoint']").getByRole("menuitem", { name: "Edit facet in Admin" }).click();
  await expect(page).toHaveURL(/\/admin\/facets\?facet=endpoint$/);
  await expect(page.locator("#facet-table tr.pf154-highlight")).toContainText("endpoint");
});

// Last in the block: the list is full only for this one test.
test("the button is disabled with its reason at 32 fields", async ({ page, request }) => {
  const list = await (await request.get(API)).json();
  const made = [];
  for (let i = list.used; i < 32; i++) {
    const field = `attributes.pw154_${i}`;
    const res = await request.post(API, { data: { field, type: "string" } });
    expect(res.status()).toBe(201);
    made.push(field);
  }
  try {
    await page.goto("/admin/facets");
    await expect(card(page).locator("h2")).toContainText("32 of 32");
    await expect(card(page).getByRole("button", { name: "+ Promote field" })).toBeDisabled();
    await expect(card(page).locator("#pf154-limit")).toHaveText("All 32 in use. Remove one to promote another.");
    const over = await request.post(API, { data: { field: "attributes.pw154_over", type: "string" } });
    expect(over.status()).toBe(409);
    expect((await over.json()).error.code).toBe("promoted_attribute_limit");
  } finally {
    for (const field of made) await request.delete(`${API}/${encodeURIComponent(field)}`);
  }
});
