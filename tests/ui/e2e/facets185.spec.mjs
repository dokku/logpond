// A config facet that hides a UI facet of the same name (#185), against
// the logpond-facets185 service (tests/ui/facets185/): config defines
// "rid" on attributes.rid, and a UI facet "rid" on attributes.request_id
// was stored before it.
//
// Deleting the hidden facet can't be undone on this stack (the UI
// refuses a name config uses), so the badge and the delete are one test,
// and the file runs in order with no retries.
import { expect, test, waitForSwap } from "../fixtures.mjs";

const FACETS185_URL = process.env.FACETS185_URL;

test.skip(!FACETS185_URL, "needs the logpond-facets185 service (make ui-test)");
test.describe.configure({ mode: "serial", retries: 0 });

test("a hidden UI facet shows on its row and can be deleted", async ({ page }, testInfo) => {
  await page.goto(`${FACETS185_URL}/admin/facets`);
  const row = page.locator('#facet-table tbody tr[data-facet-name="rid"]');
  await expect(row).toHaveCount(1);
  await expect(row.locator("td").nth(1)).toHaveText("attributes.rid");
  await expect(row.locator(".fc185-name")).toHaveText("rid");
  const badge = row.locator(".fc155-badge");
  await expect(badge).toHaveText("config wins, UI facet hidden");
  await expect(badge).toHaveAttribute(
    "title",
    "A facet added on this tab also uses this name (attributes.request_id, cap 25). It is hidden while config defines rid.",
  );
  await row.screenshot({ path: testInfo.outputPath("facets185-badge-row.png") });
  await page.locator("#facets-pane").screenshot({ path: testInfo.outputPath("facets185-badge.png") });

  let confirm = "";
  page.once("dialog", (d) => {
    confirm = d.message();
    d.accept();
  });
  await waitForSwap(page, "#facet-table", () => row.getByRole("button", { name: "Delete UI facet" }).click());
  expect(confirm).toBe("Delete the hidden UI facet rid (attributes.request_id)? The config facet stays.");

  // The config facet stays, with nothing hidden.
  await expect(row).toHaveCount(1);
  await expect(row.locator("td").nth(1)).toHaveText("attributes.rid");
  await expect(row.locator(".fc155-badge")).toHaveCount(0);
  await expect(row.getByRole("button", { name: "Delete UI facet" })).toHaveCount(0);
  await expect(row.locator("[data-auth-error]")).toHaveCount(0);
});

// A custom facet's cap takes 1-1000 on the tab, like a built-in's. It
// runs here rather than on the main stack, where adding and deleting a
// facet races the facet set specs. The inputs' max is removed so the
// server refuses the value rather than the browser.
test("a custom facet cap over 1000 is refused in the modal and the row", async ({ page, request, consoleErrors }) => {
  const msg = "Cap must be a whole number from 1 to 1000.";
  await page.goto(`${FACETS185_URL}/admin/facets`);
  await page.getByRole("button", { name: "+ Add facet" }).click();
  const modal = page.getByRole("dialog", { name: "Add facet" });
  await modal.getByLabel("Name").fill("cap185");
  await modal.getByLabel("Field").fill("attributes.http.method");
  const capInput = modal.getByLabel("Cardinality cap");
  await capInput.evaluate((el) => el.removeAttribute("max"));
  await capInput.fill("5000");
  await modal.getByRole("button", { name: "Add" }).click();
  await expect(modal.getByRole("alert")).toHaveText(msg);
  await expect(modal).toBeVisible();

  // Cancel clears the error; a valid cap adds the facet.
  await modal.getByRole("button", { name: "Cancel" }).click();
  await page.getByRole("button", { name: "+ Add facet" }).click();
  await expect(modal.getByRole("alert")).toBeHidden();
  await capInput.fill("30");
  await waitForSwap(page, "#facet-table", () => modal.getByRole("button", { name: "Add" }).click());
  await expect(modal).toBeHidden();

  const row = page.locator('#facet-table tbody tr[data-facet-name="cap185"]');
  await row.getByRole("button", { name: "Edit" }).click();
  const input = row.getByRole("spinbutton", { name: "Cap for cap185" });
  await input.evaluate((el) => el.removeAttribute("max"));
  await input.fill("5000");
  await row.getByRole("button", { name: "Save" }).click();
  await expect(row.getByRole("alert")).toHaveText(msg);
  await expect(input).toBeVisible();

  await request.delete(`${FACETS185_URL}/api/facets/cap185`);
  for (let i = consoleErrors.length - 1; i >= 0; i--) {
    if (/status of 400 .*\/ui\/admin\/facets/.test(consoleErrors[i])) consoleErrors.splice(i, 1);
  }
});
