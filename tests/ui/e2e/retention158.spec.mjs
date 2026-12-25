// #158: the Retention policy section on the Admin Overview tab, against
// the logpond-retention158 service (tests/ui/retention158/), with
// sign-in off and a script archive backend. Config sets none of the
// three values; LOGPOND_RETENTION_MAX_SIZE overrides a stored max_size.
// The seeded segments were sealed two hours ago, and those older than
// three days are archived with their local copy kept.
//
// One story in order, with no retries: each test starts from what the
// one before saved. evaluation_interval is 24h and nothing here clicks
// Run now, so the counts hold still.
import { expect, test, waitForSwap } from "../fixtures.mjs";

const RETENTION158_URL = (process.env.RETENTION158_URL || "").replace(/\/$/, "");

test.describe("retention policy", () => {
  test.skip(!RETENTION158_URL, "needs the logpond-retention158 service (make ui-test)");
  test.describe.configure({ mode: "serial", retries: 0 });
  test.use({ baseURL: RETENTION158_URL });

  const section = (page) => page.locator("#retention-policy");
  const row = (page, field) => page.locator(`#retention-policy tr[data-r158-row="${field}"]`);
  const swap = (page, action) => waitForSwap(page, "#retention-policy", action);
  const tile = (page, label) => page.locator(".r158-tile", { hasText: label }).locator(".r158-n");

  async function review(page, field, fill) {
    await row(page, field).getByRole("button", { name: /^Edit/ }).click();
    await fill(row(page, field));
    await swap(page, () => row(page, field).getByRole("button", { name: "Review" }).click());
    await expect(page.getByRole("heading", { name: /What changes at the next pass/ })).toBeFocused();
  }

  test("an env var wins over a stored value, which can be removed", async ({ page }) => {
    await page.goto("/admin");
    const size = row(page, "max_size");
    await expect(size).toContainText("20GB");
    await expect(size).toContainText("set in env var");
    await expect(size).toContainText("env var wins, UI 35GB ignored");
    await expect(size).toContainText("LOGPOND_RETENTION_MAX_SIZE");
    await expect(size.getByRole("button", { name: /^Edit/ })).toHaveCount(0);
    await expect(row(page, "max_age")).toContainText("No limit");
    await expect(row(page, "max_age")).toContainText("default");
    await expect(row(page, "archive_before_delete")).toContainText("yes");
    await expect(section(page)).toContainText("Checked every 24h");

    await swap(page, () => size.getByRole("button", { name: /^Remove UI value/ }).click());
    await expect(section(page).locator("[data-r158-message]")).toContainText("Policy saved.");
    await expect(row(page, "max_size")).not.toContainText("ignored");
    await expect(row(page, "max_size").getByRole("button")).toHaveCount(0);
    await expect(section(page)).toContainText("Changed by anonymous");
  });

  test("a value under the floor can't be reviewed", async ({ page }) => {
    await page.goto("/admin");
    const age = row(page, "max_age");
    await age.getByRole("button", { name: /^Edit/ }).click();
    // The other rows wait while one is open.
    await expect(row(page, "archive_before_delete").getByRole("button", { name: /^Edit/ })).toBeDisabled();
    const number = age.getByRole("spinbutton", { name: "Max age" });
    await expect(number).toBeDisabled();
    await age.getByLabel("No limit").uncheck();
    await number.fill("0");
    await age.getByLabel("Max age unit").selectOption("h");
    await expect(age.getByRole("alert")).toHaveText(
      "Max age must be at least 1 hour. To keep data until the disk size limit, choose No limit.",
    );
    await expect(age.getByRole("button", { name: "Review" })).toBeDisabled();
    await number.press("Escape");
    await expect(age.getByRole("button", { name: /^Edit/ })).toBeFocused();
    await expect(number).toBeHidden();
    // Cancel put the row back as the page rendered it.
    await age.getByRole("button", { name: /^Edit/ }).click();
    await expect(age.getByLabel("No limit")).toBeChecked();
    await expect(age.getByLabel("Max age unit")).toHaveValue("d");
    await page.keyboard.press("Escape");
    await expect(number).toBeHidden();
  });

  test("a change that affects nothing saves without a confirm", async ({ page }) => {
    await page.goto("/admin");
    await review(page, "max_age", async (r) => {
      await r.getByLabel("No limit").uncheck();
      await r.getByRole("spinbutton", { name: "Max age" }).fill("30");
      await r.getByLabel("Max age unit").selectOption("d");
    });
    await expect(row(page, "max_age")).toContainText("In review");
    await expect(row(page, "max_age")).toContainText("30d");
    await expect(section(page)).toContainText("This change archives and deletes nothing at the next pass.");
    await expect(tile(page, "Leaves local disk")).toHaveText("0");
    await expect(row(page, "archive_before_delete").getByRole("button", { name: /^Edit/ })).toBeDisabled();
    await swap(page, () => section(page).getByRole("button", { name: "Save policy" }).click());
    const saved = section(page).locator("[data-r158-message]");
    await expect(saved).toContainText("Policy saved. It applies at the next retention pass, within 24h.");
    await expect(saved).toBeFocused();
    await expect(row(page, "max_age")).toContainText("30d");
    await expect(row(page, "max_age")).toContainText("set here");
    await expect(section(page).getByRole("button", { name: "Reset to config" })).toBeVisible();
  });

  test("a change that archives and deletes asks first", async ({ page }) => {
    await page.goto("/admin");
    await review(page, "max_age", (r) => r.getByRole("spinbutton", { name: "Max age" }).fill("2"));
    await expect(row(page, "max_age")).toContainText("30d");
    await expect(row(page, "max_age")).toContainText("2d");
    // Sealed segments between two and three days old are archived
    // first; the older ones already are.
    const archived = Number(await tile(page, "Archived first").textContent());
    const leaves = Number(await tile(page, "Leaves local disk").textContent());
    expect(archived).toBeGreaterThan(0);
    expect(leaves).toBeGreaterThan(archived);
    await expect(page.locator(".r158-tile", { hasText: "Archived first" })).toContainText(`+ ${leaves - archived} already archived`);
    await expect(tile(page, "Deleted, no archive copy")).toHaveText("0");
    await expect(section(page)).toContainText("Oldest data on local disk moves from");
    const rows = section(page).locator(".r158-segments tbody tr");
    await expect(rows).toHaveCount(Math.min(leaves, 50));
    await expect(rows.first()).toContainText("delete");

    await section(page).getByRole("button", { name: "Save policy" }).click();
    const confirm = section(page).locator("[data-r158-confirm]");
    await expect(confirm).toBeVisible();
    await expect(confirm).toContainText("Save this policy?");
    await expect(confirm).toContainText("to script and then deletes them from local disk");
    await expect(confirm.getByRole("checkbox")).toHaveCount(0);
    await confirm.getByRole("button", { name: "Cancel" }).click();
    await expect(confirm).toBeHidden();
    // Back leaves the policy as it was and returns to the row.
    await swap(page, () => section(page).getByRole("button", { name: "Back" }).click());
    await expect(row(page, "max_age").getByRole("button", { name: /^Edit/ })).toBeFocused();
    await expect(row(page, "max_age")).toContainText("30d");
    await expect(row(page, "max_age")).not.toContainText("2d");
  });

  test("turning archiving off needs the checkbox", async ({ page }) => {
    await page.goto("/admin");
    await review(page, "archive_before_delete", (r) => r.getByLabel("Archive each segment before deleting it").uncheck());
    await section(page).getByRole("button", { name: "Save policy" }).click();
    const confirm = section(page).locator("[data-r158-confirm]");
    await expect(confirm).toContainText("Save this policy and delete data for good?");
    const save = confirm.getByRole("button", { name: "Delete and save policy" });
    await expect(save).toBeDisabled();
    await confirm.getByLabel("I understand later passes delete segments without archiving them").check();
    await swap(page, () => save.click());
    await expect(section(page).locator("[data-r158-message]")).toContainText("Policy saved.");
    await expect(row(page, "archive_before_delete")).toContainText("no");
    await expect(row(page, "archive_before_delete")).toContainText("set here");

    // With archiving off, the same max_age now deletes for good.
    await review(page, "max_age", (r) => r.getByRole("spinbutton", { name: "Max age" }).fill("2"));
    const lost = Number(await tile(page, "Deleted, no archive copy").textContent());
    expect(lost).toBeGreaterThan(0);
    await expect(tile(page, "Archived first")).toHaveText("0");
    await section(page).getByRole("button", { name: "Save policy" }).click();
    await expect(section(page).locator("[data-r158-confirm]")).toContainText(
      new RegExp(`I understand ${lost} segments \\(.+\\) will be deleted for good`),
    );
    await section(page).locator("[data-r158-confirm]").getByRole("button", { name: "Cancel" }).click();
    await swap(page, () => section(page).getByRole("button", { name: "Back" }).click());
  });

  test("reset to config removes what was set here", async ({ page }) => {
    await page.goto("/admin");
    await swap(page, () => section(page).getByRole("button", { name: "Reset to config" }).click());
    await expect(page.getByRole("heading", { name: "Reset to config: what changes at the next pass" })).toBeFocused();
    await expect(section(page)).toContainText("Removes the 2 values set here. Max disk size stays 20GB from an env var.");
    await expect(row(page, "max_age")).toContainText("In review");
    await expect(row(page, "archive_before_delete")).toContainText("In review");
    await expect(row(page, "max_size")).not.toContainText("In review");
    await swap(page, () => section(page).locator(".r158-review").getByRole("button", { name: "Reset to config" }).click());
    await expect(section(page).locator("[data-r158-message]")).toContainText("Policy saved.");
    await expect(row(page, "max_age")).toContainText("No limit");
    await expect(row(page, "archive_before_delete")).toContainText("yes");
    await expect(section(page).getByRole("button", { name: "Reset to config" })).toHaveCount(0);
  });

  test("the rows stack at phone width", async ({ page }) => {
    await page.setViewportSize({ width: 400, height: 800 });
    await page.goto("/admin");
    const age = row(page, "max_age");
    await expect(age).toHaveCSS("display", "flex");
    await age.getByRole("button", { name: /^Edit/ }).click();
    await expect(age.getByRole("button", { name: "Review" })).toBeVisible();
    // Nothing in the section reaches past the pane or the screen.
    const edit = await row(page, "archive_before_delete").getByRole("button", { name: /^Edit/ }).boundingBox();
    const pane = await page.locator("#retention-pane").boundingBox();
    expect(pane.x + pane.width).toBeLessThanOrEqual(400);
    expect(edit.x + edit.width).toBeLessThanOrEqual(pane.x + pane.width);
  });
});
