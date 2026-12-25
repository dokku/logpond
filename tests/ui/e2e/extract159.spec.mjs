// #159: a source's Extraction rules on the Admin Sources tab, against
// the logpond-sources160 service (tests/ui/sources160/), with sign-in
// off. default has two saved versions of UI rules (service and level;
// the config sets its timestamp and message). apps has stored events
// and no UI rules at first; the edit story runs on it, in order. public
// has a UI rule for host that its config took over: a conflict.
import { expect, test, waitForSwap } from "../fixtures.mjs";
import { ADMIN_PASSWORD, ADMIN_USER, AUTH_URL, ensureAdminPassword, signInForm } from "./auth157-setup.mjs";

const SOURCES_URL = (process.env.SOURCES_URL || "").replace(/\/$/, "");

// A refused save answers 409 on purpose, and the browser logs it as a
// failed resource load. Drop those; keep every other error.
function allowStatus(errors, ...codes) {
  const re = new RegExp(`status of (${codes.join("|")})`);
  for (let i = errors.length - 1; i >= 0; i--) {
    if (re.test(errors[i])) errors.splice(i, 1);
  }
}
const RUN = Date.now().toString(36);

test.describe("extraction rules", () => {
  test.skip(!SOURCES_URL, "needs the logpond-sources160 service (make ui-test)");
  test.describe.configure({ mode: "serial" });
  test.use({ baseURL: SOURCES_URL });

  const pane = (page) => page.locator("#sources-pane");
  const fieldRow = (page, name) => pane(page).locator(".ex-table tbody tr", { has: page.locator("td:first-child code", { hasText: new RegExp(`^${name}$`) }) });

  async function openEdit(page, source) {
    await page.goto(`/admin/sources?source=${source}&tab=rules`);
    await waitForSwap(page, "#sources-pane", () => page.getByRole("button", { name: "Edit rules" }).click());
    await expect(page.locator(".ex-preview-table")).toBeVisible();
  }

  test("shows each field's paths, who set them and how they match", async ({ page }) => {
    await page.goto("/admin/sources?source=default");
    const tabs = page.getByRole("navigation", { name: "Source sections" });
    await expect(tabs.getByRole("link", { name: /Tokens/ })).toHaveAttribute("aria-current", "page");
    await expect(page.locator(".src-list .src-row", { hasText: "default" })).toContainText("2 UI rules");
    await waitForSwap(page, "#sources-pane", () => tabs.getByRole("link", { name: /Extraction rules/ }).click());
    await expect(page).toHaveURL(/tab=rules/);
    await expect(page.getByRole("navigation", { name: "Source sections" }).getByRole("link", { name: /Extraction rules/ })).toHaveAttribute("aria-current", "page");

    await expect(fieldRow(page, "timestamp")).toContainText("config file");
    await expect(fieldRow(page, "service").locator(".ex-chip")).toHaveText(["app", "service"]);
    await expect(fieldRow(page, "service")).toContainText("UI");
    await expect(fieldRow(page, "host")).toContainText("not set");
    // The counts arrive with a request of their own.
    await expect(fieldRow(page, "service")).toContainText("5 matched");
    await expect(fieldRow(page, "service")).toContainText("2 left empty");
    await expect(fieldRow(page, "level")).toContainText("4 matched");
    await expect(fieldRow(page, "level")).toContainText("3 fall back to info");
    await expect(pane(page)).toContainText("Version 2");

    await page.getByRole("button", { name: "History" }).click();
    const history = page.locator("#ex-history");
    await expect(history.locator("tbody tr", { hasText: "v2" })).toContainText("current");
    await expect(history.locator("tbody tr", { hasText: "v1" })).toContainText("service: set to app");

    // Looking at a version changes nothing.
    await waitForSwap(page, "#sources-pane", () => history.locator("tbody tr", { hasText: "v1" }).getByRole("button", { name: "Preview" }).click());
    await expect(pane(page)).toContainText("You're looking at version 1");
    await expect(page.locator(".ex-preview-table")).toBeVisible();
    await expect(pane(page).locator(".ex-input:not(.ex-paste):visible")).toHaveCount(0);
    await waitForSwap(page, "#sources-pane", () => page.getByRole("button", { name: "Back to version 2" }).last().click());
    await expect(pane(page)).toContainText("Version 2");
  });

  test("edits with a live preview, picks a key from a sample, and saves", async ({ page }) => {
    await openEdit(page, "apps");
    const save = page.getByRole("button", { name: "Save rules" });
    await expect(save).toHaveAttribute("aria-disabled", "true");
    // The config's fields are read-only.
    await expect(page.getByLabel("timestamp path 1", { exact: true })).toHaveCount(0);

    const service = fieldRow(page, "service");
    await service.getByRole("button", { name: "+ Add path" }).click();
    const first = page.getByLabel("service path 1", { exact: true });
    await expect(first).toBeFocused();
    await first.fill("app");
    await expect(service).toContainText("4 of 5");
    await expect(service).toContainText("was 0 of 5");
    await expect(service.locator(".ex-hits")).toHaveText("4 hits");
    await expect(service).toContainText("edited");
    await expect(page.locator(".ex-preview-table tr.ex-changed")).toHaveCount(4);
    await expect(pane(page)).toContainText("Unsaved changes in service.");

    // A bad path is named under its input and blocks the save.
    await service.getByRole("button", { name: "+ Add path" }).click();
    const second = page.getByLabel("service path 2", { exact: true });
    await second.fill("a..b");
    await expect(second).toHaveAttribute("aria-invalid", "true");
    await expect(service.locator(".ex-error:visible")).toHaveCount(1);
    await expect(pane(page)).toContainText("1 path needs fixing before you can save.");
    await expect(save).toHaveAttribute("aria-disabled", "true");
    await service.getByRole("button", { name: "Remove service path 2" }).click();
    await expect(pane(page).getByText(/fixing before you can save/)).toBeHidden();

    // Pick a key from an event that missed.
    await page.getByRole("button", { name: "Only misses" }).click();
    const miss = page.locator(".ex-preview-table tr.ex-event", { hasText: "worker started" });
    await miss.locator(".ex-event-open").click();
    const tree = page.locator(".ex-tree-row:visible");
    await tree.locator("button.ex-key", { hasText: '"svc"' }).click();
    await tree.locator(".ex-pick").getByRole("button", { name: "service" }).click();
    await expect(page.getByLabel("service path 2", { exact: true })).toHaveValue("svc");
    await expect(service).toContainText("5 of 5");

    // The order matters: the arrows move a path.
    await service.getByRole("button", { name: "Move service path 2 up" }).click();
    await expect(page.getByLabel("service path 1", { exact: true })).toHaveValue("svc");
    await expect(page.getByLabel("service path 1", { exact: true })).toBeFocused();

    // Pasted lines are previewed too; a bad one is named.
    await page.getByLabel("Pasted events, one JSON object per line").fill('{"svc":"pasted-svc","message":"from the paste box"}\nnot json');
    await expect(page.getByRole("button", { name: "Pasted (2)" })).toBeVisible();
    await page.getByRole("button", { name: "Pasted (2)" }).click();
    await expect(page.locator(".ex-preview-table")).toContainText("pasted-svc");
    await expect(page.locator(".ex-preview-table")).toContainText("Not a JSON object");

    await expect(save).toHaveAttribute("aria-disabled", "false");
    await save.click();
    const confirm = page.getByRole("alertdialog", { name: "Save extraction rules for apps?" });
    await expect(confirm).toContainText("service: 0 paths become 2.");
    await expect(confirm.getByRole("button", { name: "Save rules" })).toBeFocused();
    await waitForSwap(page, "#sources-pane", () => confirm.getByRole("button", { name: "Save rules" }).click());
    await expect(pane(page).locator(".auth-message-ok")).toContainText(/Saved as version \d+\./);
    await expect(fieldRow(page, "service").locator(".ex-chip")).toHaveText(["svc", "app"]);
    await expect(page.locator(".src-list .src-row", { hasText: "apps" })).toContainText("1 UI rule");

    // An event sent after the save is stored with the new rule's value.
    const sent = await page.request.post("/ingest/apps", {
      headers: { "Content-Type": "application/x-ndjson" },
      data: `{"timestamp":"${new Date().toISOString()}","message":"after the save ${RUN}","svc":"fresh${RUN}"}`,
    });
    expect(sent.status()).toBe(202);
    await expect(async () => {
      await page.goto(`/?q=service%3Afresh${RUN}&range=15m`);
      await expect(page.locator("main")).toContainText(`after the save ${RUN}`, { timeout: 2000 });
    }).toPass({ timeout: 30000 });
  });

  test("undoes a save by restoring the version before", async ({ page }) => {
    await openEdit(page, "apps");
    const service = fieldRow(page, "service");
    await service.getByRole("button", { name: "Remove service path 2" }).click();
    await expect(pane(page)).toContainText("Unsaved changes in service.");
    const save = page.getByRole("button", { name: "Save rules" });
    await expect(save).toHaveAttribute("aria-disabled", "false");
    await save.click();
    const confirm = page.getByRole("alertdialog", { name: "Save extraction rules for apps?" });
    await waitForSwap(page, "#sources-pane", () => confirm.getByRole("button", { name: "Save rules" }).click());
    await expect(fieldRow(page, "service").locator(".ex-chip")).toHaveText(["svc"]);

    await page.getByRole("button", { name: /Undo: restore version \d+/ }).click();
    const restore = page.getByRole("alertdialog", { name: /Restore version \d+\?/ });
    await expect(restore.locator("tbody tr")).toHaveCount(1);
    await expect(restore.locator("tbody tr")).toContainText("svc, app");
    await waitForSwap(page, "#sources-pane", () => restore.getByRole("button", { name: /Restore version/ }).click());
    await expect(pane(page)).toContainText(/Restored version \d+ as version \d+\./);
    await expect(fieldRow(page, "service").locator(".ex-chip")).toHaveText(["svc", "app"]);

    // Escape closes a dialog and focus goes back to its opener.
    await page.getByRole("button", { name: "History" }).click();
    const row = page.locator("#ex-history tbody tr", { has: page.getByRole("button", { name: "Restore" }) }).first();
    await row.getByRole("button", { name: "Restore" }).click();
    await expect(page.getByRole("alertdialog", { name: /Restore version/ })).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(page.getByRole("alertdialog", { name: /Restore version/ })).toBeHidden();
    await expect(row.getByRole("button", { name: "Restore" })).toBeFocused();
  });

  test("refuses a save when someone else saved first, and keeps the form", async ({ page, consoleErrors }) => {
    await openEdit(page, "apps");
    const host = fieldRow(page, "host");
    await host.getByRole("button", { name: "+ Add path" }).click();
    await page.getByLabel("host path 1", { exact: true }).fill("node");
    await expect(pane(page)).toContainText("Unsaved changes in host.");

    // Another admin saves in between.
    const current = await (await page.request.get("/api/admin/sources/apps")).json();
    const other = await page.request.put("/api/admin/sources/apps/extract", {
      data: { revision: current.extract.revision, fields: { level: ["severity", "level"] } },
    });
    expect(other.status()).toBe(200);

    const save = page.getByRole("button", { name: "Save rules" });
    await expect(save).toHaveAttribute("aria-disabled", "false");
    await save.click();
    await page.getByRole("alertdialog", { name: "Save extraction rules for apps?" }).getByRole("button", { name: "Save rules" }).click();
    await expect(pane(page).locator(".ex-edit > [data-auth-error]")).toContainText("while you were editing, so nothing was saved");
    await expect(page.getByLabel("host path 1", { exact: true })).toHaveValue("node");
    allowStatus(consoleErrors, 409);

    await waitForSwap(page, "#sources-pane", () => page.getByRole("button", { name: /Load version \d+/ }).click());
    await expect(page.getByLabel("level path 1", { exact: true })).toHaveValue("severity");
    await expect(page.getByLabel("host path 1", { exact: true })).toHaveCount(0);

    // Reset removes a field's UI rule.
    await fieldRow(page, "level").getByRole("button", { name: "Reset" }).click();
    const dialog = page.getByRole("alertdialog", { name: "Reset level?" });
    await waitForSwap(page, "#sources-pane", () => dialog.getByRole("button", { name: "Reset level" }).click());
    await expect(pane(page)).toContainText("Removed the UI rule for level.");
    await expect(fieldRow(page, "level")).toContainText("not set");
  });

  test("shows a rule the config took over, and deletes it", async ({ page }) => {
    await page.goto("/admin/sources?source=public&tab=rules");
    await expect(page.getByRole("navigation", { name: "Source sections" }).getByRole("link", { name: /Extraction rules/ })).toContainText("1 conflict");
    const host = fieldRow(page, "host");
    await expect(host.locator(".ex-chips").first().locator(".ex-chip")).toHaveText(["hostname"]);
    await expect(host).toContainText("Config wins.");
    await expect(host.locator(".ex-conflict .ex-chip")).toHaveText(["node"]);
    await expect(host).toContainText("config file");
    // The button is in the table the counts request swaps in.
    await expect(pane(page).locator(".ex-hits-note")).toBeVisible();
    await fieldRow(page, "host").getByRole("button", { name: "Delete the UI rule" }).click();
    const dialog = page.getByRole("alertdialog", { name: "Delete the UI rule for host?" });
    await expect(dialog).toContainText("The config sets host, so this rule has no effect.");
    await waitForSwap(page, "#sources-pane", () => dialog.getByRole("button", { name: "Delete the UI rule" }).click());
    await expect(pane(page)).toContainText("Removed the UI rule for host.");
    await expect(fieldRow(page, "host")).not.toContainText("Config wins.");
    await expect(fieldRow(page, "host").locator(".ex-chip")).toHaveText(["hostname"]);
    await expect(page.getByRole("navigation", { name: "Source sections" }).getByRole("link", { name: /Extraction rules/ })).not.toContainText("conflict");
  });

  test("fits a phone", async ({ page }) => {
    await page.setViewportSize({ width: 400, height: 800 });
    await openEdit(page, "default");
    await expect(page.getByLabel("service path 1", { exact: true })).toBeVisible();
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
    expect(overflow).toBeLessThanOrEqual(0);
    const box = await page.getByLabel("service path 1", { exact: true }).boundingBox();
    expect(box.x).toBeGreaterThanOrEqual(0);
    expect(box.x + box.width).toBeLessThanOrEqual(400);
  });
});

// With sign-in on, a session gets through to the save; an admin API
// token can run the preview (a read) but not a save (the writes are
// browser-only). The stack's config sets all five fields of default, so
// the session's saves are one that changes nothing and one the config
// refuses; the Go tests save real changes with a session.
test.describe("extraction rules with sign-in", () => {
  test.skip(!AUTH_URL, "AUTH_URL is not set");

  test("a session reaches the save; an API token can only read and preview", async () => {
    await ensureAdminPassword(AUTH_URL);
    const cookie = await signInForm(AUTH_URL, ADMIN_USER, ADMIN_PASSWORD);
    expect(cookie).not.toBe("");
    const session = { Cookie: cookie, Origin: AUTH_URL, "Content-Type": "application/json" };
    const extractURL = `${AUTH_URL}/api/admin/sources/default/extract`;

    const before = await (await fetch(`${AUTH_URL}/api/admin/sources/default`, { headers: session })).json();
    expect(before.extract.fields.host.origin).toBe("config");
    const revision = before.extract.revision;
    const saved = await fetch(extractURL, { method: "PUT", headers: session, body: JSON.stringify({ revision, fields: {} }) });
    expect(saved.status).toBe(200);
    const conflict = await fetch(extractURL, { method: "PUT", headers: session, body: JSON.stringify({ revision, fields: { host: ["node"] } }) });
    expect(conflict.status).toBe(409);
    expect((await conflict.json()).error.code).toBe("config_conflict");

    const tokRes = await fetch(`${AUTH_URL}/api/account/tokens`, {
      method: "POST",
      headers: session,
      body: JSON.stringify({ name: `extract-${RUN}` }),
    });
    expect(tokRes.status).toBe(201);
    const bearer = { Authorization: `Bearer ${(await tokRes.json()).token}`, "Content-Type": "application/json" };

    const refused = await fetch(extractURL, { method: "PUT", headers: bearer, body: JSON.stringify({ revision, fields: {} }) });
    expect(refused.status).toBe(403);
    expect((await refused.json()).error.code).toBe("session_required");
    const preview = await fetch(`${extractURL}/preview`, {
      method: "POST",
      headers: bearer,
      body: JSON.stringify({ fields: {}, events: ['{"host":"x"}'] }),
    });
    expect(preview.status).toBe(200);
    expect((await preview.json()).fields.host.origin).toBe("config");
  });
});
