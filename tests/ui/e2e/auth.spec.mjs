// #157: sign-in, users and roles, API tokens, the Alerts page and the
// audit log, against the logpond-auth service (AUTH_URL). One story in
// order, since later steps use the users earlier steps make. Names carry
// a per-run suffix, so the spec also runs on a reused stack.
import { expect, search, test } from "../fixtures.mjs";
import { ADMIN_PASSWORD, AUTH_URL, signInAdmin, signInAs } from "./auth157-setup.mjs";

test.skip(!AUTH_URL, "AUTH_URL is not set");
test.describe.configure({ mode: "serial" });
test.use({ baseURL: AUTH_URL });

const RUN = Date.now().toString(36);
const VIEWER = `vera-${RUN}`;
const SERVICE = `ci-${RUN}`;
const VIEWER_PASSWORD = `viewer password ${RUN}`;
const state = { temp: "", serviceToken: "", savedQueryId: "" };

// Pages answer 401, 403 and 429 on purpose here, and the browser logs
// each as a failed resource load. Drop those; keep every other error.
function allowStatus(errors, ...codes) {
  const re = new RegExp(`status of (${codes.join("|")})`);
  for (let i = errors.length - 1; i >= 0; i--) {
    if (re.test(errors[i])) errors.splice(i, 1);
  }
}

async function openUser(page, name) {
  await page.goto("/admin/users");
  await page.locator(".users-row", { hasText: name }).click();
  await expect(page.locator("#users-detail-title")).toContainText(name);
}

test("anonymous visitors are sent to sign-in", async ({ page, consoleErrors }) => {
  await page.goto("/admin");
  await expect(page).toHaveURL(/\/login\?next=%2Fadmin$/);
  await expect(page.getByRole("heading", { name: "Sign in to Logpond" })).toBeVisible();

  // A name that doesn't exist, so the admin pair never collects failures.
  await page.getByLabel("Username").fill(`nobody-${RUN}`);
  await page.getByLabel("Password", { exact: true }).fill("not the password at all");
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("alert")).toHaveText("That username and password don't match.");

  // A cross-site sign-in POST is refused.
  const res = await page.request.post("/login", {
    form: { username: "admin", password: ADMIN_PASSWORD },
    headers: { Origin: "https://evil.example", "Sec-Fetch-Site": "cross-site" },
    maxRedirects: 0,
  });
  expect(res.status()).toBe(403);
  allowStatus(consoleErrors, 401);
});

test("an admin adds a person and a service account", async ({ page }) => {
  await signInAdmin(page);
  await page.goto("/admin/users");
  await expect(page.getByRole("navigation", { name: "Admin sections" }).getByRole("link", { name: "Users" })).toHaveAttribute("aria-current", "page");

  await page.getByRole("button", { name: "+ Add" }).click();
  const add = page.getByRole("dialog", { name: "Add user" });
  await add.getByLabel("Username").fill(VIEWER);
  await add.getByRole("button", { name: "Generate" }).click();
  state.temp = await add.getByLabel("Initial password").inputValue();
  expect(state.temp).toMatch(/^[A-Za-z2-9]{4}(-[A-Za-z2-9]{4}){3}$/);
  await add.getByRole("button", { name: "Add user" }).click();
  await expect(page.locator(".users-row", { hasText: VIEWER })).toContainText("new password");

  await page.getByRole("button", { name: "+ Add" }).click();
  const addService = page.getByRole("dialog", { name: /^Add / });
  await addService.getByLabel("Service account").check();
  await addService.getByLabel("Username").fill(SERVICE);
  await addService.getByRole("button", { name: "Add service account" }).click();
  await expect(page.locator("#users-detail-title")).toContainText(SERVICE);

  const tokens = page.locator(".tokens-card");
  await tokens.getByRole("button", { name: "+ Create token" }).click();
  await tokens.getByLabel("Name").fill("deploy");
  await tokens.getByLabel("Read-only").check();
  await tokens.getByRole("button", { name: "Create", exact: true }).click();
  state.serviceToken = (await tokens.locator(".token-secret").textContent()).trim();
  expect(state.serviceToken).toMatch(/^lp_[0-9a-f]{48}$/);
});

test("a read-only token reads but can't write", async ({ playwright }) => {
  const api = await playwright.request.newContext({
    baseURL: AUTH_URL,
    extraHTTPHeaders: { Authorization: `Bearer ${state.serviceToken}` },
  });
  const to = new Date();
  const from = new Date(to.getTime() - 3600_000);
  const range = { from: from.toISOString(), to: to.toISOString() };
  expect((await api.post("/api/query", { data: { q: "level:error", time_range: range, limit: 1 } })).status()).toBe(200);
  expect((await api.get("/metrics")).status()).toBe(200);
  const write = await api.post("/api/saved-queries", { data: { name: `nope ${RUN}`, query: { q: "" } } });
  expect(write.status()).toBe(403);
  expect((await write.json()).error.code).toBe("forbidden");
  await api.dispose();
});

test("a new viewer must change the password and can't open Admin", async ({ page, consoleErrors }) => {
  await signInAs(page, VIEWER, state.temp);
  await expect(page).toHaveURL(/\/account\/password/);
  await expect(page.getByRole("heading", { name: "Choose a new password" })).toBeVisible();
  const rules = page.getByRole("list", { name: "Password rules" });
  await expect(rules.getByText("At least 12 characters")).toContainText("(not met)");
  // The page can't know the temporary password; the server refuses it.
  await page.getByLabel("New password", { exact: true }).fill(state.temp);
  await page.getByLabel("Confirm new password").fill(state.temp);
  await page.getByRole("button", { name: "Save and continue" }).click();
  await expect(page.getByRole("alert")).toHaveText("Choose a password other than the temporary one.");
  await page.getByLabel("New password", { exact: true }).fill(VIEWER_PASSWORD);
  await page.getByLabel("Confirm new password").fill(VIEWER_PASSWORD);
  await expect(rules.getByText("At least 12 characters")).toContainText("(met)");
  await expect(rules.getByText("Both entries match")).toContainText("(met)");
  await page.getByRole("button", { name: "Save and continue" }).click();
  await expect(page).not.toHaveURL(/\/account\/password/);

  await search(page, "");
  const banner = page.getByRole("banner");
  await expect(banner.getByRole("link", { name: "Admin" })).toHaveCount(0);
  await expect(banner.getByRole("link", { name: /^Alerts/ })).toBeVisible();
  const res = await page.goto("/admin");
  expect(res.status()).toBe(403);
  allowStatus(consoleErrors, 400, 403);
});

test("a viewer's alert is shared and grouped by creator", async ({ page }) => {
  await signInAs(page, VIEWER, VIEWER_PASSWORD);
  const res = await page.request.post("/api/saved-queries", {
    data: {
      name: `viewer alert ${RUN}`,
      query: { q: "level:error", time_range: { from: "now-1h", to: "now" } },
      alert: { comparator: "above", threshold: 999999, window: "5m", delivery: "webhook", target: "https://hooks.example.com/logpond" },
    },
  });
  expect(res.status()).toBe(201);
  state.savedQueryId = (await res.json()).id;

  await page.goto("/");
  await page.getByRole("banner").getByRole("link", { name: /^Alerts/ }).click();
  await expect(page).toHaveURL(/\/alerts$/);
  const pane = page.locator("#alerts-pane");
  await expect(pane.locator(".al-group-row", { hasText: "Yours" })).toBeVisible();
  await pane.getByLabel("Mine").check();
  await expect(pane.locator("tr.al-item")).toHaveCount(1);
  await expect(pane.locator("tr.al-item")).toContainText(`viewer alert ${RUN}`);

  // The Saved picker marks it with a bell; Create alert opens the save
  // dialog with the alert section on.
  await search(page, "level:error");
  await page.getByRole("button", { name: /^Saved/ }).click();
  const item = page.locator("#sq-picker-panel .sq-item", { hasText: `viewer alert ${RUN}` });
  await expect(item.getByLabel("Has an alert")).toBeVisible();
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: /^More/ }).click();
  await page.getByRole("menuitem", { name: "Create alert" }).click();
  const dialog = page.getByRole("dialog", { name: "Save query" });
  await expect(dialog).toBeVisible();
  await expect(dialog.getByRole("checkbox", { name: "Alert on this query" })).toBeChecked();
});

test("the admin sees the viewer's alert under Others", async ({ page }) => {
  await signInAdmin(page);
  await page.goto("/admin/alerts");
  await expect(page).toHaveURL(/\/alerts$/);
  const row = page.locator("#alerts-pane tr.al-item", { hasText: `viewer alert ${RUN}` });
  await expect(row).toContainText(`by ${VIEWER}`);
});

test("a reset signs the viewer out", async ({ browser, page }) => {
  const viewer = await browser.newPage();
  await signInAs(viewer, VIEWER, VIEWER_PASSWORD);

  await signInAdmin(page);
  await openUser(page, VIEWER);
  await page.getByRole("button", { name: "Reset password" }).click();
  const reset = page.getByRole("dialog", { name: `Reset password for ${VIEWER}` });
  await reset.getByRole("button", { name: "Generate" }).click();
  state.temp = await reset.getByLabel("New password").inputValue();
  await reset.getByRole("button", { name: "Reset password" }).click();
  await expect(page.locator(".users-row", { hasText: VIEWER })).toContainText("new password");

  await viewer.goto(`${AUTH_URL}/`);
  await expect(viewer).toHaveURL(/\/login/);
  await viewer.close();
});

test("deleting a user keeps their saved query", async ({ page }) => {
  await signInAdmin(page);
  await openUser(page, VIEWER);
  await page.getByRole("button", { name: "Delete", exact: true }).click();
  const dialog = page.getByRole("alertdialog", { name: `Remove ${VIEWER}'s access` });
  await expect(dialog.getByRole("button", { name: "Keep disabled" })).toBeVisible();
  const confirm = dialog.getByRole("button", { name: `Delete ${VIEWER}` });
  await expect(confirm).toBeDisabled();
  await dialog.getByLabel(`Type ${VIEWER} to confirm`).fill(VIEWER);
  await expect(confirm).toBeEnabled();
  await confirm.click();
  await expect(page.locator(".users-row", { hasText: VIEWER })).toHaveCount(0);

  await search(page, "");
  await page.getByRole("button", { name: /^Saved/ }).click();
  const item = page.locator("#sq-picker-panel .sq-item", { hasText: `viewer alert ${RUN}` });
  await expect(item).toContainText("by deleted user");
});

test("the audit log finds the changes", async ({ page }) => {
  await signInAdmin(page);
  await page.goto("/admin/audit");
  const q = page.locator("#audit-pane input[name='q']");
  await q.fill(`target:${VIEWER}`);
  await page.locator("#audit-pane").getByRole("button", { name: "Search" }).click();
  const rows = page.locator("#audit-rows tr.audit-row");
  await expect(rows.filter({ hasText: "user.delete" })).toHaveCount(1);
  await expect(rows.filter({ hasText: "user.create" })).toHaveCount(1);

  await rows.filter({ hasText: "user.create" }).getByRole("link").click();
  await expect(page.locator("#audit-entry-title")).toHaveText("user.create");
  await expect(page.locator(".audit-diff")).toContainText(VIEWER);

  await q.fill(`result:failed who:anonymous`);
  await page.locator("#audit-pane").getByRole("button", { name: "Search" }).click();
  await expect(rows.first().locator(".audit-failed")).toBeVisible();

  const download = page.waitForEvent("download");
  await page.locator("#audit-pane").getByRole("link", { name: "Export CSV" }).click();
  const file = await download;
  expect(file.suggestedFilename()).toMatch(/\.csv$/);
});

test("a proxy header signs a user in", async ({ browser }) => {
  const name = `proxy-${RUN}`;
  const ctx = await browser.newContext({ baseURL: AUTH_URL, extraHTTPHeaders: { "X-Forwarded-User": name } });
  const page = await ctx.newPage();
  await page.goto("/");
  const banner = page.getByRole("banner");
  await expect(banner.getByRole("link", { name: "Admin" })).toHaveCount(0);
  await banner.getByRole("button", { name: `Account menu for ${name}` }).click();
  const menu = page.getByRole("menu", { name: "Account" });
  await expect(menu.getByRole("menuitem", { name: "Account and API tokens" })).toBeVisible();
  await expect(menu.getByRole("menuitem", { name: "Change password" })).toHaveCount(0);
  await expect(menu.getByRole("menuitem", { name: "Sign out" })).toHaveCount(0);
  await ctx.close();

  const admin = await browser.newContext({
    baseURL: AUTH_URL,
    extraHTTPHeaders: { "X-Forwarded-User": name, "X-Forwarded-Groups": "staff, logpond-admins" },
  });
  const adminPage = await admin.newPage();
  await adminPage.goto("/");
  await expect(adminPage.getByRole("banner").getByRole("link", { name: "Admin" })).toBeVisible();
  await admin.close();
});

// #154 with #157 (plan 19a item 11): a viewer's facet menu has only
// Copy field name, and the promotion API refuses them.
test("a viewer can't promote fields", async ({ browser }) => {
  const ctx = await browser.newContext({ baseURL: AUTH_URL, extraHTTPHeaders: { "X-Forwarded-User": `promo-${RUN}` } });
  const page = await ctx.newPage();
  await search(page, "");
  const endpoint = page.locator("#facets .facet[data-facet='endpoint']");
  await endpoint.getByRole("button", { name: "Endpoint facet options" }).click();
  await expect(endpoint.getByRole("menuitem", { name: "Copy field name" })).toBeVisible();
  await expect(endpoint.getByRole("menuitem", { name: "Promote this field" })).toHaveCount(0);
  await expect(endpoint.getByRole("menuitem", { name: "Edit facet in Admin" })).toHaveCount(0);
  await expect(page.locator("#pf154-status")).toHaveCount(0);
  const res = await page.request.post("/api/admin/promoted-attributes", { data: { field: "attributes.region", type: "string" } });
  expect(res.status()).toBe(403);
  await ctx.close();
});

// #156: changing a rehydrated segment's time limit is admin-only.
test("a viewer can't extend a rehydrated segment", async ({ browser }) => {
  const ctx = await browser.newContext({ baseURL: AUTH_URL, extraHTTPHeaders: { "X-Forwarded-User": `rh156-${RUN}` } });
  const res = await ctx.request.patch("/api/rehydrated/any", { data: { extend_days: 7 } });
  expect(res.status()).toBe(403);
  await ctx.close();
});
