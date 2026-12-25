// #160: the Admin Sources tab, against the logpond-sources160 service
// (tests/ui/sources160/), with sign-in off: default has a config token,
// an env token and UI tokens (one revoked, one whose secret is also in
// public's config), web is open, and staging is no longer in the config.
// One story in order; labels carry a per-run suffix so a retry or a
// reused stack doesn't hit a taken label.
import { expect, test, waitForSwap } from "../fixtures.mjs";
import { ADMIN_PASSWORD, ADMIN_USER, AUTH_URL, ensureAdminPassword, signInForm } from "./auth157-setup.mjs";

const SOURCES_URL = (process.env.SOURCES_URL || "").replace(/\/$/, "");

// A refused write answers 409 on purpose, and the browser logs it as a
// failed resource load. Drop those; keep every other error.
function allowStatus(errors, ...codes) {
  const re = new RegExp(`status of (${codes.join("|")})`);
  for (let i = errors.length - 1; i >= 0; i--) {
    if (re.test(errors[i])) errors.splice(i, 1);
  }
}
const RUN = Date.now().toString(36);

test.describe("sources tab", () => {
  test.skip(!SOURCES_URL, "needs the logpond-sources160 service (make ui-test)");
  test.describe.configure({ mode: "serial" });
  test.use({ baseURL: SOURCES_URL });

  const pane = (page) => page.locator("#sources-pane");

  test("lists sources, config tokens and conflicts", async ({ page }) => {
    await page.goto("/admin/sources");
    const nav = page.getByRole("navigation", { name: "Admin sections" });
    await expect(nav.getByRole("link", { name: "Sources" })).toHaveAttribute("aria-current", "page");
    const list = page.locator(".src-list");
    await expect(list.locator(".src-row", { hasText: "default" })).toContainText("token required");
    await expect(list.locator(".src-row", { hasText: "default" })).toContainText("1 conflict");
    await expect(list.locator(".src-row", { hasText: "web" })).toContainText("open · no tokens");
    await expect(list.getByRole("heading", { name: "Not in config" })).toBeVisible();
    await expect(list.locator(".src-row", { hasText: "staging" })).toContainText("1 inactive token");

    const p = pane(page);
    await expect(p.locator(".src-require-locked")).toContainText("Always on: the config has tokens for this source.");
    await expect(p.locator("tr", { hasText: "vector-edge" })).toContainText("also in config on public");
    await expect(p.locator("tr", { hasText: "fluent-bit" }).locator("time[title]")).toContainText("ago");
    const fromConfig = p.locator("table", { has: page.getByRole("columnheader", { name: "Origin" }) });
    await expect(fromConfig.locator("tbody tr")).toHaveCount(2);
    await expect(fromConfig).toContainText("config file");
    await expect(fromConfig).toContainText("LOGPOND_INGEST_TOKEN__default");
    await expect(p.locator(".src-revoked", { hasText: "old-collector" })).toBeVisible();
    await expect(p).toContainText("days left");
    await expect(p).not.toContainText("lpk_live_configdefault");
  });

  test("creates a token and shows it once", async ({ page, consoleErrors }) => {
    await page.goto("/admin/sources?source=web");
    const label = `shipper-${RUN}`;
    await page.getByRole("button", { name: "+ Create token" }).click();
    const flyout = page.getByRole("dialog", { name: "Create token for web" });
    await expect(flyout).toBeVisible();
    await flyout.getByLabel("Label").fill(label);
    await waitForSwap(page, "#sources-pane", () => flyout.getByRole("button", { name: "Create" }).click());
    const done = page.getByRole("dialog", { name: `${label} is ready` });
    await expect(done).toBeVisible();
    const secret = (await done.locator(".token-secret").textContent()).trim();
    expect(secret).toMatch(/^lpk_live_[A-Za-z0-9_-]{32}$/);
    await expect(done).toContainText("POST /ingest/web");
    await done.getByRole("button", { name: "Done" }).click();
    await expect(page.locator(".token-secret")).toHaveCount(0);
    await expect(pane(page).locator("tr", { hasText: label })).toBeVisible();

    // A sender with the token is accepted and shows as used.
    const res = await page.request.post("/ingest/web", {
      headers: { Authorization: `Bearer ${secret}`, "Content-Type": "application/x-ndjson" },
      data: `{"timestamp":"${new Date().toISOString()}","message":"e2e"}`,
    });
    expect(res.status()).toBe(202);
    await page.reload();
    await expect(pane(page).locator("tr", { hasText: label }).locator("time[title]")).toHaveText(/ago/);

    // A taken label is refused in the flyout, which stays open.
    await page.getByRole("button", { name: "+ Create token" }).click();
    const again = page.getByRole("dialog", { name: "Create token for web" });
    await again.getByLabel("Label").fill(label);
    await again.getByRole("button", { name: "Create" }).click();
    await expect(again.locator("[data-auth-error]")).toHaveText("An active token of this source already has that label.");
    await again.getByRole("button", { name: "Cancel" }).click();
    await expect(again).toBeHidden();
    allowStatus(consoleErrors, 409);
  });

  test("turns Require a token on and off with a confirm", async ({ page }) => {
    await page.goto("/admin/sources?source=web");
    await expect(page.locator(".src-require-off")).toContainText("Open: anyone who can reach this endpoint can send events.");
    await page.getByRole("switch").click();
    const on = page.getByRole("alertdialog", { name: "Require a token on web?" });
    await expect(on).toContainText(`shipper-${RUN}`);
    await waitForSwap(page, "#sources-pane", () => on.getByRole("button", { name: "Require a token" }).click());
    await expect(page.getByRole("switch")).toHaveAttribute("aria-checked", "true");
    const refused = await page.request.post("/ingest/web", {
      headers: { "Content-Type": "application/x-ndjson" },
      data: `{"message":"no token"}`,
    });
    expect(refused.status()).toBe(401);

    await page.getByRole("switch").click();
    const off = page.getByRole("alertdialog", { name: "Stop requiring a token on web?" });
    await waitForSwap(page, "#sources-pane", () => off.getByRole("button", { name: "Turn off" }).click());
    await expect(page.getByRole("switch")).toHaveAttribute("aria-checked", "false");
  });

  test("renames, revokes and restores a token", async ({ page }) => {
    await page.goto("/admin/sources?source=web");
    const row = pane(page).locator("tr", { hasText: `shipper-${RUN}` });
    await row.getByRole("button", { name: "Rename" }).click();
    const rename = page.getByRole("dialog", { name: "Rename token" });
    await rename.getByLabel("Label").fill(`renamed-${RUN}`);
    await waitForSwap(page, "#sources-pane", () => rename.getByRole("button", { name: "Save" }).click());

    const renamed = pane(page).locator("tr", { hasText: `renamed-${RUN}` });
    await renamed.getByRole("button", { name: "Revoke" }).click();
    const revoke = page.getByRole("alertdialog", { name: `Revoke renamed-${RUN}?` });
    await expect(revoke).toContainText("Last used");
    await expect(revoke).toContainText("Restorable for 7 days.");
    await waitForSwap(page, "#sources-pane", () => revoke.getByRole("button", { name: "Revoke" }).click());
    await expect(pane(page).getByRole("status")).toHaveText(`Revoked renamed-${RUN}. You can restore it for 7 days.`);
    const revoked = pane(page).locator("tr", { has: page.locator(".src-revoked", { hasText: `renamed-${RUN}` }) });
    await expect(revoked).toContainText("7 days left");
    await waitForSwap(page, "#sources-pane", () => revoked.getByRole("button", { name: "Restore" }).click());
    await expect(pane(page).locator("tr", { hasText: `renamed-${RUN}` }).getByRole("button", { name: "Revoke" })).toBeVisible();
  });

  test("deletes a token of a source no longer in the config", async ({ page }) => {
    await page.goto("/admin/sources?source=staging");
    const p = pane(page);
    await expect(p.locator(".src-orphan")).toContainText("Its tokens don't work while the source isn't configured.");
    let confirm = "";
    page.once("dialog", (d) => {
      confirm = d.message();
      d.accept();
    });
    await waitForSwap(page, "#sources-pane", () => p.getByRole("button", { name: "Delete" }).click());
    expect(confirm).toBe("Delete ci-runner? This can't be undone.");
    await expect(page.locator(".src-row", { hasText: "staging" })).toHaveCount(0);
    await expect(pane(page)).toContainText("Deleted ci-runner.");
    await expect(page.getByText("No source named")).toHaveCount(0);
    await expect(page).toHaveURL(/source=default/);
  });

  test("works at phone width", async ({ page }) => {
    await page.setViewportSize({ width: 400, height: 800 });
    await page.goto("/admin/sources");
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
    expect(overflow).toBeLessThanOrEqual(0);
  });
});

// With sign-in on, a session can create an ingest token but an admin
// API token can't (the writes are browser-only).
test.describe("sources tab with sign-in", () => {
  test.skip(!AUTH_URL, "AUTH_URL is not set");
  test.use({ baseURL: AUTH_URL });

  test("a session creates a token; an API token can only list", async () => {
    await ensureAdminPassword(AUTH_URL);
    const cookie = await signInForm(AUTH_URL, ADMIN_USER, ADMIN_PASSWORD);
    expect(cookie).not.toBe("");
    const session = { Cookie: cookie, Origin: AUTH_URL, "Content-Type": "application/json" };

    const created = await fetch(`${AUTH_URL}/api/admin/sources/default/ingest-tokens`, {
      method: "POST",
      headers: session,
      body: JSON.stringify({ label: `session-${RUN}` }),
    });
    expect(created.status).toBe(201);
    expect((await created.json()).token).toMatch(/^lpk_live_/);

    const tokRes = await fetch(`${AUTH_URL}/api/account/tokens`, {
      method: "POST",
      headers: session,
      body: JSON.stringify({ name: `sources-${RUN}` }),
    });
    expect(tokRes.status).toBe(201);
    const apiToken = (await tokRes.json()).token;
    const bearer = { Authorization: `Bearer ${apiToken}`, "Content-Type": "application/json" };

    const list = await fetch(`${AUTH_URL}/api/admin/sources`, { headers: bearer });
    expect(list.status).toBe(200);
    const refused = await fetch(`${AUTH_URL}/api/admin/sources/default/ingest-tokens`, {
      method: "POST",
      headers: bearer,
      body: JSON.stringify({ label: `bearer-${RUN}` }),
    });
    expect(refused.status).toBe(403);
    expect((await refused.json()).error.code).toBe("session_required");
  });
});
