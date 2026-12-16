// The live tail. `demodata feed` posts a few events per second across
// several services, so these wait on row counts with generous timeouts
// and only assert which services arrive, never how many rows.
import { expect, startTail, tailServices, test } from "../fixtures.mjs";

const ROW_TIMEOUT = 45_000;
const rows = (page) => page.locator("#tail-events .tail-row");
const startButton = (page) => page.getByRole("button", { name: "Start tail" });

async function waitForRows(page, n) {
  await expect.poll(() => rows(page).count(), { timeout: ROW_TIMEOUT }).toBeGreaterThanOrEqual(n);
}

async function expectOnlyServices(page, allowed) {
  const services = await tailServices(page);
  expect(services.length).toBeGreaterThan(0);
  for (const s of services) expect(allowed).toContain(s.trim());
}

test("Start stays disabled until a filter is typed", async ({ page }) => {
  await page.goto("/tail");
  await expect(startButton(page)).toBeDisabled();
  await page.locator("input[name='q']").fill("service:api");
  await expect(startButton(page)).toBeEnabled();
});

test("picking a suggestion enables Start", async ({ page }) => {
  await page.goto("/tail");
  const input = page.locator("input[name='q']");
  await input.pressSequentially("serv");
  await page.locator('#tail-suggestions .suggestion[data-text="service"]').click();
  await expect(input).toHaveValue("service:");
  await expect(startButton(page)).toBeEnabled();
});

test("a running tail streams matching rows, then stops, restarts and clears", async ({ page }) => {
  await startTail(page, "service:(api OR web)");
  await waitForRows(page, 3);
  await expectOnlyServices(page, ["api", "web"]);

  // Stopped: frames still arrive on the socket but are dropped.
  await page.getByRole("button", { name: "Stop tail" }).click();
  await expect(page.locator(".status-line")).toContainText("idle");
  const held = await rows(page).count();
  await page.waitForTimeout(3000);
  await expect(rows(page)).toHaveCount(held);

  // Clear empties the list.
  // Scoped: the search bar's × button is also labelled "Clear".
  await page.locator(".tail-foot").getByRole("button", { name: "Clear", exact: true }).click();
  await expect(rows(page)).toHaveCount(0);

  // Restarting with a different filter only streams the new services.
  const input = page.locator("input[name='q']");
  await input.fill("service:(worker OR scheduler)");
  await input.press("Escape");
  await startButton(page).click();
  await expect(page.locator(".status-line")).toContainText("live");
  await waitForRows(page, 2);
  await expectOnlyServices(page, ["worker", "scheduler"]);
});

// #142: posts n events tagged with tag in one request; the flusher hands
// them to the tail in one batch.
async function postTagged(request, tag, n, extra = {}) {
  const lines = Array.from({ length: n }, (_, i) =>
    JSON.stringify({ timestamp: new Date().toISOString(), level: "info", service: "api", host: "h1", message: `${tag} ${i}`, ...extra }),
  );
  const res = await request.post("/ingest/default", {
    headers: { "Content-Type": "application/x-ndjson" },
    data: lines.join("\n") + "\n",
  });
  expect(res.ok()).toBeTruthy();
}

test("over the rate cap the tail samples and says so", async ({ page, request }) => {
  const tag = `lp142samp${Date.now()}`;
  await startTail(page, tag);
  await postTagged(request, tag, 600);
  await expect(page.locator("#tail-status .tail-chip")).toContainText(/Sampling about 1 in \d+/, { timeout: 20_000 });
  await expect(page.locator("#tail-banner .rh39-warn")).toContainText("random sample");
  await expect(page.locator("#tail-status")).toContainText("not shown");
  // About the cap of 100 of the 600 are shown, from across the batch.
  const n = await rows(page).count();
  expect(n).toBeGreaterThan(20);
  expect(n).toBeLessThan(300);
  await page.getByRole("button", { name: "Stop tail" }).click();
});

test("Pause holds new events on the server and Resume streams again", async ({ page, request }) => {
  const tag = `lp142pause${Date.now()}`;
  await startTail(page, tag);
  await page.locator(".tail-foot").getByRole("button", { name: /Pause/ }).click();
  await expect(page.locator(".status-line")).toContainText("paused");
  await postTagged(request, tag, 5);
  await expect(page.locator("#tail-banner")).toContainText("Paused. 5 new events matched and were not sent.", { timeout: 20_000 });
  await expect(page.locator("#tail-status")).toContainText("5 new while paused");
  await expect(rows(page)).toHaveCount(0);

  await page.locator("#tail-banner").getByRole("button", { name: "Resume" }).click();
  await expect(page.locator(".status-line")).toContainText("live");
  await expect(page.locator(".tail-foot").getByRole("button", { name: /Pause/ })).toBeVisible();
  await postTagged(request, tag, 2);
  await expect(rows(page)).toHaveCount(2, { timeout: 20_000 });
  await expect(page.locator("#tail-banner")).not.toContainText("Paused");
  await page.getByRole("button", { name: "Stop tail" }).click();
});

test("a tail row expands like a search row", async ({ page, request }) => {
  const tag = `lp142row${Date.now()}`;
  await startTail(page, tag);
  await postTagged(request, tag, 1, { http: { endpoint: "/lp142" } });
  const row = rows(page).first();
  await expect(row).toBeVisible({ timeout: 20_000 });
  await expect(row.locator(".row-detail .attrs")).toHaveCount(0);
  await row.locator(".row-toggle").click();
  await expect(row.locator(".row-detail .attrs")).toContainText("/lp142");
  await expect(row.getByRole("link", { name: "Open raw" })).toHaveAttribute("href", /^\/api\/events\/ev1\..+\?part=raw$/);
  // Opening a row sends nothing on the socket, so the stream goes on.
  await postTagged(request, tag, 1);
  await expect(rows(page)).toHaveCount(2, { timeout: 20_000 });
  await page.getByRole("button", { name: "Stop tail" }).click();
});

test("the list keeps the newest rows", async ({ page, request }) => {
  const tag = `lp142keep${Date.now()}`;
  await startTail(page, tag);
  await expect(page.locator(".tail-keeps")).toHaveText("Keeps the newest 500 events");
  await expect(page.locator("#tail-rows")).toHaveAttribute("data-keep", "500");
  // A smaller limit, so a few events show the trim.
  await page.locator("#tail-rows").evaluate((el) => (el.dataset.keep = "5"));
  await postTagged(request, tag, 8);
  // Newest first: the last event posted is on top, and only five stay.
  await expect(rows(page).first().locator(".msg")).toHaveText(`${tag} 7`, { timeout: 20_000 });
  await expect(rows(page)).toHaveCount(5);
  await expect(rows(page).last().locator(".msg")).toHaveText(`${tag} 3`);
  await page.getByRole("button", { name: "Stop tail" }).click();
});
