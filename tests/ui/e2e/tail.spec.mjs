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
