// #80: alerts on saved-query result counts. An alert is set in the save
// dialog's "Alert on this query" section (with "Send test"), and listed,
// edited and tested in Admin's Alerts section. The webhook receiver is a
// small HTTP server in this worker, so test notifications leave no events
// behind for other specs. The stack is shared, so each test uses its own
// names, sets thresholds no check will cross, and removes what it created.
import { createServer } from "node:http";
import { expect, search, test } from "../fixtures.mjs";

// Under docker compose Logpond reaches this container by its service
// name; against a server on this machine, by loopback.
const RECEIVER_HOST =
  new URL(process.env.BASE_URL || "http://127.0.0.1:8080").hostname === "logpond" ? "playwright" : "127.0.0.1";
const received = [];
let receiver;
let RECEIVER = "";

test.beforeAll(async () => {
  receiver = createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      try {
        received.push(JSON.parse(body));
      } catch {
        // not a notification
      }
      res.writeHead(204).end();
    });
  });
  await new Promise((resolve) => receiver.listen(0, "0.0.0.0", resolve));
  RECEIVER = `http://${RECEIVER_HOST}:${receiver.address().port}/hook`;
});

test.afterAll(async () => {
  await new Promise((resolve) => receiver.close(resolve));
});

const created = [];

function uniqueName(label) {
  return `${label} ${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
}

async function apiAlerts(request) {
  const res = await request.get("/api/alerts");
  expect(res.ok()).toBe(true);
  return (await res.json()).alerts;
}

// The test notifications this worker's receiver got for `name`.
const receivedTests = (name) => received.filter((p) => p.event === "test" && p.saved_query?.name === name);

const saveButton = (page) => page.getByRole("button", { name: "Save query", exact: true });
const savePopover = (page) => page.getByRole("dialog", { name: "Save query" });
const alertsPane = (page) => page.locator("#alerts-pane");
const alertRow = (page, name) => alertsPane(page).locator("tr.al-item").filter({ hasText: name });

test.afterEach(async ({ request }) => {
  while (created.length) await request.delete(`/api/saved-queries/${created.pop()}`);
});

test("creates an alert from the save dialog and sends a test", async ({ page, request }) => {
  const name = uniqueName("Worker errors");
  await search(page, "service:worker level:error", "1h");

  await saveButton(page).click();
  const dialog = savePopover(page);
  await dialog.getByRole("textbox", { name: "Name" }).fill(name);
  const toggle = dialog.getByRole("checkbox", { name: "Alert on this query" });
  await expect(toggle).not.toBeChecked();
  await expect(dialog.getByRole("textbox", { name: "Threshold" })).toBeHidden();
  await toggle.check();

  await dialog.getByRole("combobox", { name: "Comparator" }).selectOption("above");
  await dialog.getByRole("textbox", { name: "Threshold" }).fill("1000000");
  await dialog.getByRole("combobox", { name: "Window" }).selectOption("15m");
  await dialog.getByRole("combobox", { name: "Delivery" }).selectOption("webhook");
  await dialog.getByRole("textbox", { name: "Webhook URL" }).fill(RECEIVER);
  await expect(dialog).toContainText("Checked every minute");

  await dialog.getByRole("button", { name: "Send test" }).click();
  await expect(dialog.getByRole("status")).toHaveText("Test sent.");
  await expect.poll(() => receivedTests(name).length, { timeout: 15000 }).toBeGreaterThanOrEqual(1);
  expect(receivedTests(name)[0]).toMatchObject({
    version: 1,
    state: "ok",
    saved_query: { name, q: "service:worker level:error" },
    rule: { comparator: "above", threshold: 1000000, window: "15m" },
  });
  expect(receivedTests(name)[0].link).toContain("q=service%3Aworker");

  await dialog.getByRole("button", { name: "Save", exact: true }).click();
  await expect(dialog).toBeHidden();

  const alert = (await apiAlerts(request)).find((a) => a.name === name);
  expect(alert).toBeTruthy();
  created.push(alert.saved_query_id);
  expect(alert).toMatchObject({
    enabled: true,
    comparator: "above",
    threshold: 1000000,
    window: "15m",
    delivery: "webhook",
    target: RECEIVER,
    state: "ok",
    q: "service:worker level:error",
  });

  // Reopening the dialog starts with the alert off again.
  await saveButton(page).click();
  await expect(dialog.getByRole("checkbox", { name: "Alert on this query" })).not.toBeChecked();
  await page.keyboard.press("Escape");
});

test("checks the alert form before saving", async ({ page, request }) => {
  const name = uniqueName("Bad alert");
  await search(page, "level:error", "1h");
  await saveButton(page).click();
  const dialog = savePopover(page);
  await dialog.getByRole("textbox", { name: "Name" }).fill(name);
  await dialog.getByRole("checkbox", { name: "Alert on this query" }).check();
  await dialog.getByRole("textbox", { name: "Threshold" }).fill("5");
  await dialog.getByRole("combobox", { name: "Delivery" }).selectOption("script");
  await dialog.getByRole("textbox", { name: "Script path" }).fill("alert.sh");
  await dialog.getByRole("button", { name: "Save", exact: true }).click();
  await expect(dialog.getByRole("alert")).toHaveText("The script path must be absolute, starting with /.");
  await expect(dialog).toBeVisible();
  expect((await apiAlerts(request)).find((a) => a.name === name)).toBeUndefined();
  await page.keyboard.press("Escape");
});

test("lists, edits and tests alerts in Admin", async ({ page, request }) => {
  const name = uniqueName("Checkout 5xx");
  const res = await request.post("/api/saved-queries", {
    data: {
      name,
      query: { time_range: { from: "now-1h", to: "now" }, q: "service:api level:error" },
      alert: { comparator: "above", threshold: 999999, window: "5m", delivery: "webhook", target: RECEIVER },
    },
  });
  expect(res.status()).toBe(201);
  const { id } = await res.json();
  created.push(id);

  // #124: Alerts is its own Admin tab.
  await page.goto("/admin");
  await page.getByRole("navigation", { name: "Admin sections" }).getByRole("link", { name: /^Alerts/ }).click();
  await expect(page).toHaveURL(/\/admin\/alerts$/);
  await expect(alertsPane(page).getByRole("heading", { name: "Alerts" })).toBeVisible();
  await expect(alertsPane(page)).toContainText("Checked every minute");
  const row = alertRow(page, name);
  await expect(row).toContainText("> 999999 in 5m");
  await expect(row).toContainText("OK");
  await expect(row).toContainText(`Webhook · ${RECEIVER_HOST}:${receiver.address().port}`);
  await expect(row.getByRole("link", { name })).toHaveAttribute("href", /q=service%3Aapi/);

  // Edit the threshold and window in place.
  await row.getByRole("button", { name: `Edit alert for ${name}` }).click();
  const editor = alertsPane(page).getByRole("group", { name: `Alert for ${name}` });
  await editor.getByRole("textbox", { name: "Threshold" }).fill("888888");
  await editor.getByRole("combobox", { name: "Window" }).selectOption("1h");
  await editor.getByRole("button", { name: "Save", exact: true }).click();
  await expect(editor).toBeHidden();
  await expect(row).toContainText("> 888888 in 1h");
  const stored = (await apiAlerts(request)).find((a) => a.saved_query_id === id);
  expect(stored).toMatchObject({ threshold: 888888, window: "1h", enabled: true });

  // One test, then a test to every enabled alert.
  await row.getByRole("button", { name: "Send test" }).click();
  await expect(alertsPane(page).locator(".al-summary")).toHaveText(`${name}: Test sent.`);
  await alertsPane(page).getByRole("button", { name: "Send test to all" }).click();
  await expect(alertsPane(page).locator(".al-summary")).toHaveText(/^(Test sent\.|Sent \d+ tests\.|Sent \d+ of \d+ tests\..*)$/);
  await expect.poll(() => receivedTests(name).length, { timeout: 15000 }).toBeGreaterThanOrEqual(2);

  // Turning it off shows Off; deleting it removes the row and keeps the query.
  await row.getByRole("button", { name: `Edit alert for ${name}` }).click();
  await editor.getByRole("checkbox", { name: "Enabled" }).uncheck();
  await editor.getByRole("button", { name: "Save", exact: true }).click();
  await expect(row.locator(".al-state")).toHaveText("Off");
  await row.getByRole("button", { name: `Edit alert for ${name}` }).click();
  page.once("dialog", (d) => d.accept());
  await editor.getByRole("button", { name: "Delete alert" }).click();
  await expect(row).toHaveCount(0);
  const queries = (await (await request.get("/api/saved-queries")).json()).saved_queries;
  expect(queries.find((q) => q.id === id)).toBeTruthy();
});
