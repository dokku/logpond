// #37: saved queries. "Save query" next to Search saves the query and
// time range under a name (a taken name shows an inline error), and the
// "Saved" picker beside the time range loads, runs and deletes them.
// The stack is shared by every spec and worker, so each test uses its
// own names and removes what it created.
import { expect, search, test, waitForSwap } from "../fixtures.mjs";

const created = [];

// A name no other test or run uses.
function uniqueName(label) {
  return `${label} ${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
}

// Saves a query through the API and returns its id.
async function apiSave(request, name, query, freeze = false) {
  const res = await request.post("/api/saved-queries", { data: { name, freeze_times: freeze, query } });
  expect(res.status()).toBe(201);
  const { id } = await res.json();
  created.push(id);
  return id;
}

async function apiList(request) {
  const res = await request.get("/api/saved-queries");
  expect(res.ok()).toBe(true);
  return (await res.json()).saved_queries;
}

const saveButton = (page) => page.getByRole("button", { name: "Save query", exact: true });
const savedButton = (page) => page.getByRole("button", { name: "Saved", exact: true });
const savePopover = (page) => page.getByRole("dialog", { name: "Save query" });
const savedPanel = (page) => page.getByRole("region", { name: "Saved queries" });
const entry = (page, name) => savedPanel(page).locator(".sq-item").filter({ hasText: name });

test.afterEach(async ({ request }) => {
  while (created.length) await request.delete(`/api/saved-queries/${created.pop()}`);
});

test("saves the current query and rejects a taken name inline", async ({ page, request, consoleErrors }) => {
  const name = uniqueName("API errors");
  await search(page, "level:error", "24h");

  await saveButton(page).click();
  await expect(saveButton(page)).toHaveAttribute("aria-expanded", "true");
  const nameInput = savePopover(page).getByRole("textbox", { name: "Name" });
  await expect(nameInput).toBeFocused();
  await nameInput.fill(name);
  await savePopover(page).getByRole("button", { name: "Save", exact: true }).click();
  await expect(savePopover(page)).toBeHidden();
  await expect(saveButton(page)).toBeFocused();

  const saved = (await apiList(request)).find((q) => q.name === name);
  expect(saved).toBeTruthy();
  created.push(saved.id);
  expect(saved.query).toEqual({ q: "level:error", time_range: { from: "now-24h", to: "now" } });

  await savedButton(page).click();
  await expect(entry(page, name)).toContainText("level:error · 24h");
  await page.keyboard.press("Escape");
  await expect(savedPanel(page)).toBeHidden();
  await expect(savedButton(page)).toBeFocused();

  // The same name again: the popover stays open with the error.
  await saveButton(page).click();
  await nameInput.fill(name);
  await nameInput.press("Enter");
  await expect(savePopover(page).getByRole("alert")).toHaveText(`A saved query named "${name}" already exists.`);
  await expect(savePopover(page)).toBeVisible();
  await expect(nameInput).toHaveAttribute("aria-invalid", "true");
  expect((await apiList(request)).filter((q) => q.name === name)).toHaveLength(1);
  // Chromium logs every 4xx response as a console error; the 409 is the
  // expected answer here, so drop that one line and keep the rest.
  const conflict = consoleErrors.findIndex((e) => /status of 409/.test(e));
  expect(conflict).toBeGreaterThanOrEqual(0);
  consoleErrors.splice(conflict, 1);

  await page.keyboard.press("Escape");
  await expect(savePopover(page)).toBeHidden();
  await expect(saveButton(page)).toBeFocused();
});

test("freeze times stores the absolute range", async ({ page, request }) => {
  const name = uniqueName("Frozen");
  await search(page, "level:warn", "6h");
  await saveButton(page).click();
  await savePopover(page).getByRole("textbox", { name: "Name" }).fill(name);
  await savePopover(page).getByRole("checkbox", { name: /Freeze times/ }).check();
  await savePopover(page).getByRole("button", { name: "Save", exact: true }).click();
  await expect(savePopover(page)).toBeHidden();

  const saved = (await apiList(request)).find((q) => q.name === name);
  created.push(saved.id);
  const { from, to } = saved.query.time_range;
  expect(Date.parse(to) - Date.parse(from)).toBe(6 * 3600e3);
});

test("picking a saved query loads its query and range and runs it", async ({ page, request }) => {
  const relative = uniqueName("Last day errors");
  const absolute = uniqueName("Window");
  await apiSave(request, relative, { time_range: { from: "now-24h", to: "now" }, q: "level:error" });
  await apiSave(request, absolute, { time_range: { from: "2026-04-01T10:00:00Z", to: "2026-04-02T10:30:00Z" }, q: "service:api" });

  await page.goto("/");
  await savedButton(page).click();
  await expect(entry(page, absolute)).toContainText("service:api · Apr 1");
  await waitForSwap(page, "#results", () => entry(page, absolute).locator(".sq-load").click());
  await expect(savedPanel(page)).toBeHidden();
  await expect(page.locator("select[name='time_preset']")).toHaveValue("custom");
  await expect(page.locator("input[name='from']")).toHaveValue("2026-04-01T10:00");
  await expect(page.locator("input[name='to']")).toHaveValue("2026-04-02T10:30");
  await expect(page.locator("input[name='q']")).toHaveValue("service:api");

  // Keyboard: open the picker, the first entry takes focus, arrows move.
  await savedButton(page).focus();
  await page.keyboard.press("Enter");
  await expect(savedPanel(page).locator(".sq-load").first()).toBeFocused();
  const target = entry(page, relative).locator(".sq-load");
  for (let i = 0; i < 50 && !(await target.evaluate((el) => el === document.activeElement)); i++) {
    await page.keyboard.press("ArrowDown");
  }
  await expect(target).toBeFocused();
  await waitForSwap(page, "#results", () => page.keyboard.press("Enter"));
  await expect(page.locator("select[name='time_preset']")).toHaveValue("24h");
  await expect(page.locator("input[name='from']")).toBeHidden();
  await expect(page.locator("input[name='q']")).toHaveValue("level:error");
  await expect(page.locator("#results .result-row").first()).toBeVisible();
});

test("deletes a saved query from the picker", async ({ page, request }) => {
  const name = uniqueName("Delete me");
  const id = await apiSave(request, name, { time_range: { from: "now-1h", to: "now" }, q: "" });

  await page.goto("/");
  await savedButton(page).click();
  await expect(entry(page, name)).toContainText("all events · 1h");
  await savedPanel(page).getByRole("button", { name: `Delete ${name}` }).click();
  await expect(entry(page, name)).toHaveCount(0);
  expect((await apiList(request)).some((q) => q.id === id)).toBe(false);
});
