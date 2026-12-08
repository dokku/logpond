// The Advanced filter-tree editor (#38, PRD §14.2): the search bar's
// query shown as pills and bracketed groups, two-way bound to the bar.
import { expect, search, test, waitForSwap } from "../fixtures.mjs";

const input = (page) => page.locator("input[name='q']");
const tree = (page) => page.locator(".ft38-tree");
const pop = (page) => page.locator(".ft38-pop");
const pill = (page, label) => tree(page).getByRole("button", { name: label, exact: true });

async function openEditor(page) {
  const toggle = page.getByRole("button", { name: "Advanced" });
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await toggle.click();
  await expect(toggle).toHaveAttribute("aria-expanded", "true");
  await expect(tree(page)).toBeVisible();
}

async function cells(page, cls) {
  return new Set((await page.locator(`#results .result-row .row-toggle ${cls}`).allTextContents()).map((s) => s.trim()));
}

// Fills the condition popover and applies it, waiting for the search it runs.
async function applyCondition(page, { field, op, value }) {
  const p = pop(page);
  await expect(p).toBeVisible();
  if (field !== undefined) await p.getByLabel("Field").fill(field);
  if (op !== undefined) await p.getByLabel("Operator").selectOption(op);
  if (value !== undefined) await p.getByLabel("Value").fill(value);
  await waitForSwap(page, "#results", () => p.getByRole("button", { name: "Apply" }).click());
  await expect(p).toBeHidden();
}

test("a typed query appears as a tree", async ({ page }) => {
  await search(page, "service:api (level:error OR @http.status_code:>=500) -host:nope");
  await openEditor(page);
  for (const label of ["service = api", "level = error", "@http.status_code >= 500", "host = nope"]) {
    await expect(pill(page, label)).toBeVisible();
  }
  await expect(tree(page).locator(".ft38-group")).toHaveCount(1);
  await expect(tree(page).locator(".ft38-group > .ft38-op")).toHaveText("OR");
  await expect(tree(page).getByRole("button", { name: "Change AND to OR" })).toHaveText(["AND", "AND NOT"]);

  // Typing in the search bar rebuilds the open tree.
  await input(page).fill("level:warn");
  await expect(pill(page, "level = warn")).toBeVisible();
  await expect(tree(page).locator(".ft38-leaf")).toHaveCount(1);
});

test("editing a pill updates the search bar and the results", async ({ page }) => {
  await search(page, "level:error");
  await openEditor(page);
  await pill(page, "level = error").click();
  await expect(pop(page).getByLabel("Field")).toBeFocused();
  await applyCondition(page, { value: "warn" });
  await expect(input(page)).toHaveValue("level:warn");
  await expect(pill(page, "level = warn")).toBeFocused();
  expect(await cells(page, ".level-chip")).toEqual(new Set(["WARN"]));

  // Escape closes the popover without a change and returns focus.
  await pill(page, "level = warn").press("Enter");
  await expect(pop(page)).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(pop(page)).toBeHidden();
  await expect(pill(page, "level = warn")).toBeFocused();
  await expect(input(page)).toHaveValue("level:warn");
});

test("add and remove a leaf and a group", async ({ page }) => {
  await search(page, "level:error");
  await openEditor(page);

  await tree(page).getByRole("button", { name: "+ add" }).click();
  await pop(page).getByRole("button", { name: "Add condition" }).click();
  await applyCondition(page, { field: "service", value: "api" });
  await expect(input(page)).toHaveValue("level:error service:api");
  expect(await cells(page, ".svc")).toEqual(new Set(["api"]));

  await tree(page).getByRole("button", { name: "+ add" }).click();
  await pop(page).getByRole("button", { name: "Add group" }).click();
  await applyCondition(page, { field: "level", value: "warn" });
  const group = tree(page).locator(".ft38-group");
  await expect(group).toHaveCount(1);
  await group.getByRole("button", { name: "Add to or change this OR group" }).click();
  await pop(page).getByRole("button", { name: "Add condition" }).click();
  await applyCondition(page, { field: "level", value: "info" });
  await expect(input(page)).toHaveValue("level:error service:api (level:warn OR level:info)");

  await waitForSwap(page, "#results", () => tree(page).getByRole("button", { name: "Remove level = error" }).click());
  await expect(input(page)).toHaveValue("service:api (level:warn OR level:info)");
  expect(await cells(page, ".svc")).toEqual(new Set(["api"]));
  const levels = await cells(page, ".level-chip");
  expect([...levels].every((l) => l === "WARN" || l === "INFO")).toBe(true);

  await group.getByRole("button", { name: "Add to or change this OR group" }).click();
  await waitForSwap(page, "#results", () => pop(page).getByRole("button", { name: "Remove group" }).click());
  await expect(input(page)).toHaveValue("service:api");
  await expect(tree(page).locator(".ft38-group")).toHaveCount(0);
});

test("a connector changes its group's operator and NOT wraps a condition", async ({ page }) => {
  await search(page, "level:error level:warn");
  await openEditor(page);
  await waitForSwap(page, "#results", () => tree(page).getByRole("button", { name: "Change AND to OR" }).click());
  await expect(input(page)).toHaveValue("level:error OR level:warn");
  expect([...(await cells(page, ".level-chip"))].every((l) => l === "ERROR" || l === "WARN")).toBe(true);

  await pill(page, "level = warn").click();
  await pop(page).getByLabel("Exclude (NOT)").check();
  await waitForSwap(page, "#results", () => pop(page).getByRole("button", { name: "Apply" }).click());
  await expect(input(page)).toHaveValue("level:error OR -level:warn");
});
