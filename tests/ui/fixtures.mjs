// Shared fixtures and helpers for the e2e and screenshots projects.
//
// Every spec imports `test` and `expect` from here, not from
// @playwright/test, so it picks up:
//
//   theme          option: when set ("light" or "dark"), seeds
//                  localStorage["logpond.theme"] and the prefers-color-scheme
//                  media feature before the first navigation. Unset leaves
//                  the page on its default "auto" theme.
//   consoleErrors  auto fixture: fails the test if the page logged a console
//                  error or threw an uncaught exception. On its own this
//                  catches whole classes of breakage, such as Alpine
//                  components that never registered.
import { test as base, expect } from "@playwright/test";

export { expect };

export const test = base.extend({
  theme: [null, { option: true }],

  page: async ({ page, theme }, use) => {
    if (theme) {
      await page.emulateMedia({ colorScheme: theme });
      await page.addInitScript((t) => {
        try {
          window.localStorage.setItem("logpond.theme", t);
        } catch {
          // Storage unavailable: the media emulation still applies.
        }
      }, theme);
    }
    await use(page);
  },

  consoleErrors: [
    async ({ page }, use) => {
      const errors = [];
      page.on("console", (msg) => {
        if (msg.type() === "error") {
          const loc = msg.location();
          errors.push(`console.error: ${msg.text()}${loc.url ? ` (${loc.url}:${loc.lineNumber})` : ""}`);
        }
      });
      page.on("pageerror", (err) => errors.push(`uncaught: ${err.message}`));
      await use(errors);
      expect(errors, "the page logged errors").toEqual([]);
    },
    { auto: true },
  ],
});

// Runs `action` and waits until htmx has replaced the contents of
// `target`. A marker element is planted first; an innerHTML swap removes
// it, so this never mistakes the previous result for the new one.
export async function waitForSwap(page, target, action) {
  await page.locator(target).evaluate((el) => {
    const marker = document.createElement("i");
    marker.className = "pw-stale";
    marker.hidden = true;
    el.appendChild(marker);
  });
  await action();
  await expect(page.locator(`${target} .pw-stale`)).toHaveCount(0);
}

// Runs a search from the Search view. Leaves the suggestion dropdown
// closed so it covers neither the Search button nor the results.
export async function search(page, query, preset = "24h") {
  await page.goto("/");
  await page.locator("select[name='time_preset']").selectOption(preset);
  const input = page.locator("input[name='q']");
  await input.fill(query);
  await input.press("Escape");
  await waitForSwap(page, "#results", () => page.getByRole("button", { name: "Search", exact: true }).click());
  await expect(page.locator("#suggestions")).toBeHidden();
}

// Expands the i-th result row and returns its locator once its detail
// has loaded (#142: the detail loads from /ui/event/{id} on the first
// open).
export async function openRow(page, i = 0) {
  const row = page.locator("#results .result-row").nth(i);
  await row.locator(".row-toggle").click();
  await expect(row.locator(".row-detail")).toBeVisible();
  await expect(row.locator(".row-detail .lp142-skeleton")).toHaveCount(0);
  await expect(row.locator(".row-detail .attrs")).toBeVisible();
  return row;
}

// Opens the live tail, types `filter`, and starts tailing. Resolves once
// the status reads live.
export async function startTail(page, filter) {
  await page.goto("/tail");
  const input = page.locator("input[name='q']");
  await input.fill(filter);
  // Close the autocomplete dropdown, which overlaps the controls row.
  await input.press("Escape");
  await page.getByRole("button", { name: "Start tail" }).click();
  await expect(page.locator(".status-line")).toContainText("live");
}

// The service names of every row currently in the live tail.
export async function tailServices(page) {
  return page.locator("#tail-events .tail-row .svc").allTextContents();
}
