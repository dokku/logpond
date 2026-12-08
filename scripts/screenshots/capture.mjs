// Captures the documentation screenshots from a running Logpond that has
// been seeded by `demodata seed` and is being fed by `demodata feed`.
// Run it through `make screenshots`; see docs/internals/screenshots.md.
//
// Environment:
//   BASE_URL  Logpond URL (default http://localhost:8080)
//   OUT_DIR   where the .webp files are written (default ./out)
//   SHOTS     comma-separated subset of shot names to capture (default all)
//   THEMES    comma-separated subset of themes (default light,dark)

import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync } from "node:fs";
import { join } from "node:path";
import { chromium } from "playwright";

const BASE_URL = (process.env.BASE_URL || "http://localhost:8080").replace(/\/$/, "");
const OUT_DIR = process.env.OUT_DIR || "./out";
const THEMES = (process.env.THEMES || "light,dark").split(",").map((s) => s.trim()).filter(Boolean);
const WEBP_QUALITY = "90";
const TIMEOUT = 60_000;

// Each shot drives one page into the state worth showing. `viewport`
// overrides the default 1440x900 size; `fullPage` captures the whole
// scroll height instead of just the viewport.
const SHOTS = {
  search: {
    async prepare(page) {
      await runSearch(page, "service:api");
    },
  },
  "event-detail": {
    async prepare(page) {
      await runSearch(page, "level:error");
      const row = page.locator(".result-row").first();
      await row.locator(".row-toggle").click();
      await row.locator(".row-detail").waitFor({ state: "visible" });
    },
  },
  "live-tail": {
    async prepare(page) {
      await page.goto(`${BASE_URL}/tail`);
      const input = page.locator("input[name='q']");
      await input.fill("service:(api OR web OR billing)");
      // Close the autocomplete dropdown, which overlaps the controls row.
      await input.press("Escape");
      await page.getByRole("button", { name: "Start tail" }).click();
      await page.locator(".status-line", { hasText: "live" }).waitFor();
      await page.waitForFunction(() => document.querySelectorAll("#tail-events .tail-row").length >= 20, null, {
        timeout: TIMEOUT,
      });
      // Let the "new row" highlight on the latest batch fade out.
      await page.waitForTimeout(1200);
    },
  },
  admin: {
    // Tall enough for every section plus the top of the segment list; a
    // full-page capture of 24 segments is unwieldy in the docs.
    viewport: { width: 1440, height: 1600 },
    async prepare(page) {
      await page.goto(`${BASE_URL}/admin`);
      await page.locator("#segment-table tbody tr td", { hasText: "sealed" }).first().waitFor();
    },
  },
};

const selected = (process.env.SHOTS || Object.keys(SHOTS).join(","))
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);
for (const name of selected) {
  if (!SHOTS[name]) {
    console.error(`unknown shot ${JSON.stringify(name)}; known: ${Object.keys(SHOTS).join(", ")}`);
    process.exit(2);
  }
}

async function runSearch(page, query) {
  await page.goto(`${BASE_URL}/`);
  await page.locator("select[name='time_preset']").selectOption("24h");
  const input = page.locator("input[name='q']");
  await input.fill(query);
  // Close the autocomplete dropdown so it neither covers the Search
  // button nor shows up in the capture.
  await input.press("Escape");
  await page.getByRole("button", { name: "Search", exact: true }).click();
  await page.locator("#results .result-rows .result-row").first().waitFor();
  await page.locator("#facets .facet").first().waitFor();
  await page.locator("#suggestions").waitFor({ state: "hidden" });
}

async function capture(browser, theme, name) {
  const shot = SHOTS[name];
  const context = await browser.newContext({
    viewport: shot.viewport || { width: 1440, height: 900 },
    deviceScaleFactor: 2,
    colorScheme: theme,
    timezoneId: "UTC",
    locale: "en-US",
  });
  await context.addInitScript((t) => {
    try {
      window.localStorage.setItem("logpond.theme", t);
    } catch {
      // Storage unavailable: the colorScheme emulation still applies.
    }
  }, theme);
  context.setDefaultTimeout(TIMEOUT);

  const page = await context.newPage();
  try {
    await shot.prepare(page);
    // Park the pointer away from hover styles.
    await page.mouse.move(0, 0);

    const png = join(OUT_DIR, `${name}-${theme}.png`);
    const webp = join(OUT_DIR, `${name}-${theme}.webp`);
    await page.screenshot({ path: png, fullPage: Boolean(shot.fullPage), animations: "disabled" });
    execFileSync("cwebp", ["-quiet", "-q", WEBP_QUALITY, png, "-o", webp]);
    rmSync(png);
    console.log(`wrote ${webp}`);
  } finally {
    await context.close();
  }
}

async function waitForServer() {
  const deadline = Date.now() + TIMEOUT;
  for (;;) {
    try {
      const res = await fetch(`${BASE_URL}/healthz`);
      if (res.ok) return;
    } catch {
      // not up yet
    }
    if (Date.now() > deadline) throw new Error(`${BASE_URL}/healthz did not become ready`);
    await new Promise((r) => setTimeout(r, 1000));
  }
}

mkdirSync(OUT_DIR, { recursive: true });
await waitForServer();

const browser = await chromium.launch();
let failed = false;
try {
  for (const theme of THEMES) {
    for (const name of selected) {
      try {
        await capture(browser, theme, name);
      } catch (err) {
        failed = true;
        console.error(`failed to capture ${name} (${theme}): ${err.message}`);
      }
    }
  }
} finally {
  await browser.close();
}
process.exit(failed ? 1 : 0);
