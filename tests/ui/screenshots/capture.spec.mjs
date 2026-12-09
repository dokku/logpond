// Captures the documentation screenshots in docs/images/ from a Logpond
// seeded by `demodata seed` and fed by `demodata feed`. Run it through
// `make screenshots`; see docs/internals/ui-tests.md.
//
// Environment:
//   OUT_DIR  where the .webp files are written (default ./out)
//   SHOTS    comma-separated subset of shot names to capture (default all)
//   THEMES   comma-separated subset of themes (default light,dark)
import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync } from "node:fs";
import { join } from "node:path";
import { expect, openRow, search, startTail, test } from "../fixtures.mjs";

const OUT_DIR = process.env.OUT_DIR || "./out";
const WEBP_QUALITY = "90";

// Each shot drives one page into the state worth showing. `viewport`
// overrides the default 1440x900 size; `fullPage` captures the whole
// scroll height instead of just the viewport.
const SHOTS = {
  search: {
    async prepare(page) {
      await searchWithFacets(page, "service:api");
    },
  },
  "event-detail": {
    async prepare(page) {
      await searchWithFacets(page, "level:error");
      await openRow(page, 0);
    },
  },
  "live-tail": {
    async prepare(page) {
      await startTail(page, "service:(api OR web OR billing)");
      await expect.poll(() => page.locator("#tail-events .tail-row").count(), { timeout: 60_000 }).toBeGreaterThanOrEqual(20);
      // Let the "new row" highlight on the latest batch fade out.
      await page.waitForTimeout(1200);
    },
  },
  admin: {
    // Tall enough for every section plus the top of the segment list; a
    // full-page capture of 24 segments is unwieldy in the docs.
    viewport: { width: 1440, height: 1600 },
    async prepare(page) {
      await page.goto("/admin");
      await page.locator("#segment-table tbody tr td", { hasText: "sealed" }).first().waitFor();
    },
  },
  // Phase 17: each ticket adds its shots directly under its own line, so
  // tickets merged in any order never edit the same lines.
  // #37 saved queries
  // #38 filter-tree editor
  // #39 rehydrate banner
  // #40 local/UTC toggle
  // #43 shareable URLs
  // #44 view in context
  // #45 quick filter actions
  // #46 histogram
  // #47 export
  // #79 saved facet sets
  "facet-sets": {
    async prepare(page) {
      await searchWithFacets(page, "level:(error OR warn)");
      await page.getByRole("button", { name: "Facet set: All facets, customize" }).click();
      const panel = page.getByRole("region", { name: "Customize facets" });
      await panel.locator(".fs79-row").first().waitFor();
      await panel.getByRole("checkbox", { name: "Host", exact: true }).uncheck();
      await panel.getByRole("checkbox", { name: "Source", exact: true }).uncheck();
      await panel.getByRole("button", { name: "Move Level up" }).click();
      await panel.getByRole("button", { name: "Expand Service by default" }).click();
      await panel.getByRole("textbox", { name: "Set name" }).fill("Incidents");
      await panel.getByRole("textbox", { name: "Set name" }).blur();
    },
  },
};

async function searchWithFacets(page, query) {
  await search(page, query);
  await page.locator("#results .result-rows .result-row").first().waitFor();
  await page.locator("#facets .facet").first().waitFor();
}

function list(env, fallback) {
  return (env || fallback)
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

const themes = list(process.env.THEMES, "light,dark");
const shots = list(process.env.SHOTS, Object.keys(SHOTS).join(","));
for (const name of shots) {
  if (!SHOTS[name]) {
    throw new Error(`unknown shot ${JSON.stringify(name)}; known: ${Object.keys(SHOTS).join(", ")}`);
  }
}

mkdirSync(OUT_DIR, { recursive: true });

for (const theme of themes) {
  test.describe(theme, () => {
    test.use({ theme });
    for (const name of shots) {
      const shot = SHOTS[name];
      test.describe(() => {
        if (shot.viewport) test.use({ viewport: shot.viewport });
        test(name, async ({ page }) => {
          await shot.prepare(page);
          // Park the pointer away from hover styles.
          await page.mouse.move(0, 0);
          const png = join(OUT_DIR, `${name}-${theme}.png`);
          const webp = join(OUT_DIR, `${name}-${theme}.webp`);
          await page.screenshot({ path: png, fullPage: Boolean(shot.fullPage), animations: "disabled" });
          execFileSync("cwebp", ["-quiet", "-q", WEBP_QUALITY, png, "-o", webp]);
          rmSync(png);
        });
      });
    }
  });
}
