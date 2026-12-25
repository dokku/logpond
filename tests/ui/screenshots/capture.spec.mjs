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
import { AUTH_URL, signInAdmin, signInAs } from "../e2e/auth157-setup.mjs";

const OUT_DIR = process.env.OUT_DIR || "./out";
const WEBP_QUALITY = "90";

// Each shot drives one page into the state worth showing. `viewport`
// overrides the default 1440x900 size; `fullPage` captures the whole
// scroll height instead of just the viewport, `timezone` sets the browser's
// time zone (default UTC), `keepPointer` leaves the mouse where
// prepare() put it, for shots that show a hover, and `cleanup` undoes
// what prepare() changed on the stack, after the capture or a failure.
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
  // The Admin tabs: Overview (Storage, Retention, Archive), Segments, Facets.
  admin: {
    viewport: { width: 1440, height: 680 },
    async prepare(page) {
      await page.goto("/admin");
      await page.getByRole("heading", { name: "Retention policy" }).waitFor();
    },
  },
  "admin-segments": {
    // Tall enough for the top of the segment list; a full-page capture of
    // 24 segments is unwieldy in the docs.
    viewport: { width: 1440, height: 1100 },
    async prepare(page) {
      await page.goto("/admin/segments");
      await page.locator("#segment-table tbody tr td", { hasText: "sealed" }).first().waitFor();
    },
  },
  "admin-facets": {
    viewport: { width: 1440, height: 800 },
    async prepare(page) {
      await page.goto("/admin/facets");
      await page.locator("#facet-table tbody tr").first().waitFor();
    },
  },
  // Phase 17 and later: one shot per user-facing feature, ordered by ticket.
  // #37 saved queries
  "saved-queries": {
    async prepare(page) {
      for (const [name, q, from] of [
        ["API errors", "service:api level:error", "now-24h"],
        ["Payment gateway timeouts", "service:billing @msg:timeout", "now-6h"],
        ["Slow checkout requests", "@http.endpoint:/checkout @http.status_code:>=500", "now-1h"],
      ]) {
        // A rerun on the same stack answers 409; the entry is already there.
        await page.request.post("/api/saved-queries", { data: { name, query: { q, time_range: { from, to: "now" } } } });
      }
      await searchWithFacets(page, "service:api level:error");
      await page.getByRole("button", { name: "Saved", exact: true }).click();
      await page.getByRole("region", { name: "Saved queries" }).locator(".sq-item").first().waitFor();
    },
  },
  // #80 alerts: the save dialog's alert section, then the Admin list.
  "alert-dialog": {
    async prepare(page) {
      await searchWithFacets(page, "service:worker level:error");
      await page.getByRole("button", { name: "Save query", exact: true }).click();
      const dialog = page.getByRole("dialog", { name: "Save query" });
      await dialog.getByRole("textbox", { name: "Name" }).fill("Worker errors");
      await dialog.getByRole("checkbox", { name: "Alert on this query" }).check();
      await dialog.getByRole("combobox", { name: "Comparator" }).selectOption("above");
      await dialog.getByRole("textbox", { name: "Threshold" }).fill("50");
      await dialog.getByRole("combobox", { name: "Window" }).selectOption("5m");
      await dialog.getByRole("combobox", { name: "Delivery" }).selectOption("webhook");
      await dialog.getByRole("textbox", { name: "Webhook URL" }).fill("https://hooks.example.com/logpond");
    },
  },
  "alerts-page": {
    viewport: { width: 1440, height: 400 },
    async prepare(page) {
      // A rerun on the same stack answers 409; the alert is already there.
      for (const [name, q, threshold, window] of [
        ["Worker errors", "service:worker level:error", 50, "5m"],
        ["Checkout 5xx", "service:api @http.status_code:>=500", 200, "15m"],
      ]) {
        await page.request.post("/api/saved-queries", {
          data: {
            name,
            query: { q, time_range: { from: "now-1h", to: "now" } },
            alert: { comparator: "above", threshold, window, delivery: "webhook", target: "https://hooks.example.com/logpond" },
          },
        });
      }
      await page.goto("/alerts");
      await page.locator("#alerts-pane tr.al-item").first().waitFor();
    },
  },
  // #38 filter-tree editor
  "filter-tree": {
    async prepare(page) {
      await searchWithFacets(page, "service:api (level:error OR @http.status_code:>=500) -host:dokku-03");
      await page.getByRole("button", { name: "Advanced" }).click();
      await page.locator(".ft38-tree").waitFor();
    },
  },
  // #39 rehydrate banner, on the archive stack
  "rehydrate-banner": {
    async prepare(page) {
      const base = process.env.ARCHIVE_URL;
      if (!base) throw new Error("ARCHIVE_URL is not set; run through make screenshots");
      await page.goto(`${base}/?range=7d`);
      await page.locator("#results .rh39").waitFor();
      await page.locator("#results .hist46-plot").waitFor();
      await page.locator("#results .result-row").first().waitFor();
    },
  },
  // #156 the rehydrate dialog on an archived segment, on the archive
  // stack. Nothing is submitted.
  "rehydrate-dialog": {
    viewport: { width: 1440, height: 800 },
    async prepare(page) {
      const base = archiveBase();
      await page.goto(`${base}/admin/segments`);
      await page.locator(".segments-filter select").selectOption("archived");
      const open = page.locator("#segment-table [data-rh156-open='rehydrate']").first();
      await open.waitFor();
      await open.click();
      await page.getByRole("dialog").getByRole("radio", { name: /^7 days/ }).waitFor();
    },
  },
  // #156 the Extend dialog on a rehydrated segment, next to one kept
  // until removed. Both are evicted again after the capture, so the
  // rehydrate-banner shot of the next theme sees the same span.
  "rehydrate-extend": {
    viewport: { width: 1440, height: 800 },
    async prepare(page) {
      const base = archiveBase();
      const res = await page.request.get(`${base}/api/segments?state=archived&limit=1000`);
      const [timed, pinned] = (await res.json()).segments.slice(-2).map((s) => s.id);
      page.rh156Evict = [timed, pinned];
      for (const body of [{ segment_id: timed, ttl_days: 7 }, { segment_id: pinned, persistent: true }]) {
        const started = await page.request.post(`${base}/api/rehydrate`, { data: body });
        if (!started.ok()) {
          throw new Error(`POST /api/rehydrate: ${started.status()} ${started.statusText()}: ${await started.text()}`);
        }
        const job = await started.json();
        await expect
          .poll(
            async () => {
              const res = await page.request.get(`${base}/api/jobs/${job.job_id}`);
              if (!res.ok()) throw new Error(`GET /api/jobs/${job.job_id}: ${res.status()} ${res.statusText()}: ${await res.text()}`);
              return (await res.json()).state;
            },
            { timeout: 30_000 },
          )
          .toBe("completed");
      }
      await page.goto(`${base}/admin/segments`);
      await page.locator(".segments-filter select").selectOption("rehydrated");
      const extend = page.getByRole("button", { name: `Extend ${timed}` });
      await extend.waitFor();
      await page.locator(`#segment-${pinned}`).waitFor();
      await extend.click();
      await page.getByRole("dialog").getByRole("radio", { name: /^7 days, until / }).waitFor();
    },
    async cleanup(page) {
      for (const id of page.rh156Evict || []) {
        await page.request.delete(`${archiveBase()}/api/rehydrated/${id}`);
      }
    },
  },
  // #40 local/UTC toggle: a New York browser reading local time.
  timezone: {
    timezone: "America/New_York",
    async prepare(page) {
      await searchWithFacets(page, "service:api");
      await expect(page.locator("#results time[data-ts]").first()).toHaveText(/ E[SD]T$/);
    },
  },
  // #43 shareable URLs: the More menu
  "search-share": {
    async prepare(page) {
      await searchWithFacets(page, "service:api level:error");
      await page.getByRole("button", { name: "More", exact: true }).click();
      await page.getByRole("menuitem", { name: /Copy link/ }).waitFor();
    },
  },
  // #44 view in context
  "view-in-context": {
    async prepare(page) {
      await searchWithFacets(page, "level:error");
      const row = await openRow(page, 0);
      await row.getByRole("button", { name: "View in context" }).click();
      await page.locator("#vic-drawer .vic-original .result-row").waitFor();
    },
  },
  // #45 quick filter actions: hover an attribute of an expanded row
  "quick-filters": {
    keepPointer: true,
    async prepare(page) {
      await searchWithFacets(page, "level:error");
      const row = await openRow(page, 0);
      const dd = row.locator(".attrs dt", { hasText: /^dokku\.app$/ }).locator("xpath=following-sibling::dd[1]");
      await dd.hover();
      await expect(dd.getByRole("button", { name: /^Filter to / })).toBeVisible();
    },
  },
  // #46 histogram: hover a bar
  histogram: {
    keepPointer: true,
    async prepare(page) {
      await searchWithFacets(page, "level:error");
      const plot = page.locator("#results .hist46-plot");
      await plot.waitFor();
      const box = await plot.boundingBox();
      await page.mouse.move(box.x + box.width * 0.62, box.y + box.height / 2);
      await expect(page.locator("#results .hist46-tip")).toBeVisible();
    },
  },
  // #47 export: the menu open
  export: {
    async prepare(page) {
      await searchWithFacets(page, "level:error");
      await page.getByRole("button", { name: "Export", exact: true }).click();
      await page.getByRole("menu", { name: "Export results" }).waitFor();
    },
  },
  // #78 density: the Display panel, Comfortable chosen
  density: {
    async prepare(page) {
      await searchWithFacets(page, "service:api");
      await page.getByRole("button", { name: "Display" }).click();
      await page.getByRole("radio", { name: "Comfortable" }).check();
      await expect(page.locator("html")).toHaveClass(/\bdensity-comfortable\b/);
    },
  },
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
  // #154 promoted fields: the facet header menu, then the Admin card with
  // its dialog suggesting a type.
  "facet-menu": {
    async prepare(page) {
      await searchWithFacets(page, "service:api");
      await page.getByRole("button", { name: "Endpoint facet options" }).click();
      await page.getByRole("menuitem", { name: "Promote this field" }).waitFor();
    },
  },
  "promoted-fields": {
    viewport: { width: 1440, height: 900 },
    async prepare(page) {
      await page.goto("/admin/facets");
      const card = page.locator("#promoted-pane");
      await card.locator("tr[data-promoted-field]").first().waitFor();
      await card.getByRole("button", { name: "+ Promote field" }).click();
      const dialog = card.getByRole("dialog");
      await dialog.getByRole("textbox").fill("attributes.duration_ms");
      await dialog.locator(".pf154-badge-ok:visible").waitFor();
    },
  },
  // #155 built-in facet caps: level's UI cap overridden by config, and
  // host's cap being edited.
  "facet-caps": {
    viewport: { width: 1440, height: 560 },
    async prepare(page) {
      await page.request.patch("/api/facets/level", { data: { cardinality_cap: 25 } });
      await page.goto("/admin/facets");
      const host = page.locator('#facet-table tr[data-facet-name="host"]');
      await page.locator('#facet-table tr[data-facet-name="level"] .fc155-badge').waitFor();
      await host.getByRole("button", { name: "Edit cap for host" }).click();
      await host.getByRole("spinbutton", { name: "Cap for host" }).fill("200");
    },
    async cleanup(page) {
      await page.request.patch("/api/facets/level", { data: { cardinality_cap: 0 } });
    },
  },
  // #157 sign-in: shots with `auth` run against the logpond-auth stack.
  "sign-in": {
    auth: true,
    viewport: { width: 1440, height: 700 },
    async prepare(page) {
      await page.goto("/login");
      await page.getByLabel("Username").fill("vera");
    },
  },
  "password-change": {
    auth: true,
    viewport: { width: 1440, height: 800 },
    async prepare(page) {
      // A fresh person each run, so the forced change always shows.
      await signInAdmin(page);
      const name = `jo-${Date.now().toString(36)}`;
      const temp = "a temporary password 157";
      const res = await page.request.post("/api/admin/users", { data: { username: name, kind: "person", role: "viewer", password: temp } });
      expect(res.status()).toBe(201);
      await page.context().clearCookies();
      await signInAs(page, name, temp);
      await page.getByLabel("New password", { exact: true }).fill("correct horse battery staple");
      await page.getByLabel("Confirm new password").fill("correct horse battery staple");
    },
  },
  users: {
    auth: true,
    viewport: { width: 1440, height: 800 },
    async prepare(page) {
      await signInAdmin(page);
      await authSeedUsers(page);
      await page.goto("/admin/users");
      await page.locator(".users-row", { hasText: "prometheus" }).click();
      await page.locator("#users-detail-title", { hasText: "prometheus" }).waitFor();
    },
  },
  "account-tokens": {
    auth: true,
    viewport: { width: 1440, height: 700 },
    async prepare(page) {
      await signInAdmin(page);
      await page.goto("/account");
      const tokens = page.locator(".tokens-card");
      await tokens.getByRole("button", { name: "+ Create token" }).click();
      await tokens.getByLabel("Name").fill(`laptop-${Date.now().toString(36)}`);
      await tokens.getByRole("button", { name: "Create", exact: true }).click();
      await tokens.locator(".token-secret").waitFor();
    },
  },
  "audit-log": {
    auth: true,
    viewport: { width: 1440, height: 900 },
    async prepare(page) {
      await signInAdmin(page);
      await authSeedUsers(page);
      await page.goto("/admin/audit?q=action%3Auser.*");
      await page.locator("#audit-rows .audit-action", { hasText: "user.create" }).first().click();
      await page.locator("#audit-entry-title").waitFor();
    },
  },
  // #160 the Admin Sources tab, against the logpond-sources160 stack
  // (`baseURL`): config, env and UI tokens on default, with a conflict
  // and a revoked token.
  "admin-sources": {
    baseURL: process.env.SOURCES_URL,
    viewport: { width: 1440, height: 1000 },
    async prepare(page) {
      await page.goto("/admin/sources?source=default");
      await page.locator("#sources-pane .src-table").first().waitFor();
    },
  },
  // #159 a source's Extraction rules in the edit form, with the live
  // preview and one unsaved change.
  "admin-sources-rules": {
    baseURL: process.env.SOURCES_URL,
    viewport: { width: 1440, height: 1500 },
    async prepare(page) {
      await page.goto("/admin/sources?source=default&tab=rules");
      await page.getByRole("button", { name: "Edit rules" }).click();
      await page.locator(".ex-preview-table").waitFor();
      await page.getByRole("button", { name: "+ Add path" }).nth(0).click();
      await page.getByLabel("level path 2", { exact: true }).fill("severity");
      await page.locator(".ex-preview-table tr.ex-changed").first().waitFor();
      await page.getByLabel("level path 2", { exact: true }).blur();
    },
  },
};

// The users the #157 shots show. A rerun answers 409; they are there.
async function authSeedUsers(page) {
  for (const data of [
    { username: "vera", kind: "person", role: "viewer", password: "a temporary password 157" },
    { username: "sam", kind: "person", role: "admin", password: "a temporary password 157" },
    { username: "prometheus", kind: "service", role: "viewer" },
  ]) {
    await page.request.post("/api/admin/users", { data });
  }
  const users = (await (await page.request.get("/api/admin/users")).json()).users;
  const prom = users.find((u) => u.username === "prometheus");
  if (prom && prom.token_count === 0) {
    await page.request.post(`/api/admin/users/${prom.id}/tokens`, { data: { name: "scrape", read_only: true } });
  }
}

function archiveBase() {
  const base = process.env.ARCHIVE_URL;
  if (!base) throw new Error("ARCHIVE_URL is not set; run through make screenshots");
  return base;
}

async function searchWithFacets(page, query) {
  await search(page, query);
  await page.locator("#results .result-rows .result-row").first().waitFor();
  await page.locator("#facets .facet").first().waitFor();
  // The histogram loads in its own request after the results.
  await page.locator("#results .hist46-plot").waitFor();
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
        if (shot.timezone) test.use({ timezoneId: shot.timezone });
        if (shot.auth) test.use({ baseURL: AUTH_URL });
        if (shot.baseURL) test.use({ baseURL: shot.baseURL });
        test(name, async ({ page }) => {
          try {
            await shot.prepare(page);
            // Park the pointer away from hover styles.
            if (!shot.keepPointer) await page.mouse.move(0, 0);
            const png = join(OUT_DIR, `${name}-${theme}.png`);
            const webp = join(OUT_DIR, `${name}-${theme}.webp`);
            await page.screenshot({ path: png, fullPage: Boolean(shot.fullPage), animations: "disabled" });
            execFileSync("cwebp", ["-quiet", "-q", WEBP_QUALITY, png, "-o", webp]);
            rmSync(png);
          } finally {
            // A shot that changes the stack puts it back.
            if (shot.cleanup) await shot.cleanup(page);
          }
        });
      });
    }
  });
}
