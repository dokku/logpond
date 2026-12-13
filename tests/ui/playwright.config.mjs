// Playwright config for the UI test harness. Two projects share one
// stack, one Playwright pin and the fixtures in fixtures.mjs:
//
//   e2e          behavioural specs in e2e/, run by `make ui-test`
//   screenshots  the documentation captures, run by `make screenshots`
//
// See docs/internals/ui-tests.md.
import { defineConfig } from "@playwright/test";

const CI = Boolean(process.env.CI);

export default defineConfig({
  globalSetup: "./global-setup.mjs",
  outputDir: "test-results/artifacts",
  // Two workers keep the live tail specs well under the server's default
  // cap of 20 concurrent tail clients.
  workers: 2,
  forbidOnly: CI,
  grep: process.env.GREP ? new RegExp(process.env.GREP) : undefined,
  repeatEach: process.env.REPEAT_EACH ? Number(process.env.REPEAT_EACH) : undefined,
  reporter: [["list"], ["html", { outputFolder: "test-results/report", open: "never" }]],
  timeout: 60_000,
  expect: { timeout: 15_000 },
  use: {
    baseURL: (process.env.BASE_URL || "http://localhost:8080").replace(/\/$/, ""),
    viewport: { width: 1440, height: 900 },
    timezoneId: "UTC",
    locale: "en-US",
    actionTimeout: 15_000,
    navigationTimeout: 30_000,
  },
  projects: [
    {
      name: "e2e",
      testDir: "./e2e",
      retries: CI ? 1 : 0,
      use: { trace: "retain-on-failure" },
    },
    {
      name: "screenshots",
      testDir: "./screenshots",
      retries: 0,
      use: { deviceScaleFactor: 2 },
    },
  ],
});
