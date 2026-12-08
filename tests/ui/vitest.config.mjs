// Vitest config for the app.js unit tests in unit/. Each test builds its
// own happy-dom Window (see unit/load-app.mjs), so the runner itself
// stays in the node environment. Only unit/ is included: the Playwright
// *.spec.mjs files in e2e/ and screenshots/ must never run here.
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    environment: "node",
    include: ["unit/**/*.test.mjs"],
    env: { TZ: "UTC" },
  },
});
