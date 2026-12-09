// Waits for Logpond's /healthz before any test runs. Under docker compose
// the logpond service is already healthy, so this matters when pointing
// BASE_URL at a server started some other way. With AUTH_URL set it also
// waits for the sign-in stack and does the bootstrap admin's forced
// password change once, before any worker starts (#157).
import { AUTH_URL, ensureAdminPassword } from "./e2e/auth157-setup.mjs";

const TIMEOUT = 60_000;

export default async function globalSetup(config) {
  await waitHealthy(config.projects[0].use.baseURL);
  if (AUTH_URL) {
    await waitHealthy(AUTH_URL);
    await ensureAdminPassword(AUTH_URL);
  }
}

async function waitHealthy(baseURL) {
  const deadline = Date.now() + TIMEOUT;
  for (;;) {
    try {
      const res = await fetch(`${baseURL}/healthz`);
      if (res.ok) return;
    } catch {
      // not up yet
    }
    if (Date.now() > deadline) throw new Error(`${baseURL}/healthz did not become ready`);
    await new Promise((r) => setTimeout(r, 1000));
  }
}
