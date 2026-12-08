// Waits for Logpond's /healthz before any test runs. Under docker compose
// the logpond service is already healthy, so this matters when pointing
// BASE_URL at a server started some other way.
const TIMEOUT = 60_000;

export default async function globalSetup(config) {
  const baseURL = config.projects[0].use.baseURL;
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
