// Sign-in helpers for the #157 specs and captures, against the
// logpond-auth service (AUTH_URL). global-setup.mjs does the bootstrap
// admin's forced change once, before any worker starts, so specs only
// ever sign in with ADMIN_PASSWORD.

export const AUTH_URL = (process.env.AUTH_URL || "").replace(/\/$/, "");
export const ADMIN_USER = "admin";
export const BOOTSTRAP_PASSWORD = "bootstrap password 157";
export const ADMIN_PASSWORD = "a much better password 157";

// signInForm posts the credentials as a browser form and returns the
// session cookie header, or "" when sign-in failed.
export async function signInForm(baseURL, username, password) {
  const res = await fetch(`${baseURL}/login`, {
    method: "POST",
    redirect: "manual",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ username, password }).toString(),
  });
  const cookie = (res.headers.getSetCookie?.() || [])
    .map((c) => c.split(";")[0])
    .find((c) => /^(__Host-)?logpond_session=./.test(c));
  return res.status === 303 && cookie ? cookie : "";
}

// ensureAdminPassword moves the bootstrap admin to ADMIN_PASSWORD. It
// does nothing when ADMIN_PASSWORD already works (a reused stack).
export async function ensureAdminPassword(baseURL) {
  if (await signInForm(baseURL, ADMIN_USER, ADMIN_PASSWORD)) return;
  const cookie = await signInForm(baseURL, ADMIN_USER, BOOTSTRAP_PASSWORD);
  if (!cookie) throw new Error("auth setup: neither admin password works");
  const res = await fetch(`${baseURL}/api/account/password`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Cookie: cookie },
    body: JSON.stringify({ new_password: ADMIN_PASSWORD }),
  });
  if (res.status !== 204) throw new Error(`auth setup: forced change answered ${res.status}`);
}

// signInAs signs a Playwright page in through the sign-in form.
export async function signInAs(page, username, password) {
  await page.goto(`${AUTH_URL}/login`);
  await page.getByLabel("Username").fill(username);
  await page.getByLabel("Password", { exact: true }).fill(password);
  await page.getByRole("button", { name: "Sign in" }).click();
  await page.waitForURL((u) => !u.pathname.startsWith("/login"));
}

// signInAdmin signs the page in as the admin.
export async function signInAdmin(page) {
  await signInAs(page, ADMIN_USER, ADMIN_PASSWORD);
}
