// #287: the Admin import form asks GET /ui/admin/import/check before it
// uploads. Only a 409 with X-Import-Refused is a refusal; an HX-Redirect
// is followed; anything else uploads. The listener lives in
// 287-import-check.js; htmx:confirm is dispatched the way htmx 2 does.
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

const PAGE = `<form data-import-check hx-post="/ui/admin/import">
  <input type="file" name="parquet"><input type="file" name="manifest">
  <button type="submit" class="btn btn-primary">Upload</button>
</form>
<div id="import-result"></div>
<div id="storage" hx-get="/ui/admin/storage"></div>`;

const REFUSAL = `<div class="import-result"><div class="inline-error">Import failed: disk is nearly full</div></div>`;

function response(status, headers = {}, body = "", type = "basic") {
  return {
    status,
    type,
    headers: { get: (h) => headers[h] ?? null },
    text: async () => body,
  };
}

function setup(sizes = [1000, 24]) {
  const app = loadApp(PAGE);
  const { window, document } = app;
  const form = document.querySelector("form");
  const [parquet, manifest] = form.querySelectorAll("input[type=file]");
  Object.defineProperty(parquet, "files", { value: [{ size: sizes[0] }] });
  Object.defineProperty(manifest, "files", { value: [{ size: sizes[1] }] });
  const navigate = vi.fn();
  window.importCheck287.navigate = navigate;
  let resolve, reject;
  window.fetch = vi.fn(
    () =>
      new Promise((res, rej) => {
        resolve = res;
        reject = rej;
      }),
  );
  const submit = (elt = form) => {
    const detail = { elt, issueRequest: vi.fn() };
    const ev = new window.CustomEvent("htmx:confirm", { bubbles: true, cancelable: true, detail });
    elt.dispatchEvent(ev);
    return { ev, detail };
  };
  return {
    ...app,
    form,
    button: form.querySelector("button"),
    result: document.getElementById("import-result"),
    navigate,
    submit,
    answer: (r) => resolve(r),
    fail: () => reject(new TypeError("network")),
  };
}

const settle = () => new Promise((r) => setTimeout(r, 0));

describe("Import check before uploading (#287)", () => {
  it("asks with the files' total size, then uploads on 204", async () => {
    const t = setup([1000, 24]);
    const { ev, detail } = t.submit();
    expect(ev.defaultPrevented).toBe(true);
    expect(t.window.fetch).toHaveBeenCalledTimes(1);
    const [url, opts] = t.window.fetch.mock.calls[0];
    expect(url).toBe("/ui/admin/import/check?bytes=1024");
    expect(opts.redirect).toBe("manual");
    expect(opts.headers["HX-Request"]).toBe("true");
    t.answer(response(204));
    await settle();
    expect(detail.issueRequest).toHaveBeenCalledWith(true);
    expect(t.result.innerHTML).toBe("");
  });

  it("shows a refusal and does not upload", async () => {
    const t = setup();
    const { detail } = t.submit();
    t.answer(response(409, { "X-Import-Refused": "true" }, REFUSAL));
    await settle();
    expect(detail.issueRequest).not.toHaveBeenCalled();
    expect(t.result.textContent).toContain("Import failed: disk is nearly full");
  });

  it("follows an HX-Redirect and does not upload", async () => {
    for (const [status, to] of [
      [401, "/login?next=%2Fadmin%2Fsegments"],
      [403, "/account/password"],
    ]) {
      const t = setup();
      const { detail } = t.submit();
      t.answer(response(status, { "HX-Redirect": to }));
      await settle();
      expect(t.navigate).toHaveBeenCalledWith(to);
      expect(detail.issueRequest).not.toHaveBeenCalled();
      expect(t.result.innerHTML).toBe("");
    }
  });

  it("uploads on any other answer", async () => {
    const others = [
      response(200, {}, "<html>sign in</html>"),
      response(409, {}, "not a refusal"),
      response(0, {}, "", "opaqueredirect"),
      response(401),
      response(500),
    ];
    for (const r of others) {
      const t = setup();
      const { detail } = t.submit();
      t.answer(r);
      await settle();
      expect(detail.issueRequest).toHaveBeenCalledWith(true);
      expect(t.result.innerHTML).toBe("");
      expect(t.navigate).not.toHaveBeenCalled();
    }
  });

  it("uploads when the check fails to answer", async () => {
    const t = setup();
    const { detail } = t.submit();
    t.fail();
    await settle();
    expect(detail.issueRequest).toHaveBeenCalledWith(true);
  });

  it("disables the button while the check runs and enables it after", async () => {
    for (const r of [response(204), response(409, { "X-Import-Refused": "true" }, REFUSAL), response(401, { "HX-Redirect": "/login" })]) {
      const t = setup();
      t.submit();
      expect(t.button.disabled).toBe(true);
      t.answer(r);
      await settle();
      expect(t.button.disabled).toBe(false);
    }
    const t = setup();
    t.submit();
    t.fail();
    await settle();
    expect(t.button.disabled).toBe(false);
  });

  it("ignores a second submit while the check runs", async () => {
    const t = setup();
    const first = t.submit();
    const second = t.submit();
    expect(second.ev.defaultPrevented).toBe(true);
    expect(t.window.fetch).toHaveBeenCalledTimes(1);
    t.answer(response(204));
    await settle();
    expect(first.detail.issueRequest).toHaveBeenCalledTimes(1);
    expect(second.detail.issueRequest).not.toHaveBeenCalled();
  });

  it("ignores a submit while the upload runs", () => {
    const t = setup();
    t.form.classList.add("htmx-request");
    const { ev, detail } = t.submit();
    expect(ev.defaultPrevented).toBe(true);
    expect(t.window.fetch).not.toHaveBeenCalled();
    expect(detail.issueRequest).not.toHaveBeenCalled();
  });

  it("leaves other requests alone", () => {
    const t = setup();
    const { ev } = t.submit(t.document.getElementById("storage"));
    expect(ev.defaultPrevented).toBe(false);
    expect(t.window.fetch).not.toHaveBeenCalled();
  });
});
