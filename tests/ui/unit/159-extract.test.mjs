// #159: the Extraction rules editor (159-extract.js).
import { describe, expect, it, vi } from "vitest";
import { loadApp } from "./load-app.mjs";

function state(over = {}) {
  return {
    source: "web app",
    revision: 7,
    mode: "edit",
    version: 0,
    maxPaths: 16,
    fields: [
      { name: "timestamp", readOnly: true, originLabel: "config file", hasRule: false, ignored: false, paths: ["ts"], fallback: "the ingest time" },
      { name: "message", readOnly: false, originLabel: "UI", hasRule: true, ignored: false, paths: ["msg", "message"], fallback: "empty" },
      { name: "service", readOnly: false, originLabel: "not set", hasRule: false, ignored: false, paths: [], fallback: "empty" },
    ],
    ...over,
  };
}

// fragment is what the server answers a preview with.
function fragment(result, rows = "<table><tr><td>row</td></tr></table>") {
  const attr = JSON.stringify(result).replace(/&/g, "&amp;").replace(/"/g, "&quot;");
  return `<div class="ex-preview-body" data-result="${attr}">${rows}</div>`;
}

function okResult(over = {}) {
  return {
    ok: true,
    errors: [],
    fields: { message: { hits: [3, 1], matched: 4, total: 5, matchedBefore: 3, totalBefore: 5, miss: "1 left empty" } },
    sample: { to: "2026-03-01T12:00:00Z", window: "24h", count: 5, repinned: false },
    stored: 5,
    pasted: 0,
    changed: 1,
    missed: 1,
    ...over,
  };
}

function editor(st = state()) {
  const app = loadApp(`
    <div id="sources-pane">
      <div id="root" data-source="web app" data-revision="7">
        <pre id="yaml">extract:\n  message:\n    - 'msg'\n</pre>
        <div id="preview"></div>
        <button id="opener">Open</button>
        <button id="save">Save rules</button>
        <button id="confirm">Confirm</button>
      </div>
    </div>`);
  const doc = app.document;
  app.window.htmx.ajax = vi.fn(() => Promise.resolve());
  const answers = [];
  app.window.fetch = vi.fn(() => {
    const next = answers.shift() || { status: 200, text: fragment(okResult()) };
    if (next.pending) return next.pending;
    return Promise.resolve({ status: next.status, text: () => Promise.resolve(next.text) });
  });
  const c = Object.assign(app.factories.extractRules(st), {
    $root: doc.getElementById("root"),
    $refs: {
      yaml: doc.getElementById("yaml"),
      preview: doc.getElementById("preview"),
      saveButton: doc.getElementById("save"),
      saveConfirm: doc.getElementById("confirm"),
      restoreConfirm: doc.getElementById("confirm"),
      confirmButton: doc.getElementById("confirm"),
    },
    $nextTick: (fn) => fn(),
  });
  const field = (name) => c.fields.find((f) => f.name === name);
  const posted = (i = -1) => new URLSearchParams(app.window.fetch.mock.calls.at(i)[1].body);
  return { ...app, c, doc, field, answers, posted };
}

describe("extractRules", () => {
  it("registers, and stays idle in the view", () => {
    const { c, window } = editor(null);
    expect(c.mode).toBe("view");
    c.init();
    expect(window.fetch).not.toHaveBeenCalled();
    expect(c.canSave()).toBe(false);
  });

  it("adds, removes and moves paths and knows what was edited", () => {
    const { c, field } = editor();
    const msg = field("message");
    expect(c.editedFields()).toEqual([]);
    c.move(msg, 0, 1);
    expect(msg.paths).toEqual(["message", "msg"]);
    expect(c.edited(msg)).toBe(true);
    c.move(msg, 1, -1);
    expect(c.edited(msg)).toBe(false);
    c.move(msg, 0, -1);
    expect(msg.paths).toEqual(["msg", "message"]);
    c.add(msg);
    expect(msg.paths).toEqual(["msg", "message", ""]);
    c.remove(msg, 0);
    expect(msg.paths).toEqual(["message", ""]);
    expect(c.footerText()).toBe("Unsaved changes in message. Editing version 7.");
    // A read-only field is never edited, whatever its paths.
    const ts = field("timestamp");
    ts.paths.push("x");
    expect(c.edited(ts)).toBe(false);
    clearTimeout(c._timer);
  });

  it("stops at the path cap", () => {
    const { c, field } = editor(state({ maxPaths: 3 }));
    const svc = field("service");
    expect(c.add(svc, "a")).toBe(true);
    expect(c.add(svc, "b")).toBe(true);
    expect(c.add(svc, "c")).toBe(true);
    expect(c.add(svc, "d")).toBe(false);
    expect(svc.paths).toEqual(["a", "b", "c"]);
    clearTimeout(c._timer);
  });

  it("posts only the edited fields, an emptied one as an empty list", () => {
    const { c, field } = editor();
    const msg = field("message");
    c.remove(msg, 1);
    c.remove(msg, 0);
    expect(c.rules()).toEqual({ message: [] });
    const body = c.previewBody(false);
    expect(JSON.parse(body.get("rules"))).toEqual({ message: [] });
    expect(body.get("revision")).toBe("7");
    expect(body.has("events")).toBe(false);
    expect(body.has("sample_to")).toBe(false);
    clearTimeout(c._timer);
  });

  it("reads a preview, keeps its pin and sends it back", async () => {
    const { c, field, doc, posted, window } = editor();
    await c.preview();
    expect(window.fetch.mock.calls[0][0]).toBe("/ui/admin/sources/web%20app/extract/preview");
    expect(doc.getElementById("preview").textContent).toBe("row");
    expect(c.pin).toEqual({ to: "2026-03-01T12:00:00Z", window: "24h" });
    const msg = field("message");
    expect(c.hitsAt(msg, 0)).toBe("3 hits");
    expect(c.hitsAt(msg, 1)).toBe("1 hit");
    expect(c.sampleText(msg)).toBe("4 of 5");
    expect(c.missText(msg)).toBe("1 left empty");
    expect(c.wasText(msg)).toBe("");

    c.pasted = '{"a":1}';
    c.view = "pasted";
    await c.preview();
    expect(posted().get("sample_to")).toBe("2026-03-01T12:00:00Z");
    expect(posted().get("sample_window")).toBe("24h");
    expect(posted().get("events")).toBe('{"a":1}');
    // Switching the view sends nothing and keeps the pin.
    c.view = "stored";
    expect(window.fetch).toHaveBeenCalledTimes(2);
    expect(c.pin.window).toBe("24h");

    // Refresh drops the pin.
    await c.refresh();
    expect(posted().has("sample_to")).toBe(false);
    expect(c.repinned).toBe(false);
  });

  it("takes a new pin and says so when the server replaced it", async () => {
    const { c, answers } = editor();
    await c.preview();
    answers.push({ status: 200, text: fragment(okResult({ sample: { to: "2026-03-02T00:00:00Z", window: "7d", count: 2, repinned: true } })) });
    await c.preview();
    expect(c.pin).toEqual({ to: "2026-03-02T00:00:00Z", window: "7d" });
    expect(c.repinned).toBe(true);
  });

  it("puts errors under their inputs and keeps the last preview", async () => {
    const { c, field, doc, answers } = editor();
    await c.preview();
    const msg = field("message");
    msg.paths[1] = "a..b";
    answers.push({
      status: 200,
      text: fragment({ ok: false, errors: [{ field: "message", index: 1, message: "Empty segment." }, { field: "service", index: -1, message: "Too many paths." }], fields: {}, sample: {} }, ""),
    });
    await c.preview();
    expect(c.errorAt(msg, 1)).toBe("Empty segment.");
    expect(c.errorAt(msg, 0)).toBe("");
    expect(field("service").fieldError).toBe("Too many paths.");
    expect(c.errorCount()).toBe(2);
    expect(c.errorSummary()).toBe("2 paths need fixing before you can save.");
    expect(c.canSave()).toBe(false);
    expect(doc.getElementById("preview").textContent).toBe("row");
    expect(c.sampleText(msg)).toBe("4 of 5");
  });

  it("keeps a stored path's error on a field that wasn't edited", async () => {
    const st = state();
    st.fields[1].errors = { 1: "Empty segment." };
    const { c, field, answers } = editor(st);
    const msg = field("message");
    // The first preview sends no rules, so the server returns no errors.
    await c.preview();
    expect(c.errorAt(msg, 1)).toBe("Empty segment.");
    expect(c.errorCount()).toBe(1);
    // Another field's edit can't be saved around it.
    field("service").paths.push("app");
    await c.preview();
    expect(c.errorAt(msg, 1)).toBe("Empty segment.");
    expect(c.canSave()).toBe(false);
    // Once the field is edited the server's answer is what counts.
    msg.paths[1] = "text";
    await c.preview();
    expect(c.errorCount()).toBe(0);
    expect(c.canSave()).toBe(true);
    // Back to what is stored: the stored error is back too.
    msg.paths[1] = msg.stored[1];
    answers.push({ status: 200, text: fragment(okResult()) });
    await c.preview();
    expect(c.errorAt(msg, 1)).toBe("Empty segment.");
  });

  it("drops a late answer to an older preview", async () => {
    const { c, answers, doc } = editor();
    let release;
    answers.push({ pending: new Promise((resolve) => (release = resolve)) });
    const first = c.preview();
    answers.push({ status: 200, text: fragment(okResult({ changed: 9 }), "<p>second</p>") });
    await c.preview();
    release({ status: 200, text: () => Promise.resolve(fragment(okResult({ changed: 1 }), "<p>first</p>")) });
    await first;
    expect(c.result.changed).toBe(9);
    expect(doc.getElementById("preview").textContent).toBe("second");
  });

  it("shows a failed preview's sentence", async () => {
    const { c, answers } = editor();
    answers.push({ status: 413, text: "The pasted events are too large to preview." });
    await c.preview();
    expect(c.message).toBe("The pasted events are too large to preview.");
    expect(c.result).toBeNull();
  });

  it("filters the preview's rows", () => {
    const { c } = editor();
    expect(c.rowShown("stored", true, false, false)).toBe(true);
    expect(c.rowShown("stored", false, false, false)).toBe(false);
    expect(c.rowShown("pasted", false, false, false)).toBe(false);
    c.filter = "all";
    expect(c.rowShown("stored", false, false, false)).toBe(true);
    c.filter = "missed";
    expect(c.rowShown("stored", true, false, false)).toBe(false);
    expect(c.rowShown("stored", false, true, false)).toBe(true);
    c.view = "pasted";
    expect(c.rowShown("pasted", false, false, false)).toBe(true);
    expect(c.rowShown("stored", false, true, false)).toBe(false);
  });

  it("adds a key picked in the sample to a field, once", () => {
    const { c, field, doc } = editor();
    const key = doc.createElement("button");
    key.dataset.path = 'k8s."app.io/name"';
    c.pickKey(key);
    expect(c.picked).toBe('k8s."app.io/name"');
    expect(c.editableFields().map((f) => f.name)).toEqual(["message", "service"]);
    c.addPicked(field("service"));
    expect(field("service").paths).toEqual(['k8s."app.io/name"']);
    expect(c.picked).toBe("");
    c.pickKey(key);
    c.addPicked(field("service"));
    expect(field("service").paths).toHaveLength(1);
    clearTimeout(c._timer);
  });

  it("copies the rules as YAML, quoting each path", async () => {
    const { c, field, window } = editor();
    const writeText = vi.fn(() => Promise.resolve());
    Object.defineProperty(window.navigator, "clipboard", { value: { writeText }, configurable: true });
    field("message").paths = ["it's", 'a."b.c"'];
    await c.copyYAML();
    expect(writeText).toHaveBeenCalledWith("extract:\n  message:\n    - 'it''s'\n    - 'a.\"b.c\"'\n");
    expect(c.copied).toBe(true);
    // An emptied rule is written as an empty list; an untouched field
    // with no rule is left out.
    field("message").paths = [];
    expect(c.yamlText()).toBe("extract:\n  message: []\n");
    expect(window.extractYAMLBlock([{ name: "host", paths: ["h"] }])).toBe("extract:\n  host:\n    - 'h'\n");
  });

  it("confirms a save with what changed, and saves from the footer's button", async () => {
    const { c, field, doc, window } = editor();
    const opener = doc.getElementById("opener");
    c.openSave({ currentTarget: opener });
    expect(c.dialog).toBe("");
    await c.preview();
    c.add(field("message"), "text");
    c.move(field("service"), 0, 0);
    expect(c.canSave()).toBe(false); // the edit's preview hasn't come back
    await c.preview();
    expect(c.canSave()).toBe(true);
    c.openSave({ currentTarget: opener });
    expect(c.dialog).toBe("save");
    expect(doc.activeElement.id).toBe("confirm");
    expect(c.saveLines()).toEqual(["message: 2 paths become 3. In the sample it matches 4 of 5, was 3 of 5."]);
    expect(c.saveWarnings()).toEqual(["message matched 4 of 5 sample events: 1 left empty."]);
    c.closeDialog();
    expect(doc.activeElement).toBe(opener);

    c.save();
    const [verb, url, opts] = window.htmx.ajax.mock.calls[0];
    expect(verb).toBe("PUT");
    expect(url).toBe("/ui/admin/sources/web%20app/extract");
    expect(opts.source.id).toBe("save");
    expect(opts.target).toBe("#sources-pane");
    expect(opts.values.revision).toBe(7);
    expect(JSON.parse(opts.values.rules)).toEqual({ message: ["msg", "message", "text"] });
  });

  it("describes a reorder in the save confirm", () => {
    const { c, field } = editor();
    c.move(field("message"), 0, 1);
    expect(c.saveLines()).toEqual(["message: the same 2 paths in a new order."]);
    clearTimeout(c._timer);
  });

  it("notes a save refused as stale and offers the current rules", () => {
    const { c, window } = editor();
    c.afterRequest({ detail: { xhr: { getResponseHeader: () => null } } });
    expect(c.stale).toBeNull();
    c.afterRequest({ detail: { xhr: { getResponseHeader: (n) => (n === "X-Extract-Stale" ? "9" : null) } } });
    expect(c.stale).toBe(9);
    c.reloadEdit();
    expect(window.htmx.ajax.mock.calls[0].slice(0, 2)).toEqual(["GET", "/ui/admin/sources/web%20app/extract/edit"]);
  });

  it("opens the restore and confirm dialogs and sends their writes", () => {
    const { c, doc, window } = editor();
    const opener = doc.getElementById("opener");
    opener.dataset.restore = JSON.stringify({ revision: 5, saved: "Dec 1", current: 7, next: 8, rows: [{ field: "message", now: ["msg"], after: [], hasNow: true, hasAfter: false }], ignored: [] });
    c.openRestore(opener, { currentTarget: opener });
    expect(c.dialog).toBe("restore");
    expect(c.restore.next).toBe(8);
    expect(c.pathsText(["a", "b"], true)).toBe("a, b");
    expect(c.pathsText([], true)).toBe("no paths");
    expect(c.pathsText([], false)).toBe("no UI rule");
    c.closeDialog();
    expect(doc.activeElement).toBe(opener);

    c.openConfirm("reset", "message", { currentTarget: opener });
    expect(c.confirm.sub).toBe("extract/message");
    expect(c.confirm.title).toBe("Reset message?");
    c.openConfirm("remove", "", { currentTarget: opener });
    expect(c.confirm.sub).toBe("extract");
    c.openConfirm("rule", "host", { currentTarget: opener });
    expect(c.confirm.action).toBe("Delete the UI rule");

    c.send("DELETE", c.confirm.sub, { revision: c.revision() }, doc.getElementById("confirm"));
    const [verb, url, opts] = window.htmx.ajax.mock.calls[0];
    expect([verb, url]).toEqual(["DELETE", "/ui/admin/sources/web%20app/extract/host"]);
    expect(opts.values).toEqual({ revision: 7 });
    expect(opts.source.id).toBe("confirm");
  });

  it("previews a saved version without sending rules", async () => {
    const { c, posted } = editor(state({ mode: "version", version: 5 }));
    await c.preview();
    expect(posted().get("version")).toBe("5");
    expect(posted().has("rules")).toBe(false);
    expect(c.canSave()).toBe(false);
    expect(c.footerText()).toBe("Looking at version 5. Nothing changes until you restore it.");
  });
});
