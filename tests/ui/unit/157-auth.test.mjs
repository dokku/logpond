// #157: the password checklist, Generate, and the creator grouping the
// saved-query, facet-set and alert lists share (157-auth.js).
import { describe, expect, it } from "vitest";
import { loadApp } from "./load-app.mjs";

const SIGNED_IN = `<header class="topbar" data-user-id="u-me"></header>`;

const items = [
  { id: "a", name: "mine", created_by: { id: "u-me", name: "me" } },
  { id: "b", name: "theirs", created_by: { id: "u-x", name: "xavi" } },
  { id: "c", name: "old", created_by: null },
  { id: "d", name: "gone", created_by: { id: "u-gone", name: "" } },
  { id: "e", name: "mine too", created_by: { id: "u-me", name: "me" } },
];

describe("creator grouping", () => {
  it("is one unlabelled group with sign-in off", () => {
    const { window } = loadApp();
    const groups = window.authGroupByCreator(items);
    expect(groups).toHaveLength(1);
    expect(groups[0].label).toBe("");
    expect(window.authCreatorNote(items[1])).toBe("");
  });

  it("groups Yours, Others and Before sign-in", () => {
    const { window } = loadApp(SIGNED_IN);
    const groups = window.authGroupByCreator(items);
    expect(groups.map((g) => g.label)).toEqual(["Yours", "Others", "Before sign-in"]);
    expect(groups[0].items.map((i) => i.id)).toEqual(["a", "e"]);
    expect(groups[1].items.map((i) => i.id)).toEqual(["b", "d"]);
    expect(window.authCreatorNote(items[1])).toBe("by xavi");
    expect(window.authCreatorNote(items[3])).toBe("by deleted user");
    expect(window.authCreatorNote(items[0])).toBe("");
    expect(window.authCreatorNote(items[2])).toBe("");
  });

  it("leaves empty groups out and marks each group's first item", () => {
    const { window } = loadApp(SIGNED_IN);
    const only = items.filter((i) => i.created_by && i.created_by.id === "u-me");
    expect(window.authGroupByCreator(only).map((g) => g.label)).toEqual(["Yours"]);
    const { order, heads } = window.authGroupHeads(items);
    expect(order.map((i) => i.id)).toEqual(["a", "e", "b", "d", "c"]);
    expect(heads).toEqual({ a: "Yours", b: "Others", c: "Before sign-in" });
  });

  it("filters the Alerts page to Mine", () => {
    const { window, factories } = loadApp(SIGNED_IN);
    const alerts = items.map((i) => ({ ...i, saved_query_id: i.id }));
    const all = Object.assign(factories.alertsAdmin(false), { items: alerts });
    expect(all.visible()).toHaveLength(5);
    expect(all.groupHead(all.visible()[2])).toBe("Others");
    const mine = Object.assign(factories.alertsAdmin(true), { items: alerts });
    expect(mine.visible().map((a) => a.id)).toEqual(["a", "e"]);
    expect(window.authCreatorNote(alerts[1])).toBe("by xavi");
  });
});

describe("passwords", () => {
  it("generates four dash-joined groups from the alphabet", () => {
    const { window } = loadApp();
    const pw = window.authGeneratePassword();
    expect(pw).toMatch(/^[a-km-np-zA-HJ-NP-Z2-9]{4}(-[a-km-np-zA-HJ-NP-Z2-9]{4}){3}$/);
    expect(window.authGeneratePassword((b) => b.fill(0))).toBe("aaaa-aaaa-aaaa-aaaa");
    expect(window.authGeneratePassword()).not.toBe(pw);
  });

  it("checks the rules as the user types", () => {
    const { factories } = loadApp();
    const voluntary = factories.passwordChecklist(false);
    Object.assign(voluntary, { current: "an old password", next: "short", confirm: "" });
    expect(voluntary.longEnough()).toBe(false);
    expect(voluntary.matches()).toBe(false);
    Object.assign(voluntary, { next: "an old password", confirm: "an old password" });
    expect(voluntary.longEnough()).toBe(true);
    expect(voluntary.differs()).toBe(false);
    expect(voluntary.matches()).toBe(true);
    voluntary.next = "a brand new password";
    expect(voluntary.differs()).toBe(true);
    expect(voluntary.matches()).toBe(false);

    // A forced change can't see the temporary password; the server checks.
    const forced = factories.passwordChecklist(true);
    forced.next = "anything at all";
    expect(forced.differs()).toBe(true);
    // Length counts characters, not UTF-16 units.
    forced.next = "😀".repeat(11);
    expect(forced.longEnough()).toBe(false);
  });
});

// #412: htmx doesn't swap a 403 in, so the page has to say why it is empty.
describe("refused requests", () => {
  const respond = (window, status, responseText) => {
    const el = window.document.querySelector("form");
    el.dispatchEvent(new window.CustomEvent("htmx:responseError", { bubbles: true, detail: { xhr: { status, responseText } } }));
  };

  it("shows one error for a page's refused requests", () => {
    const { window, document } = loadApp(`<main><form></form></main>`);
    const text = "cross-origin request refused; <b>have it pass</b> the Host header";
    respond(window, 403, text + "\n");
    respond(window, 403, text + "\n");
    const boxes = document.querySelectorAll("main > .inline-error[role=alert]");
    expect(boxes).toHaveLength(1);
    expect(boxes[0].textContent).toBe(text);
    respond(window, 403, 'this Logpond does not answer to the host name "x"\n');
    expect(document.querySelectorAll(".inline-error")).toHaveLength(1);
    expect(boxes[0].textContent).toContain("does not answer");
  });

  it("removes the error when a request works again", () => {
    const { window, document } = loadApp(`<main><form></form></main>`);
    const el = document.querySelector("form");
    const send = (verb, status) => {
      const detail = { xhr: { status, responseText: "cross-origin request refused" }, requestConfig: { verb } };
      if (status >= 400) el.dispatchEvent(new window.CustomEvent("htmx:responseError", { bubbles: true, detail }));
      el.dispatchEvent(new window.CustomEvent("htmx:afterRequest", { bubbles: true, detail }));
      return document.querySelectorAll(".inline-error").length;
    };
    expect(send("post", 200)).toBe(0);
    expect(send("post", 403)).toBe(1);
    expect(send("post", 500)).toBe(1);
    expect(send("post", 0)).toBe(1);
    // GETs pass behind the proxy that has the POSTs refused.
    expect(send("get", 200)).toBe(1);
    expect(send("post", 200)).toBe(0);
    expect(send("get", 403)).toBe(1);
    expect(send("get", 200)).toBe(0);
  });

  // #423: or the next GET that works would remove the note while POSTs
  // are still refused.
  it("keeps what a refused POST said when a GET is refused too", () => {
    const { window, document } = loadApp(`<main><form></form></main>`);
    const el = document.querySelector("form");
    const send = (verb, status, responseText) => {
      const detail = { xhr: { status, responseText }, requestConfig: { verb } };
      if (status >= 400) el.dispatchEvent(new window.CustomEvent("htmx:responseError", { bubbles: true, detail }));
      el.dispatchEvent(new window.CustomEvent("htmx:afterRequest", { bubbles: true, detail }));
      return [...document.querySelectorAll(".inline-error")].map((b) => b.textContent);
    };
    const post = "cross-origin request refused; a POST";
    const get = "cross-origin request refused; a GET";
    expect(send("post", 403, post)).toEqual([post]);
    expect(send("get", 403, get)).toEqual([post]);
    expect(send("get", 200, "")).toEqual([post]);
    expect(send("post", 200, "")).toEqual([]);
    // A refused POST does replace what a GET said.
    expect(send("get", 403, get)).toEqual([get]);
    expect(send("post", 403, post)).toEqual([post]);
    expect(send("get", 200, "")).toEqual([post]);
  });

  it("leaves other errors alone", () => {
    const { window, document } = loadApp(`<main><form></form></main>`);
    respond(window, 403, "you need the admin role\n");
    respond(window, 500, "cross-origin request refused");
    expect(document.querySelectorAll(".inline-error")).toHaveLength(0);
  });
});
