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
