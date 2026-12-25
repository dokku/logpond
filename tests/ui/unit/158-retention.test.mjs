// #158: the retention policy editor's checks and helpers
// (158-retention.js). The server decides; these mirror its grammar,
// floors and caps so the row can say why before Review.
import { describe, expect, it } from "vitest";
import { loadApp } from "./load-app.mjs";

const SECTION = `<div id="retention-policy"><div class="r158" data-r158-locked="false">
  <p data-r158-message tabindex="-1">saved</p>
  <p data-auth-error>old error</p>
  <table><tbody>
    <tr data-r158-row="max_age"><td><div class="r158-editor">
      <input type="number" name="value" value="30" data-r158-number>
      <select name="unit" data-r158-unit><option value="h">hours</option><option value="d" selected>days</option></select>
      <input type="checkbox" name="no_limit" data-r158-no-limit-box>
    </div></td><td><button data-r158-edit>Edit</button><button data-r158-review>Review</button></td></tr>
    <tr data-r158-row="archive_before_delete"><td><div class="r158-editor">
      <input type="checkbox" name="value" value="true" checked>
    </div></td><td><button data-r158-edit>Edit</button></td></tr>
  </tbody></table>
  <h3 id="r158-review-heading" tabindex="-1">What changes at the next pass</h3>
</div></div>`;

describe("retention158Check", () => {
  it("accepts what the server accepts", () => {
    const { window } = loadApp();
    for (const [field, n, unit] of [
      ["max_age", "1", "h"],
      ["max_age", "30", "d"],
      ["max_age", "3650", "d"],
      ["max_age", "87600", "h"],
      ["max_size", "100", "MB"],
      ["max_size", "1", "GB"],
      ["max_size", "999999", "GB"],
    ]) {
      expect(window.retention158Check(field, n, unit, false), `${n}${unit}`).toBe("");
    }
  });

  it("names the floor, the cap and the grammar", () => {
    const { window } = loadApp();
    const check = window.retention158Check;
    expect(check("max_age", "0", "h", false)).toBe("Max age must be at least 1 hour. To keep data until the disk size limit, choose No limit.");
    expect(check("max_age", "0", "d", false)).toContain("at least 1 hour");
    expect(check("max_size", "99", "MB", false)).toBe("Max disk size must be at least 100MB.");
    expect(check("max_size", "0", "GB", false)).toBe("Max disk size must be at least 100MB.");
    expect(check("max_age", "3651", "d", false)).toBe("Max age must be at most 3650 days.");
    expect(check("max_age", "87601", "h", false)).toBe("Max age must be at most 3650 days.");
    expect(check("max_age", "1234567", "h", false)).toBe("Max age must be at most 3650 days.");
    expect(check("max_size", "1000000", "GB", false)).toBe("Max disk size must be at most 999999GB.");
    for (const bad of ["1.5", "-1", "07", "00", "1e3", "seven"]) {
      expect(check("max_age", bad, "d", false), bad).toContain("whole number of hours or days");
    }
    expect(check("max_size", "1.5", "GB", false)).toContain("whole number of MB or GB");
    expect(check("max_age", "7", "m", false)).toContain("whole number of hours or days");
    expect(check("max_age", "", "d", false)).toBe("Enter a number, or choose No limit.");
    expect(check("max_age", "  ", "d", false)).toBe("Enter a number, or choose No limit.");
  });

  it("has nothing to say about No limit or the checkbox field", () => {
    const { window } = loadApp();
    expect(window.retention158Check("max_age", "", "d", true)).toBe("");
    expect(window.retention158Check("max_age", "0", "h", true)).toBe("");
    expect(window.retention158Check("archive_before_delete", "", "", false)).toBe("");
  });
});

describe("retention158Value and retention158Split", () => {
  it("join and split the config syntax", () => {
    const { window } = loadApp();
    expect(window.retention158Value("29", "d")).toBe("29d");
    expect(window.retention158Value(" 500 ", "MB")).toBe("500MB");
    expect(window.retention158Value(null, "h")).toBe("h");
    expect(window.retention158Split("29d")).toEqual({ number: "29", unit: "d" });
    expect(window.retention158Split("20GB")).toEqual({ number: "20", unit: "GB" });
    expect(window.retention158Split("")).toEqual({ number: "", unit: "" });
  });
});

describe("retention158Focus", () => {
  function withFocus(want) {
    const { window, document } = loadApp(SECTION);
    const target = document.getElementById("retention-policy");
    if (want) target.firstElementChild.setAttribute("data-r158-focus", want);
    return { window, document, target };
  }

  it("focuses the review heading, the message or a row's Edit", () => {
    let { window, document, target } = withFocus("review");
    expect(window.retention158Focus(target)).toBe(true);
    expect(document.activeElement.id).toBe("r158-review-heading");
    ({ window, document, target } = withFocus("message"));
    expect(window.retention158Focus(target)).toBe(true);
    expect(document.activeElement.textContent).toBe("saved");
    ({ window, document, target } = withFocus("edit:archive_before_delete"));
    expect(window.retention158Focus(target)).toBe(true);
    expect(document.activeElement.closest("tr").getAttribute("data-r158-row")).toBe("archive_before_delete");
  });

  it("does nothing without a target it knows", () => {
    let { window, target } = withFocus("");
    expect(window.retention158Focus(target)).toBe(false);
    ({ window, target } = withFocus("edit:nope"));
    expect(window.retention158Focus(target)).toBe(false);
    expect(window.retention158Focus(null)).toBe(false);
  });

  it("runs on an afterSwap of the section only", () => {
    const { window, document, target } = withFocus("review");
    const fire = (el) => {
      const e = new window.Event("htmx:afterSwap");
      e.detail = { target: el };
      document.dispatchEvent(e);
    };
    fire(document.body);
    expect(document.activeElement.id).not.toBe("r158-review-heading");
    fire(target);
    expect(document.activeElement.id).toBe("r158-review-heading");
  });
});

describe("retentionPolicy158", () => {
  function setup() {
    const app = loadApp(SECTION);
    const root = app.document.querySelector(".r158");
    const c = app.component("retentionPolicy158", { $el: root, $root: root, $nextTick: (fn) => fn() });
    c.init();
    return { ...app, root, c };
  }

  it("opens one row at a time and not during a review", () => {
    const { c, root } = setup();
    c.edit("max_age");
    expect(c.open).toBe("max_age");
    c.edit("archive_before_delete");
    expect(c.open).toBe("max_age");
    c.cancel();
    expect(c.open).toBe("");
    root.setAttribute("data-r158-locked", "true");
    c.init();
    c.edit("max_age");
    expect(c.open).toBe("");
  });

  it("checks the row as it is typed and turns the inputs off for No limit", () => {
    const { c, root, document } = setup();
    c.edit("max_age");
    const num = root.querySelector("[data-r158-number]");
    const none = root.querySelector("[data-r158-no-limit-box]");
    expect(c.errors.max_age).toBe("");
    expect(document.activeElement).toBe(num);
    expect(root.querySelector("[data-auth-error]").hidden).toBe(true);
    num.value = "0";
    c.check("max_age");
    expect(c.errors.max_age).toContain("at least 1 hour");
    none.checked = true;
    c.check("max_age");
    expect(c.errors.max_age).toBe("");
    expect(num.disabled).toBe(true);
    expect(root.querySelector("[data-r158-unit]").disabled).toBe(true);
    // The checkbox row has nothing to check.
    c.check("archive_before_delete");
    expect(c.errors.archive_before_delete).toBeUndefined();
  });

  it("puts the row back on Cancel and focuses its Edit", () => {
    const { c, root, document } = setup();
    c.edit("max_age");
    const num = root.querySelector("[data-r158-number]");
    const none = root.querySelector("[data-r158-no-limit-box]");
    // The unit select is left alone: happy-dom moves the selected
    // attribute when a select's value is set, so it has no default to
    // go back to. retention158.spec.mjs covers it in a browser.
    num.value = "0";
    none.checked = true;
    c.check("max_age");
    c.cancel();
    expect(num.value).toBe("30");
    expect(none.checked).toBe(false);
    expect(c.errors).toEqual({});
    expect(document.activeElement.textContent).toBe("Edit");
    expect(document.activeElement.closest("tr").getAttribute("data-r158-row")).toBe("max_age");
  });

  it("reviews from Enter only when the row is valid", () => {
    const { c, root } = setup();
    let clicks = 0;
    root.querySelector("[data-r158-review]").addEventListener("click", () => clicks++);
    c.edit("max_age");
    root.querySelector("[data-r158-number]").value = "0";
    c.review("max_age");
    expect(clicks).toBe(0);
    root.querySelector("[data-r158-number]").value = "29";
    c.review("max_age");
    expect(clicks).toBe(1);
  });

  it("closes the confirm block before the row on Escape", () => {
    const { c } = setup();
    c.edit("max_age");
    c.confirming = true;
    c.ack = true;
    c.escape();
    expect(c.confirming).toBe(false);
    expect(c.ack).toBe(false);
    expect(c.open).toBe("max_age");
    c.escape();
    expect(c.open).toBe("");
  });
});
