// Quick filter actions on expanded result rows (PRD §7.12.3). "Filter to
// value" and "Exclude" add a token to the search bar and re-run the
// search, quoting the value the way facet checkboxes do
// (composeFacetToken). "Copy raw JSON" copies the row's raw payload.

// Index of `token` in `query` as a standalone top-level term: outside any
// parentheses or quotes, bounded by whitespace, and not an operand of
// AND, OR or NOT, so removing it leaves a valid query. -1 when absent.
function quickFilterFind(query, token) {
  const word = /^(AND|OR|NOT)$/i;
  for (let idx = query.indexOf(token); idx !== -1; idx = query.indexOf(token, idx + 1)) {
    const before = query.slice(0, idx);
    const after = query.slice(idx + token.length);
    if (/\S$/.test(before) || /^\S/.test(after)) continue;
    let depth = 0;
    let quoted = false;
    for (let i = 0; i < before.length; i++) {
      const c = before[i];
      if (quoted) {
        if (c === "\\") i++;
        else if (c === '"') quoted = false;
      } else if (c === '"') quoted = true;
      else if (c === "(") depth++;
      else if (c === ")") depth--;
    }
    if (quoted || depth !== 0) continue;
    const prev = before.trim().split(/\s+/).pop();
    const next = after.trim().split(/\s+/)[0];
    if (word.test(prev) || word.test(next)) continue;
    return idx;
  }
  return -1;
}

// The query after filtering to (or excluding) field:value. An opposite
// top-level token is dropped first, so excluding a value the search was
// filtered to swaps the filter instead of matching nothing, and a token
// already present is not added twice.
function quickFilterQuery(query, field, value, valueType, exclude) {
  // The token may already be in the query bare or quoted
  // (facetTokenForms); either form counts.
  const forms = facetTokenForms(field, value, valueType);
  const adds = forms.map((t) => (exclude ? "-" + t : t));
  const drops = forms.map((t) => (exclude ? t : "-" + t));
  let next = query.trim();
  for (const drop of drops) {
    const at = quickFilterFind(next, drop);
    if (at !== -1) {
      next = (next.slice(0, at) + next.slice(at + drop.length)).replace(/\s{2,}/g, " ").trim();
    }
  }
  if (adds.some((t) => quickFilterFind(next, t) !== -1)) return next;
  return next ? next + " " + adds[0] : adds[0];
}

// Writes the new query into the search bar and re-runs the search, the
// same way a facet checkbox does.
function quickFilterApply(btn) {
  const input = document.querySelector("input[name='q']");
  if (!input) return;
  const d = btn.dataset;
  input.value = quickFilterQuery(input.value, d.field, d.value, d.valueType, d.qfAction === "exclude");
  input.dispatchEvent(new Event("input", { bubbles: true }));
  const form = input.closest("form");
  if (form) htmx.trigger(form, "submit");
}

// Copies text to the clipboard. The async Clipboard API needs a secure
// context (https or localhost) and can be refused; otherwise, or then,
// fall back to a hidden textarea and execCommand.
function quickFilterWriteClipboard(text) {
  if (navigator.clipboard && window.isSecureContext) {
    return navigator.clipboard.writeText(text).catch(() => quickFilterExecCopy(text));
  }
  return quickFilterExecCopy(text);
}

function quickFilterExecCopy(text) {
  const ta = document.createElement("textarea");
  ta.value = text;
  ta.setAttribute("readonly", "");
  ta.style.position = "fixed";
  ta.style.opacity = "0";
  document.body.appendChild(ta);
  ta.select();
  let ok = false;
  try {
    ok = document.execCommand("copy");
  } catch {
    ok = false;
  }
  ta.remove();
  return ok ? Promise.resolve() : Promise.reject(new Error("copy failed"));
}

function quickFilterCopy(btn) {
  const detail = btn.closest(".row-detail");
  const pre = detail && detail.querySelector(".raw pre");
  if (!pre) return Promise.resolve();
  const label = btn.querySelector("[data-qf-copy-label]");
  const status = btn.parentElement.querySelector("[data-qf-copy-status]");
  const show = (text) => {
    if (label) label.textContent = text;
    if (status) status.textContent = text === "Copied" ? "Raw JSON copied to the clipboard" : text;
    clearTimeout(btn._qfTimer);
    btn._qfTimer = setTimeout(() => {
      if (label) label.textContent = "Copy raw JSON";
      if (status) status.textContent = "";
    }, 1500);
  };
  return quickFilterWriteClipboard(pre.textContent).then(
    () => show("Copied"),
    () => show("Copy failed"),
  );
}

document.addEventListener("click", (e) => {
  const target = e.target instanceof Element ? e.target : null;
  const action = target && target.closest("[data-qf-action]");
  if (action) {
    quickFilterApply(action);
    return;
  }
  const copy = target && target.closest("[data-qf-copy]");
  if (copy) quickFilterCopy(copy);
});
