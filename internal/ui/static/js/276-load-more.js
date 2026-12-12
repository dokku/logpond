// #276: Load more appends the next page to #result-rows and swaps its
// own control out of band.
//
// While it loads, #results stops being a live region, so a screen
// reader hears the short #results-status line the answer fills in
// rather than every new row; the next search turns it back on.
//
// The guard sits on the list itself, since htmx fires beforeSwap on it
// and a detached list (a search ran meanwhile) no longer reaches
// document: a stale answer is dropped, so it cannot replace the new
// search's control. An error answer (marked by HX-Retarget) is shown in
// place of the button, 4xx and 5xx included.
//
// After the swap, focus goes to the first row added, or the last row
// when none was (an empty last page or an error), since the button that
// had focus is gone.

let loadMore276;

document.addEventListener("htmx:beforeRequest", (e) => {
  const d = e.detail;
  const results = document.getElementById("results");
  if (!results) return;
  if (d.elt.matches && d.elt.matches("[data-load-more]")) {
    results.setAttribute("aria-live", "off");
    // Cleared, so the same line for the next page is announced again.
    const status = document.getElementById("results-status");
    if (status) status.textContent = "";
    const list = d.target;
    list.addEventListener("htmx:beforeSwap", (ev) => {
      const s = ev.detail;
      if (!list.isConnected) {
        s.shouldSwap = false;
        return;
      }
      if (s.xhr.status >= 400 && s.xhr.getResponseHeader("HX-Retarget")) {
        s.shouldSwap = true;
        s.isError = false;
      }
      loadMore276 = { elt: d.elt, list, last: list.lastElementChild };
    }, { once: true });
  } else if (d.target === results) {
    results.setAttribute("aria-live", "polite");
  }
});

document.addEventListener("htmx:afterSwap", (e) => {
  const p = loadMore276;
  if (!p || (e.detail.requestConfig || {}).elt !== p.elt) return;
  loadMore276 = null;
  const row = (p.last && p.last.nextElementSibling) || p.list.lastElementChild;
  const toggle = row && row.querySelector(".row-toggle");
  if (toggle) toggle.focus();
});
