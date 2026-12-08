// Timestamps: render data-ts times in the browser's local time.

// Render data-ts attributes into local-time on the user's clock. The
// timestamp ISO sits in the DOM; this helper rewrites the visible text
// after the page parses. Re-runs on htmx:afterSwap so newly-inserted
// rows pick up the same treatment.
function renderLocalTimes(root) {
  (root || document).querySelectorAll("time[data-ts]").forEach((el) => {
    const iso = el.getAttribute("data-ts");
    if (!iso) return;
    const d = new Date(iso);
    if (isNaN(d.getTime())) return;
    const hh = String(d.getHours()).padStart(2, "0");
    const mm = String(d.getMinutes()).padStart(2, "0");
    const ss = String(d.getSeconds()).padStart(2, "0");
    const ms = String(d.getMilliseconds()).padStart(3, "0");
    el.textContent = `${hh}:${mm}:${ss}.${ms}`;
    if (!el.title) el.title = iso + " (UTC)";
  });
}

document.addEventListener("DOMContentLoaded", () => renderLocalTimes(document));
document.body && document.body.addEventListener("htmx:afterSwap", (e) => renderLocalTimes(e.target));
