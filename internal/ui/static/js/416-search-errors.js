// #416: htmx swaps only a successful answer in, so a refused search used
// to leave the previous results up with no word of why. Its error
// fragment now takes their place, as Load more's does (#276).
document.addEventListener("htmx:beforeSwap", (e) => {
  const d = e.detail;
  if (d.target.id !== "results" || d.xhr.status < 400 || !/^<div class="inline-error"/.test(d.xhr.responseText)) return;
  d.shouldSwap = true;
  d.isError = false;
});
