// #287: the Admin view's import form asks the server whether the files
// would be admitted before uploading them, so a refused import, however
// large, is answered at once instead of after the whole upload.
//
// htmx fires htmx:confirm before every request; for the form marked
// data-import-check the request is held, GET /ui/admin/import/check
// runs (same-origin, so the session cookie goes along), and then:
//   - 409 with X-Import-Refused: the refusal fragment goes into
//     #import-result and nothing is uploaded;
//   - an HX-Redirect (a session that expired, a password change due):
//     the page goes there, as htmx does with that header, since the
//     upload would be refused unread and the browser would see a reset;
//   - anything else (204, an error, a redirect the fetch didn't follow,
//     no answer): the upload goes ahead and the server decides.
// The Upload button is disabled while the check runs. A submit while
// the check or the upload runs is ignored, so a double click uploads
// once.

// A global, so tests can replace navigate.
var importCheck287 = {
  navigate(url) {
    location.href = url;
  },
};

document.addEventListener("htmx:confirm", (e) => {
  const form = e.detail.elt;
  if (!form.matches("form[data-import-check]")) return;
  e.preventDefault();
  // The button stays disabled while the check runs.
  const button = form.querySelector("[type=submit]");
  if (button.disabled || form.classList.contains("htmx-request")) return;
  let bytes = 0;
  for (const input of form.querySelectorAll("input[type=file]")) {
    for (const f of input.files || []) bytes += f.size;
  }
  const busy = (on) => (button.disabled = on);
  const upload = () => {
    busy(false);
    e.detail.issueRequest(true);
  };
  busy(true);
  fetch(`/ui/admin/import/check?bytes=${bytes}`, { redirect: "manual", headers: { "HX-Request": "true" } })
    .then(async (res) => {
      const to = res.headers.get("HX-Redirect");
      if (to) {
        busy(false);
        return importCheck287.navigate(to);
      }
      if (res.status != 409 || res.headers.get("X-Import-Refused") != "true") return upload();
      const html = await res.text();
      busy(false);
      document.getElementById("import-result").innerHTML = html;
    })
    .catch(upload);
});
