// #157 Sign-in: the user menu, the password checklist, Generate, the
// Users tab dialogs, copying a new token, and the creator grouping the
// saved-query, facet-set and alert lists share.

// The signed-in user's id, or "" when sign-in is off.
function authCurrentUserId() {
  const header = document.querySelector("header.topbar[data-user-id]");
  return header ? header.getAttribute("data-user-id") : "";
}

// Groups items into Yours / Others / Before sign-in by created_by.id.
// With sign-in off there is one unlabelled group. Empty groups are left
// out. Each group is { key, label, items }.
function authGroupByCreator(items, me) {
  if (me === undefined) me = authCurrentUserId();
  if (!me) return [{ key: "all", label: "", items: items }];
  const yours = [];
  const others = [];
  const before = [];
  for (const item of items) {
    const c = item && item.created_by;
    if (!c || !c.id) before.push(item);
    else if (c.id === me) yours.push(item);
    else others.push(item);
  }
  return [
    { key: "yours", label: "Yours", items: yours },
    { key: "others", label: "Others", items: others },
    { key: "before", label: "Before sign-in", items: before },
  ].filter((g) => g.items.length > 0);
}

// "by <name>" for an item someone else made, else "".
function authCreatorNote(item, me) {
  if (me === undefined) me = authCurrentUserId();
  const c = item && item.created_by;
  if (!me || !c || !c.id || c.id === me) return "";
  return "by " + (c.name || "deleted user");
}

// Flattens groups for a list rendered with one x-for: each item gets
// its group's label when it is the first of the group.
function authGroupHeads(items, me) {
  const heads = {};
  const order = [];
  for (const g of authGroupByCreator(items, me)) {
    g.items.forEach((item, i) => {
      order.push(item);
      if (i === 0 && g.label) heads[authItemKey(item)] = g.label;
    });
  }
  return { order: order, heads: heads };
}

function authItemKey(item) {
  return item.id || item.saved_query_id || "";
}

// A password of 4 groups of 4 characters from an alphabet without
// look-alikes (55 characters, about 92 bits).
const authPasswordAlphabet = "abcdefghjkmnpqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789";

function authGeneratePassword(random) {
  const bytes = new Uint32Array(16);
  (random || ((b) => crypto.getRandomValues(b)))(bytes);
  const groups = [];
  for (let g = 0; g < 4; g++) {
    let s = "";
    for (let i = 0; i < 4; i++) s += authPasswordAlphabet[bytes[g * 4 + i] % authPasswordAlphabet.length];
    groups.push(s);
  }
  return groups.join("-");
}

// Backstop for HX-Redirect: a 401 goes to the sign-in page, a forced
// password change to its page.
document.addEventListener("htmx:responseError", (e) => {
  const xhr = e.detail && e.detail.xhr;
  if (!xhr) return;
  if (xhr.status === 401) {
    window.location.href = "/login?next=" + encodeURIComponent(window.location.pathname + window.location.search);
  } else if (xhr.status === 403 && /password_change_required/.test(xhr.responseText || "")) {
    window.location.href = "/account/password";
  } else if (xhr.status === 403 && /^(cross-origin request refused|this Logpond does not answer)/.test(xhr.responseText || "")) {
    showRefusal(xhr.responseText.trim(), refusalVerb(e));
  }
});

// htmx doesn't swap a 403 in, so a page behind a proxy that changes Host
// would look empty (#412). One message per page: search alone sends four
// requests that are refused together. A refused GET doesn't replace what a
// refused change or search said, or the next GET that works would remove it.
function showRefusal(text, verb) {
  const main = document.querySelector("main");
  if (!main) return;
  let box = document.getElementById("refusal-error");
  if (box && verb === "get" && box.dataset.verb !== "get") return;
  if (!box) {
    box = document.createElement("div");
    box.id = "refusal-error";
    box.className = "inline-error";
    box.setAttribute("role", "alert");
    main.prepend(box);
  }
  box.dataset.verb = verb;
  if (box.textContent !== text) box.textContent = text;
}

function refusalVerb(e) {
  const config = e.detail && e.detail.requestConfig;
  return (config && config.verb) || "";
}

// The next request that works removes the message. A GET works even
// behind a proxy that changes Host, so one doesn't remove what a refused
// change or search said.
document.addEventListener("htmx:afterRequest", (e) => {
  const box = document.getElementById("refusal-error");
  const xhr = e.detail && e.detail.xhr;
  if (!box || !xhr || xhr.status < 200 || xhr.status >= 400) return;
  if (refusalVerb(e) === "get" && box.dataset.verb !== "get") return;
  box.remove();
});

// A form inside [data-auth-form] shows a 4xx answer's text in its
// [data-auth-error] box instead of swapping it in.
document.addEventListener("htmx:beforeSwap", (e) => {
  const xhr = e.detail && e.detail.xhr;
  const elt = e.detail && e.detail.requestConfig && e.detail.requestConfig.elt;
  if (!xhr || !elt || xhr.status < 400 || xhr.status >= 500 || xhr.status === 401) return;
  const scope = elt.closest("[data-auth-form]");
  const box = scope && scope.querySelector("[data-auth-error]");
  if (!box) return;
  box.textContent = xhr.responseText || "That didn't work.";
  box.hidden = false;
  e.detail.shouldSwap = false;
  e.detail.isError = false;
});
// Clear the error box when a request from the form starts.
document.addEventListener("htmx:beforeRequest", (e) => {
  const elt = e.detail && e.detail.elt;
  const scope = elt && elt.closest && elt.closest("[data-auth-form]");
  const box = scope && scope.querySelector("[data-auth-error]");
  if (box) box.hidden = true;
});

document.addEventListener("alpine:init", () => {
  // The initials button's menu (UserMenu A).
  Alpine.data("userMenu", () => ({
    open: false,
    toggle() {
      this.open = !this.open;
      if (this.open) this.$nextTick(() => {
        const first = this.$el.querySelector("[role='menuitem']");
        if (first) first.focus();
      });
    },
    close() {
      if (!this.open) return;
      this.open = false;
    },
  }));

  // The live checklist on the password page. The server checks every
  // rule again.
  Alpine.data("passwordChecklist", (forced) => ({
    current: "",
    next: "",
    confirm: "",
    longEnough() {
      return [...this.next].length >= 12;
    },
    differs() {
      return this.next !== "" && (forced || this.next !== this.current);
    },
    matches() {
      return this.next !== "" && this.next === this.confirm;
    },
  }));

  // Copy for a token shown once.
  Alpine.data("tokenCopy", () => ({
    copied: false,
    async copy() {
      const text = this.$refs.secret.textContent.trim();
      try {
        await navigator.clipboard.writeText(text);
      } catch (err) {
        const range = document.createRange();
        range.selectNodeContents(this.$refs.secret);
        const sel = window.getSelection();
        sel.removeAllRanges();
        sel.addRange(range);
      }
      this.copied = true;
    },
  }));

  // The Users tab: Add user, Reset password and Remove access dialogs.
  Alpine.data("usersDialogs", () => ({
    dialog: "",
    kind: "person",
    password: "",
    confirmName: "",
    target: "",
    openAdd(kind) {
      this.kind = kind || "person";
      this.password = "";
      this.dialog = "add";
      this.$nextTick(() => this.$refs.addName && this.$refs.addName.focus());
    },
    openReset() {
      this.password = "";
      this.dialog = "reset";
      this.$nextTick(() => this.$refs.resetPassword && this.$refs.resetPassword.focus());
    },
    openDelete(name) {
      this.target = name;
      this.confirmName = "";
      this.dialog = "delete";
      this.$nextTick(() => this.$refs.confirmName && this.$refs.confirmName.focus());
    },
    close() {
      this.dialog = "";
    },
    generate() {
      this.password = authGeneratePassword();
    },
  }));
});
