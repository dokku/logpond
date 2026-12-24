// #38 Advanced filter-tree editor (PRD §7.3.1, §11.2, §14.2). The
// "Advanced" toggle shows the search bar's query as a canonical filter
// tree of pills (leaves) and bracketed rows (groups). The search bar
// stays the source of truth: its text is parsed by POST /api/parse-query
// into the tree, and every tree edit is written back to it as query text
// that parses to the same tree, then the search re-runs.

// A bare word, in any script (#317), with no wildcard.
const filterTreeWord = queryWordRegExp("_./+-", "_./+-");
// A field name: it can't start with `-`, `.`, `/` or `+`.
const filterTreeFieldName = queryWordRegExp("_", "_./+-");
// A free-text word: it can't start with `-`, which would negate it.
const filterTreePlainSearch = queryWordRegExp("_./+", "_./+-");
const filterTreeKeyword = /^(and|or|not|to)$/i;
// An attribute path with quoted segments (#224), as the server writes it:
// dot-separated bare segments of word characters and "..." segments with
// \" and \\ escapes, such as label."com.dokku.process-type".
const filterTreeQuotedPath = (() => {
  const seg = String.raw`(?:"(?:[^"\\]|\\.)+"|(?:[_/+\-]|${QUERY_WORD_UNIT})+)`;
  return new RegExp(String.raw`^${seg}(?:\.${seg})*$`, "u");
})();
const filterTreeCmp = { gt: ">", gte: ">=", lt: "<", lte: "<=" };
const filterTreeOpLabel = Object.assign({ eq: "=", neq: "!=", in: "in", not_in: "not in", contains: "contains", starts_with: "starts with", exists: "exists", search: "free text" }, filterTreeCmp);

function filterTreeIsGroup(n) {
  return !!n && Array.isArray(n.children);
}

function filterTreeQuote(s) {
  return '"' + s.replace(/[\\"]/g, "\\$&") + '"';
}

// A field as the search bar writes it (attributes.x is @x), or null when
// the syntax has no way to write it.
function filterTreeFieldText(f) {
  if (typeof f !== "string") return null;
  const at = f.startsWith("attributes.");
  const name = at ? f.slice(11) : f;
  if (at && name.includes('"')) return filterTreeQuotedPath.test(name) ? "@" + name : null;
  if (!filterTreeFieldName.test(name) || (!at && filterTreeKeyword.test(name))) return null;
  return (at ? "@" : "") + name;
}

// A value as the parser reads it back: numbers bare, strings bare only
// when they are one plain word that cannot read as a number, keyword or
// wildcard. Null when the value cannot be written.
function filterTreeScalar(v) {
  if (typeof v === "number") return isFinite(v) ? String(v) : null;
  if (typeof v === "boolean") return String(v);
  if (typeof v !== "string") return null;
  if (filterTreeWord.test(v) && !filterTreeKeyword.test(v) && !/^[+-]?(\.?\d|(inf|infinity|nan)$)/i.test(v)) return v;
  return filterTreeQuote(v);
}

// A two-leaf AND group the parser builds from a range, written back as
// one, so it keeps its own group even as the only filter.
function filterTreeRangeText(g) {
  if (!filterTreeIsGroup(g) || g.op !== "and" || g.not || g.children.length !== 2) return null;
  const [a, b] = g.children;
  if (filterTreeIsGroup(a) || filterTreeIsGroup(b) || a.field !== b.field) return null;
  const incl = a.op === "gte" && b.op === "lte";
  if (!incl && !(a.op === "gt" && b.op === "lt")) return null;
  const f = filterTreeFieldText(a.field);
  const lo = filterTreeScalar(a.value);
  const hi = filterTreeScalar(b.value);
  if (!f || lo === null || hi === null || a.value === "*" || b.value === "*") return null;
  return f + ":" + (incl ? "[" : "{") + lo + " TO " + hi + (incl ? "]" : "}");
}

// A search leaf's text (#321): the one word or phrase the parser made
// it from, or `*` for one with no terms. Null for several terms, which
// the parser never puts in one leaf.
function filterTreeSearchLeafText(v) {
  const terms = filterTreeSearchTerms(typeof v === "string" ? v : "");
  if (!terms.length) return "*";
  return terms.length === 1 ? filterTreeSearchText(terms) : null;
}

// One leaf as query text.
function filterTreeLeafText(l) {
  if (l.op === "search") return filterTreeSearchLeafText(l.value);
  const f = filterTreeFieldText(l.field);
  const v = l.value;
  const s = filterTreeScalar(v);
  if (!f) return null;
  if (filterTreeCmp[l.op]) return s === null ? null : f + ":" + filterTreeCmp[l.op] + s;
  switch (l.op) {
    case "exists":
      return f + ":*";
    case "eq":
    case "neq":
      return s === null ? null : (l.op === "neq" ? "-" : "") + f + ":" + s;
    case "in":
    case "not_in": {
      const items = Array.isArray(v) && v.length ? v.map(filterTreeScalar) : [null];
      return items.includes(null) ? null : (l.op === "not_in" ? "-" : "") + f + ":(" + items.join(" OR ") + ")";
    }
    case "contains":
    case "starts_with":
      if (typeof v !== "string" || !v) return null;
      // A literal *, ? or \ is escaped (#321).
      if (filterTreeWord.test(v.replace(/[*?\\]/g, "x"))) return f + ":" + (l.op === "contains" ? "*" : "") + v.replace(/[*?\\]/g, "\\$&") + "*";
  }
  return null;
}

function filterTreeNot(s) {
  return /^(-|NOT )/.test(s) ? "NOT (" + s + ")" : "-" + s;
}

// A child of a group as query text: plain groups get parentheses.
function filterTreeItemText(n) {
  const s = filterTreeNodeText(n);
  return s !== null && filterTreeIsGroup(n) && !n.not && !filterTreeRangeText(n) ? "(" + s + ")" : s;
}

function filterTreeNodeText(n) {
  if (!filterTreeIsGroup(n)) return filterTreeLeafText(n);
  const range = filterTreeRangeText(n);
  if (range) return range;
  const parts = n.children.map((c) => filterTreeItemText(c));
  if (!parts.length || parts.includes(null)) return null;
  const s = parts.join(n.op === "or" ? " OR " : " ");
  if (!n.not) return s;
  return filterTreeNot(parts.length === 1 ? parts[0] : "(" + s + ")");
}

// Only Go's unicode.IsSpace runes: a term of nothing else is no term.
const filterTreeBlank = /^[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]*$/;
// A wildcard word the search bar can hold: a bare word with * and ?,
// once its \*, \? and \\ escapes are set aside.
const filterTreeWildWord = queryWordRegExp("_./+*?", "_./+*?-");

// The terms of a free-text search as the parser returns it (#321), read
// the way the server reads them (query.SearchTerms), each as { text,
// wildcard }: whitespace separates terms; a double-quoted run, in which
// \" is a quote and \\ a backslash, is one phrase; anything else is a
// word, ending at whitespace or a quote. In a word, \*, \? and \\ are
// literal, and an unescaped * or ? makes it a wildcard term, kept as
// written. Blank terms and words of only stars are dropped.
function filterTreeSearchTerms(search) {
  const out = [];
  const s = search || "";
  const space = (c) => c === " " || c === "\t" || c === "\n" || c === "\r";
  let i = 0;
  while (i < s.length) {
    while (i < s.length && space(s[i])) i++;
    if (i >= s.length) break;
    if (s[i] !== '"') {
      let word = "";
      let text = "";
      let wildcard = false;
      let stars = true;
      while (i < s.length && !space(s[i]) && s[i] !== '"') {
        if (s[i] === "\\" && "*?\\".includes(s[i + 1] || "")) {
          word += s[i] + s[i + 1];
          text += s[i + 1];
          stars = false;
          i += 2;
          continue;
        }
        if (s[i] === "*" || s[i] === "?") wildcard = true;
        if (s[i] !== "*") stars = false;
        word += s[i];
        text += s[i++];
      }
      if (!stars && !filterTreeBlank.test(word)) out.push(wildcard ? { text: word, wildcard } : { text, wildcard });
      continue;
    }
    let term = "";
    for (i++; i < s.length && s[i] !== '"'; i++) {
      if (s[i] === "\\" && i + 1 < s.length) {
        i++;
        if (s[i] !== '"' && s[i] !== "\\") term += "\\";
      }
      term += s[i];
    }
    i++;
    if (!filterTreeBlank.test(term)) out.push({ text: term, wildcard: false });
  }
  return out;
}

// One term as search bar text: a plain word stays bare, other plain
// text is a quoted phrase, and a wildcard word stays as written, or
// null when the search bar can't hold it (it can't be quoted, which
// would make it literal).
function filterTreeTermText(t) {
  if (!t.wildcard) return filterTreePlainSearch.test(t.text) && !filterTreeKeyword.test(t.text) ? t.text : filterTreeQuote(t.text);
  return !t.text.startsWith("-") && filterTreeWildWord.test(t.text.replace(/\\[*?\\]/g, "x")) ? t.text : null;
}

// A term in the search syntax, as query.FormatSearchTerm writes it.
function filterTreeFormatTerm(t) {
  return t.wildcard || !/[\s"*?\\]/.test(t.text) ? t.text : filterTreeQuote(t.text);
}

// Free-text terms as search bar text, each its own term; null when one
// can't be written.
function filterTreeSearchText(terms) {
  const parts = terms.map(filterTreeTermText);
  return parts.includes(null) ? null : parts.join(" ");
}

// The search bar text for a tree and free-text search, or null when some
// part of the tree cannot be written in the syntax.
function filterTreeQuery(root, search) {
  const parts = [];
  const terms = filterTreeSearchTerms(search);
  if (root) {
    const kids = root.op === "and" && !root.not ? root.children : [root];
    const k = kids[0];
    // A lone OR group needs no parentheses: a OR b parses to the same tree.
    if (kids.length === 1 && !terms.length && filterTreeIsGroup(k) && k.op === "or" && !k.not) return filterTreeNodeText(k);
    for (const c of kids) parts.push(filterTreeItemText(c));
  }
  if (terms.length) parts.push(filterTreeSearchText(terms));
  return parts.includes(null) ? null : parts.join(" ");
}

// Drops empty groups and keeps the root a plain AND group, the shape the
// parser returns. Null for an empty tree.
function filterTreeNormalize(root) {
  const clean = (n) => {
    if (!filterTreeIsGroup(n)) return n;
    const children = n.children.map(clean).filter(Boolean);
    return children.length ? Object.assign({}, n, { children }) : null;
  };
  const r = clean(root);
  if (!r) return null;
  return filterTreeIsGroup(r) && r.op === "and" && !r.not ? r : { op: "and", children: [r] };
}

function filterTreeAt(root, path) {
  return path.reduce((n, i) => n.children[i], root);
}

// A deep copy of the tree, and of the node at `path` and its parent.
function filterTreeEdit(root, path) {
  const r = JSON.parse(JSON.stringify(root || { op: "and", children: [] }));
  return { r, parent: filterTreeAt(r, path.slice(0, -1)), node: filterTreeAt(r, path), i: path[path.length - 1] };
}

// True when the node at `path` is the only child of a negated group: how
// the parser writes -x and NOT (x).
function filterTreeWrapped(root, path) {
  if (!path.length) return false;
  const p = filterTreeAt(root, path.slice(0, -1));
  return !!p.not && p.children.length === 1;
}

function filterTreeNegated(root, path) {
  const n = filterTreeAt(root, path);
  return filterTreeWrapped(root, path) || (filterTreeIsGroup(n) && !!n.not);
}

function filterTreeRemove(root, path) {
  const e = filterTreeEdit(root, path);
  e.parent.children.splice(e.i, 1);
  return filterTreeNormalize(e.r);
}

function filterTreeReplace(root, path, node) {
  const e = filterTreeEdit(root, path);
  e.parent.children[e.i] = node;
  return filterTreeNormalize(e.r);
}

function filterTreeAdd(root, path, node) {
  const e = filterTreeEdit(root, path);
  e.node.children.push(node);
  return filterTreeNormalize(e.r);
}

function filterTreeToggleOp(root, path) {
  const e = filterTreeEdit(root, path);
  e.node.op = e.node.op === "or" ? "and" : "or";
  return filterTreeNormalize(e.r);
}

// Negates (wraps in NOT) or un-negates the node at `path`.
function filterTreeSetNegated(root, path, on) {
  if (filterTreeNegated(root, path) === on) return root;
  if (on) {
    const n = filterTreeAt(root, path);
    return filterTreeReplace(root, path, { op: "and", not: true, children: [n] });
  }
  if (filterTreeWrapped(root, path)) return filterTreeReplace(root, path.slice(0, -1), filterTreeAt(root, path));
  const e = filterTreeEdit(root, path);
  e.node.not = false;
  return filterTreeNormalize(e.r);
}

// "service = api", "@user.id in 1, 2", "@trace exists".
function filterTreeLabel(l) {
  if (l.op === "search") return "free text " + (l.value || "*");
  const f = (l.field || "").replace(/^attributes\./, "@");
  const v = Array.isArray(l.value) ? l.value.join(", ") : l.value;
  return f + " " + (filterTreeOpLabel[l.op] || l.op) + (l.op === "exists" ? "" : " " + v);
}

// The popover's value text as a value: numbers become numbers (as bare
// numbers do in the search bar), "quoted" text stays a string, and "in"
// takes a comma-separated list.
function filterTreeValue(text, op) {
  const one = (t) => {
    const m = /^"(.*)"$/.exec(t);
    if (m) return m[1];
    if (op !== "contains" && op !== "starts_with" && /^-?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(t)) return Number(t);
    return t;
  };
  if (op === "in") return text.split(",").map((t) => t.trim()).filter(Boolean).map(one);
  return one(text.trim());
}

function filterTreeEl(tag, cls, text, attrs) {
  const el = document.createElement(tag);
  el.className = cls;
  if (text) el.textContent = text;
  for (const k in attrs || {}) el.setAttribute(k, attrs[k]);
  if (tag === "button") el.type = "button";
  return el;
}

// Appends a group's children to `el`: AND / OR / NOT connectors between
// them, pills for leaves and brackets for groups.
function filterTreeRenderItems(el, g, path) {
  g.children.forEach((c, i) => {
    const neg = c.not && c.children.length === 1;
    const p = path.concat(i);
    if (i > 0) {
      const next = g.op === "or" ? "AND" : "OR";
      el.append(filterTreeEl("button", "ft38-op", g.op.toUpperCase() + (neg ? " NOT" : ""), { "data-act": "op", "data-path": path.join("."), "aria-label": "Change " + g.op.toUpperCase() + " to " + next }));
    } else if (neg) {
      el.append(filterTreeEl("span", "ft38-op", "NOT"));
    }
    filterTreeRenderNode(el, neg ? c.children[0] : c, neg ? p.concat(0) : p);
  });
}

function filterTreeRenderNode(el, n, path) {
  const at = path.join(".");
  if (filterTreeIsGroup(n)) {
    const g = filterTreeEl("span", "ft38-group", "", { role: "group", "aria-label": (n.not ? "NOT " : "") + n.op.toUpperCase() + " group" });
    if (n.not) g.append(filterTreeEl("span", "ft38-op", "NOT"));
    filterTreeRenderItems(g, n, path);
    g.append(filterTreeEl("button", "ft38-add", "+", { "data-act": "menu", "data-path": at, "aria-label": "Add to or change this " + n.op.toUpperCase() + " group" }));
    el.append(g);
    return;
  }
  const label = filterTreeLabel(n);
  const pill = filterTreeEl("span", "ft38-pill");
  pill.append(
    filterTreeEl("button", "ft38-leaf", label, { "data-act": "edit", "data-path": at }),
    filterTreeEl("button", "ft38-x", "×", { "data-act": "remove", "data-path": at, "aria-label": "Remove " + label }),
  );
  el.append(pill);
}

function filterTreeRender(el, root, search) {
  el.textContent = "";
  if (root) filterTreeRenderItems(el, root, []);
  // One pill per free-text term, since each must match on its own (#321).
  const terms = filterTreeSearchTerms(search);
  terms.forEach((t, i) => {
    if (root || i) el.append(filterTreeEl("span", "ft38-op", "AND"));
    const pill = filterTreeEl("span", "ft38-pill ft38-text", "", { title: "Free text" });
    const shown = t.wildcard ? t.text : '"' + t.text + '"';
    pill.append(filterTreeEl("span", "", shown), filterTreeEl("button", "ft38-x", "×", { "data-act": "text", "data-term": String(i), "aria-label": "Remove free text " + shown }));
    el.append(pill);
  });
  if (!root && !terms.length) el.append(filterTreeEl("span", "muted", "No filters"));
  el.append(filterTreeEl("button", "ft38-add ft38-add-root", "+ add", { "data-act": "menu", "data-path": "" }));
}

document.addEventListener("alpine:init", () => {
  Alpine.data("filterTree", () => ({
    open: false,
    root: null,
    search: null,
    error: "",
    // A message about the last edit, shown like error but with the tree
    // current rather than stale.
    notice: "",
    // The open popover: { mode: "leaf" | "menu", path, add, negated, anchor }.
    pop: null,
    popX: 0,
    popY: 0,
    fField: "",
    fOp: "eq",
    fValue: "",
    fNot: false,
    fError: "",
    init() {
      this.sent = null;
      this.seq = 0;
      document.addEventListener("input", (e) => {
        if (this.open && e.target === this.input()) {
          clearTimeout(this.timer);
          this.timer = setTimeout(() => this.parse(), 250);
        }
      });
      document.addEventListener("click", (e) => {
        if (this.pop && !this.$refs.pop.contains(e.target) && !e.target.closest("[data-act]")) this.closePop(false);
      });
    },
    input() {
      return document.querySelector("input[name='q']");
    },
    toggle() {
      this.open = !this.open;
      if (this.open) this.parse();
      else this.closePop(false);
    },
    // Rebuilds the tree from the search bar. A parse error keeps the last
    // good tree and shows the error.
    async parse() {
      const q = this.input() ? this.input().value : "";
      const seq = ++this.seq;
      // The tree already matches: its own edit, or text typed back.
      if (q === this.sent) {
        if (this.error || this.notice) {
          this.error = "";
          this.notice = "";
          this.render();
        }
        return;
      }
      let body = { filter: null, search: null };
      if (q.trim()) {
        try {
          const res = await fetch("/api/parse-query", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ q }) });
          body = await res.json();
          if (!res.ok) {
            const e = body.error || {};
            const col = e.details && e.details.column;
            throw new Error((e.message || "Invalid query") + (col ? " (column " + col + ")" : ""));
          }
        } catch (err) {
          if (seq !== this.seq) return;
          this.error = "Showing the last valid query: " + err.message;
          return this.render();
        }
      }
      if (seq !== this.seq) return;
      this.root = body.filter ? filterTreeNormalize(body.filter) : null;
      this.search = body.search || null;
      this.sent = q;
      this.error = "";
      this.notice = "";
      this.closePop(false);
      this.render();
    },
    render() {
      filterTreeRender(this.$refs.tree, this.root, this.search);
    },
    // Writes a tree edit to the search bar and re-runs the search.
    commit(root, search, focusPath) {
      const q = filterTreeQuery(root, search);
      // An edit the syntax can't write leaves the search bar as it is,
      // rather than emptying it and searching everything.
      if (q === null) {
        this.notice = "That change can't be written as search syntax, so the search is unchanged.";
        this.closePop(false);
        return this.render();
      }
      const input = this.input();
      this.root = root;
      this.search = search;
      this.error = "";
      this.notice = "";
      this.sent = q;
      this.pop = null;
      this.render();
      const sel = focusPath ? '[data-act="edit"][data-path="' + focusPath.join(".") + '"]' : null;
      const target = (sel && this.$refs.tree.querySelector(sel)) || this.$refs.tree.querySelector(".ft38-add-root");
      if (target) target.focus();
      if (!input) return;
      input.value = q;
      input.dispatchEvent(new Event("input", { bubbles: true }));
      const form = input.closest("form");
      if (form) htmx.trigger(form, "submit");
    },
    onClick(e) {
      const b = e.target.closest("button[data-act]");
      if (!b) return;
      const at = b.dataset.path;
      const path = at ? at.split(".").map(Number) : [];
      switch (b.dataset.act) {
        case "edit":
          return this.openLeaf(b, path, null);
        case "remove":
          return this.commit(filterTreeRemove(this.root, path), this.search);
        case "op":
          return this.commit(filterTreeToggleOp(this.root, path), this.search);
        case "text": {
          const terms = filterTreeSearchTerms(this.search).filter((_, i) => String(i) !== b.dataset.term);
          return this.commit(this.root, terms.length ? terms.map(filterTreeFormatTerm).join(" ") : null);
        }
        case "menu":
          this.place(b);
          this.pop = { mode: "menu", path, anchor: b, negated: !!path.length && filterTreeNegated(this.root, path) };
          this.$nextTick(() => this.$refs.pop.querySelector(".ft38-menu button").focus());
      }
    },
    place(anchor) {
      const box = this.$refs.tree.parentElement.getBoundingClientRect();
      const a = anchor.getBoundingClientRect();
      this.popX = Math.max(0, Math.min(a.left - box.left, box.width - 400));
      this.popY = a.bottom - box.top + 4;
    },
    // Opens the condition popover for the leaf at `path`, or, with `add`
    // ({ path, group }), for a new condition (in a new group) in a group.
    openLeaf(anchor, path, add) {
      const l = add ? { field: "", op: "eq", value: "" } : filterTreeAt(this.root, path);
      this.place(anchor);
      this.pop = { mode: "leaf", path, add, anchor };
      this.fField = (l.field || "").replace(/^attributes\./, "@");
      this.fOp = l.op in filterTreeOpLabel && l.op !== "neq" && l.op !== "not_in" ? l.op : "eq";
      this.fValue = l.value === undefined ? "" : Array.isArray(l.value) ? l.value.join(", ") : String(l.value);
      this.fNot = !add && filterTreeNegated(this.root, path);
      this.fError = "";
      this.$nextTick(() => ((this.fOp === "search" && this.$refs.pop.querySelector(".ft38-value")) || this.$refs.field).focus());
    },
    closePop(refocus = true) {
      const a = this.pop && this.pop.anchor;
      this.pop = null;
      if (refocus && a && a.isConnected) a.focus();
    },
    apply() {
      const f = this.fField.trim();
      const field = f.startsWith("@") ? "attributes." + f.slice(1) : f;
      let op = this.fOp;
      let value = op === "exists" ? undefined : filterTreeValue(this.fValue, op);
      if (Array.isArray(value) && value.length === 1) [op, value] = ["eq", value[0]];
      let leaf;
      if (op === "search") {
        // Free text (#321): one word, wildcard word or quoted phrase,
        // matched against the message and the raw line.
        const terms = filterTreeSearchTerms(this.fValue);
        if (terms.length !== 1) return (this.fError = "Enter one word or one quoted phrase.");
        leaf = { op, value: filterTreeFormatTerm(terms[0]) };
      } else {
        if (!field) return (this.fError = "Enter a field.");
        if (value === "" || (Array.isArray(value) && !value.length)) return (this.fError = "Enter a value.");
        leaf = op === "exists" ? { field, op } : { field, op, value };
      }
      const node = this.fNot ? { op: "and", not: true, children: [leaf] } : leaf;
      let root;
      let focus;
      const add = this.pop.add;
      if (add) {
        const g = filterTreeAt(this.root || { op: "and", children: [] }, add.path);
        const item = add.group ? { op: g.op === "or" ? "and" : "or", children: [node] } : node;
        root = filterTreeAdd(this.root, add.path, item);
        focus = add.path.concat(g.children.length, add.group ? [0] : [], this.fNot ? [0] : []);
      } else {
        const path = this.pop.path;
        const wrapped = filterTreeWrapped(this.root, path);
        root = filterTreeReplace(this.root, path, leaf);
        root = filterTreeSetNegated(root, path, this.fNot);
        const base = wrapped && !this.fNot ? path.slice(0, -1) : path;
        focus = !wrapped && this.fNot ? base.concat(0) : base;
      }
      if (filterTreeQuery(root, this.search) === null) {
        return (this.fError = "This can't be written as search syntax. Contains and starts with take one word of letters, digits and _ . - / +.");
      }
      this.commit(root, this.search, focus);
    },
    removeLeaf() {
      this.commit(filterTreeRemove(this.root, this.pop.path), this.search);
    },
    menuAdd(group) {
      this.openLeaf(this.pop.anchor, this.pop.path, { path: this.pop.path, group });
    },
    menuNegate() {
      this.commit(filterTreeSetNegated(this.root, this.pop.path, !this.pop.negated), this.search);
    },
    menuRemove() {
      this.removeLeaf();
    },
    // Escape closes and returns focus; Enter applies; Tab stays inside.
    onPopKey(e) {
      if (e.key === "Escape") {
        e.preventDefault();
        e.stopPropagation();
        this.closePop();
      } else if (e.key === "Enter" && e.target.tagName !== "BUTTON") {
        e.preventDefault();
        if (this.pop && this.pop.mode === "leaf") this.apply();
      } else if (e.key === "Tab") {
        const all = [...this.$refs.pop.querySelectorAll("input, select, button")].filter((el) => el.offsetParent !== null);
        const edge = e.shiftKey ? all[0] : all[all.length - 1];
        if (e.target === edge) {
          e.preventDefault();
          (e.shiftKey ? all[all.length - 1] : all[0]).focus();
        }
      }
    },
  }));
});
