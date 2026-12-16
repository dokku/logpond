// Facet token helpers: compose, find and strip a field:value token in
// the search bar query.

// Mirrors the query lexer: a bare value may only hold these characters
// and letters and digits in any script (#317) (`*` and `?` are left out
// because bare they act as wildcards).
const BARE_VALUE = queryWordRegExp("_./+-", "_./+-");
// Bare tokens the parser coerces to numbers (strconv.ParseInt/ParseFloat).
const NUMERIC_VALUE = /^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$|^[+-]?(inf|infinity|nan)$/i;
const KEYWORD_VALUE = /^(AND|OR|NOT|TO)$/;

function composeFacetToken(field, value, valueType) {
  // A number facet filters on the bare value. Anything else is quoted
  // unless it is a plain token that the parser would read back as the
  // same string, so a string "42" becomes `@user.id:"42"`.
  const bare =
    BARE_VALUE.test(value) &&
    !KEYWORD_VALUE.test(value) &&
    (valueType === "number" || !NUMERIC_VALUE.test(value));
  if (bare) {
    return field + ":" + value;
  }
  return quotedFacetToken(field, value);
}

function quotedFacetToken(field, value) {
  return field + ':"' + value.replace(/\\/g, "\\\\").replace(/"/g, '\\"') + '"';
}

// Every way a facet's token can be written with the same meaning: the
// form composeFacetToken writes first, then, for a bare string, its
// quoted form, which saved queries and URLs written before #317 hold for
// values outside ASCII. A bare number and its quoted string differ.
function facetTokenForms(field, value, valueType) {
  const token = composeFacetToken(field, value, valueType);
  const quoted = quotedFacetToken(field, value);
  return token === quoted || NUMERIC_VALUE.test(value) ? [token] : [token, quoted];
}

// The query with every form of a facet's token removed.
function stripFacetForms(query, forms) {
  return forms.reduce((q, t) => stripFacetToken(q, t), query);
}

// Index of `token` in `query` as a whole term: bounded by the start or
// end of the query, whitespace or a parenthesis, so `level:error` is not
// found inside `level:errors`. -1 when absent.
function findFacetToken(query, token) {
  const boundary = /[\s()]/;
  for (let idx = query.indexOf(token); idx !== -1; idx = query.indexOf(token, idx + 1)) {
    const before = idx === 0 ? "" : query[idx - 1];
    const after = query[idx + token.length] || "";
    if ((before === "" || boundary.test(before)) && (after === "" || boundary.test(after))) {
      return idx;
    }
  }
  return -1;
}

function stripFacetToken(query, token) {
  const idx = findFacetToken(query, token);
  if (idx === -1) return query;
  let next = query.slice(0, idx) + query.slice(idx + token.length);
  next = next.replace(/\s{2,}/g, " ").trim();
  return next;
}

// Ticks each facet checkbox under `root` whose token is in `query`, and
// unticks the rest.
function syncFacetChecks(root, query) {
  root.querySelectorAll("input[type=checkbox][data-field]").forEach((box) => {
    const forms = facetTokenForms(box.dataset.field, box.dataset.value, box.dataset.valueType);
    box.checked = forms.some((t) => findFacetToken(query, t) !== -1);
  });
}
