"""Spike #76: size a custom htmx 2 build without the features Logpond
does not use.

htmx has no modular build, so this replaces the bodies of the functions
behind unused features with stubs, leaving every call site in place. The
result parses but has not been run; it is a size estimate (stubs and
call sites stay, so a hand-made fork would be a little smaller still).

Usage: python3 -I strip-htmx.py htmx.js > htmx-custom.js
(htmx.js is the unminified dist/htmx.js of the pinned version.)
"""
import re
import sys

# name -> stub body. Each feature is listed with why Logpond can drop it.
STUBS = {
    # hx-boost: no element uses it.
    "boostElement": "",
    "isLocalLink": "return false",
    "ignoreBoostedAnchorCtrlClick": "return false",
    # hx-on:* attributes: none in the templates.
    "shouldProcessHxOn": "return false",
    "processHXOnRoot": "",
    "findHxOnWildcardElements": "return []",
    "addHxOnEventHandler": "",
    "processHxOnWildcard": "",
    "deInitOnHandlers": "",
    # History snapshots: htmx-config sets historyCacheSize 0 and
    # refreshOnHistoryMiss, so back/forward always reloads the page.
    "saveToHistoryCache": "",
    "getCachedHistory": "return null",
    "cleanInnerHtmlForHistory": "return ''",
    "saveCurrentPageToHistory": "",
    "loadHistoryFromServer": "location.reload()",
    "restoreHistory": "location.reload()",
    "canAccessLocalStorage": "return false",
    # hx-preserve, hx-partial: unused.
    "restorePreservedElements": "",
    "handlePreservedElements": "",
    "findAndSwapPartials": "return false",
    # revealed / intersect triggers and show:/scroll: swap modifiers.
    "isScrolledIntoView": "return false",
    "initScrollHandler": "",
    "maybeReveal": "",
    "updateScrollState": "",
    # hx-vals, hx-vars, hx-headers, hx-request, js: eval and [conditional]
    # trigger filters: unused.
    "getValuesForElement": "return values || {}",
    "getExpressionVars": "return {}",
    "getHXVarsForElement": "return {}",
    "getHXValsForElement": "return {}",
    "maybeEval": "return defaultVal",
    "maybeGenerateConditional": "",
    "internalEval": "",
    # hx-params: unused, send everything.
    "filterValues": "return inputValues",
    # <script> tags in responses: no fragment carries one.
    "duplicateScript": "return script",
    "isJavaScriptScriptNode": "return false",
    "normalizeScriptTags": "",
    # <title> in responses, HX-Trigger* and HX-Retarget headers: the server
    # sends none.
    "handleTitle": "",
    "handleTriggerHeader": "",
    "resolveRetarget": "return target",
    # hx-disabled-elt and the injected .htmx-indicator stylesheet: unused.
    "disableElements": "return []",
    "insertIndicatorStyles": "",
    # Logging helpers.
    "logAll": "",
    "logNone": "",
}


def main(path):
    lines = open(path).read().split("\n")
    out = []
    i = 0
    seen = set()
    while i < len(lines):
        m = re.match(r"^  function (\w+)\(([^)]*)\) \{$", lines[i])
        if m and m.group(1) in STUBS:
            name = m.group(1)
            seen.add(name)
            # Drop the body up to the closing brace at the same indent.
            j = i + 1
            while lines[j] != "  }":
                j += 1
            out.append("  function %s(%s) { %s }" % (name, m.group(2), STUBS[name]))
            i = j + 1
            continue
        out.append(lines[i])
        i += 1
    missing = set(STUBS) - seen
    if missing:
        sys.exit("not found: " + ", ".join(sorted(missing)))
    sys.stdout.write("\n".join(out))


main(sys.argv[1])
