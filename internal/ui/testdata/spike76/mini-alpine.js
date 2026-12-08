// Spike #76: a hand-written stand-in for the subset of Alpine.js that
// Logpond uses, to get a real size number. It is NOT wired into the page.
// Copied over static/vendor/alpine.min.js, it passed the same e2e specs
// as Alpine 3.17.6 (58 passed, 4 archive specs skipped) on 2026-12-08.
//
// Covers: Alpine.data / $data / initTree, x-data (object literal, name or
// name(args)), nested scopes, init()/destroy(), x-init, x-show, x-text,
// x-model (text, select, checkbox), x-bind / :attr (class, style,
// boolean and aria attributes, value), x-on / @ with .prevent .stop
// .self .outside and key modifiers, x-ref / $refs, $el $root $event
// $dispatch $nextTick $data, x-if, x-for (re-renders the list), x-effect,
// x-cloak, x-ignore, a MutationObserver for htmx swaps, and the
// alpine:init / alpine:initialized events.
(() => {
  // --- reactivity -------------------------------------------------------
  let active = null;
  const deps = new WeakMap();
  const proxies = new WeakMap();
  const pending = new Set();
  let flushing = false;

  const schedule = (run) => {
    pending.add(run);
    if (!flushing) {
      flushing = true;
      queueMicrotask(() => {
        flushing = false;
        const runs = [...pending];
        pending.clear();
        runs.forEach((r) => r.live && r());
      });
    }
  };

  const track = (target, key) => {
    if (!active) return;
    let m = deps.get(target);
    if (!m) deps.set(target, (m = new Map()));
    let s = m.get(key);
    if (!s) m.set(key, (s = new Set()));
    s.add(active);
    active.sets.add(s);
  };

  const trigger = (target, key) => {
    const s = deps.get(target)?.get(key);
    if (s) [...s].forEach(schedule);
  };

  const plain = (v) => v && typeof v === "object" && !(v instanceof Node) && !(v instanceof Event);

  const reactive = (obj) => {
    if (!plain(obj)) return obj;
    let p = proxies.get(obj);
    if (p) return p;
    p = new Proxy(obj, {
      get(t, k, r) {
        const v = Reflect.get(t, k, r);
        if (typeof k !== "symbol") track(t, k);
        return plain(v) ? reactive(v) : v;
      },
      set(t, k, v, r) {
        const had = Object.prototype.hasOwnProperty.call(t, k);
        const old = t[k];
        const ok = Reflect.set(t, k, v, r);
        if (!had || old !== v) {
          trigger(t, k);
          if (Array.isArray(t)) trigger(t, "length");
        }
        return ok;
      },
      deleteProperty(t, k) {
        const ok = Reflect.deleteProperty(t, k);
        trigger(t, k);
        return ok;
      },
    });
    proxies.set(obj, p);
    return p;
  };

  const effect = (el, fn) => {
    const run = () => {
      run.sets.forEach((s) => s.delete(run));
      run.sets.clear();
      const prev = active;
      active = run;
      try {
        fn();
      } catch (e) {
        console.error(e, el);
      } finally {
        active = prev;
      }
    };
    run.sets = new Set();
    run.live = true;
    onRemove(el, () => (run.live = false));
    run();
  };

  // --- element bookkeeping ----------------------------------------------
  const STACK = Symbol(), REFS = Symbol(), DATA = Symbol(), DONE = Symbol(), CLEAN = Symbol();
  const onRemove = (el, fn) => (el[CLEAN] ||= []).push(fn);
  const comps = {};

  const closestRoot = (el) => {
    while (el && !el[DATA]) el = el.parentElement;
    return el;
  };

  // --- scopes and evaluation --------------------------------------------
  // A scope is an array of data objects, innermost first. Lookups walk it;
  // anything not found falls through to globals (the `with` statement).
  const scopeProxy = (stack, magics) =>
    new Proxy(
      {},
      {
        has: (_, k) => k in magics || stack.some((d) => k in d),
        get(_, k, receiver) {
          if (k === Symbol.unscopables) return;
          if (k in magics) return magics[k]();
          const d = stack.find((o) => k in o);
          if (!d) return;
          const v = d[k];
          return typeof v === "function" ? v.bind(receiver) : v;
        },
        set(_, k, v) {
          (stack.find((o) => k in o) || stack[0])[k] = v;
          return true;
        },
      }
    );

  const magicsFor = (el, stack, extra) => {
    const root = () => closestRoot(el);
    return Object.assign(
      {
        $el: () => el,
        $root: root,
        $data: () => scopeOf(el, stack),
        $refs: () => {
          const out = {};
          for (let r = root(); r; r = closestRoot(r.parentElement)) for (const k in r[REFS]) out[k] ??= r[REFS][k];
          return out;
        },
        $dispatch: () => (name, detail) =>
          el.dispatchEvent(new CustomEvent(name, { detail, bubbles: true, composed: true, cancelable: true })),
        $nextTick: () => (fn) => new Promise((res) => queueMicrotask(() => queueMicrotask(() => res(fn && fn())))),
      },
      extra
    );
  };

  const scopeOf = (el, stack, extra) => scopeProxy(stack, magicsFor(el, stack, extra));

  const cache = {};
  const compile = (expr) => {
    if (cache[expr]) return cache[expr];
    let f;
    try {
      f = new Function("$s", `with($s){return (${expr})}`);
    } catch {
      f = new Function("$s", `with($s){${expr}}`);
    }
    return (cache[expr] = f);
  };

  const evaluate = (el, stack, expr, extra) => {
    const s = scopeOf(el, stack, extra);
    const v = compile(expr)(s);
    return typeof v === "function" && /^[\w$.]+$/.test(expr.trim()) ? v.call(s, extra && extra.$event()) : v;
  };

  const assign = (el, stack, expr, value) => {
    const s = scopeOf(el, stack);
    new Function("$s", "$v", `with($s){${expr}=$v}`)(s, value);
  };

  // --- directives -------------------------------------------------------
  const keyNames = { escape: "Escape", enter: "Enter", up: "ArrowUp", down: "ArrowDown", tab: "Tab", space: " " };
  const boolAttrs = /^(disabled|checked|selected|hidden|readonly|required|open|multiple)$/;
  const keepFalse = /^aria-(pressed|checked|expanded|selected)$/;

  const bind = (el, stack, name, expr) => {
    const base = name === "class" ? el.className : name === "style" ? el.getAttribute("style") || "" : null;
    effect(el, () => {
      const v = evaluate(el, stack, expr);
      if (name === "class") {
        const extra =
          typeof v === "string" ? v : Array.isArray(v) ? v.join(" ") : v ? Object.keys(v).filter((k) => v[k]).join(" ") : "";
        el.className = (base + " " + extra).trim();
      } else if (name === "style") {
        if (v && typeof v === "object") {
          el.setAttribute("style", base);
          for (const k in v) el.style[k] = v[k];
        } else el.setAttribute("style", base + ";" + (v || ""));
      } else if (name === "value") {
        el.value = v ?? "";
      } else if (boolAttrs.test(name)) {
        el.toggleAttribute(name, !!v);
        if (name in el) el[name] = !!v;
      } else if (v == null || (v === false && !keepFalse.test(name))) {
        el.removeAttribute(name);
      } else el.setAttribute(name, v);
    });
  };

  const on = (el, stack, spec, expr) => {
    const [event, ...mods] = spec.split(".");
    const has = (m) => mods.includes(m);
    const keys = mods.filter((m) => keyNames[m]).map((m) => keyNames[m]);
    const target = has("outside") || has("document") ? document : has("window") ? window : el;
    const handler = (e) => {
      if (has("outside") && (el.contains(e.target) || !el.isConnected || el.offsetParent === null)) return;
      if (has("self") && e.target !== el) return;
      if (keys.length && !keys.includes(e.key)) return;
      if (has("prevent")) e.preventDefault();
      if (has("stop")) e.stopPropagation();
      evaluate(el, stack, expr, { $event: () => e });
    };
    target.addEventListener(event, handler);
    onRemove(el, () => target.removeEventListener(event, handler));
  };

  const model = (el, stack, expr) => {
    const check = el.type === "checkbox";
    const evt = check || el.tagName === "SELECT" ? "change" : "input";
    el.addEventListener(evt, () => assign(el, stack, expr, check ? el.checked : el.value));
    effect(el, () => {
      const v = evaluate(el, stack, expr);
      if (check) el.checked = !!v;
      else if (el.value !== String(v ?? "")) el.value = v ?? "";
    });
  };

  const template = (tpl, stack, render) => {
    let nodes = [];
    const clear = () => {
      nodes.forEach(destroyTree);
      nodes.forEach((n) => n.remove());
      nodes = [];
    };
    onRemove(tpl, clear);
    effect(tpl, () => {
      const items = render();
      clear();
      let after = tpl;
      for (const scope of items) {
        const n = tpl.content.firstElementChild.cloneNode(true);
        n[DONE] = true;
        after.after(n);
        after = n;
        nodes.push(n);
        queueMicrotask(() => walk(n, scope ? [reactive(scope), ...stack] : stack, true));
      }
    });
  };

  const forLoop = (tpl, stack, expr) => {
    const [, lhs, rhs] = expr.match(/^\s*\(?\s*([^)]*?)\s*\)?\s+in\s+(.+)$/);
    const [item, index] = lhs.split(",").map((s) => s.trim());
    template(tpl, stack, () => {
      const list = evaluate(tpl, stack, rhs) || [];
      return [...list].map((v, i) => ({ [item]: v, ...(index ? { [index]: i } : {}) }));
    });
  };

  const walk = (el, stack, force) => {
    if (el.nodeType !== 1 || (el[DONE] && !force) || el.hasAttribute("x-ignore")) return;
    el[DONE] = true;
    el[STACK] = stack;
    const attrs = [...el.attributes];
    const data = el.getAttribute("x-data");
    if (data !== null) {
      const m = data.trim().match(/^([\w$]+)(?:\((.*)\))?$/s);
      let obj;
      if (m && comps[m[1]]) obj = comps[m[1]](...(m[2] ? evaluate(el, stack, `[${m[2]}]`) : []));
      else obj = evaluate(el, stack, data || "{}");
      const d = reactive(obj || {});
      el[DATA] = d;
      el[REFS] = {};
      stack = [d, ...stack];
      el[STACK] = stack;
      // Like Alpine, init() runs before the children are bound, so it can
      // read server-rendered values before x-model overwrites them. Refs
      // are collected up front so init() can use $refs.
      for (const r of el.querySelectorAll("[x-ref]")) if (r.parentElement.closest("[x-data]") === el || r === el) el[REFS][r.getAttribute("x-ref")] = r;
      if (d.init) evaluate(el, stack, "init");
      if (d.destroy) onRemove(el, () => evaluate(el, stack, "destroy"));
    }
    let after = [];
    for (const { name, value } of attrs) {
      let m;
      if (name === "x-ref") (closestRoot(el) || el)[REFS] ||= {}, ((closestRoot(el) || el)[REFS][value] = el);
      else if (name === "x-show") {
        const display = el.style.display === "none" ? "" : el.style.display;
        effect(el, () => (el.style.display = evaluate(el, stack, value) ? display : "none"));
      } else if (name === "x-text") effect(el, () => (el.textContent = evaluate(el, stack, value) ?? ""));
      else if (name === "x-model") model(el, stack, value);
      else if (name === "x-effect") effect(el, () => evaluate(el, stack, value));
      else if (name === "x-init") after.push(() => evaluate(el, stack, value));
      else if (name === "x-if") return template(el, stack, () => (evaluate(el, stack, value) ? [null] : []));
      else if (name === "x-for") return forLoop(el, stack, value);
      else if ((m = name.match(/^(?:x-on:|@)(.+)$/))) on(el, stack, m[1], value);
      else if ((m = name.match(/^(?:x-bind)?:(.+)$/)) && m[1] !== "key") bind(el, stack, m[1], value);
    }
    for (const c of [...el.children]) walk(c, stack);
    after.forEach((f) => f());
    el.removeAttribute("x-cloak");
  };

  const destroyTree = (el) => {
    if (el.nodeType !== 1) return;
    (el[CLEAN] || []).forEach((f) => f());
    el[CLEAN] = null;
    [...el.children].forEach(destroyTree);
  };

  const initTree = (el) => {
    const parent = el.parentElement && (el.parentElement.closest("*") && findStack(el.parentElement));
    walk(el, parent || []);
  };
  const findStack = (el) => {
    while (el && !el[STACK]) el = el.parentElement;
    return el ? el[STACK] : null;
  };

  const observer = new MutationObserver((records) => {
    for (const r of records) {
      r.removedNodes.forEach((n) => !n.isConnected && destroyTree(n));
      r.addedNodes.forEach((n) => n.nodeType === 1 && n.isConnected && !n[DONE] && initTree(n));
    }
  });

  window.Alpine = {
    data: (name, fn) => (comps[name] = fn),
    $data: (el) => {
      const s = findStack(el);
      return s && scopeOf(el, s);
    },
    initTree,
    nextTick: (fn) => queueMicrotask(fn),
    start() {
      document.dispatchEvent(new CustomEvent("alpine:init"));
      walk(document.documentElement, []);
      observer.observe(document.documentElement, { childList: true, subtree: true });
      document.dispatchEvent(new CustomEvent("alpine:initialized"));
    },
  };
  queueMicrotask(() => window.Alpine.start());
})();
