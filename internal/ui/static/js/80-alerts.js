// #80 Alerts on saved-query result counts (PRD §7.13, §13.29): the
// "Alert on this query" section of the save dialog (savedQueryAlert,
// save-query-dialog slot) and the Alerts list on the /alerts page
// (alertsAdmin, alerts-page slot; #157 grouped it by creator).

// Windows the form offers. A stored alert with another window (set
// through the API) keeps it as an extra option.
const alertsWindows = ["1m", "5m", "10m", "15m", "30m", "1h", "4h", "24h"];

// The search presets a window can open as (see 37-saved-queries.js).
const alertsSearchPresets = ["15m", "1h", "6h", "24h", "7d"];

function alertsDefaultForm() {
  return { enabled: false, comparator: "above", threshold: "", window: "5m", delivery: "webhook", target: "" };
}

// The form state for a stored alert.
function alertsFormFrom(a) {
  return {
    enabled: !!a.enabled,
    comparator: a.comparator || "above",
    threshold: a.threshold === undefined || a.threshold === null ? "" : String(a.threshold),
    window: a.window || "5m",
    delivery: a.delivery || "webhook",
    target: a.target || "",
  };
}

// The window options for a form: the presets plus its own window.
function alertsWindowOptions(current) {
  return current && !alertsWindows.includes(current) ? [...alertsWindows, current] : alertsWindows;
}

// The first problem with a form, or "". The server checks again
// (and also that a script exists and is executable).
function alertsFormError(form) {
  const t = String(form.threshold).trim();
  if (!/^\d+$/.test(t)) return "Threshold must be a whole number, 0 or more.";
  if (form.comparator === "below" && Number(t) === 0) return "A count is never below 0. Use 1 or more.";
  const target = String(form.target || "").trim();
  if (form.delivery === "script") {
    if (!target) return "Enter the script's path.";
    if (!target.startsWith("/")) return "The script path must be absolute, starting with /.";
  } else {
    if (!target) return "Enter the webhook URL.";
    if (!/^https?:\/\/[^\s/?#]+/i.test(target)) return "The webhook URL must start with http:// or https://.";
  }
  return "";
}

// The JSON alert object for a form (PRD §13.29).
function alertsRequestBody(form, enabled) {
  return {
    enabled: enabled === undefined ? !!form.enabled : enabled,
    comparator: form.comparator,
    threshold: Number(String(form.threshold).trim()),
    window: form.window,
    delivery: form.delivery,
    target: String(form.target || "").trim(),
  };
}

// "> 50 in 5m" / "< 1 in 10m".
function alertsRuleLabel(a) {
  return `${a.comparator === "below" ? "<" : ">"} ${a.threshold} in ${a.window}`;
}

// "minute" for 1m, else the interval as given ("30s", "5m").
function alertsIntervalText(interval) {
  return !interval || interval === "1m" ? "minute" : interval;
}

// A webhook shows its host only (the path may hold a token); a script
// shows its file name.
function alertsDeliveryLabel(a) {
  if (a.delivery === "script") {
    const name = String(a.target || "").split("/").pop();
    return `Script · ${name}`;
  }
  const m = /^https?:\/\/(?:[^@/?#]*@)?([^/?#]+)/i.exec(a.target || "");
  return `Webhook · ${m ? m[1] : "?"}`;
}

// The state key and label: off, error, triggered or ok.
function alertsStateKey(a) {
  if (!a.enabled) return "off";
  if (a.last_error) return "error";
  return a.state === "triggered" ? "triggered" : "ok";
}

function alertsStateLabel(a) {
  return { off: "Off", error: "Error", triggered: "Triggered", ok: "OK" }[alertsStateKey(a)];
}

// "14:32 · 73" in local time, "Never" before the first check.
function alertsLastCheckLabel(a) {
  if (!a.last_checked_at) return "Never";
  const d = new Date(a.last_checked_at);
  const time = isNaN(d) ? a.last_checked_at : d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  if (a.last_error || a.last_count === null || a.last_count === undefined) return time;
  return `${time} · ${a.last_count_exact === false ? "≥ " : ""}${a.last_count}`;
}

// The search for an alert's query over its window.
function alertsSearchLink(a, now) {
  const q = a.q ? "q=" + encodeURIComponent(a.q) + "&" : "";
  if (alertsSearchPresets.includes(a.window)) return `/?${q}range=${a.window}&sort=desc`;
  const at = now === undefined ? Date.now() : now;
  const ms = savedQueryDurationMs(a.window);
  const iso = (t) => new Date(t).toISOString().replace(/\.\d{3}Z$/, "Z");
  if (!(ms > 0)) return `/?${q}range=1h&sort=desc`;
  return `/?${q}range=custom&from=${encodeURIComponent(iso(at - ms))}&to=${encodeURIComponent(iso(at))}&sort=desc`;
}

// A summary of a POST /api/alerts/test response.
function alertsTestSummary(body) {
  const results = (body && body.results) || [];
  if (!results.length) return "No enabled alerts to test.";
  if (results.length === 1) {
    const r = results[0];
    return r.ok ? "Test sent." : `Test failed: ${r.error}`;
  }
  const failed = results.filter((r) => !r.ok);
  if (!failed.length) return `Sent ${results.length} tests.`;
  return `Sent ${results.length - failed.length} of ${results.length} tests. Failed: ${failed.map((r) => `${r.name} (${r.error})`).join(", ")}`;
}

async function alertsErrorMessage(res) {
  try {
    const body = await res.json();
    if (body && body.error && body.error.message) return body.error.message;
  } catch (_) {
    // not JSON
  }
  return `Request failed (${res.status}).`;
}

async function alertsPostTest(payload) {
  const res = await fetch("/api/alerts/test", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: payload === undefined ? "" : JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await alertsErrorMessage(res));
  return res.json();
}

document.addEventListener("alpine:init", () => {
  // The Alert section of the save dialog. It sits inside
  // savedQuerySave's scope, so `open` and `name` are the dialog's.
  Alpine.data("savedQueryAlert", () => ({
    form: alertsDefaultForm(),
    intervalText: "minute",
    intervalLoaded: false,
    testing: false,
    testResult: "",
    testOK: false,
    init() {
      const host = this.$el.closest(".sq-anchor");
      if (host) host.addEventListener("saved-query-before-save", (e) => this.addToRequest(e.detail));
      // The More menu's "Create alert" (#157). The dialog's own listener
      // opens it first, and opening resets the form in a microtask, so
      // the alert is switched on after that, in a task.
      window.addEventListener("create-alert", () => {
        setTimeout(() => {
          this.form.enabled = true;
        }, 0);
      });
      if (this.$watch) {
        this.$watch("open", (isOpen) => {
          if (isOpen) this.reset();
        });
        this.$watch("form.enabled", (on) => {
          if (on) this.loadInterval();
        });
      }
    },
    reset() {
      this.form = alertsDefaultForm();
      this.testResult = "";
    },
    windowOptions() {
      return alertsWindowOptions(this.form.window);
    },
    // Adds the alert to the save request, or stops it with an error.
    addToRequest(detail) {
      if (!this.form.enabled) return;
      const err = alertsFormError(this.form);
      if (err) {
        detail.error = err;
        return;
      }
      detail.body.alert = alertsRequestBody(this.form, true);
    },
    async loadInterval() {
      if (this.intervalLoaded) return;
      this.intervalLoaded = true;
      try {
        const res = await fetch("/api/alerts");
        if (res.ok) this.intervalText = alertsIntervalText((await res.json()).check_interval);
      } catch (_) {
        // keep the default text
      }
    },
    async sendTest() {
      const err = alertsFormError(this.form);
      if (err) {
        this.testOK = false;
        this.testResult = err;
        return;
      }
      const input = document.querySelector("input[name='q']");
      this.testing = true;
      this.testResult = "Sending…";
      try {
        const body = await alertsPostTest({
          name: (this.name || "").trim(),
          q: input ? input.value.trim() : "",
          alert: alertsRequestBody(this.form, true),
        });
        this.testOK = !!(body.results && body.results[0] && body.results[0].ok);
        this.testResult = alertsTestSummary(body);
      } catch (e) {
        this.testOK = false;
        this.testResult = e.message;
      } finally {
        this.testing = false;
      }
    },
  }));

  // The Alerts page list.
  Alpine.data("alertsAdmin", (mine) => ({
    items: [],
    mine: !!mine,
    loaded: false,
    loading: false,
    error: "",
    summary: "",
    intervalText: "minute",
    testingAll: false,
    busy: {},
    editing: "",
    form: alertsDefaultForm(),
    editError: "",
    saving: false,
    timer: null,
    init() {
      this.load();
      // Refresh states while the page is open, but not under an open editor.
      this.timer = setInterval(() => {
        if (!this.editing && !document.hidden) this.load();
      }, 30000);
    },
    destroy() {
      clearInterval(this.timer);
    },
    // The rows to show: grouped Yours / Others / Before sign-in with
    // sign-in on, and only yours under Mine.
    shown() {
      const me = authCurrentUserId();
      return this.mine && me ? this.items.filter((a) => a.created_by && a.created_by.id === me) : this.items;
    },
    visible() {
      return authGroupHeads(this.shown()).order;
    },
    groupHead(a) {
      return authGroupHeads(this.shown()).heads[a.saved_query_id] || "";
    },
    creatorNote(a) {
      return authCreatorNote(a);
    },
    setMine(on) {
      this.mine = on;
      const url = new URL(window.location.href);
      if (on) url.searchParams.set("mine", "1");
      else url.searchParams.delete("mine");
      history.replaceState(null, "", url.pathname + url.search);
    },
    async load() {
      this.loading = true;
      try {
        const res = await fetch("/api/alerts");
        if (!res.ok) throw new Error(await alertsErrorMessage(res));
        const body = await res.json();
        this.items = body.alerts || [];
        this.intervalText = alertsIntervalText(body.check_interval);
        this.loaded = true;
        this.error = "";
      } catch (e) {
        this.error = e.message;
      } finally {
        this.loading = false;
      }
    },
    enabledCount() {
      return this.items.filter((a) => a.enabled).length;
    },
    windowOptions() {
      return alertsWindowOptions(this.form.window);
    },
    ruleLabel: alertsRuleLabel,
    stateKey: alertsStateKey,
    stateLabel: alertsStateLabel,
    lastCheckLabel: alertsLastCheckLabel,
    deliveryLabel: alertsDeliveryLabel,
    searchLink(a) {
      return alertsSearchLink(a);
    },
    edit(a) {
      if (this.editing === a.saved_query_id) return this.cancelEdit();
      this.editing = a.saved_query_id;
      this.form = alertsFormFrom(a);
      this.editError = "";
    },
    cancelEdit() {
      this.editing = "";
      this.editError = "";
    },
    async saveEdit(a) {
      const err = alertsFormError(this.form);
      if (err) {
        this.editError = err;
        return;
      }
      this.saving = true;
      this.editError = "";
      try {
        const res = await fetch(`/api/saved-queries/${encodeURIComponent(a.saved_query_id)}/alert`, {
          method: "PUT",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(alertsRequestBody(this.form)),
        });
        if (!res.ok) throw new Error(await alertsErrorMessage(res));
        const saved = await res.json();
        this.items = this.items.map((x) => (x.saved_query_id === saved.saved_query_id ? saved : x));
        this.editing = "";
        this.summary = `Saved the alert for ${saved.name}.`;
      } catch (e) {
        this.editError = e.message;
      } finally {
        this.saving = false;
      }
    },
    async removeAlert(a) {
      if (!window.confirm(`Delete the alert for "${a.name}"? The saved query stays.`)) return;
      this.saving = true;
      try {
        const res = await fetch(`/api/saved-queries/${encodeURIComponent(a.saved_query_id)}/alert`, { method: "DELETE" });
        if (res.status !== 204 && res.status !== 404) throw new Error(await alertsErrorMessage(res));
        this.items = this.items.filter((x) => x.saved_query_id !== a.saved_query_id);
        this.editing = "";
        this.summary = `Deleted the alert for ${a.name}.`;
      } catch (e) {
        this.editError = e.message;
      } finally {
        this.saving = false;
      }
    },
    async testOne(a) {
      this.busy = { ...this.busy, [a.saved_query_id]: true };
      try {
        const body = await alertsPostTest({ saved_query_id: a.saved_query_id });
        this.summary = `${a.name}: ${alertsTestSummary(body)}`;
      } catch (e) {
        this.summary = `${a.name}: ${e.message}`;
      } finally {
        this.busy = { ...this.busy, [a.saved_query_id]: false };
      }
    },
    async testAll() {
      this.testingAll = true;
      this.summary = "Sending tests…";
      try {
        this.summary = alertsTestSummary(await alertsPostTest());
      } catch (e) {
        this.summary = e.message;
      } finally {
        this.testingAll = false;
      }
    },
  }));
});
