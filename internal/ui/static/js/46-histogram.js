// Event-count histogram (PRD §7.12.5). /ui/query/histogram draws the bars;
// this adds the hover and focus tooltip, the axis labels in the page's
// Local/UTC mode, and zooming: drag across the strip, click a bar, or
// pick a bar with the arrow keys and press Enter.

// [start, end] epoch ms of each of `n` buckets of `iv` ms, aligned to the
// interval and clipped to [from, to], as the server buckets them.
function hist46Buckets(from, to, iv, n) {
  const first = Math.floor(from / iv) * iv;
  const out = [];
  for (let i = 0; i < n; i++) {
    const s = first + i * iv;
    out.push([Math.max(s, from), Math.min(s + iv, to)]);
  }
  return out;
}

// The bucket under pixel `x` of a strip `width` pixels wide.
function hist46Index(x, width, from, to, iv, n) {
  const t = from + (Math.min(Math.max(x, 0), width) / width) * (to - from);
  return Math.min(Math.max(Math.floor(t / iv) - Math.floor(from / iv), 0), n - 1);
}

// The buckets a drag from x0 to x1 covers, as [first, last] indexes.
function hist46Span(x0, x1, width, from, to, iv, n) {
  const a = hist46Index(Math.min(x0, x1), width, from, to, iv, n);
  const b = hist46Index(Math.max(x0, x1), width, from, to, iv, n);
  return [a, b];
}

// Epoch ms as the custom range inputs take it: UTC, since the server
// reads them as UTC, with seconds only when there are any.
function hist46Input(ms) {
  const s = new Date(ms).toISOString();
  return s.slice(17, 19) === "00" ? s.slice(0, 16) : s.slice(0, 19);
}

const hist46Formats = {};

// "Apr 14 04:00" (or "04:00" without the date, "04:00:15" with seconds)
// in the Local or UTC `mode`.
function hist46Time(ms, mode, date, secs) {
  const zone = mode === "utc" ? "UTC" : undefined;
  const key = mode + secs;
  hist46Formats[key] ||= new Intl.DateTimeFormat("en-US", {
    timeZone: zone, hourCycle: "h23", month: "short", day: "numeric",
    hour: "2-digit", minute: "2-digit", second: secs ? "2-digit" : undefined,
  });
  const p = {};
  for (const x of hist46Formats[key].formatToParts(ms)) p[x.type] = x.value;
  const time = p.hour + ":" + p.minute + (secs ? ":" + p.second : "");
  return date ? p.month + " " + p.day + " " + time : time;
}

// "30 seconds", "1 minute", "3 hours", "1 day".
function hist46Every(ms) {
  for (const [unit, size] of [["day", 864e5], ["hour", 36e5], ["minute", 6e4], ["second", 1e3]]) {
    if (ms >= size && ms % size === 0) {
      const n = ms / size;
      return n + " " + unit + (n === 1 ? "" : "s");
    }
  }
  return ms + " ms";
}

// The date part of hist46Time: "Apr 14".
function hist46Day(ms, mode) {
  return hist46Time(ms, mode, true, false).slice(0, -6);
}

// "18:30 - 19:00 · 412 events" for the range [s, e] in `mode`. With
// `dates` (a strip spanning days) the start shows its date, and the end
// too when it is on another day.
function hist46Label(s, e, count, mode, dates, secs) {
  const b = hist46Time(e, mode, dates && hist46Day(s, mode) !== hist46Day(e, mode), secs);
  return hist46Time(s, mode, dates, secs) + " - " + b + " · " + count.toLocaleString("en-US") + (count === 1 ? " event" : " events");
}

// Sets the search to the custom range [s, e] and re-runs it, through the
// same form fields a typed custom range uses, so the URL follows (#43).
function hist46Zoom(s, e) {
  const form = document.querySelector(".search-form");
  if (!form) return;
  const set = (el, v, type) => {
    el.value = v;
    el.dispatchEvent(new Event(type, { bubbles: true }));
  };
  set(form.time_preset, "custom", "change");
  for (const [el, ms] of [[form.from, s], [form.to, e]]) {
    const v = hist46Input(ms);
    // datetime-local defaults to whole minutes; allow the seconds.
    if (v.length > 16) el.step = 1;
    set(el, v, "input");
  }
  htmx.trigger(form, "submit");
}

document.addEventListener("alpine:init", () => {
  Alpine.data("eventHistogram", () => ({
    i: -1,
    drag: null,
    init() {
      const d = this.$el.dataset;
      this.from = +d.from;
      this.to = +d.to;
      this.iv = +d.iv;
      this.counts = d.counts.split(",").map(Number);
      this.n = this.counts.length;
      this.buckets = hist46Buckets(this.from, this.to, this.iv, this.n);
      this.secs = this.iv < 6e4;
      this.plot = this.$el.querySelector(".hist46-plot");
      this.plot.setAttribute("aria-valuemax", this.n - 1);
      const on = (type, fn) => this.plot.addEventListener(type, fn.bind(this));
      on("pointerdown", this.down);
      on("pointermove", this.move);
      on("pointerup", this.up);
      on("pointerleave", () => this.drag || this.show(-1));
      on("keydown", this.key);
      on("focus", () => this.show(Math.max(this.i, 0)));
      on("blur", () => this.show(-1));
    },
    mode() {
      return timestampMode();
    },
    // Axis labels and the text alternative, in the current mode. `tz`
    // is the page's Local/UTC mode, read so a toggle re-renders them.
    // The template's x-effect reads only `tz` and calls this on the next
    // tick, so state read here (the active bar) does not re-run it.
    render(tz) {
      const m = tz || this.mode();
      const day = (ms) => hist46Day(ms, m);
      const multi = (this.multi = day(this.from) !== day(this.to));
      const ends = [this.from, (this.from + this.to) / 2, this.to];
      this.$el.querySelectorAll(".hist46-axis span").forEach((el, k) => {
        el.textContent = hist46Time(ends[k], m, k === 0 || (multi && day(ends[k]) !== day(ends[k - 1])), this.secs);
      });
      const top = this.counts.indexOf(Math.max(...this.counts));
      const total = this.counts.reduce((a, b) => a + b, 0);
      this.$el.querySelector(".hist46-sr").textContent =
        `Matching events per ${hist46Every(this.iv)}, ${hist46Time(this.from, m, true, this.secs)} to ` +
        `${hist46Time(this.to, m, true, this.secs)} ${m === "utc" ? "UTC" : "local time"}: ` +
        `${total.toLocaleString("en-US")} in total, most in ${hist46Label(...this.buckets[top], this.counts[top], m, true, this.secs)}.`;
      if (this.i >= 0) this.show(this.i);
    },
    x(e) {
      const r = this.plot.getBoundingClientRect();
      return [e.clientX - r.left, r.width];
    },
    // Highlights bucket `i` and shows its tooltip; -1 hides it.
    show(i, text) {
      this.i = i;
      const tip = this.$el.querySelector(".hist46-tip");
      this.$el.querySelectorAll("rect").forEach((r) => r.classList.toggle("on", +r.dataset.i === i));
      tip.hidden = i < 0 && !text;
      if (tip.hidden) return;
      const m = this.mode();
      const [s, e] = this.buckets[i];
      tip.textContent = text || hist46Label(s, e, this.counts[i], m, this.multi, this.secs);
      this.plot.setAttribute("aria-valuenow", i);
      this.plot.setAttribute("aria-valuetext", tip.textContent);
      const w = this.plot.clientWidth;
      const mid = ((s + e) / 2 - this.from) / (this.to - this.from) * w;
      tip.style.left = Math.min(Math.max(mid - tip.offsetWidth / 2, 0), w - tip.offsetWidth) + "px";
    },
    down(e) {
      if (e.button) return;
      e.preventDefault();
      this.plot.setPointerCapture?.(e.pointerId);
      this.drag = [this.x(e)[0]];
    },
    move(e) {
      const [x, w] = this.x(e);
      if (!this.drag) return this.show(hist46Index(x, w, this.from, this.to, this.iv, this.n));
      this.drag[1] = x;
      const [a, b] = hist46Span(this.drag[0], x, w, this.from, this.to, this.iv, this.n);
      const s = this.buckets[a][0];
      const t = this.buckets[b][1];
      const sel = this.$el.querySelector(".hist46-sel");
      const span = this.to - this.from;
      sel.hidden = false;
      sel.style.left = ((s - this.from) / span) * 100 + "%";
      sel.style.width = ((t - s) / span) * 100 + "%";
      const sum = this.counts.slice(a, b + 1).reduce((p, c) => p + c, 0);
      this.show(b, hist46Label(s, t, sum, this.mode(), this.multi, this.secs) + " · release to zoom");
    },
    up(e) {
      if (!this.drag) return;
      const [x, w] = this.x(e);
      const x0 = this.drag[0];
      this.drag = null;
      this.$el.querySelector(".hist46-sel").hidden = true;
      // A click (no real drag) zooms to the bucket under the pointer.
      const [a, b] = hist46Span(x0, Math.abs(x - x0) < 4 ? x0 : x, w, this.from, this.to, this.iv, this.n);
      hist46Zoom(this.buckets[a][0], this.buckets[b][1]);
    },
    key(e) {
      const step = { ArrowLeft: -1, ArrowDown: -1, ArrowRight: 1, ArrowUp: 1, Home: -this.n, End: this.n }[e.key];
      if (step) {
        e.preventDefault();
        this.show(Math.min(Math.max(this.i + step, 0), this.n - 1));
      } else if ((e.key === "Enter" || e.key === " ") && this.i >= 0) {
        e.preventDefault();
        hist46Zoom(...this.buckets[this.i]);
      } else if (e.key === "Escape") {
        this.drag = null;
        this.$el.querySelector(".hist46-sel").hidden = true;
        this.show(-1);
      }
    },
  }));
});
