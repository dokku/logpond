// #160: the Admin Sources tab. The create flyout, the show-once secret,
// and the rename, revoke and Require a token dialogs. Writes go through
// htmx and answer with the whole pane (#sources-pane); a refused write
// shows its message in the dialog's error line (157-auth.js) and the
// dialog stays open.

// sourcesPanePath is the pane's write URL for a source and a sub-path.
function sourcesPanePath(source, sub) {
  const base = "/ui/admin/sources/" + encodeURIComponent(source);
  return sub ? base + "/" + sub : base;
}

document.addEventListener("alpine:init", () => {
  Alpine.data("sourcesPane", (showNew) => ({
    // flyout: "" (closed), "form" (create) or "done" (the new secret).
    flyout: showNew ? "done" : "",
    dialog: "",
    current: { id: "", label: "", prefix: "", note: "", last: false },
    label: "",
    opener: null,

    init() {
      if (showNew) this.$nextTick(() => this.$refs.done && this.$refs.done.focus());
      // The secret leaves the DOM when the page goes away, so the
      // back/forward cache never holds it.
      this._hide = () => this.dropSecret();
      window.addEventListener("pagehide", this._hide);
    },
    destroy() {
      window.removeEventListener("pagehide", this._hide);
    },

    source() {
      return this.$root.dataset.source || "";
    },
    remember(ev) {
      this.opener = ev && ev.currentTarget ? ev.currentTarget : null;
    },
    restoreFocus() {
      const el = this.opener;
      this.opener = null;
      if (el && el.isConnected) el.focus();
    },
    dropSecret() {
      // Looked up rather than an x-ref: the box has its own x-data
      // (tokenCopy), so a ref on it would register on that scope.
      const box = this.$root.querySelector(".token-new");
      if (box) box.remove();
    },

    openCreate(ev) {
      this.remember(ev);
      this.dropSecret();
      this.flyout = "form";
      this.$nextTick(() => this.$refs.createLabel && this.$refs.createLabel.focus());
    },
    closeFlyout() {
      if (this.flyout === "done") this.dropSecret();
      this.flyout = "";
      this.restoreFocus();
    },

    openRename(data, ev) {
      this.remember(ev);
      this.current = { id: data.id, label: data.label, prefix: "", note: "", last: false };
      this.label = data.label;
      this.dialog = "rename";
      this.$nextTick(() => {
        const el = this.$refs.renameLabel;
        if (el) {
          el.focus();
          el.select();
        }
      });
    },
    openRevoke(data, ev) {
      this.remember(ev);
      this.current = { id: data.id, label: data.label, prefix: data.prefix, note: data.note, last: data.last === "true" };
      this.dialog = "revoke";
      this.$nextTick(() => this.$refs.revokeConfirm && this.$refs.revokeConfirm.focus());
    },
    openSwitch(which, ev) {
      this.remember(ev);
      this.dialog = which;
      this.$nextTick(() => this.$refs.switchConfirm && this.$refs.switchConfirm.focus());
    },
    closeDialog() {
      this.dialog = "";
      this.restoreFocus();
    },

    // send runs a write; elt is inside the dialog's [data-auth-form], so
    // a 4xx answer lands in its error line instead of the pane.
    send(verb, sub, values, elt) {
      return htmx.ajax(verb, sourcesPanePath(this.source(), sub), {
        source: elt,
        target: "#sources-pane",
        swap: "outerHTML",
        values: values,
      });
    },
  }));
});
