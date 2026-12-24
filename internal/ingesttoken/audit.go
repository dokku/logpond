package ingesttoken

import (
	"context"

	"github.com/dokku/logpond/internal/audit"
)

// The audit entries of ingest token writes. The API and the UI
// handlers call these, so both record the same entries; the registry
// itself never annotates a request.

// Target is the audit target of an ingest token write.
func Target(t TokenView) audit.Target {
	return audit.Target{Type: "ingest_token", ID: t.ID, Name: t.Label}
}

// state is a token's audit change form. It has no key named token or
// *_hash; audit.Change would drop those anyway.
func state(t TokenView) map[string]any {
	return map[string]any{"label": t.Label, "prefix": t.Prefix, "source": t.Source, "revoked": t.RevokedAt != nil}
}

// AnnotateSourceUpdate, AnnotateCreate and AnnotateToken name a
// write's audit action before the write, so a refused write is
// recorded under the action rather than the route pattern. The Record
// functions fill in the target and change after a success.
func AnnotateSourceUpdate(ctx context.Context, source string) {
	audit.Annotate(ctx, "source.update", audit.Target{Type: "source", Name: source}, nil)
}

// AnnotateCreate names an ingest_token.create before the write.
func AnnotateCreate(ctx context.Context, source string) {
	audit.Annotate(ctx, "ingest_token.create", audit.Target{Type: "ingest_token"}, map[string]any{"source": source})
}

// AnnotateToken names a write on one token (update, revoke, restore,
// delete) before the write.
func AnnotateToken(ctx context.Context, action, source, id string) {
	audit.Annotate(ctx, action, audit.Target{Type: "ingest_token", ID: id}, map[string]any{"source": source})
}

func annotate(ctx context.Context, action string, t TokenView) {
	audit.Annotate(ctx, action, Target(t), map[string]any{"source": t.Source, "prefix": t.Prefix})
}

// RecordCreate records a create. When creating the token turned the
// source's require_token on, that goes in the same change: before has
// require_token false and after has it true. It is one SetChange call,
// because a second one would overwrite the first.
func RecordCreate(ctx context.Context, c Created) {
	annotate(ctx, "ingest_token.create", c.Token)
	after := state(c.Token)
	var before map[string]any
	if c.AutoOn {
		before = map[string]any{"require_token": false}
		after["require_token"] = true
	}
	audit.SetChange(ctx, before, after)
}

// RecordRename records a label change. A rename to the same label
// changes nothing and records nothing. Call it only after the rename
// succeeded: audit.Skip drops the entry whatever the status.
func RecordRename(ctx context.Context, before, after TokenView) {
	if before.Label == after.Label {
		audit.Skip(ctx)
		return
	}
	annotate(ctx, "ingest_token.update", after)
	audit.SetChange(ctx, state(before), state(after))
}

// RecordAction records a revoke, a restore or a delete; t is the token
// after the action (before it, for a delete).
func RecordAction(ctx context.Context, action string, t TokenView) {
	annotate(ctx, action, t)
	switch action {
	case "ingest_token.revoke", "ingest_token.restore":
		before := state(t)
		before["revoked"] = action == "ingest_token.restore"
		audit.SetChange(ctx, before, state(t))
	}
}

// RecordSourceUpdate records a Require a token change. Setting the
// value it already has records nothing. Call it only after the write
// succeeded: audit.Skip drops the entry whatever the status.
func RecordSourceUpdate(ctx context.Context, source string, before, after bool) {
	if before == after {
		audit.Skip(ctx)
		return
	}
	audit.Annotate(ctx, "source.update", audit.Target{Type: "source", Name: source}, nil)
	audit.SetChange(ctx, map[string]any{"require_token": before}, map[string]any{"require_token": after})
}
