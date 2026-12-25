package extraction

import (
	"context"
	"encoding/json"

	"github.com/dokku/logpond/internal/audit"
)

// The audit entries of extraction rule writes. The API and the UI
// handlers call these, so both record the same entries; the registry
// itself never annotates a request. Previews record nothing.

// Audit actions.
const (
	ActionUpdate  = "source.extract.update"
	ActionReset   = "source.extract.reset"
	ActionRestore = "source.extract.restore"
	ActionDelete  = "source.extract.delete"
)

// auditMaxBytes is the size above which a change records path counts in
// place of the lists. The audit log replaces details over 8 KiB with a
// list of their top-level keys, which would lose the field names; this
// leaves room for what the middleware adds.
const auditMaxBytes = 6 << 10

// Annotate names a write's audit action before the write, so a refused
// write is recorded under the action rather than the route pattern.
func Annotate(ctx context.Context, action, source string) {
	audit.Annotate(ctx, action, audit.Target{Type: "source", Name: source}, nil)
}

func auditSide(fields map[string][]string, counts bool) map[string]any {
	out := map[string]any{}
	for f, paths := range fields {
		if counts {
			out["extract."+f] = map[string]any{"paths": len(paths)}
		} else {
			out["extract."+f] = paths
		}
	}
	return out
}

// auditDetails builds the details of a change: the changed fields'
// paths before and after under extract.<field> keys, and the new
// revision. A change too large for the audit log keeps the same keys
// with path counts as values and says it was truncated.
func auditDetails(ch Change) map[string]any {
	build := func(counts bool) map[string]any {
		d := map[string]any{"before": auditSide(ch.Before, counts), "after": auditSide(ch.After, counts)}
		if ch.Revision > 0 {
			d["revision"] = ch.Revision
		}
		if ch.RestoredFrom > 0 {
			d["restored_from"] = ch.RestoredFrom
		}
		if counts {
			d["truncated"] = true
		}
		return d
	}
	d := build(false)
	if b, err := json.Marshal(d); err != nil || len(b) > auditMaxBytes {
		return build(true)
	}
	return d
}

// Record fills in a successful write's audit entry. A write that
// changed nothing records nothing: it is skipped, as the write itself
// was.
func Record(ctx context.Context, action string, ch Change) {
	if ch.NoChange {
		audit.Skip(ctx)
		return
	}
	audit.Annotate(ctx, action, audit.Target{Type: "source", Name: ch.Source}, auditDetails(ch))
}
