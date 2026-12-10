// Package audittest gives tests a Recorder on a temporary catalog, for
// asserting the audit rows a request writes.
package audittest

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
)

// Rec is a test recorder and its catalog.
type Rec struct {
	Recorder *audit.Recorder
	Catalog  *catalog.Catalog
	t        testing.TB
}

// New opens a temporary catalog and returns a recorder writing to it.
// Pass rec.Recorder as api.Options.Audit.
func New(t testing.TB) *Rec {
	t.Helper()
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "audit.db"), nil)
	if err != nil {
		t.Fatalf("audittest: opening catalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	return &Rec{Recorder: audit.New(audit.Options{Catalog: cat}), Catalog: cat, t: t}
}

// NewWithCatalog returns a recorder writing to an existing catalog.
func NewWithCatalog(t testing.TB, cat *catalog.Catalog) *Rec {
	return &Rec{Recorder: audit.New(audit.Options{Catalog: cat}), Catalog: cat, t: t}
}

// Flush drains the async failure writer and writes every open
// aggregation window.
func (r *Rec) Flush() { r.Recorder.Flush() }

// Rows returns every audit row, oldest first.
func (r *Rec) Rows() []catalog.AuditEvent {
	r.t.Helper()
	rows, err := r.Catalog.DB().Query(`SELECT id FROM audit_events ORDER BY id`)
	if err != nil {
		r.t.Fatalf("audittest: listing rows: %v", err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			r.t.Fatal(err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	out := make([]catalog.AuditEvent, 0, len(ids))
	for _, id := range ids {
		e, err := r.Catalog.GetAuditEvent(context.Background(), id)
		if err != nil {
			r.t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}
