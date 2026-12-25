package rehydration

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/dokku/logpond/internal/catalog"
)

// #410: a segment whose id names a path is not downloaded, and neither
// Settle nor a manual evict deletes a file for it.
func TestPathIDs410(t *testing.T) {
	ctx := context.Background()
	cat := openCatalog(t)
	dir := t.TempDir()
	victim := filepath.Join(dir, "outside.parquet")
	writeFile(t, victim, "mine")
	const id = "x/../../outside"
	addArchived(t, cat, id, victim)
	retrieve := func(context.Context, catalog.Segment) (catalog.RehydrateUpdate, error) {
		t.Error("retrieve ran")
		return catalog.RehydrateUpdate{}, nil
	}
	if _, err := Settle(ctx, cat, id, Keep{Days: 1}, retrieve, SettleOptions{Dir: dir}); err == nil {
		t.Error("settled")
	}
	seg, err := cat.GetSegment(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := Evict(ctx, cat, seg); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(victim); err != nil {
		t.Errorf("deleted: %v", err)
	}
	if seg, err = cat.GetSegment(ctx, id); err != nil || seg.LocalPath.Valid {
		t.Errorf("row %+v, %v", seg, err)
	}
}
