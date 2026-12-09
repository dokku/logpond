package query

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// A sample that can't get the slot within its context returns an empty
// partial sample; the slot is free again once the holder lets go.
func TestSamplePromoteFit_BusySlot(t *testing.T) {
	cat, err := catalog.Open(context.Background(), filepath.Join(t.TempDir(), "catalog.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	e := NewExecutor(cat, nil, nil)

	promoteSampleSlot <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	s, err := e.SamplePromoteFit(ctx, "attributes.f", 10, 1)
	cancel()
	<-promoteSampleSlot
	if err != nil || !s.Partial || s.Sampled != 0 {
		t.Fatalf("busy sample = %+v, %v", s, err)
	}
	s, err = e.SamplePromoteFit(context.Background(), "attributes.f", 10, 1)
	if err != nil || s.Partial {
		t.Fatalf("free sample = %+v, %v", s, err)
	}
}

func TestPromoteSampleReader_Limits(t *testing.T) {
	ctx := context.Background()
	conn, err := openPromoteSampleReader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var mem string
	var threads int64
	if err := conn.Conn().QueryRowContext(ctx, `SELECT current_setting('memory_limit'), current_setting('threads')`).Scan(&mem, &threads); err != nil {
		t.Fatal(err)
	}
	// DuckDB reports 32MB as 30.5 MiB.
	if mem != "30.5 MiB" || threads != 1 {
		t.Errorf("memory_limit %q threads %d", mem, threads)
	}
}
