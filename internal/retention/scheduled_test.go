package retention

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
)

// #144: a seal short of disk runs RunScheduled, which is audited like a
// tick; runs never overlap, and a run that waits for the lock gives up
// when its context ends.
func TestRunScheduled_AuditedAndSerialised(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	c := openCatalog(t)
	file := filepath.Join(t.TempDir(), "segment.parquet")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	insertSegment(t, c, "old", now.Add(-72*time.Hour), segOpts{localPath: file})
	rec := audit.New(audit.Options{Catalog: c, Logger: silentLogger()})
	e, err := New(Options{Catalog: c, MaxAge: 24 * time.Hour, Now: fixedNow(now), Logger: silentLogger(), Audit: rec})
	if err != nil {
		t.Fatal(err)
	}

	// Hold the lock as a tick in progress would.
	e.runLock <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := e.RunScheduled(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RunScheduled while a run holds the lock: %v", err)
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("the waiting run ran: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- e.RunScheduled(context.Background()) }()
	select {
	case err := <-done:
		t.Fatalf("RunScheduled did not wait for the run in progress: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	<-e.runLock
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("the scheduled run did not delete: %v", err)
	}
	evs, err := c.ListAuditEvents(context.Background(), catalog.AuditFilter{From: time.Unix(0, 0), To: time.Now().Add(24 * time.Hour)}, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Action != "retention.run" {
		t.Fatalf("audit events %+v, want one retention.run", evs)
	}
}

func TestRunScheduled_NoPolicyDoesNothing(t *testing.T) {
	e, err := New(Options{Catalog: openCatalog(t), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	e.runLock <- struct{}{}
	if err := e.RunScheduled(context.Background()); err != nil {
		t.Fatal(err)
	}
}
