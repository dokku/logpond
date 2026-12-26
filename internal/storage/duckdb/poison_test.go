package duckdb_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #326: rows the appender refuses come back as a known PoisonError, the
// batch stores nothing, and the next batch stores. Both rows are
// inserted straight into the batch, bypassing Extract, which since #323
// and #324 repairs them.
func TestInsertBatch_RefusedRowIsPoison(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), "128MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	now := time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC)
	good := ingest.Event{Timestamp: now, Source: "s", Rest: "ok", Message: "m"}
	cases := []struct {
		name   string
		bad    ingest.Event
		reason string
	}{
		{"timestamp past year 294246", ingest.Event{Timestamp: time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC), Source: "s", Rest: "x"}, "conversion"},
		{"invalid UTF-8 in raw", ingest.Event{Timestamp: now, Source: "s", Rest: "a\xffb"}, "invalid_utf8"},
	}
	want := int64(0)
	for _, tc := range cases {
		batch := make([]ingest.Event, 0, 3001)
		for range 3000 {
			batch = append(batch, good)
		}
		// Past the first 2,048-row chunk, so the appender has flushed a
		// chunk before the bad row.
		batch = append(batch[:2500], append([]ingest.Event{tc.bad}, batch[2500:]...)...)
		err := c.InsertBatch(ctx, batch)
		pe, ok := ingest.AsPoison(err)
		if !ok {
			t.Fatalf("%s: err = %v, want a PoisonError", tc.name, err)
		}
		if !pe.Known || pe.Retain || pe.Reason != tc.reason {
			t.Fatalf("%s: PoisonError %+v, want known reason %q", tc.name, pe, tc.reason)
		}
		if n := countRows(t, c); n != want {
			t.Fatalf("%s: %d rows after the refused batch, want %d", tc.name, n, want)
		}
		mustInsert(t, c, []ingest.Event{good})
		want++
	}
}

// #326: a row too large for the memory limit fails the appender's flush
// with DuckDB's "could not allocate" text, typed like a refusal; it must
// be retained, never a known refusal.
func TestInsertBatch_OutOfMemoryIsRetained(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), "64MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	big := ingest.Event{Timestamp: time.Now(), Source: "s", Rest: strings.Repeat("x", 300<<20)}
	err = c.InsertBatch(ctx, []ingest.Event{big})
	if err == nil {
		t.Skip("the 300MiB row stored under a 64MB limit")
	}
	pe, ok := ingest.AsPoison(err)
	if !ok {
		t.Fatalf("err = %v, want a retained PoisonError", err)
	}
	if pe.Known || !pe.Retain || pe.Reason != "memory" {
		t.Fatalf("PoisonError %+v for %v, want retained memory", pe, err)
	}
}
