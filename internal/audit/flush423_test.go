package audit_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/audit/audittest"
)

// TestDetails423_Cut: details over the limit keep their keys, with what
// is long in them cut, and say so.
func TestDetails423_Cut(t *testing.T) {
	rec := audittest.New(t)
	ids := make([]string, 1000)
	for i := range ids {
		ids[i] = "01JFZX5Q0000000000000000"
	}
	record := func(details map[string]any) map[string]any {
		t.Helper()
		rec.Recorder.Record(context.Background(), audit.Event{Action: "x", Details: details})
		rows := rec.Rows()
		raw := rows[len(rows)-1].DetailsJSON
		var d map[string]any
		dec := json.NewDecoder(strings.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil || len(raw) > 8<<10 {
			t.Fatalf("%d bytes of details %.200s: %v", len(raw), raw, err)
		}
		return d
	}

	// Under the limit nothing changes.
	fits := strings.Repeat("a", 2000)
	if d := record(map[string]any{"q": fits}); d["q"] != fits || d["truncated"] != nil {
		t.Errorf("short details changed: %.200v", d)
	}
	// Characters JSON writes as 6 bytes.
	for _, c := range []string{"<", "\x01"} {
		d := record(map[string]any{"q": "action:x " + strings.Repeat(c, 2000)})
		q, _ := d["q"].(string)
		if !strings.HasPrefix(q, "action:x ") || len(q) < 1000 || !strings.HasSuffix(q, "...") || d["truncated"] != true {
			t.Errorf("query of %q: %.200v", c, d)
		}
	}
	d := record(audit.Change(nil, map[string]any{"name": "errors", "q": strings.Repeat("é", 30000), "size": int64(9007199254740993), "fields": ids}))
	after, _ := d["after"].(map[string]any)
	fields, _ := after["fields"].([]any)
	q, _ := after["q"].(string)
	if after["name"] != "errors" || after["size"] != json.Number("9007199254740993") || d["truncated"] != true ||
		!strings.HasPrefix(q, "éé") || !strings.HasSuffix(q, "é...") {
		t.Errorf("change = %.300v", d)
	}
	if len(fields) < 2 || fields[0] != ids[0] || !strings.HasSuffix(fields[len(fields)-1].(string), " more") {
		t.Errorf("list = %.300v", fields)
	}
	// Cutting values can't help with too many keys.
	many := map[string]any{}
	for _, a := range "abcdefghijklmnopqrstuvwxyz" {
		for _, b := range "abcdefghijklmnopqrstuvwxyz" {
			many[string(a)+string(b)] = "0123456789"
		}
	}
	if d := record(map[string]any{"after": many}); d["truncated"] != true || d["keys"] == nil {
		t.Errorf("details with many keys = %.200v", d)
	}
}

func flush423Total(rec *audittest.Rec, action string) (rows, total int) {
	for _, r := range rec.Rows() {
		if r.Action == action {
			rows, total = rows+1, total+r.RepeatCount
		}
	}
	return rows, total
}

// TestFlush423_StuckCatalog: with the catalog's connection taken, Run and
// FlushAtStop give up in time, and what they couldn't write is written once
// by the next one, also when their shared time is over.
func TestFlush423_StuckCatalog(t *testing.T) {
	rec := audittest.New(t)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	for range 8 {
		rec.Recorder.Record(ctx, audit.Event{Action: "audit.export", MergeRepeats: true, Details: map[string]any{"q": "x"}})
	}

	conn, err := rec.Catalog.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release := func() { _ = conn.Close() }
	defer release()

	within := func(what string, f func()) {
		t.Helper()
		done := make(chan struct{})
		go func() { defer close(done); f() }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			release()
			t.Fatalf("%s waits for the stuck catalog", what)
		}
	}
	ran := make(chan struct{})
	go func() { defer close(ran); rec.Recorder.Run(ctx) }()
	// Run's purge waits for the connection until the stop; its flush then
	// has both the failure and the merged exports to write.
	rec.Recorder.Record(ctx, audit.Event{Action: "late", Outcome: audit.OutcomeFailure, Status: 403})
	stop()
	// At the same time, as when the server stops at once.
	start := time.Now()
	within("FlushAtStop", rec.Recorder.FlushAtStop)
	within("Run", func() { <-ran })
	within("the last FlushAtStop", rec.Recorder.FlushAtStop)
	// 7.5 seconds, and some for a slow machine: they share one limit.
	if d := time.Since(start); d > 9*time.Second {
		t.Errorf("the flushes took %s together", d)
	}

	release()
	rec.Recorder.FlushAtStop()
	rec.Recorder.FlushAtStop()
	if rows, total := flush423Total(rec, "audit.export"); rows != 6 || total != 8 {
		t.Errorf("%d rows for %d exports, want 6 for 8", rows, total)
	}
	if rows, total := flush423Total(rec, "late"); rows != 1 || total != 1 {
		t.Errorf("%d rows for %d failures, want 1 for 1", rows, total)
	}
}

// TestFlush423_StuckTick: a write that is already waiting when the stop
// signal arrives ends then, and its rows aren't lost.
func TestFlush423_StuckTick(t *testing.T) {
	rec := audittest.New(t)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	ran := make(chan struct{})
	go func() { defer close(ran); rec.Recorder.Run(ctx) }()
	// Written by a tick, so the purge Run starts with is over.
	rec.Recorder.Record(ctx, audit.Event{Action: "first", Outcome: audit.OutcomeFailure, Status: 403})
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if rows, _ := flush423Total(rec, "first"); rows == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no tick")
		}
	}
	db := rec.Catalog.DB()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	waits := db.Stats().WaitCount
	rec.Recorder.Record(ctx, audit.Event{Action: "late", Outcome: audit.OutcomeFailure, Status: 403})
	for deadline := time.Now().Add(20 * time.Second); db.Stats().WaitCount == waits; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the tick doesn't write")
		}
	}
	stop()
	select {
	case <-ran:
	case <-time.After(20 * time.Second):
		t.Error("Run waits for the stuck catalog")
	}
	_ = conn.Close()
	<-ran
	rec.Flush()
	if rows, total := flush423Total(rec, "late"); rows != 1 || total != 1 {
		t.Errorf("%d rows for %d failures, want 1 for 1", rows, total)
	}
}
