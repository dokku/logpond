package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/audit/audittest"
)

// TestShutdown423_LateExports: audit exports by a request that finishes
// after the stop signal, when the recorder has already written what it
// held, are counted, and the earlier ones aren't counted again.
func TestShutdown423_LateExports(t *testing.T) {
	rec := audittest.New(t)
	exports := func(n int) {
		for range n {
			rec.Recorder.Record(context.Background(), audit.Event{Action: "audit.export", MergeRepeats: true, Details: map[string]any{"q": "x"}})
		}
	}
	started, finish := make(chan struct{}), make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-finish
		exports(9)
		rec.Recorder.Record(context.Background(), audit.Event{Action: "late", Outcome: audit.OutcomeFailure, Status: 403})
	})}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	go func() {
		if resp, err := http.Get("http://" + ln.Addr().String()); err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-started

	exports(8)
	ctx, stop := context.WithCancel(context.Background())
	stop()
	rec.Recorder.Run(ctx) // returns once it has written what it holds
	stopping := make(chan struct{})
	srv.RegisterOnShutdown(func() { close(stopping) })
	go func() { <-stopping; close(finish) }()
	shutdownHTTP(srv, rec.Recorder, slog.New(slog.NewTextHandler(io.Discard, nil)))

	total, late := 0, 0
	for _, r := range rec.Rows() {
		switch r.Action {
		case "audit.export":
			total += r.RepeatCount
		case "late":
			late += r.RepeatCount
		}
	}
	if total != 17 || late != 1 {
		t.Errorf("%d exports and %d failures in the audit log, want 17 and 1", total, late)
	}
}

// TestShutdown423_BusyCatalog: with no request running the server stops at
// once, so the flushes run together. A catalog that is busy for a while
// then doesn't lose what the audit log holds.
func TestShutdown423_BusyCatalog(t *testing.T) {
	rec := audittest.New(t)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	for range 8 {
		rec.Recorder.Record(ctx, audit.Event{Action: "audit.export", MergeRepeats: true, Details: map[string]any{"q": "x"}})
	}
	conn, err := rec.Catalog.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rec.Recorder.Record(ctx, audit.Event{Action: "refused", Outcome: audit.OutcomeFailure, Status: 403})
	var wg sync.WaitGroup
	wg.Go(func() { rec.Recorder.Run(ctx) })
	wg.Go(func() {
		time.Sleep(3 * time.Second)
		_ = conn.Close()
	})
	stop()
	shutdownHTTP(&http.Server{}, rec.Recorder, slog.New(slog.NewTextHandler(io.Discard, nil)))
	wg.Wait()

	got := map[string]int{}
	for _, r := range rec.Rows() {
		got[r.Action] += r.RepeatCount
	}
	if got["audit.export"] != 8 || got["refused"] != 1 {
		t.Errorf("%v in the audit log, want 8 exports and 1 refused request", got)
	}
}

// TestAuditExport423_LongQuery: a query within the limit on queries is in
// the export's entry also when JSON makes it longer than the limit on
// details.
func TestAuditExport423_LongQuery(t *testing.T) {
	e := site412NewEnv(t, false)
	q := `action:"` + strings.Repeat("<", 2000) + `"`
	if st, b := e.do("GET", "/api/admin/audit/export?q="+url.QueryEscape(q), "", "", nil); st != 200 {
		t.Fatalf("export = %d %s", st, b)
	}
	rows := e.rec.Rows()
	if len(rows) != 1 || !strings.HasPrefix(rows[0].DetailsJSON, `{"q":"action:\"\u003c\u003c`) || !strings.HasSuffix(rows[0].DetailsJSON, `...","truncated":true}`) {
		t.Errorf("rows = %.300v", rows)
	}
}
