package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/dokku/logpond/internal/api"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/metrics"
	"github.com/dokku/logpond/internal/ui"
	"github.com/dokku/logpond/internal/ws"
)

// #310: live_tail.max_clients and live_tail.rate_cap reach both tail
// servers at startup and on reload, and the client cap counts the JSON
// and HTML servers' clients together.
func TestLiveTail310_CapsFromConfigAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "logpond.yaml")
	promote154WriteConfig(t, path, dir, "live_tail:\n  max_clients: 1\n  rate_cap: 5\n")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	buf := ingest.NewBuffer(1 << 20)
	fan := ingest.NewFanout()

	// The wiring run() uses.
	limits := newLiveTailLimits(cfg)
	jsonTail := ws.New(ws.Options{Fanout: fan, Logger: logger, Limits: limits})
	srv, _, err := newRouter(routerDeps{
		API: api.Options{Logger: logger, Buffer: buf, Fanout: fan,
			Metrics:    metrics.New(metrics.Options{FillRatio: buf.FillRatio}),
			Extractors: map[string]*ingest.Extractor{},
			LiveTail:   http.HandlerFunc(jsonTail.Handle)},
		UI:             ui.Options{Logger: logger},
		LiveTailLimits: limits,
	})
	if err != nil {
		t.Fatal(err)
	}
	r := newReloader(path, cfg, nil, logger)
	r.liveTail = limits

	if limits.MaxClients() != 1 || limits.RateCapPerSecond() != 5 {
		t.Fatalf("startup caps = %d/%d, want 1/5", limits.MaxClients(), limits.RateCapPerSecond())
	}

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dial := func(route string) *websocket.Conn {
		t.Helper()
		conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(ts.URL, "http")+route, nil)
		if err != nil {
			t.Fatalf("dial %s: %v", route, err)
		}
		t.Cleanup(func() { _ = conn.Close(websocket.StatusNormalClosure, "") })
		return conn
	}
	// subscribe waits for the subscription's ack: the status frame, JSON
	// on the API stream and the status fragment on the UI one (#142).
	// publish also feeds events until the ack arrives.
	subscribe := func(conn *websocket.Conn, ack string, want int, publish bool) {
		t.Helper()
		if err := conn.Write(ctx, websocket.MessageText, []byte(`{"q":"service:api"}`)); err != nil {
			t.Fatal(err)
		}
		if publish {
			stop := make(chan struct{})
			defer close(stop)
			go func() {
				tick := time.NewTicker(20 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-stop:
						return
					case <-tick.C:
						fan.Publish([]ingest.Event{{Timestamp: time.Now().UTC(), Service: "api", Message: "ack310"}})
					}
				}
			}()
		}
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("waiting for the subscription ack: %v", err)
		}
		if !strings.Contains(string(data), ack) {
			t.Fatalf("ack %q does not contain %q", data, ack)
		}
		if limits.Clients() != want {
			t.Fatalf("clients = %d, want %d", limits.Clients(), want)
		}
	}
	tailPageShows := func(want string) {
		t.Helper()
		resp, err := http.Get(ts.URL + "/tail")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if !strings.Contains(string(body), want) {
			t.Fatalf("tail page does not show %q", want)
		}
	}
	refused := func(conn *websocket.Conn) {
		t.Helper()
		_, _, err := conn.Read(ctx)
		if code := websocket.CloseStatus(err); code != ws.CloseTooManyClients {
			t.Fatalf("close = %v (%d), want %d", err, code, ws.CloseTooManyClients)
		}
	}

	tailPageShows("cap <b>5</b>/s")

	// One JSON client fills the cap of 1, so the HTML server refuses.
	subscribe(dial("/api/query/stream"), `"subscribed":true`, 1, false)
	refused(dial("/ui/query/stream"))

	promote154WriteConfig(t, path, dir, "live_tail:\n  max_clients: 2\n  rate_cap: 9\n  byte_cap: 64KiB\nquery:\n  result_body_limit: 512\n")
	changed, _, err := r.Reload(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if limits.MaxClients() != 2 || limits.RateCapPerSecond() != 9 {
		t.Fatalf("reloaded caps = %d/%d, want 2/9 (changed %v)", limits.MaxClients(), limits.RateCapPerSecond(), changed)
	}
	// #142: the byte cap and the frames' body limit reload too.
	if limits.ByteCap() != 64<<10 || limits.BodyLimit() != 512 {
		t.Fatalf("reloaded byte cap %d, body limit %d, want 65536, 512", limits.ByteCap(), limits.BodyLimit())
	}

	tailPageShows("cap <b>9</b>/s")

	// The raised cap admits an HTML client, and the next client is
	// refused by the JSON server.
	subscribe(dial("/ui/query/stream"), `id="tail-status"`, 2, false)
	refused(dial("/api/query/stream"))
	if jsonTail.ClientCount() != 2 {
		t.Fatalf("json server count = %d, want 2", jsonTail.ClientCount())
	}

	// A reload that drops the keys goes back to the defaults.
	promote154WriteConfig(t, path, dir, "")
	if _, _, err := r.Reload(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if limits.MaxClients() != 20 || limits.RateCapPerSecond() != 100 || limits.ByteCap() != 1<<20 || limits.BodyLimit() != 4096 {
		t.Fatalf("default caps = %d/%d, byte cap %d, body limit %d, want 20/100, 1MiB, 4096", limits.MaxClients(), limits.RateCapPerSecond(), limits.ByteCap(), limits.BodyLimit())
	}
}
