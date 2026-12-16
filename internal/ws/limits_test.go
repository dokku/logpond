package ws

import (
	"context"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/dokku/logpond/internal/ingest"
)

// subscribe subscribes conn and waits for the ack, so the client is
// counted against the cap when it returns.
func subscribe(t *testing.T, ctx context.Context, conn *websocket.Conn) {
	t.Helper()
	sendJSON(t, conn, ctx, map[string]string{"q": "service:api"})
	var ack statusMessage
	readJSON(t, conn, ctx, &ack)
	if !ack.Subscribed {
		t.Fatalf("expected subscribed ack, got %+v", ack)
	}
}

func expectClose(t *testing.T, ctx context.Context, conn *websocket.Conn, want websocket.StatusCode) {
	t.Helper()
	_, _, err := conn.Read(ctx)
	if err == nil {
		t.Fatal("expected close, got nil")
	}
	if code := websocket.CloseStatus(err); code != want {
		t.Fatalf("close code = %d, want %d", code, want)
	}
}

func TestLimits_Defaults(t *testing.T) {
	l := NewLimits(0, -1)
	if l.MaxClients() != defaultMaxClients || l.RateCapPerSecond() != defaultRateCapPerSecond {
		t.Fatalf("defaults = %d/%d", l.MaxClients(), l.RateCapPerSecond())
	}
	l.Set(5, 7)
	if l.MaxClients() != 5 || l.RateCapPerSecond() != 7 {
		t.Fatalf("after Set = %d/%d", l.MaxClients(), l.RateCapPerSecond())
	}
}

// #310: two servers sharing Limits count their clients together, and a
// raised cap admits the next client.
func TestWS_SharedLimitsCapAcrossServers(t *testing.T) {
	fan := ingest.NewFanout()
	limits := NewLimits(2, 0)
	tsA, srvA := newTestServer(t, Options{Fanout: fan, Limits: limits})
	tsB, srvB := newTestServer(t, Options{Fanout: fan, Limits: limits})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	a1, _ := dial(t, tsA)
	defer a1.Close(websocket.StatusNormalClosure, "")
	subscribe(t, ctx, a1)
	b1, _ := dial(t, tsB)
	defer b1.Close(websocket.StatusNormalClosure, "")
	subscribe(t, ctx, b1)

	if srvA.ClientCount() != 2 || srvB.ClientCount() != 2 || limits.Clients() != 2 {
		t.Fatalf("counts = A %d B %d limits %d, want 2", srvA.ClientCount(), srvB.ClientCount(), limits.Clients())
	}

	// Either server refuses the third client.
	extraB, _ := dial(t, tsB)
	expectClose(t, ctx, extraB, CloseTooManyClients)
	extraA, _ := dial(t, tsA)
	expectClose(t, ctx, extraA, CloseTooManyClients)

	limits.Set(3, 0)
	a2, _ := dial(t, tsA)
	defer a2.Close(websocket.StatusNormalClosure, "")
	subscribe(t, ctx, a2)
	if limits.Clients() != 3 {
		t.Fatalf("clients = %d, want 3", limits.Clients())
	}

	// Lowering the cap keeps connected clients and refuses the next one.
	limits.Set(1, 0)
	extra, _ := dial(t, tsB)
	expectClose(t, ctx, extra, CloseTooManyClients)
	if limits.Clients() != 3 {
		t.Fatalf("clients after lowering = %d, want 3", limits.Clients())
	}
}

// #310: a changed rate cap applies to a client that is already connected.
func TestWS_RateCapSetAppliesToConnectedClient(t *testing.T) {
	fan := ingest.NewFanout()
	limits := NewLimits(0, 2)
	ts, _ := newTestServer(t, Options{Fanout: fan, Limits: limits})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)

	limits.Set(0, 4)
	batch := make([]ingest.Event, 6)
	for i := range batch {
		batch[i] = ingest.Event{Timestamp: time.Now().UTC(), Service: "api", Message: "msg"}
	}
	fan.Publish(batch)

	for i := 0; i < 4; i++ {
		var ev eventMessage
		readJSON(t, conn, ctx, &ev)
		if ev.Type != "event" {
			t.Fatalf("frame %d: expected event, got %+v", i, ev)
		}
	}
	var status statusMessage
	readJSON(t, conn, ctx, &status)
	if !status.RateCapped || status.EventsDropped == 0 {
		t.Fatalf("expected rate_capped status after 4 events, got %+v", status)
	}
}
