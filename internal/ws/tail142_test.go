package ws

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/dokku/logpond/internal/ingest"
)

// frame is any server frame.
type frame struct {
	Type string `json:"type"`
	statusMessage
	Event eventPayload `json:"event"`
}

func readFrame(t *testing.T, conn *websocket.Conn, ctx context.Context) (frame, int) {
	t.Helper()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var f frame
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
	return f, len(data)
}

// readUntil reads frames until want matches one, and returns it.
func readUntil(t *testing.T, conn *websocket.Conn, ctx context.Context, want func(frame) bool) frame {
	t.Helper()
	for {
		f, _ := readFrame(t, conn, ctx)
		if want(f) {
			return f
		}
	}
}

func apiEvents(n int, service string) []ingest.Event {
	evs := make([]ingest.Event, n)
	for i := range evs {
		evs[i] = ingest.Event{Timestamp: time.Now().UTC(), Service: service, Source: "default", Message: "msg", Raw: `{"m":"msg"}`}
	}
	return evs
}

// Pause stops events while matches go on being counted; resume sends
// again from now. A typed subscribe frame subscribes like an untyped
// one (#142).
func TestWS_PauseAndResume(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sendJSON(t, conn, ctx, map[string]string{"type": "subscribe", "q": "service:api"})
	if f, _ := readFrame(t, conn, ctx); f.Type != "status" || !f.Subscribed || f.Paused {
		t.Fatalf("ack %+v", f)
	}
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)

	sendJSON(t, conn, ctx, map[string]string{"type": "pause"})
	if f, _ := readFrame(t, conn, ctx); f.Type != "status" || !f.Paused {
		t.Fatalf("pause status %+v", f)
	}
	fan.Publish(apiEvents(5, "api"))
	// The once-a-second status while paused counts what was not sent.
	f := readUntil(t, conn, ctx, func(f frame) bool {
		if f.Type == "event" {
			t.Fatalf("an event was sent while paused: %+v", f.Event)
		}
		return f.PausedDropped == 5
	})
	if !f.Paused || f.EventsDropped != 5 || f.RateCapped {
		t.Fatalf("paused status %+v", f)
	}

	sendJSON(t, conn, ctx, map[string]string{"type": "resume"})
	if f, _ := readFrame(t, conn, ctx); f.Type != "status" || f.Paused {
		t.Fatalf("resume status %+v", f)
	}
	fan.Publish(apiEvents(1, "api"))
	ev := readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "event" })
	if !strings.HasPrefix(ev.Event.ID, "ev1.") {
		t.Fatalf("event %+v has no id", ev.Event)
	}
}

// A pause sent before the subscription applies to the stream it starts,
// as a reconnecting client that was paused sends it.
func TestWS_PauseBeforeSubscribe(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sendJSON(t, conn, ctx, map[string]string{"type": "pause"})
	sendJSON(t, conn, ctx, map[string]string{"q": "service:api"})
	if f, _ := readFrame(t, conn, ctx); f.Type != "status" || !f.Paused || !f.Subscribed {
		t.Fatalf("ack %+v", f)
	}
}

// An unknown frame type is refused like an invalid filter.
func TestWS_UnknownFrameType(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan})
	conn, _ := dial(t, ts)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sendJSON(t, conn, ctx, map[string]string{"type": "rewind"})
	_, _, err := conn.Read(ctx)
	if code := websocket.CloseStatus(err); code != CloseInvalidFilter {
		t.Fatalf("close %v, want %d", err, CloseInvalidFilter)
	}
}

// Event frames cut message, raw and attribute strings at the body limit,
// name what they cut and carry an id; the event other clients share is
// left whole.
func TestWS_FramesCutWithIDs(t *testing.T) {
	fan := ingest.NewFanout()
	limits := NewLimits(0, 0)
	limits.SetBodyLimit(256)
	ts, _ := newTestServer(t, Options{Fanout: fan, Limits: limits})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)

	long := strings.Repeat("x", 1000)
	attrs := map[string]any{"stack": long, "n": 1.0}
	fan.Publish([]ingest.Event{{Timestamp: time.Now().UTC(), Service: "api", Source: "default", Message: long, Raw: long, Attributes: attrs}})
	f := readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "event" })
	ev := f.Event
	if ev.Message == nil || len(*ev.Message) > 256 || len(ev.Raw) > 256 || len(ev.Attributes["stack"].(string)) > 256 {
		t.Fatalf("frame not cut: %d message, %d raw bytes", len(*ev.Message), len(ev.Raw))
	}
	if ev.Truncated == nil || ev.Truncated.Message != 1000 || ev.Truncated.Raw != 1000 || ev.Truncated.Attributes["stack"] != 1000 {
		t.Fatalf("truncated %+v", ev.Truncated)
	}
	if !strings.HasPrefix(ev.ID, "ev1.") {
		t.Fatalf("id %q", ev.ID)
	}
	if attrs["stack"] != long {
		t.Fatal("the shared event's attributes were cut")
	}
}

// The byte cap counts the frame as sent: a raw of quotes doubles when
// escaped in JSON, so half as many frames fit as its raw size says.
func TestWS_ByteCapCountsRenderedFrames(t *testing.T) {
	fan := ingest.NewFanout()
	limits := NewLimits(0, 1000)
	limits.SetByteCap(64 << 10)
	// A queue that holds the whole batch, so only the byte cap binds.
	limits.SetExpectedLoad(8000, 1000)
	ts, _ := newTestServer(t, Options{Fanout: fan, Limits: limits})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)

	quotes := strings.Repeat(`"`, 4000) // 8,000 bytes once escaped
	evs := make([]ingest.Event, 200)
	for i := range evs {
		evs[i] = ingest.Event{Timestamp: time.Now().UTC(), Service: "api", Source: "default", Raw: quotes}
	}
	fan.Publish(evs)
	// Read for a second and a half: the batch's frames and the status
	// frames that follow.
	readCtx, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer stop()
	frames, bytes, reason := 0, 0, ""
	for {
		_, data, err := conn.Read(readCtx)
		if err != nil {
			break
		}
		var f frame
		if err := json.Unmarshal(data, &f); err != nil {
			t.Fatal(err)
		}
		if f.Type == "event" {
			frames++
			bytes += len(data)
		} else if f.Sampling.Active {
			reason = f.Sampling.Reason
		}
	}
	// 64KiB a second, with a second of burst, fits about eight 8KB
	// frames; counting raw bytes would let sixteen through.
	if frames == 0 || frames > 11 || bytes > 64<<10+9000 {
		t.Fatalf("%d frames, %d bytes sent under a 64KiB cap", frames, bytes)
	}
	if reason != "bytes" {
		t.Errorf("reason %q, want bytes", reason)
	}
}

// While sampling, a status frame comes once a second, and one more says
// when it stopped.
func TestWS_StatusWhileSamplingAndWhenItStops(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan, RateCapPerSecond: 5})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)

	fan.Publish(apiEvents(400, "api"))
	on := readUntil(t, conn, ctx, func(f frame) bool {
		return f.Type == "status" && f.Sampling.Active && f.Sampling.MatchedPerSecond >= 100
	})
	if !on.RateCapped || on.Sampling.Ratio >= 1 || on.Sampling.MatchedPerSecond < 100 || on.RateCap != 5 || on.ByteCap != defaultByteCap {
		t.Fatalf("sampling status %+v", on)
	}
	off := readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "status" && !f.Sampling.Active })
	if off.RateCapped || off.EventsDropped == 0 {
		t.Fatalf("status after sampling %+v", off)
	}
}

// Events the queue drops before the filter are reported, with the share
// that would have matched: half, for a filter on one of two services.
func TestWS_QueueDropsReported(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan, SendQueueCapacity: 8, RateCapPerSecond: 100000})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)

	evs := make([]ingest.Event, 0, 4000)
	for i := 0; i < 2000; i++ {
		evs = append(evs, apiEvents(1, "api")[0], apiEvents(1, "web")[0])
	}
	fan.Publish(evs)
	f := readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "status" && f.QueueDropped > 0 })
	share := float64(f.QueueDroppedMatching) / float64(f.QueueDropped)
	if share < 0.3 || share > 0.7 {
		t.Fatalf("queue_dropped %d, matching %d: share %v, want about half", f.QueueDropped, f.QueueDroppedMatching, share)
	}
}
