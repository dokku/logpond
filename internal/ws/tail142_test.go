package ws

import (
	"context"
	"encoding/json"
	"fmt"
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
		evs[i] = ingest.Event{Timestamp: time.Now().UTC(), Service: service, Source: "default", Message: "msg", Rest: `{"m":"msg"}`}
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
	fan.Publish([]ingest.Event{{Timestamp: time.Now().UTC(), Service: "api", Source: "default", Message: long, Rest: long, Attributes: attrs}})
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
		evs[i] = ingest.Event{Timestamp: time.Now().UTC(), Service: "api", Source: "default", Rest: quotes}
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
	// The batch sends at most 64KiB of frames, eight 8KB frames;
	// counting raw bytes would let about sixteen through.
	if frames == 0 || frames > 8 || bytes > 64<<10 {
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
// The queue holds 200, so the client sees enough of the batch for its
// share to count (the share is taken over at least 100 events).
func TestWS_QueueDropsReported(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan, SendQueueCapacity: 200, RateCapPerSecond: 100000})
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
	// The estimate is made from the batch's share once the batch ends.
	f := readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "status" && f.QueueDroppedMatching >= 1000 })
	share := float64(f.QueueDroppedMatching) / float64(f.QueueDropped)
	if share < 0.3 || share > 0.7 {
		t.Fatalf("queue_dropped %d, matching %d: share %v, want about half", f.QueueDropped, f.QueueDroppedMatching, share)
	}
}

// realisticEvents are 1KB lines with 15 short fields, as the default
// expected_load describes; one in a hundred is from service api.
func realisticEvents(n int) []ingest.Event {
	evs := make([]ingest.Event, n)
	for i := range evs {
		attrs := map[string]any{}
		for k := 0; k < 15; k++ {
			attrs[fmt.Sprintf("field_%02d", k)] = strings.Repeat("v", 40)
		}
		svc := "web"
		if i%100 == 0 {
			svc = "api"
		}
		evs[i] = ingest.Event{Timestamp: time.Now().UTC(), Service: svc, Source: "default", Message: strings.Repeat("m", 100), Rest: strings.Repeat("r", 1024), Attributes: attrs}
	}
	return evs
}

// At the default expected load (1KB at 1,000 a second), each second's
// batch fits the client's queue: nothing is dropped before the filter
// and a 1% filter is not sampled (#142 review B1).
func TestWS_DefaultLoadDropsNothing(t *testing.T) {
	fan := ingest.NewFanout()
	limits := NewLimits(0, 0)
	limits.SetExpectedLoad(1000, 1000)
	ts, _ := newTestServer(t, Options{Fanout: fan, Limits: limits})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)

	go func() {
		for i := 0; i < 3; i++ {
			fan.Publish(realisticEvents(1000))
			time.Sleep(time.Second)
		}
	}()
	events := 0
	for events < 30 {
		f, _ := readFrame(t, conn, ctx)
		switch {
		case f.Type == "event":
			events++
		case f.QueueDropped > 0 || f.Sampling.Active:
			t.Fatalf("after %d events: status %+v", events, f.statusMessage)
		}
	}
}

// The status sent on a resume, under the cap, is not sampling, though
// matches went unsent while paused (#142 review S1).
func TestWS_ResumeIsNotSampling(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)
	sendJSON(t, conn, ctx, map[string]string{"type": "pause"})
	readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "status" && f.Paused })
	fan.Publish(apiEvents(20, "api"))
	readUntil(t, conn, ctx, func(f frame) bool { return f.PausedDropped == 20 })
	sendJSON(t, conn, ctx, map[string]string{"type": "resume"})
	f := readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "status" && !f.Paused })
	if f.Sampling.Active || f.RateCapped || f.Sampling.Ratio != 1 {
		t.Fatalf("resume status %+v", f.statusMessage)
	}
}

// A paused stream gets a status a second only when more matched; a
// stopped stream gets none, matches nothing, and a new subscription
// starts it again (#142 review N9).
func TestWS_PausedAndStoppedStatuses(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)

	// Reading with a deadline would close the connection, so silence is
	// checked by waiting and then finding a frame's ack next.
	sendJSON(t, conn, ctx, map[string]string{"type": "pause"})
	readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "status" && f.Paused })
	time.Sleep(1500 * time.Millisecond)
	sendJSON(t, conn, ctx, map[string]string{"type": "stop"})
	if f, _ := readFrame(t, conn, ctx); f.Type != "status" || f.Subscribed || f.Paused {
		t.Fatalf("paused with nothing new, then stop: next frame %+v", f)
	}

	fan.Publish(apiEvents(5, "api"))
	time.Sleep(1500 * time.Millisecond)
	sendJSON(t, conn, ctx, map[string]string{"q": "service:api"})
	if f, _ := readFrame(t, conn, ctx); f.Type != "status" || !f.Subscribed || f.Paused || f.EventsDropped != 0 {
		t.Fatalf("stopped, then a new subscription: next frame %+v", f)
	}
	fan.Publish(apiEvents(1, "api"))
	readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "event" })
}

// Under the cap the counts still update: a status comes each second
// while events match, and one more when they stop.
func TestWS_CountsUpdateUnderTheCap(t *testing.T) {
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan})
	conn, _ := dial(t, ts)
	defer conn.Close(websocket.StatusNormalClosure, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	subscribe(t, ctx, conn)
	waitFor(t, func() bool { return fan.SubscriberCount() >= 1 }, time.Second)
	fan.Publish(apiEvents(8, "api"))
	f := readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "status" })
	if f.Sampling.MatchedPerSecond != 4 || f.Sampling.Active {
		t.Fatalf("status %+v", f.statusMessage)
	}
	if f := readUntil(t, conn, ctx, func(f frame) bool { return f.Type == "status" && f.Sampling.MatchedPerSecond == 0 }); f.Sampling.Active {
		t.Fatalf("status after the events %+v", f.statusMessage)
	}
}
