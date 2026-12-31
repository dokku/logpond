//go:build measure142

package ws

// The live tail measurement (#142's M4): a synthetic fan-out publishes
// a second's batch of events of one size at 1,000 a second, as the
// flusher does, to 1 or 20 clients with a free-text term, a field, a
// word or a quoted non-ASCII term as the filter (#315),
// for LP142_SECONDS (default 30) after 5 seconds of warm-up. Each case
// runs in its own child process and reports, in an M142TAIL line:
//
//   - cpu: the process's CPU seconds a second (server and clients;
//     the clients only read and decode frames);
//   - peak_rss: the child's peak resident memory, including the 1,000
//     events it publishes over and over;
//   - frames and bytes a second per client;
//   - spread: frames sent from each tenth of the batch, over every
//     client and second, as the largest difference from their mean;
//   - delay p50 and p95: from the batch's publish to the frame's
//     arrival. The flusher adds up to a second before the publish.
//
// It is behind the measure142 build tag. Run it with:
//
//	go test -tags measure142 ./internal/ws -run '^TestMeasure142Tail$' -v -timeout 2h
//
// LP142_CASES limits the cases to a comma-separated list of names, such
// as 4kb-20-text.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/dokku/logpond/internal/ingest"
)

type m142Case struct {
	Name    string
	Size    int
	Clients int
	Filter  string
}

// m142Limits are the live tail's limits as Logpond sets them from the
// default config and an expected_load of size at 1,000 a second.
func m142Limits(size int64) *Limits {
	l := NewLimits(20, 100)
	l.SetByteCap(1 << 20)
	l.SetBodyLimit(4096)
	l.SetExpectedLoad(size, 1000)
	return l
}

func TestMeasure142Tail(t *testing.T) {
	var only map[string]bool
	if v := os.Getenv("LP142_CASES"); v != "" {
		only = map[string]bool{}
		for _, n := range strings.Split(v, ",") {
			only[strings.TrimSpace(n)] = true
		}
	}
	for _, size := range []int{4096, 8192, 32768} {
		for _, clients := range []int{1, 20} {
			for _, f := range []struct{ name, q string }{{"text", "needle142"}, {"field", "service:api"}, {"word", "needle"}, {"nonascii", `"café"`}} {
				c := m142Case{Name: fmt.Sprintf("%dkb-%d-%s", size/1024, clients, f.name), Size: size, Clients: clients, Filter: f.q}
				if only != nil && !only[c.Name] {
					continue
				}
				t.Logf("%s", m142Child(t, c))
			}
		}
	}
}

func m142Child(t *testing.T, c m142Case) string {
	b, _ := json.Marshal(c)
	cmd := exec.Command(os.Args[0], "-test.run=^TestMeasure142TailChild$", "-test.v", "-test.timeout=30m")
	cmd.Env = append(os.Environ(), "LP142_CHILD="+string(b))
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	_ = cmd.Run()
	var rss int64
	if cmd.ProcessState != nil {
		if ru, ok := cmd.ProcessState.SysUsage().(*syscall.Rusage); ok {
			rss = ru.Maxrss
			if runtime.GOOS == "linux" {
				rss *= 1024
			}
		}
	}
	res := "child failed: " + lastLines(out.String(), 6)
	if i := strings.Index(out.String(), "M142RESULT "); i >= 0 {
		res = out.String()[i+len("M142RESULT "):]
		res = res[:strings.IndexByte(res, '\n')]
	}
	return fmt.Sprintf("M142TAIL case=%s peak_rss=%dMiB %s", c.Name, rss>>20, res)
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, " | ")
}

// m142Events are a batch of 1,000 events of about size bytes: 1 in 8
// from service api and 1 in 8 (another 1 in 8) with the term near the
// end of its message, so either filter matches 125 a second.
func m142Events(size int) []ingest.Event {
	r := rand.New(rand.NewPCG(142, uint64(size)))
	letters := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			if i%7 == 6 {
				b[i] = ' '
				continue
			}
			b[i] = byte('a' + r.IntN(26))
		}
		return string(b)
	}
	evs := make([]ingest.Event, 1000)
	for i := range evs {
		svc := fmt.Sprintf("svc-%d", i%8)
		if i%8 == 0 {
			svc = "api"
		}
		msg := fmt.Sprintf("i=%04d ", i) + letters(size-260)
		if i%8 == 3 {
			msg += " needle142"
		}
		raw, _ := json.Marshal(map[string]any{"timestamp": "2026-01-01T00:00:00Z", "service": svc, "level": "info", "host": "app-1", "message": msg, "http": map[string]any{"status_code": 200, "endpoint": "/v1/items"}})
		evs[i] = ingest.Event{
			Service:    svc,
			Source:     "default",
			Level:      "info",
			Host:       "app-1",
			Message:    msg,
			Rest:       string(raw),
			Attributes: map[string]any{"http": map[string]any{"status_code": 200, "endpoint": "/v1/items"}},
		}
	}
	return evs
}

type m142Client struct {
	mu      sync.Mutex
	frames  int
	bytes   int64
	tenths  [10]int
	delays  []time.Duration
	measure bool
}

func TestMeasure142TailChild(t *testing.T) {
	raw := os.Getenv("LP142_CHILD")
	if raw == "" {
		t.Skip("child only")
	}
	var c m142Case
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	seconds := 30
	if v, err := strconv.Atoi(os.Getenv("LP142_SECONDS")); err == nil && v > 0 {
		seconds = v
	}
	fan := ingest.NewFanout()
	ts, _ := newTestServer(t, Options{Fanout: fan, Limits: m142Limits(int64(c.Size))})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clients := make([]*m142Client, c.Clients)
	var wg sync.WaitGroup
	for i := range clients {
		cl := &m142Client{}
		clients[i] = cl
		conn, _ := dial(t, ts)
		conn.SetReadLimit(-1)
		sendJSON(t, conn, ctx, map[string]string{"q": c.Filter})
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer conn.Close(websocket.StatusNormalClosure, "")
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				at := time.Now()
				var f struct {
					Type  string `json:"type"`
					Event struct {
						Timestamp string  `json:"timestamp"`
						Message   *string `json:"message"`
					} `json:"event"`
				}
				if json.Unmarshal(data, &f) != nil || f.Type != "event" {
					continue
				}
				cl.mu.Lock()
				if cl.measure {
					cl.frames++
					cl.bytes += int64(len(data))
					if f.Event.Message != nil {
						if n, err := strconv.Atoi(strings.TrimPrefix(strings.SplitN(*f.Event.Message, " ", 2)[0], "i=")); err == nil {
							cl.tenths[n/100]++
						}
					}
					if pub, err := time.Parse(time.RFC3339Nano, f.Event.Timestamp); err == nil {
						cl.delays = append(cl.delays, at.Sub(pub))
					}
				}
				cl.mu.Unlock()
			}
		}()
	}
	waitFor(t, func() bool { return fan.SubscriberCount() >= c.Clients }, 5*time.Second)

	batch := m142Events(c.Size)
	setMeasure := func(on bool) {
		for _, cl := range clients {
			cl.mu.Lock()
			cl.measure = on
			cl.mu.Unlock()
		}
	}
	var startUsage syscall.Rusage
	var start time.Time
	warm := 5
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for sec := 0; sec < warm+seconds; sec++ {
		if sec == warm {
			setMeasure(true)
			_ = syscall.Getrusage(syscall.RUSAGE_SELF, &startUsage)
			start = time.Now()
		}
		// The batch's publish time is every event's timestamp, so the
		// delay is publish to arrival.
		now := time.Now().UTC()
		evs := make([]ingest.Event, len(batch))
		for i := range batch {
			evs[i] = batch[i]
			evs[i].Timestamp = now
		}
		fan.Publish(evs)
		<-tick.C
	}
	// Let the last batch drain.
	time.Sleep(time.Second)
	var endUsage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &endUsage)
	elapsed := time.Since(start).Seconds()
	setMeasure(false)
	cancel()
	wg.Wait()

	cpu := (tv(endUsage.Utime) + tv(endUsage.Stime) - tv(startUsage.Utime) - tv(startUsage.Stime)) / elapsed
	var frames int
	var bytesSent int64
	var tenths [10]int
	var delays []time.Duration
	for _, cl := range clients {
		frames += cl.frames
		bytesSent += cl.bytes
		for i := range tenths {
			tenths[i] += cl.tenths[i]
		}
		delays = append(delays, cl.delays...)
	}
	sort.Slice(delays, func(i, j int) bool { return delays[i] < delays[j] })
	pct := func(p float64) time.Duration {
		if len(delays) == 0 {
			return 0
		}
		return delays[int(float64(len(delays)-1)*p)]
	}
	mean := float64(0)
	for _, n := range tenths {
		mean += float64(n)
	}
	mean /= 10
	worst := 0.0
	for _, n := range tenths {
		if mean > 0 {
			if d := (float64(n) - mean) / mean; d > worst || -d > worst {
				worst = max(d, -d)
			}
		}
	}
	per := float64(seconds) * float64(c.Clients)
	fmt.Printf("M142RESULT cpu=%.3f frames_per_client_s=%.1f bytes_per_client_s=%.0f spread=%.1f%% tenths=%v delay_p50=%s delay_p95=%s\n",
		cpu, float64(frames)/per, float64(bytesSent)/per, 100*worst, tenths, pct(0.5).Round(time.Millisecond), pct(0.95).Round(time.Millisecond))
}

func tv(v syscall.Timeval) float64 { return float64(v.Sec) + float64(v.Usec)/1e6 }
