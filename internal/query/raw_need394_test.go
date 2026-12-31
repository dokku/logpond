package query_test

import (
	"encoding/hex"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/limits"
	"github.com/dokku/logpond/internal/query"
)

// mixedHour394 seals hour h of rows events of about size bytes, each
// with a message of its own, every other one stored whole. random of a
// message's bytes do not compress, as hex of random bytes.
func mixedHour394(t *testing.T, e *sealedEnv, h, rows, size int, random float64) {
	t.Helper()
	ex := ingest.NewExtractor(split394Source)
	rnd := rand.New(rand.NewSource(int64(h)))
	e.hour(h, rows, 0, func(i int) ingest.Event {
		b := make([]byte, int(float64(size)*random)/2)
		rnd.Read(b)
		message := fmt.Sprintf("m%05d needle%d %s%s", i, i%10, hex.EncodeToString(b), strings.Repeat("x", size-2*len(b)))
		line := fmt.Sprintf(`{"n":%d,"message":"%s"}`, i, message)
		if i%2 == 1 {
			// An escape Logpond does not write keeps the line whole.
			line = fmt.Sprintf(`{"n":%d,"message":"\u006d%s"}`, i, message[1:])
		}
		ev, err := ex.Extract([]byte(line))
		if err != nil || ev.IsSplit() != (i%2 == 0) || ev.RawLine() != line {
			t.Fatalf("event %d: split %v: %v", i, ev.IsSplit(), err)
		}
		return ev
	})
}

// An hour of 8KB events with a message each, half of them stored
// whole, is answered at the default limits for a filter on raw that
// reads the messages: the count, the histogram and a page of the UI. Counted as
// other filters are, with two vectors of its widest column, it was left
// out as too large, where main answers it (#394).
//
// And what such a statement is counted is enough to run it: in a pool
// of exactly its need and its footer it is answered on the first try,
// on that hour and on one whose messages do not compress. A count that
// is too low lets the statement in and has it run out of memory.
func TestRawNeed394_MixedHoursAtTheDefaultLimits(t *testing.T) {
	e := newSealedEnv(t)
	const mixed, random, back, rows = 9, 10, 11, 5000
	mixedHour394(t, e, mixed, rows, 8<<10, 0.67)
	mixedHour394(t, e, random, rows, 8<<10, 1)
	// The same hour back from the archive: its file stores rest after
	// message as a sealed one does, whoever is taken to have written
	// it.
	mixedHour394(t, e, back, rows, 8<<10, 0.67)
	rehydrate394(t, e, back)
	recs := recordStmts(t)
	filters := map[string]query.Node{
		// In a tenth of the messages, and past the start of every one.
		"contains": query.Leaf{Field: "raw", Op: query.OpContains, Value: "needle7 ", CaseSensitive: true},
		"range":    query.Leaf{Field: "raw", Op: query.OpGte, Value: `{"n":0,"message":"m00000 needle0 ` + strings.Repeat("0", 64)},
	}
	want := map[string]int64{"contains": rows / 10, "range": rows}
	count := func(h int, name string) (int64, int, error) {
		req := sealedReq(t, "", hm(h, 0), hm(h, 59))
		req.Filter = filters[name]
		ctx, skipped := query.WithUnavailable(e.ctx)
		n, _, _, _, err := e.exec.Count(ctx, req, 0)
		return n, len(skipped.TooLarge()), err
	}
	limit := limits.DeriveSealedReads(1024)
	e.pool(limit, 1)
	for name, filter := range filters {
		if n, too, err := count(mixed, name); err != nil || too != 0 || n != want[name] {
			t.Errorf("%s at the default limits: %d rows of %d, left out %d: %v", name, n, want[name], too, err)
		}
		req := sealedReq(t, "", hm(mixed, 0), hm(mixed, 59))
		req.Filter = filter
		if hist, err := e.exec.Histogram(e.ctx, req); err != nil || len(hist.TooLarge) != 0 || hist.Total != want[name] {
			t.Errorf("%s histogram at the default limits: %d rows of %d, left out %d: %v", name, hist.Total, want[name], len(hist.TooLarge), err)
		}
		// A page as the UI asks for it: the start of each message.
		req.Limit, req.Form, req.DisplayLimit = 20, query.FormUI, 256
		if resp, err := e.exec.Run(e.ctx, req); err != nil || len(resp.TooLarge) != 0 || len(resp.Events) != 20 {
			t.Errorf("%s page at the default limits: %d rows, left out %d: %v", name, len(resp.Events), len(resp.TooLarge), err)
		}
	}
	for _, h := range []int{mixed, random} {
		for name := range filters {
			// What the count is charged, from a pool with room.
			e.pool(1<<30, 1)
			recs.take()
			if n, too, err := count(h, name); err != nil || too != 0 || n != want[name] {
				t.Fatalf("hour %d, %s: %d rows of %d, left out %d: %v", h, name, n, want[name], too, err)
			}
			charged := int64(0)
			for _, r := range recs.take() {
				charged = max(charged, r.Need+r.Footer)
			}
			if charged == 0 {
				t.Fatalf("hour %d, %s: no statement recorded", h, name)
			}
			// A byte less leaves the hour out, and the charge runs it.
			e.pool(charged-1, 1)
			if _, too, err := count(h, name); err != nil || too != 1 {
				t.Errorf("hour %d, %s in a pool of a byte under %d: left out %d: %v", h, name, charged, too, err)
			}
			e.pool(charged, 1)
			recs.take()
			n, too, err := count(h, name)
			if err != nil || too != 0 || n != want[name] {
				t.Errorf("hour %d, %s in a pool of the %d bytes it is charged: %d rows of %d, left out %d: %v", h, name, charged, n, want[name], too, err)
			}
			for _, r := range recs.take() {
				if r.Attempt != 0 {
					t.Errorf("hour %d, %s in a pool of the %d bytes it is charged: it ran out of memory at a limit of %d and was tried again", h, name, charged, r.Limit)
				}
			}
			t.Logf("hour %d, %s: charged %d bytes", h, name, charged)
		}
	}
	e.pool(limit, 1)
	for name := range filters {
		if n, too, err := count(back, name); err != nil || too != 0 || n != want[name] {
			t.Errorf("%s on the rehydrated hour at the default limits: %d rows of %d, left out %d: %v", name, n, want[name], too, err)
		}
	}
}
