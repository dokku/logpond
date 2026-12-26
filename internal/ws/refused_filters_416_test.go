package ws

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/dokku/logpond/internal/query"
)

// A subscription whose filter has a value of the wrong type or too many
// conditions closes with 4002 and a reason that says why; one at the
// limit is taken.
func TestWS_RefusedFilters416(t *testing.T) {
	ts, _ := newTestServer(t, Options{})
	leaf := func(op, value string) map[string]any {
		return map[string]any{"filter": json.RawMessage(`{"field":"service","op":"` + op + `","value":` + value + `}`)}
	}
	for name, c := range map[string]struct {
		frame  map[string]any
		reason string
	}{
		"number": {leaf("gt", "5"), "service: op \"gt\" compares text"},
		"object": {leaf("eq", `{"a":1}`), "takes one value, not an object"},
		"q":      {map[string]any{"q": "service:>5"}, "service: op \"gt\" compares text"},
		"words":  {map[string]any{"search": strings.Repeat("a ", query.MaxConditions+1)}, "has 1001 conditions"},
		"list":   {leaf("in", "["+strings.Repeat("1,", query.MaxListValues)+"1]"), "lists have 5001 values"},
		"shape":  {map[string]any{"filter": "abc"}, "a filter node must be an object"},
		// See patterns416.
		"patterns": {map[string]any{"search": patterns416()}, "the free-text words are too long together"},
		"at most":  {leaf("in", "["+strings.Repeat("1,", query.MaxListValues-1)+"1]"), ""},
		"lenient":  {leaf("eq", "5"), ""},
	} {
		conn, _ := dial(t, ts)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		sendJSON(t, conn, ctx, c.frame)
		_, _, err := conn.Read(ctx)
		var ce websocket.CloseError
		switch {
		case c.reason == "":
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
		case !errors.As(err, &ce) || ce.Code != CloseInvalidFilter || !strings.Contains(ce.Reason, c.reason):
			t.Errorf("%s: %v, want 4002 with %q", name, err, c.reason)
		}
		_ = conn.CloseNow()
		cancel()
	}
}

// patterns416 is over query.MaxSearchPatterns in fewer bytes than a frame
// may have: 50 different words of 330 `?`.
func patterns416() string {
	var sb strings.Builder
	for i := range 50 {
		sb.WriteString(strings.Repeat("?", 330) + strconv.Itoa(i) + " ")
	}
	return sb.String()
}
