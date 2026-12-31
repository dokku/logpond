package ws

import (
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
	"github.com/dokku/logpond/internal/promote"
)

// #321: a live tail subscription matches each free-text word on its
// own, in the message or the raw line, joins q's terms to the raw
// search term by term, and reads nested words from raw too.
func TestSubscribe_FreeTextTerms(t *testing.T) {
	ev := func(msg, raw string) ingest.Event { return ingest.Event{Message: msg, Rest: raw} }
	cases := []struct {
		frame string
		match []ingest.Event
		miss  []ingest.Event
	}{
		{
			`{"q":"connection refused"}`,
			[]ingest.Event{ev("refused the connection", "{}"), ev("connection reset", `{"why":"refused"}`)},
			[]ingest.Event{ev("connection reset", "{}")},
		},
		{
			`{"q":"\"connection refused\""}`,
			[]ingest.Event{ev("Connection Refused", "{}")},
			[]ingest.Event{ev("refused the connection", "{}")},
		},
		{
			// An open quote in the raw search can't take in q's terms.
			`{"search":"\"open","q":"timeout"}`,
			[]ingest.Event{ev("open timeout", "{}")},
			[]ingest.Event{ev("open", "{}"), ev("timeout", "{}")},
		},
		{
			`{"q":"level:error OR refused"}`,
			[]ingest.Event{{Level: "error"}, ev("reset", `{"why":"refused"}`)},
			[]ingest.Event{ev("reset", "{}")},
		},
		{
			`{"q":"conn*ion -re?et"}`,
			[]ingest.Event{ev("connection refused", "{}")},
			[]ingest.Event{ev("connection reset", "{}"), ev("conn ion", "{}")},
		},
	}
	for _, c := range cases {
		sub, err := parseSubscribe([]byte(c.frame))
		if err != nil || sub == nil {
			t.Fatalf("%s: %v, %v", c.frame, sub, err)
		}
		for _, e := range c.match {
			if !subscriptionMatches(sub, e, promote.Snapshot{}) {
				t.Errorf("%s: %+v doesn't match", c.frame, e)
			}
		}
		for _, e := range c.miss {
			if subscriptionMatches(sub, e, promote.Snapshot{}) {
				t.Errorf("%s: %+v matches", c.frame, e)
			}
		}
	}
}

func TestSubscribe_FreeTextErrors(t *testing.T) {
	if sub, err := parseSubscribe([]byte(`{"search":"\"\" *"}`)); err != nil || sub != nil {
		t.Errorf("a search of no terms = %v, %v; want no subscription", sub, err)
	}
	for _, frame := range []string{
		`{"search":"` + strings.Repeat("?", 400) + `"}`,
		`{"filter":{"op":"search","value":"` + strings.Repeat("?", 400) + `"}}`,
		`{"q":"C:\\temp"}`,
	} {
		if _, err := parseSubscribe([]byte(frame)); err == nil {
			t.Errorf("%.60s: no error", frame)
		}
	}
}

// Preparing a subscription's search leaves keeps reading the promoted
// fields of each call, so a promotion made after subscribing applies.
func TestSubscribe_PromotedReadPerEvent(t *testing.T) {
	sub, err := parseSubscribe([]byte(`{"q":"@n:10 OR refused"}`))
	if err != nil {
		t.Fatal(err)
	}
	e := ingest.Event{Message: "x", Rest: "{}", Attributes: map[string]any{"n": "10.0"}}
	plain := subscriptionMatches(sub, e, promote.Snapshot{})
	typed := subscriptionMatches(sub, e, promote.NewSet([]promote.Field{{Name: "attributes.n", Type: promote.TypeNumber}}).Snapshot())
	if plain == typed {
		t.Errorf("@n:10 on n=\"10.0\" gave %v with and without promotion; the snapshot isn't read per call", plain)
	}
}
