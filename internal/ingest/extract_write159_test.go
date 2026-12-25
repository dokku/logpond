package ingest

import (
	"encoding/json"
	"math/rand"
	"testing"

	"github.com/dokku/logpond/internal/fieldpath"
)

// #159: a path written by fieldpath.Write for a place in a JSON
// document resolves to that place. The rules preview builds its
// clickable keys this way, so a click must add a path that matches.
func TestWrittenPathsResolve159(t *testing.T) {
	keys := []string{"a", "a.b", "", "0", "-1", "12", `q"uote`, `back\slash`, `"lead`, "with space", "dotted.key.io/name", "ünï", "[0]", "a[1]"}
	rng := rand.New(rand.NewSource(159))
	for i := range 2000 {
		depth := 1 + rng.Intn(4)
		steps := make([]fieldpath.Step, 0, depth)
		for d := range depth {
			// The root is an object, and the value is not under an
			// index at the end so siblings can sit beside it.
			if d > 0 && rng.Intn(3) == 0 {
				steps = append(steps, fieldpath.Step{Index: rng.Intn(3), IsIndex: true})
				continue
			}
			steps = append(steps, fieldpath.Step{Key: keys[rng.Intn(len(keys))]})
		}
		want := "value-" + string(rune('a'+i%26))
		var doc any = want
		for d := len(steps) - 1; d >= 0; d-- {
			s := steps[d]
			if s.IsIndex {
				arr := make([]any, s.Index+2)
				for j := range arr {
					arr[j] = "other"
				}
				arr[s.Index] = doc
				doc = arr
				continue
			}
			// A sibling a wrongly written path could land on instead.
			obj := map[string]any{s.Key: doc}
			for _, k := range keys {
				if k != s.Key {
					obj[k] = "sibling"
				}
			}
			doc = obj
		}
		line, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		path := fieldpath.Write(steps)
		if _, err := fieldpath.Parse(path); err != nil {
			t.Fatalf("steps %+v wrote %q, which doesn't parse: %v", steps, path, err)
		}
		ex := NewExtractor(SourceSpec{Name: "t", Extract: map[string][]string{"message": {path}}})
		ev, tr, err := ex.ExtractTrace(line)
		if err != nil {
			t.Fatalf("extract %s: %v", line, err)
		}
		if ev.Message != want || tr.Field("message").Index != 0 {
			t.Fatalf("steps %+v wrote %q, which read %q from %s (want %q)", steps, path, ev.Message, line, want)
		}
	}
}
