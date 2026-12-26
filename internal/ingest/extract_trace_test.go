package ingest

import (
	"reflect"
	"testing"
	"time"
)

// #159: ExtractTrace runs the same body as Extract. These lines are the
// inputs of the extractor's other tests (extractor_test.go,
// extractor_dotted_test.go, timestamp_units_test.go, utf8_test.go), by
// the source they run under.
var trace159Seeds = []struct {
	spec  SourceSpec
	lines []string
}{
	{defaultSource, []string{
		`{"timestamp":"2026-05-12T14:23:45.123Z","level":"WARN","message":"hello","service":"api","host":"web-1","request_id":"abc","nested":{"a":1}}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":"weird","message":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":"Warning","message":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":3,"message":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":"7","message":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":8,"message":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":-1,"message":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":6.5,"message":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":6.5,"severity":4,"message":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":true,"severity":"err","message":"x"}`,
		`{"timestamp":1715520000,"level":"info","message":"x"}`,
		`{"timestamp":1715520000123,"level":"info","message":"x"}`,
		`{"timestamp":1715524321123456,"message":"x"}`,
		`{"timestamp":1715524321123456789,"message":"x"}`,
		`{"timestamp":1715524321.123,"message":"x"}`,
		`{"timestamp":-1,"message":"x"}`,
		`{"level":"info","message":"no time here"}`,
		`{"ts":"2026-05-12T00:00:00Z","time":"2030-01-01T00:00:00Z","level":"info","message":"x"}`,
		`{"timestamp":["bad"],"ts":"2026-05-12T00:00:00Z","level":"info"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":"info","message":42}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":"info","message":{"a":[1,2]}}`,
		`{"timestamp":"2026-05-12T00:00:00Z","level":"info","message":true}`,
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi"} trailing`,
		`{"timestamp":1e300,"ts":1715524321,"message":"x"}`,
		`{"timestamp":1e300,"message":"x"}`,
		`{"timestamp":9223372036854775808,"message":"x"}`,
		`{"timestamp":"yesterday","message":"x"}`,
		`{"timestamp":null,"level":null,"message":null,"service":"","host":null}`,
		`{"service":"","app":"fallback-app","hostname":"h"}`,
		"{\"timestamp\":\"2026-05-12T00:00:00Z\",\"message\":\"bad \xff byte\",\"service\":\"a\xc3(b\"}",
		"{\"timestamp\":\"2026-05-12T00:00:00Z\",\"k\xffey\":\"v\",\"message\":\"x\"}",
		`{}`,
		`[]`,
		`"a string"`,
		`42`,
		`null`,
		`not json`,
		``,
		`{"timestamp":`,
	}},
	{SourceSpec{Name: "nested", Extract: map[string][]string{
		"timestamp": {"timestamp"}, "level": {"meta.level"}, "message": {"msg"},
	}}, []string{
		`{"timestamp":"2026-05-12T00:00:00Z","meta":{"level":"warning"},"msg":"hi"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","meta":"flat","msg":"hi"}`,
	}},
	{dottedSource(`"app.kubernetes.io/name"`), []string{
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","app.kubernetes.io/name":"checkout","app":"other"}`,
	}},
	{dottedSource(`kubernetes.labels."app.kubernetes.io/name"`, "kubernetes.labels.app"), []string{
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","kubernetes":{"namespace_name":"default","labels":{"app.kubernetes.io/name":"checkout","app":"web","pod-template-hash":"abc"}}}`,
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","kubernetes":{"labels":{"app":"web"}}}`,
	}},
	{dottedSource(`label."com.dokku.app-name"`), []string{
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","host":"dokku.example.com","container_name":"web.1.abc","label":{"com.dokku.app-name":"myapp","com.dokku.process-type":"web"}}`,
	}},
	{dottedSource("a.b"), []string{
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","a.b":"x"}`,
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","a":{"b":"x"}}`,
	}},
	{dottedSource(`items."0"`), []string{
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","items":["first","second"]}`,
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","items":{"0":"keyed"}}`,
	}},
	{dottedSource("items.0"), []string{
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","items":["first","second"]}`,
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","items":{"0":"keyed"}}`,
		`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","items":[]}`,
	}},
	// Two fields with the same nested candidate: the first one to match
	// removes the key, so the second misses.
	{SourceSpec{Name: "shared", Extract: map[string][]string{
		"timestamp": {"timestamp"}, "service": {"meta.name"}, "host": {"meta.name", "node"},
	}}, []string{
		`{"timestamp":"2026-05-12T00:00:00Z","meta":{"name":"x"}}`,
		`{"timestamp":"2026-05-12T00:00:00Z","meta":{"name":"x"},"node":"n1"}`,
	}},
	// No rules at all.
	{SourceSpec{Name: "empty"}, []string{
		`{"timestamp":"2026-05-12T00:00:00Z","level":"error","message":"m"}`,
	}},
}

var trace159Fields = []string{"timestamp", "level", "message", "service", "host"}

func trace159Extractors(spec SourceSpec, now time.Time) map[string]*Extractor {
	built := NewExtractor(spec)
	built.Now = func() time.Time { return now }
	return map[string]*Extractor{
		"new":     built,
		"literal": {Source: spec, Now: func() time.Time { return now }},
	}
}

// Extract and ExtractTrace give the same error and the same Event,
// attributes and raw line included, for every seed.
func TestExtractTrace_SameAsExtract(t *testing.T) {
	now := time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC)
	n := 0
	for _, seed := range trace159Seeds {
		for kind, e := range trace159Extractors(seed.spec, now) {
			for _, line := range seed.lines {
				n++
				want, wantErr := e.Extract([]byte(line))
				got, _, gotErr := e.ExtractTrace([]byte(line))
				if wantErr != gotErr {
					t.Fatalf("%s/%s %q: err = %v, Extract gave %v", seed.spec.Name, kind, line, gotErr, wantErr)
				}
				// The preview does not split (#143): it shows the line.
				if want = want.WholeLine(); !reflect.DeepEqual(want, got) {
					t.Fatalf("%s/%s %q:\n trace   %+v\n extract %+v", seed.spec.Name, kind, line, got, want)
				}
			}
		}
	}
	if n < 100 {
		t.Fatalf("only %d cases ran", n)
	}
}

// The trace and the Event agree: a field is traced as matched exactly
// when the Event has its value and no fallback marker, and the index is
// one of the field's candidates.
func TestExtractTrace_AgreesWithEvent(t *testing.T) {
	now := time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC)
	for _, seed := range trace159Seeds {
		e := trace159Extractors(seed.spec, now)["new"]
		for _, line := range seed.lines {
			ev, tr, err := e.ExtractTrace([]byte(line))
			if err != nil {
				continue
			}
			for _, f := range trace159Fields {
				ft := tr.Field(f)
				matched := ft.Index >= 0
				if matched != (ft.Fallback == "") {
					t.Fatalf("%s %q %s: index %d with fallback %q", seed.spec.Name, line, f, ft.Index, ft.Fallback)
				}
				if matched && ft.Index >= len(e.candidates(f)) {
					t.Fatalf("%s %q %s: index %d of %d candidates", seed.spec.Name, line, f, ft.Index, len(e.candidates(f)))
				}
				var has bool
				switch f {
				case "timestamp":
					has = ev.Attributes["logpond_timestamp_fallback"] == nil
					if !matched && ft.Fallback != FallbackIngestTime {
						t.Fatalf("timestamp fallback = %q", ft.Fallback)
					}
					if !matched && !ev.Timestamp.Equal(now) {
						t.Fatalf("%q: fallback timestamp = %v", line, ev.Timestamp)
					}
				case "level":
					has = ev.Attributes["logpond_level_fallback"] == nil
					if !matched && (ft.Fallback != FallbackInfo || ev.Level != "info") {
						t.Fatalf("level fallback = %q, level %q", ft.Fallback, ev.Level)
					}
				case "message":
					// A matched message can be the empty string.
					has = matched || ev.Message != ""
				case "service":
					has = ev.Service != ""
				case "host":
					has = ev.Host != ""
				}
				if has != matched {
					t.Fatalf("%s %q %s: traced matched=%v, event says %v (%+v)", seed.spec.Name, line, f, matched, has, ev)
				}
				if !matched && f != "timestamp" && f != "level" && ft.Fallback != FallbackEmpty {
					t.Fatalf("%s fallback = %q", f, ft.Fallback)
				}
			}
		}
	}
}

func TestExtractTrace_NamesTheCandidate(t *testing.T) {
	e := newTestExtractor(time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC))
	_, tr, err := e.ExtractTrace([]byte(`{"ts":"2026-05-12T00:00:00Z","severity":"err","msg":"m","app":"a","hostname":"h"}`))
	if err != nil {
		t.Fatal(err)
	}
	want := Trace{Timestamp: FieldTrace{Index: 1}, Level: FieldTrace{Index: 1}, Message: FieldTrace{Index: 1},
		Service: FieldTrace{Index: 1}, Host: FieldTrace{Index: 1}}
	if tr != want {
		t.Fatalf("trace = %+v, want %+v", tr, want)
	}
	_, tr, err = e.ExtractTrace([]byte(`{"timestamp":["bad"],"time":1715520000,"level":6.5}`))
	if err != nil {
		t.Fatal(err)
	}
	want = Trace{Timestamp: FieldTrace{Index: 2}, Level: FieldTrace{Index: -1, Fallback: FallbackInfo},
		Message: FieldTrace{Index: -1, Fallback: FallbackEmpty}, Service: FieldTrace{Index: -1, Fallback: FallbackEmpty},
		Host: FieldTrace{Index: -1, Fallback: FallbackEmpty}}
	if tr != want {
		t.Fatalf("trace = %+v, want %+v", tr, want)
	}
}

// Two fields share a nested candidate: service takes it and removes
// the key, so host misses it and takes its next candidate or nothing.
func TestExtractTrace_SharedNestedCandidate(t *testing.T) {
	e := NewExtractor(SourceSpec{Name: "shared", Extract: map[string][]string{
		"timestamp": {"timestamp"}, "service": {"meta.name"}, "host": {"meta.name", "node"},
	}})
	ev, tr, err := e.ExtractTrace([]byte(`{"timestamp":"2026-05-12T00:00:00Z","meta":{"name":"x"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Service != "x" || tr.Service.Index != 0 {
		t.Fatalf("service = %q, trace %+v", ev.Service, tr.Service)
	}
	if ev.Host != "" || tr.Host.Index != -1 || tr.Host.Fallback != FallbackEmpty {
		t.Fatalf("host = %q, trace %+v", ev.Host, tr.Host)
	}
	ev, tr, err = e.ExtractTrace([]byte(`{"timestamp":"2026-05-12T00:00:00Z","meta":{"name":"x"},"node":"n1"}`))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Host != "n1" || tr.Host.Index != 1 {
		t.Fatalf("host = %q, trace %+v", ev.Host, tr.Host)
	}
}

func TestExtractTrace_InvalidUTF8AndNonObject(t *testing.T) {
	e := newTestExtractor(time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC))
	ev, tr, err := e.ExtractTrace([]byte("{\"timestamp\":\"2026-05-12T00:00:00Z\",\"msg\":\"bad \xff byte\"}"))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Message != "bad \ufffd byte" || tr.Message.Index != 1 {
		t.Fatalf("message = %q, trace %+v", ev.Message, tr.Message)
	}
	if _, _, err := e.ExtractTrace([]byte(`[1,2]`)); err != ErrInvalidJSON {
		t.Fatalf("err = %v, want ErrInvalidJSON", err)
	}
}

// Extract passes no trace, so it allocates nothing for one.
func TestExtract_TraceCostsExtractNothing(t *testing.T) {
	e := newTestExtractor(time.Date(2026, 5, 12, 15, 0, 0, 0, time.UTC))
	line := []byte(`{"timestamp":"2026-05-12T14:23:45.123Z","level":"WARN","message":"hello","service":"api","host":"web-1","request_id":"abc"}`)
	plain := testing.AllocsPerRun(200, func() { _, _ = e.Extract(line) })
	traced := testing.AllocsPerRun(200, func() { _, _, _ = e.ExtractTrace(line) })
	if traced != plain {
		t.Fatalf("ExtractTrace allocates %v, Extract %v: the trace should stay on the stack", traced, plain)
	}
}
