package ingest

import (
	"fmt"
	"sync"
	"testing"
)

func dottedSource(service ...string) SourceSpec {
	return SourceSpec{
		Name: "dotted",
		Extract: map[string][]string{
			"timestamp": {"timestamp"},
			"message":   {"message"},
			"service":   service,
		},
	}
}

func TestExtract_QuotedTopLevelDottedKey(t *testing.T) {
	e := NewExtractor(dottedSource(`"app.kubernetes.io/name"`))
	ev, err := e.Extract([]byte(`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","app.kubernetes.io/name":"checkout","app":"other"}`))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if ev.Service != "checkout" {
		t.Errorf("service: got %q, want checkout", ev.Service)
	}
	if _, ok := ev.Attributes["app.kubernetes.io/name"]; ok {
		t.Errorf("dotted key should have been removed; attrs=%v", ev.Attributes)
	}
	if ev.Attributes["app"] != "other" {
		t.Errorf("sibling key lost; attrs=%v", ev.Attributes)
	}
}

func TestExtract_QuotedNestedDottedKey(t *testing.T) {
	e := NewExtractor(dottedSource(`kubernetes.labels."app.kubernetes.io/name"`, "kubernetes.labels.app"))
	ev, err := e.Extract([]byte(`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","kubernetes":{"namespace_name":"default","labels":{"app.kubernetes.io/name":"checkout","app":"web","pod-template-hash":"abc"}}}`))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if ev.Service != "checkout" {
		t.Errorf("service: got %q, want checkout", ev.Service)
	}
	k8s, ok := ev.Attributes["kubernetes"].(map[string]any)
	if !ok {
		t.Fatalf("kubernetes missing; attrs=%v", ev.Attributes)
	}
	labels, ok := k8s["labels"].(map[string]any)
	if !ok {
		t.Fatalf("labels missing; kubernetes=%v", k8s)
	}
	if _, ok := labels["app.kubernetes.io/name"]; ok {
		t.Errorf("dotted label should have been removed; labels=%v", labels)
	}
	if labels["app"] != "web" || labels["pod-template-hash"] != "abc" {
		t.Errorf("sibling labels lost; labels=%v", labels)
	}
	if k8s["namespace_name"] != "default" {
		t.Errorf("namespace lost; kubernetes=%v", k8s)
	}
}

// TestExtract_DokkuVectorLabel uses the shape Vector's docker_logs
// source ships for Dokku: labels nested under "label", keyed by the
// full label name.
func TestExtract_DokkuVectorLabel(t *testing.T) {
	e := NewExtractor(dottedSource(`label."com.dokku.app-name"`))
	ev, err := e.Extract([]byte(`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","host":"dokku.example.com","container_name":"web.1.abc","label":{"com.dokku.app-name":"myapp","com.dokku.process-type":"web"}}`))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if ev.Service != "myapp" {
		t.Errorf("service: got %q, want myapp", ev.Service)
	}
	label, ok := ev.Attributes["label"].(map[string]any)
	if !ok {
		t.Fatalf("label missing; attrs=%v", ev.Attributes)
	}
	if _, ok := label["com.dokku.app-name"]; ok {
		t.Errorf("app label should have been removed; label=%v", label)
	}
	if label["com.dokku.process-type"] != "web" {
		t.Errorf("process-type label lost; label=%v", label)
	}
}

// TestExtract_BarePathDoesNotMatchDottedKey guards the unchanged
// meaning of a bare path: dots always nest.
func TestExtract_BarePathDoesNotMatchDottedKey(t *testing.T) {
	e := NewExtractor(dottedSource("a.b"))
	ev, err := e.Extract([]byte(`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","a.b":"x"}`))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if ev.Service != "" {
		t.Errorf("service: got %q, want empty", ev.Service)
	}
	if ev.Attributes["a.b"] != "x" {
		t.Errorf("dotted key should stay in attributes; attrs=%v", ev.Attributes)
	}
}

func TestExtract_QuotedDigitsDoNotIndexArrays(t *testing.T) {
	line := []byte(`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","items":["x"]}`)
	ev, err := NewExtractor(dottedSource(`items."0"`)).Extract(line)
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if ev.Service != "" {
		t.Errorf("quoted digits indexed an array: service %q", ev.Service)
	}
	ev, err = NewExtractor(dottedSource("items.0")).Extract(line)
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if ev.Service != "x" {
		t.Errorf("bare digits should index the array: service %q", ev.Service)
	}
}

// TestExtract_ConcurrentLiteralAndNew runs Extract from many
// goroutines on one struct-literal Extractor and one built by
// NewExtractor. Run with -race: neither may write shared state.
func TestExtract_ConcurrentLiteralAndNew(t *testing.T) {
	src := dottedSource(`label."com.dokku.app-name"`, `"app.kubernetes.io/name"`)
	extractors := map[string]*Extractor{
		"literal": {Source: src},
		"new":     NewExtractor(src),
	}
	for name, e := range extractors {
		t.Run(name, func(t *testing.T) {
			var wg sync.WaitGroup
			errs := make(chan error, 64)
			for g := 0; g < 16; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for i := 0; i < 50; i++ {
						want := fmt.Sprintf("app-%d-%d", g, i)
						line := fmt.Sprintf(`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","label":{"com.dokku.app-name":%q}}`, want)
						if i%2 == 1 {
							line = fmt.Sprintf(`{"timestamp":"2026-05-12T00:00:00Z","message":"hi","app.kubernetes.io/name":%q}`, want)
						}
						ev, err := e.Extract([]byte(line))
						if err != nil {
							errs <- err
							return
						}
						if ev.Service != want {
							errs <- fmt.Errorf("service %q, want %q", ev.Service, want)
							return
						}
					}
				}(g)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
		})
	}
}
