package extraction

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/config"
)

// fakeSampler answers from a fixed list and records its calls.
type fakeSampler struct {
	mu      sync.Mutex
	samples []Sample
	window  string
	err     error
	pins    []SamplePin
	block   chan struct{}
	now     func() time.Time
}

func (f *fakeSampler) Latest(ctx context.Context, source string, n, maxRaw int, pin SamplePin) ([]Sample, SamplePin, error) {
	f.mu.Lock()
	f.pins = append(f.pins, pin)
	block := f.block
	f.mu.Unlock()
	if block != nil {
		<-block
	}
	if pin.IsZero() {
		pin = SamplePin{To: f.now(), Window: f.window}
	}
	out := f.samples
	if len(out) > n {
		out = out[:n]
	}
	return out, pin, f.err
}

func (f *fakeSampler) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.pins)
}

func samplesOf(lines ...string) []Sample {
	out := make([]Sample, len(lines))
	for i, l := range lines {
		out[i] = Sample{Raw: l, Timestamp: time.Date(2026, 3, 1, 11, 0, i, 0, time.UTC)}
	}
	return out
}

func previewReg(t *testing.T) (testReg, *fakeSampler) {
	t.Helper()
	r := newReg(t, openCat(t), cfgOf(config.Source{Name: "dokku", Extract: map[string][]string{"timestamp": {"ts"}}}))
	now := *r.now
	return r, &fakeSampler{window: Window24h, now: func() time.Time { return now }}
}

func value(t *testing.T, e PreviewEvent, field string) PreviewValue {
	t.Helper()
	for _, v := range e.Fields {
		if v.Field == field {
			return v
		}
	}
	t.Fatalf("no %s in %+v", field, e)
	return PreviewValue{}
}

func TestPreview_BeforeAfterAndCounts(t *testing.T) {
	ctx := context.Background()
	r, s := previewReg(t)
	mustSave(t, r, "dokku", 0, map[string][]string{"service": {"app"}})
	s.samples = samplesOf(
		`{"ts":"2026-03-01T10:00:00Z","app":"web","label":{"com.dokku.app-name":"shop"},"msg":"one"}`,
		`{"ts":"2026-03-01T10:00:01Z","label":{"com.dokku.app-name":"blog"},"msg":"two"}`,
		`{"ts":"2026-03-01T10:00:02Z","app":"api","msg":"three"}`,
		`{"msg":"no time"}`,
	)
	res, err := r.Preview(ctx, s, "dokku", PreviewOptions{Fields: map[string][]string{
		"service": {`label."com.dokku.app-name"`, "app"}, "message": {"msg"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Source != "dokku" || res.Revision != 1 || res.Total != 4 || len(res.Events) != 4 {
		t.Fatalf("result = %+v", res)
	}
	if res.Sample.Window != Window24h || res.Sample.Count != 4 || res.Sample.Repinned || !res.Sample.To.Equal(*r.now) {
		t.Fatalf("sample = %+v", res.Sample)
	}
	svc := res.Field("service")
	if svc.Origin != OriginUI || svc.Matched != 3 || svc.Total != 4 || svc.MatchedBefore != 2 || svc.TotalBefore != 4 || svc.Fallback != "empty" {
		t.Fatalf("service = %+v", svc)
	}
	if want := []PreviewPath{{Path: `label."com.dokku.app-name"`, Hits: 2, Stored: 0}, {Path: "app", Hits: 1, Stored: 1}}; !reflect.DeepEqual(svc.Paths, want) {
		t.Fatalf("service paths = %+v", svc.Paths)
	}
	msg := res.Field("message")
	if msg.Origin != OriginUI || msg.OriginBefore != OriginNone || msg.Matched != 4 || msg.MatchedBefore != 0 {
		t.Fatalf("message = %+v", msg)
	}
	ts := res.Field("timestamp")
	if ts.Origin != OriginConfig || ts.Matched != 3 || ts.MatchedBefore != 3 || ts.Fallback != "ingest_time" {
		t.Fatalf("timestamp = %+v", ts)
	}

	// Event 0: the value changes because another path now wins.
	v := value(t, res.Events[0], "service")
	if v.Before != "web" || v.After != "shop" || v.PathBefore != "app" || v.Path != `label."com.dokku.app-name"` || !v.Changed {
		t.Fatalf("event 0 service = %+v", v)
	}
	// Event 1: it had no service and gets one.
	v = value(t, res.Events[1], "service")
	if v.Before != "" || v.FallbackBefore != "empty" || v.After != "blog" || v.Fallback != "" || !v.Changed {
		t.Fatalf("event 1 service = %+v", v)
	}
	// Event 2: same path, same value.
	v = value(t, res.Events[2], "service")
	if v.Before != "api" || v.After != "api" || v.Changed {
		t.Fatalf("event 2 service = %+v", v)
	}
	// Event 3: no timestamp under rules that didn't change is the same
	// fallback on both sides, so it is not a change.
	v = value(t, res.Events[3], "timestamp")
	if v.Changed || v.Fallback != "ingest_time" || v.FallbackBefore != "ingest_time" || v.After != "" {
		t.Fatalf("event 3 timestamp = %+v", v)
	}
	if !res.Events[3].Missed || !res.Events[3].Changed {
		t.Fatalf("event 3 = %+v", res.Events[3])
	}
	if lv := value(t, res.Events[0], "level"); lv.After != "info" || lv.Fallback != "info" || lv.Changed {
		t.Fatalf("level = %+v", lv)
	}
	// level and host have no paths, which is not a miss: only event 3,
	// where timestamp's path found nothing, counts.
	if res.Changed != 4 || res.Missed != 1 || res.Events[0].Missed {
		t.Fatalf("changed %d, missed %d", res.Changed, res.Missed)
	}
	if !res.Events[0].Timestamp.Equal(time.Date(2026, 3, 1, 11, 0, 0, 0, time.UTC)) {
		t.Fatalf("stored timestamp = %v", res.Events[0].Timestamp)
	}
	// Nothing was saved.
	if v, _ := r.View("dokku"); v.Revision != 1 || v.Field("message").HasUI {
		t.Fatalf("a preview changed the rules: %+v", v)
	}
}

// The same path written with other quoting is not a change.
func TestPreview_SamePathOtherQuotingIsUnchanged(t *testing.T) {
	r, s := previewReg(t)
	mustSave(t, r, "dokku", 0, map[string][]string{"service": {"meta.app"}})
	s.samples = samplesOf(`{"meta":{"app":"web"}}`)
	res, err := r.Preview(context.Background(), s, "dokku", PreviewOptions{Fields: map[string][]string{"service": {`"meta"."app"`}}})
	if err != nil {
		t.Fatal(err)
	}
	if v := value(t, res.Events[0], "service"); v.Changed || v.After != "web" {
		t.Fatalf("service = %+v", v)
	}
	if res.Changed != 0 {
		t.Fatalf("changed = %d", res.Changed)
	}
}

func TestPreview_NoProposalIsTheViewCounts(t *testing.T) {
	r, s := previewReg(t)
	mustSave(t, r, "dokku", 0, map[string][]string{"service": {"app", "svc"}})
	s.samples = samplesOf(`{"app":"a"}`, `{"svc":"b"}`, `{"other":1}`)
	res, err := r.Preview(context.Background(), s, "dokku", PreviewOptions{})
	if err != nil {
		t.Fatal(err)
	}
	svc := res.Field("service")
	if svc.Matched != 2 || svc.MatchedBefore != 2 || svc.Paths[0].Hits != 1 || svc.Paths[1].Hits != 1 || res.Changed != 0 {
		t.Fatalf("service = %+v, changed %d", svc, res.Changed)
	}
}

func TestPreview_VersionAndRefusals(t *testing.T) {
	ctx := context.Background()
	r, s := previewReg(t)
	mustSave(t, r, "dokku", 0, map[string][]string{"service": {"app"}})
	mustSave(t, r, "dokku", 1, map[string][]string{"service": {"svc"}})
	s.samples = samplesOf(`{"app":"a","svc":"b"}`)

	res, err := r.Preview(ctx, s, "dokku", PreviewOptions{Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	if v := value(t, res.Events[0], "service"); v.Before != "b" || v.After != "a" || !v.Changed {
		t.Fatalf("version preview = %+v", v)
	}
	if _, err := r.Preview(ctx, s, "dokku", PreviewOptions{Version: 9}); !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("missing version = %v", err)
	}
	if _, err := r.Preview(ctx, s, "nope", PreviewOptions{}); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("unknown source = %v", err)
	}
	var inv *InvalidError
	if _, err := r.Preview(ctx, s, "dokku", PreviewOptions{Fields: map[string][]string{"service": {"a..b"}}}); !errors.As(err, &inv) {
		t.Fatalf("invalid = %v", err)
	}
	var cf *ConfigFieldError
	if _, err := r.Preview(ctx, s, "dokku", PreviewOptions{Fields: map[string][]string{"timestamp": {"t"}}}); !errors.As(err, &cf) {
		t.Fatalf("config field = %v", err)
	}
}

func TestPreview_PastedLines(t *testing.T) {
	ctx := context.Background()
	r, s := previewReg(t)
	res, err := r.Preview(ctx, s, "dokku", PreviewOptions{
		Fields: map[string][]string{"service": {"app"}},
		Lines:  []string{`{"app":"web","ts":"2026-03-01T10:00:00Z"}`, `not json`, `[1]`, `{"x":1}`},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Events) != 4 || res.Total != 2 {
		t.Fatalf("events %d, total %d", len(res.Events), res.Total)
	}
	e := res.Events[0]
	if !e.Pasted || e.Changed || !e.Timestamp.IsZero() {
		t.Fatalf("pasted event = %+v", e)
	}
	if v := value(t, e, "service"); v.After != "web" || v.Before != "" || v.FallbackBefore != "" || v.Changed {
		t.Fatalf("pasted service = %+v", v)
	}
	for _, i := range []int{1, 2} {
		if !strings.Contains(res.Events[i].Error, "Not a JSON object") || len(res.Events[i].Fields) != 0 {
			t.Fatalf("event %d = %+v", i, res.Events[i])
		}
	}
	svc := res.Field("service")
	if svc.Matched != 1 || svc.Total != 2 || svc.TotalBefore != 0 || svc.MatchedBefore != 0 {
		t.Fatalf("service = %+v", svc)
	}

	lines := make([]string, MaxLines+1)
	for i := range lines {
		lines[i] = `{}`
	}
	var lim *LimitError
	if _, err := r.Preview(ctx, s, "dokku", PreviewOptions{Lines: lines}); !errors.As(err, &lim) || !strings.Contains(lim.Message, "at most 50 pasted lines") {
		t.Fatalf("too many lines = %v", err)
	}
	if _, err := r.Preview(ctx, s, "dokku", PreviewOptions{Lines: lines[:MaxLines]}); err != nil {
		t.Fatalf("50 lines = %v", err)
	}
	big := `{"m":"` + strings.Repeat("x", MaxLinesBytes) + `"}`
	if _, err := r.Preview(ctx, s, "dokku", PreviewOptions{Lines: []string{big}}); !errors.As(err, &lim) || !strings.Contains(lim.Message, "256 KiB") {
		t.Fatalf("too large = %v", err)
	}
	fits := `{"m":"` + strings.Repeat("x", MaxLinesBytes-8) + `"}`
	if _, err := r.Preview(ctx, s, "dokku", PreviewOptions{Lines: []string{fits}}); err != nil {
		t.Fatalf("256 KiB of lines = %v", err)
	}
}

func TestPreview_Pins(t *testing.T) {
	ctx := context.Background()
	r, s := previewReg(t)
	s.samples = samplesOf(`{"app":"a"}`)
	now := *r.now

	// No pin: one call with a zero pin, and the answer carries the pin.
	res, err := r.Preview(ctx, s, "dokku", PreviewOptions{})
	if err != nil || s.calls() != 1 || !s.pins[0].IsZero() || res.Sample.Repinned {
		t.Fatalf("fresh = %+v, %v, calls %d", res.Sample, err, s.calls())
	}
	// A good pin goes through as given.
	pin := SamplePin{To: now.Add(-10 * time.Minute), Window: Window7d}
	res, _ = r.Preview(ctx, s, "dokku", PreviewOptions{Pin: pin})
	if s.calls() != 2 || s.pins[1] != pin || res.Sample.Repinned || !res.Sample.To.Equal(pin.To) || res.Sample.Window != Window7d {
		t.Fatalf("pinned = %+v, pins %+v", res.Sample, s.pins)
	}
	// Bad pins are dropped and the result says so.
	bad := []SamplePin{
		{To: now.Add(time.Second), Window: Window24h},       // in the future
		{To: now.Add(-61 * time.Minute), Window: Window24h}, // older than an hour
		{To: now, Window: "1y"},                             // unknown window
		{Window: Window24h},                                 // no time
		{To: now.Add(-61 * time.Second), Window: WindowNone},
	}
	for i, p := range bad {
		res, _ = r.Preview(ctx, s, "dokku", PreviewOptions{Pin: p})
		if got := s.pins[len(s.pins)-1]; !got.IsZero() || !res.Sample.Repinned || s.calls() != 3+i {
			t.Fatalf("bad pin %d (%+v): sampler got %+v, sample %+v, calls %d", i, p, got, res.Sample, s.calls())
		}
	}
	// A fresh "none" pin runs no search at all.
	before := s.calls()
	none := SamplePin{To: now.Add(-59 * time.Second), Window: WindowNone}
	res, err = r.Preview(ctx, s, "dokku", PreviewOptions{Pin: none, Lines: []string{`{"app":"x"}`}})
	if err != nil || s.calls() != before || res.Sample.Window != WindowNone || res.Sample.Count != 0 || res.Sample.Repinned || res.Total != 1 {
		t.Fatalf("none pin = %+v, %v, calls %d (was %d)", res.Sample, err, s.calls(), before)
	}
	// NoStored skips the sampler too.
	if _, err := r.Preview(ctx, s, "dokku", PreviewOptions{NoStored: true}); err != nil || s.calls() != before {
		t.Fatalf("NoStored called the sampler")
	}
	// Limit.
	s.samples = samplesOf(`{}`, `{}`, `{}`)
	if res, _ = r.Preview(ctx, s, "dokku", PreviewOptions{Limit: 2}); res.Sample.Count != 2 {
		t.Fatalf("limit 2 gave %d", res.Sample.Count)
	}
}

func TestPreview_SampleErrorsKeepThePastedLines(t *testing.T) {
	ctx := context.Background()
	r, s := previewReg(t)
	s.samples = samplesOf(`{"app":"a"}`)
	cases := []struct {
		err  error
		want string
	}{
		{ErrSamplesUnavailable, "Couldn't read stored events: some segments are unavailable."},
		{ErrSamplesTooLarge, "Couldn't read stored events: the search was too large."},
		{errors.New("duckdb: secret detail"), "Couldn't read stored events: the search failed."},
	}
	for _, c := range cases {
		s.err = c.err
		res, err := r.Preview(ctx, s, "dokku", PreviewOptions{Lines: []string{`{"app":"x"}`}})
		if err != nil || res.SamplesError != c.want {
			t.Fatalf("%v: result error %q, err %v", c.err, res.SamplesError, err)
		}
		// The events that could be read are still used.
		if res.Total != 2 || len(res.Events) != 2 {
			t.Fatalf("%v: total %d", c.err, res.Total)
		}
	}
	// A canceled request is the request's error, not a samples error.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	s.err = context.Canceled
	if _, err := r.Preview(cctx, s, "dokku", PreviewOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled = %v", err)
	}
}

func TestPreview_TooLargeLineIsListedAndNotCounted(t *testing.T) {
	r, s := previewReg(t)
	s.samples = []Sample{{Raw: `{"app":"a"}`}, {Raw: `{"app":"cut`, TooLarge: true}}
	res, err := r.Preview(context.Background(), s, "dokku", PreviewOptions{Fields: map[string][]string{"service": {"app"}}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Total != 1 || res.TooLarge != 1 || len(res.Events) != 2 || !res.Events[1].TooLarge || res.Events[1].Raw != "" {
		t.Fatalf("result = %+v", res)
	}
	if svc := res.Field("service"); svc.Total != 1 || svc.Matched != 1 {
		t.Fatalf("service = %+v", svc)
	}
}

// The search runs without the registry's lock: a reload and a save go
// through while a preview is waiting for its sample.
func TestPreview_DoesNotHoldTheLockAcrossTheSearch(t *testing.T) {
	ctx := context.Background()
	r, s := previewReg(t)
	s.samples = samplesOf(`{"app":"a"}`)
	s.block = make(chan struct{})
	done := make(chan PreviewResult, 1)
	go func() {
		res, err := r.Preview(ctx, s, "dokku", PreviewOptions{Fields: map[string][]string{"service": {"app"}}})
		if err != nil {
			t.Error(err)
		}
		done <- res
	}()
	for s.calls() == 0 {
		time.Sleep(time.Millisecond)
	}
	finished := make(chan struct{})
	go func() {
		r.ApplyConfig(cfgOf(config.Source{Name: "dokku", Extract: map[string][]string{"timestamp": {"ts"}, "service": {"cfg"}}}))
		r.View("dokku")
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("a reload waited for a preview's search")
	}
	close(s.block)
	// The preview finishes with the rules it copied.
	if res := <-done; res.Field("service").Origin != OriginUI || res.Field("service").Matched != 1 {
		t.Fatalf("result = %+v", res.Field("service"))
	}
}

// Nothing from a sample or a pasted line reaches the log or the audit
// details.
func TestPreview_KeepsSamplesOutOfLogsAndAudit(t *testing.T) {
	const marker = "MARKER-7c1d"
	r, s := previewReg(t)
	s.samples = samplesOf(`{"app":"` + marker + `"}`)
	s.err = errors.New("failed near " + marker)
	res, err := r.Preview(context.Background(), s, "dokku", PreviewOptions{
		Fields: map[string][]string{"service": {"app"}},
		Lines:  []string{`{"app":"` + marker + `"}`, marker},
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(r.log.String(), marker) {
		t.Fatalf("the log holds sample content: %q", r.log.String())
	}
	if strings.Contains(res.SamplesError, marker) {
		t.Fatalf("the samples error holds the search's error: %q", res.SamplesError)
	}
	ch := mustSave(t, r, "dokku", 0, map[string][]string{"service": {"app"}})
	b, _ := json.Marshal(auditDetails(ch))
	if strings.Contains(string(b), marker) {
		t.Fatalf("audit details hold sample content: %s", b)
	}
	if rows, _ := r.cat.ListSourceExtractVersions(context.Background()); len(rows) != 1 || strings.Contains(rows[0].FieldsJSON, marker) {
		t.Fatalf("catalog rows = %+v", rows)
	}
}
