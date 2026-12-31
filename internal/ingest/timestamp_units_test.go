package ingest

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

// TestExtract_TimestampUnitsByMagnitude covers #324: a numeric
// timestamp is read as seconds, milliseconds, microseconds or
// nanoseconds by its magnitude, on both sides of each threshold.
func TestExtract_TimestampUnitsByMagnitude(t *testing.T) {
	cases := []struct {
		name, ts string
		want     time.Time
	}{
		{"seconds", "1715524321", time.Unix(1715524321, 0)},
		{"milliseconds", "1715524321123", time.UnixMilli(1715524321123)},
		{"microseconds", "1715524321123456", time.UnixMicro(1715524321123456)},
		{"nanoseconds", "1715524321123456789", time.Unix(0, 1715524321123456789)},
		{"last seconds", "999999999999", time.Unix(999999999999, 0)},
		{"first milliseconds", "1000000000000", time.UnixMilli(1000000000000)},
		{"last milliseconds", "999999999999999", time.UnixMilli(999999999999999)},
		{"first microseconds", "1000000000000000", time.UnixMicro(1000000000000000)},
		{"last microseconds", "999999999999999999", time.UnixMicro(999999999999999999)},
		{"first nanoseconds", "1000000000000000000", time.Unix(0, 1000000000000000000)},
		{"largest int64", "9223372036854775807", time.Unix(0, math.MaxInt64)},
		{"zero", "0", time.Unix(0, 0)},
		{"negative seconds", "-999999999999", time.Unix(-999999999999, 0)},
		{"negative milliseconds", "-1000000000000", time.UnixMilli(-1000000000000)},
		{"negative microseconds", "-1715524321123456", time.UnixMicro(-1715524321123456)},
		{"smallest int64", "-9223372036854775808", time.Unix(0, math.MinInt64)},
		{"fractional seconds", "1715524321.25", time.Unix(1715524321, 250_000_000)},
		{"fractional milliseconds", "1715524321123.5", time.UnixMilli(1715524321123).Add(500 * time.Microsecond)},
		{"negative last milliseconds", "-999999999999999", time.UnixMilli(-999999999999999)},
		{"negative first microseconds", "-1000000000000000", time.UnixMicro(-1000000000000000)},
		{"negative last microseconds", "-999999999999999999", time.UnixMicro(-999999999999999999)},
		{"negative first nanoseconds", "-1000000000000000000", time.Unix(0, -1000000000000000000)},
		// Fractions are rounded to the microsecond a segment stores.
		{"decimal fraction seconds", "1715524321.123", time.Unix(1715524321, 123_000_000)},
		{"decimal fraction milliseconds", "1715524321123.456", time.UnixMicro(1715524321123456)},
		{"fraction just under a microsecond", "1715524321.0000004", time.Unix(1715524321, 0)},
		{"negative decimal fraction", "-1.5", time.Unix(-1, -500_000_000)},
		{"float last seconds", "999999999999.5", time.Unix(999999999999, 500_000_000)},
		{"float first milliseconds", "1000000000000.5", time.UnixMilli(1000000000000).Add(500 * time.Microsecond)},
		{"float last milliseconds", "999999999999999.5", time.UnixMilli(999999999999999).Add(500 * time.Microsecond)},
		{"float first microseconds", "1000000000000000.0", time.UnixMicro(1000000000000000)},
		{"exponent seconds", "1.715524321e9", time.Unix(1715524321, 0)},
		{"exponent nanoseconds", "1.7155243210e18", time.Unix(0, 1715524321000000000)},
	}
	e := newTestExtractor(time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev, err := e.Extract([]byte(`{"timestamp":` + tc.ts + `,"message":"x"}`))
			if err != nil {
				t.Fatal(err)
			}
			if !ev.Timestamp.Equal(tc.want) {
				t.Fatalf("timestamp %v, want %v", ev.Timestamp, tc.want.UTC())
			}
			if _, ok := ev.Attributes["logpond_timestamp_fallback"]; ok {
				t.Fatal("fell back to the ingest time")
			}
			if _, ok := ev.Attributes["timestamp"]; ok {
				t.Fatal("the extracted timestamp stayed in the attributes")
			}
		})
	}
}

// TestExtract_TimestampOutOfRange covers numbers no unit can store
// (#324): the event takes the ingest time, is marked as a fallback and
// out of range, and keeps the value it was sent with.
func TestExtract_TimestampOutOfRange(t *testing.T) {
	now := time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	e := newTestExtractor(now)
	for _, ts := range []string{"1e300", "-1e300", "1e19", "9223372036854775808", "99999999999999999999", "1e400"} {
		t.Run(ts, func(t *testing.T) {
			ev, err := e.Extract([]byte(`{"timestamp":` + ts + `,"message":"x"}`))
			if err != nil {
				t.Fatal(err)
			}
			if !ev.Timestamp.Equal(now) {
				t.Errorf("timestamp %v, want the ingest time %v", ev.Timestamp, now)
			}
			if ev.Attributes["logpond_timestamp_fallback"] != true || ev.Attributes[TimestampOutOfRangeAttribute] != true {
				t.Errorf("attributes %v, want the fallback and out-of-range marks", ev.Attributes)
			}
			if ev.Attributes["timestamp"] != json.Number(ts) {
				t.Errorf("original value %v, want %s", ev.Attributes["timestamp"], ts)
			}
		})
	}

	// A later candidate that is a timestamp wins, and no mark is set.
	ev, err := e.Extract([]byte(`{"timestamp":1e300,"ts":1715524321,"message":"x"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !ev.Timestamp.Equal(time.Unix(1715524321, 0)) {
		t.Errorf("timestamp %v, want the second candidate's", ev.Timestamp)
	}
	if _, ok := ev.Attributes[TimestampOutOfRangeAttribute]; ok {
		t.Errorf("marked out of range: %v", ev.Attributes)
	}

	// A candidate that is not a timestamp at all is no out-of-range one.
	ev, err = e.Extract([]byte(`{"timestamp":"yesterday","message":"x"}`))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Attributes["logpond_timestamp_fallback"] != true {
		t.Errorf("no fallback: %v", ev.Attributes)
	}
	if _, ok := ev.Attributes[TimestampOutOfRangeAttribute]; ok {
		t.Errorf("marked out of range: %v", ev.Attributes)
	}
}

func TestStorable(t *testing.T) {
	for _, tc := range []struct {
		t    time.Time
		want bool
	}{
		{time.Date(294246, 12, 31, 23, 59, 59, 0, time.UTC), true},
		{time.Date(294247, 1, 1, 0, 0, 0, 0, time.UTC), false},
		{time.Date(-290307, 1, 1, 0, 0, 0, 0, time.UTC), true},
		{time.Date(-290308, 12, 31, 0, 0, 0, 0, time.UTC), false},
		{time.UnixMilli(1715524321000000000), false}, // ns read as ms before #324
		{time.Unix(0, 0), true},
	} {
		if got := Storable(tc.t); got != tc.want {
			t.Errorf("Storable(%v) = %v, want %v", tc.t, got, tc.want)
		}
	}
}

// TestDecodeEvent_UnstorableTimestamp checks that a journal record
// written before #324, whose timestamp a segment cannot store, replays
// with the replay's time, marked as a fallback, instead of failing its
// batch at every start.
func TestDecodeEvent_UnstorableTimestamp(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	old := journalNow
	journalNow = func() time.Time { return now }
	t.Cleanup(func() { journalNow = old })
	for _, attrs := range []map[string]any{nil, {"k": "v"}} {
		ev := Event{Timestamp: time.UnixMilli(1715524321000000000).UTC(), Source: "default", Rest: `{"ts":1715524321000000000}`, Attributes: attrs}
		got, err := decodeEvent(encodeEvent(1, ev))
		if err != nil {
			t.Fatal(err)
		}
		if !got.Timestamp.Equal(now) {
			t.Errorf("timestamp %v, want the replay's time %v", got.Timestamp, now)
		}
		if got.Attributes["logpond_timestamp_fallback"] != true || got.Attributes[TimestampOutOfRangeAttribute] != true {
			t.Errorf("attributes %v, want the fallback and out-of-range marks", got.Attributes)
		}
		if attrs != nil && got.Attributes["k"] != "v" {
			t.Errorf("attributes %v lost k", got.Attributes)
		}
		if got.RawLine() != ev.RawLine() {
			t.Errorf("raw %q, want %q", got.RawLine(), ev.RawLine())
		}
	}
}
