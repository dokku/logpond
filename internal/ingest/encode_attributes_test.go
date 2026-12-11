package ingest

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"testing"
)

// EncodeAttributes is what the segment write path stores and what the
// held-event journal keeps, so its bytes are pinned here.
func TestEncodeAttributes_Bytes(t *testing.T) {
	cases := []struct {
		in   map[string]any
		want string
	}{
		{nil, `{}`},
		{map[string]any{}, `{}`},
		{
			map[string]any{"a": json.Number("1e+21"), "b": "<x>&", "c": []any{true, nil, map[string]any{"d": 2.5}}},
			`{"a":1e+21,"b":"\u003cx\u003e\u0026","c":[true,null,{"d":2.5}]}`,
		},
		{map[string]any{"nan": math.NaN()}, `{"logpond_attributes_error":"json: unsupported value: NaN"}`},
	}
	for _, c := range cases {
		if got := EncodeAttributes(c.in); got != c.want {
			t.Errorf("EncodeAttributes(%v) = %s, want %s", c.in, got, c.want)
		}
	}
}

// Attributes that encode decode back to the same values, numbers kept
// as written.
func TestEncodeAttributes_RoundTrip(t *testing.T) {
	in := map[string]any{"a": json.Number("1e+21"), "b": "<x>&", "c": []any{true, nil, map[string]any{"d": json.Number("2.5")}}}
	dec := json.NewDecoder(bytes.NewReader([]byte(EncodeAttributes(in))))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		t.Fatalf("decoding: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Errorf("round trip: got %v, want %v", out, in)
	}
}
