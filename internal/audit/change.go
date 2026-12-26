package audit

import (
	"bytes"
	"encoding/json"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

// maxDetailsBytes caps the serialized details of one event.
const maxDetailsBytes = 8 << 10

// identityKeys are kept in a diff even when unchanged, so the entry
// says which object changed.
var identityKeys = map[string]bool{"id": true, "name": true, "field": true}

// redacted reports whether a details key must never be stored.
func redacted(key string) bool {
	k := strings.ToLower(key)
	for _, bad := range []string{"password", "secret", "token_hash", "password_hash", "hash"} {
		if k == bad || strings.HasSuffix(k, "_"+bad) || strings.HasPrefix(k, bad+"_") {
			return true
		}
	}
	return k == "token" || k == "target_url" || k == "webhook_url" || k == "url"
}

// Change builds the before/after details for an update: only the keys
// that differ, plus id, name and field, with secrets removed. A nil
// side is left out (create: after only; delete: before only).
func Change(before, after map[string]any) map[string]any {
	clean := func(m map[string]any) map[string]any {
		if m == nil {
			return nil
		}
		out := map[string]any{}
		for k, v := range m {
			if !redacted(k) {
				out[k] = v
			}
		}
		return out
	}
	b, a := clean(before), clean(after)
	if b != nil && a != nil {
		nb, na := map[string]any{}, map[string]any{}
		for k, v := range b {
			if identityKeys[k] || !jsonEqual(v, a[k]) {
				nb[k] = v
			}
		}
		for k, v := range a {
			if identityKeys[k] || !jsonEqual(v, b[k]) {
				na[k] = v
			}
		}
		b, a = nb, na
	}
	out := map[string]any{}
	if b != nil {
		out["before"] = b
	}
	if a != nil {
		out["after"] = a
	}
	return out
}

func jsonEqual(x, y any) bool {
	if reflect.DeepEqual(x, y) {
		return true
	}
	bx, err1 := json.Marshal(x)
	by, err2 := json.Marshal(y)
	return err1 == nil && err2 == nil && string(bx) == string(by)
}

// encodeDetails serializes details without secret keys. Details over the
// cap keep their keys: long strings and lists are cut until they fit, and
// "truncated": true says so. What still doesn't fit becomes
// {"truncated": true, "keys": [...]}.
func encodeDetails(d map[string]any) string {
	if len(d) == 0 {
		return ""
	}
	clean := make(map[string]any, len(d))
	for k, v := range d {
		if !redacted(k) {
			clean[k] = v
		}
	}
	b, err := json.Marshal(clean)
	if err != nil {
		return `{"error":"details not serializable"}`
	}
	if len(b) <= maxDetailsBytes {
		return string(b)
	}
	if s := shortenDetails(b); s != "" {
		return s
	}
	keys := make([]string, 0, len(clean))
	for k := range clean {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b, _ = json.Marshal(map[string]any{"truncated": true, "keys": keys})
	return string(b)
}

// shortenDetails cuts the details in b, a JSON object, to fit the cap. It
// returns "" when cutting strings and lists isn't enough.
func shortenDetails(b []byte) string {
	// JSON writes a byte as up to 6, so one string cut to 1KB always fits.
	for n := 1 << 10; n >= 16; n /= 2 {
		// Decoded again for each try, since shorten changes it in place.
		// Numbers stay as written: a float64 would round a large one.
		var d map[string]any
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		if dec.Decode(&d) != nil {
			return ""
		}
		shorten(d, n)
		d["truncated"] = true
		if out, err := json.Marshal(d); err == nil && len(out) <= maxDetailsBytes {
			return string(out)
		}
	}
	return ""
}

// shorten cuts every string in v to n bytes and every list to n/16
// values, and marks each where it was cut.
func shorten(v any, n int) any {
	switch v := v.(type) {
	case string:
		if len(v) > n {
			return cut(v, n) + "..."
		}
	case []any:
		out := v
		if most := n / 16; len(v) > most {
			out = append(v[:most:most], "... "+strconv.Itoa(len(v)-most)+" more")
		}
		for i := range out {
			out[i] = shorten(out[i], n)
		}
		return out
	case map[string]any:
		for k := range v {
			v[k] = shorten(v[k], n)
		}
	}
	return v
}

// cut shortens s to at most n bytes without splitting a UTF-8 sequence.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && n < len(s) && (s[n]&0xC0) == 0x80 {
		n--
	}
	return s[:n]
}
