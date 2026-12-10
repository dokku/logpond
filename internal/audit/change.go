package audit

import (
	"encoding/json"
	"reflect"
	"sort"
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

// encodeDetails serializes details, dropping secret keys, and replaces
// a value over the cap with {"truncated": true, "keys": [...]}.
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
	keys := make([]string, 0, len(clean))
	for k := range clean {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b, _ = json.Marshal(map[string]any{"truncated": true, "keys": keys})
	return string(b)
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
