package query

import (
	"github.com/dokku/logpond/internal/ingest"
)

// TailEventID is the id of an event the live tail sends: a time id that
// names no segment, made of the event's timestamp, source and md5(raw)
// as it was stored (#142). The fan-out only publishes stored events, so
// the id resolves from the moment the frame is sent. It hashes raw, so
// the tail calls it only for frames it sends.
func TailEventID(ev ingest.Event) string {
	// The event is stored as a whole-line row, whose sum is its line's.
	id := eventID{kind: idTime, ts: ev.Timestamp.UnixMicro(), source: ev.Source, rawSum: TimeSum("", ev.RawLine(), -1)}
	return id.encode()
}

// CutSharedAttributes is CutAttributes for a map other readers share,
// such as a live event's: it returns attrs itself when nothing is over
// limit, and otherwise a copy with the long strings cut, leaving attrs
// as it was.
func CutSharedAttributes(attrs map[string]any, limit int64) (map[string]any, map[string]int64) {
	if limit <= 0 || !overLimit(attrs, limit) {
		return attrs, nil
	}
	out, _ := deepCopy(attrs).(map[string]any)
	return out, CutAttributes(out, limit)
}

// overLimit reports whether v holds a string longer than limit bytes.
func overLimit(v any, limit int64) bool {
	switch x := v.(type) {
	case string:
		return int64(len(x)) > limit
	case map[string]any:
		for _, val := range x {
			if overLimit(val, limit) {
				return true
			}
		}
	case []any:
		for _, val := range x {
			if overLimit(val, limit) {
				return true
			}
		}
	}
	return false
}

func deepCopy(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = deepCopy(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = deepCopy(val)
		}
		return out
	}
	return v
}
