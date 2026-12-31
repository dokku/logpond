package duckdb

import (
	"errors"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
)

// A prefix is built in a buffer of the prefix's size, within the
// reader's limit: a control character is six bytes in the line, so
// encoding as many bytes of the message as the prefix is long made a
// buffer six times the prefix, with no limit on it (#394 review).
func TestBuildLine_PrefixStaysWithinTheLimit(t *testing.T) {
	const rest, at = `{"message":}`, 11
	// A folded starts-with of a million characters can ask for three
	// million bytes of the line.
	const prefix, limit = 3_000_000, 16 << 20
	var buf []byte
	message := strings.Repeat("\x01", prefix)
	line, whole, err := buildLine(&buf, message, rest, at, prefix, limit, nil)
	if err != nil || whole || len(line) < prefix || cap(buf) > prefix+16 {
		t.Errorf("a prefix of %d bytes: a line of %d in a buffer of %d, whole %v: %v", prefix, len(line), cap(buf), whole, err)
	}
	if full := ingest.RebuildLine(message, rest, at); !strings.HasPrefix(full, line) {
		t.Error("what was built is not the start of the line")
	}
	// Lines that fit one after the other never double the buffer past
	// the limit.
	buf = nil
	for _, n := range []int{500, 600} {
		message := strings.Repeat("a", n)
		line, whole, err := buildLine(&buf, message, rest, at, 800, 620, nil)
		if err != nil || !whole || line != ingest.RebuildLine(message, rest, at) || cap(buf) > 620 {
			t.Errorf("a message of %d bytes: buffer %d under a limit of 620, whole %v: %v", n, cap(buf), whole, err)
		}
	}
	// A prefix that shows the line to be longer than the limit is the
	// same error as the line.
	buf = nil
	if _, _, err := buildLine(&buf, strings.Repeat("a", 700), rest, at, 650, 620, nil); !errors.Is(err, ErrLineTooLong) || cap(buf) != 0 {
		t.Errorf("a prefix past the limit: buffer %d: %v", cap(buf), err)
	}
	// Every cut of a message with characters of each width gives the
	// start of the line, whole only when it is all of it.
	message = "a\x01\"é\\€\n😀z" + string([]byte{0xff, 0x80}) + "end"
	full := ingest.RebuildLine(message, rest, at)
	for prefix := 0; prefix <= len(full)+3; prefix++ {
		buf = nil
		line, whole, err := buildLine(&buf, message, rest, at, prefix, 0, nil)
		if err != nil || !strings.HasPrefix(full, line) || len(line) < min(prefix, len(full)) || whole != (line == full) || len(line) > prefix+12 {
			t.Errorf("prefix %d: %q, whole %v: %v", prefix, line, whole, err)
		}
	}
}

// A row that is split where the statement was told the file has whole
// lines only fails the statement.
func TestMaskFunction_SplitRowInAWholeLineFile(t *testing.T) {
	setTestMatch(t)
	ctx := t.Context()
	mem, err := Open(ctx, "", "256MB")
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	var n int
	q := `SELECT count(*) FILTER (WHERE ` + MaskFunction + `('', rest, CASE WHEN off IS NULL THEN -1 ELSE ` + WholeOnlyAtSQL + ` END, -1, 0, '-1;7b7d') = '1') FROM (VALUES %s) t(rest, off)`
	if err := mem.DB().QueryRowContext(ctx, strings.Replace(q, "%s", `('{}', NULL), ('x', NULL)`, 1)).Scan(&n); err != nil || n != 1 {
		t.Errorf("whole lines: %d, %v", n, err)
	}
	err = mem.DB().QueryRowContext(ctx, strings.Replace(q, "%s", `('{}', NULL), ('{}', 1)`, 1)).Scan(&n)
	if err == nil || !strings.Contains(err.Error(), ErrRowSplit.Error()) {
		t.Errorf("a split row: %d, %v", n, err)
	}
}
