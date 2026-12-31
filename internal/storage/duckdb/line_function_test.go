package duckdb

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dokku/logpond/internal/ingest"
)

// testMatcher is the conditions of a test: "panic", or a prefix length
// and the lines, in hex, that each condition is met by.
type testMatcher struct {
	prefix int
	lines  []string
	seen   func(line string, whole bool)
}

func (m *testMatcher) Conds() int      { return len(m.lines) }
func (m *testMatcher) Prefix() int     { return m.prefix }
func (m *testMatcher) Skip(int64) bool { return false }
func (m *testMatcher) Match(line string, whole bool, out []byte) {
	if m.seen != nil {
		m.seen(line, whole)
	}
	for i, l := range m.lines {
		if l == "panic" {
			panic("a matcher that panics")
		}
		out[i] = '0'
		if line == l {
			out[i] = '1'
		}
	}
}

// testSeen, when a test sets it, is called with every line a
// testMatcher is given, on the thread that built the line and before
// the matcher answers.
var testSeen atomic.Pointer[func(line string, whole bool)]

// setTestMatch makes the function's conditions a testMatcher for the
// test: "bind-panic" panics when the statement is bound.
func setTestMatch(t *testing.T) {
	t.Helper()
	old := LineMatch
	t.Cleanup(func() { LineMatch = old })
	LineMatch = func(spec string) (LineMatcher, error) {
		if spec == "bind-panic" {
			panic("a binder that panics")
		}
		head, rest, _ := strings.Cut(spec, ";")
		prefix, err := strconv.Atoi(head)
		if err != nil {
			return nil, err
		}
		m := &testMatcher{prefix: prefix, seen: func(line string, whole bool) {
			if h := testSeen.Load(); h != nil {
				(*h)(line, whole)
			}
		}}
		for _, h := range strings.Split(rest, ",") {
			if h == "panic" {
				m.lines = append(m.lines, h)
				continue
			}
			b, err := hex.DecodeString(h)
			if err != nil {
				return nil, err
			}
			m.lines = append(m.lines, string(b))
		}
		return m, nil
	}
}

func maskCall(spec string) string {
	return MaskFunction + "(decode(?::BLOB), decode(?::BLOB), ?, ?, ?, '" + spec + "')"
}

// The mask function compares ingest.RebuildLine's line on every
// connection of an instance, from several threads, with NUL bytes kept,
// and reads an offset no stored row has without failing.
func TestMaskFunction(t *testing.T) {
	setTestMatch(t)
	ctx := context.Background()
	c, err := Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, tc := range []struct {
		message, rest string
		at            int64
		want          string
	}{
		{"hi", `{"m":}`, 5, `{"m":"hi"}`},
		{"a\x00b \x1b[0m \"q\" \\ \n", "{\"m\":,\"k\":\"\x00\"}", 5, "{\"m\":" + string(ingest.AppendCanonicalString(nil, "a\x00b \x1b[0m \"q\" \\ \n")) + ",\"k\":\"\x00\"}"},
		{"", "", 0, `""`},
		{"x", "ab", 0, `"x"ab`},
		{"x", "ab", 99, `ab"x"`},
		// No offset: the line is rest.
		{"x", "ab", -1, `ab`},
		{"x", "ab", -5, `ab`},
		// An offset inside a character: the bytes as they are.
		{"x", "aé", 2, "a\xc3\"x\"\xa9"},
	} {
		if got := ingest.RebuildLine(tc.message, tc.rest, int(tc.at)); got != tc.want {
			t.Fatalf("%q, %q, %d: RebuildLine gives %q, the test wants %q", tc.message, tc.rest, tc.at, got, tc.want)
		}
		var got string
		spec := "-1;" + hex.EncodeToString([]byte(tc.want)) + "," + hex.EncodeToString([]byte(tc.want+"x"))
		if err := c.DB().QueryRowContext(ctx, "SELECT "+maskCall(spec), []byte(tc.message), []byte(tc.rest), tc.at, -1, 0).Scan(&got); err != nil {
			t.Fatalf("%q, %q, %d: %v", tc.message, tc.rest, tc.at, err)
		}
		if got != "10" {
			t.Errorf("%q, %q, %d: %q, want 10", tc.message, tc.rest, tc.at, got)
		}
	}
	// Many rows on several threads and connections at once.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var n, hit int64
			spec := "-1;" + hex.EncodeToString([]byte(`{"n":77,"m":"m77"}`))
			err := c.DB().QueryRowContext(ctx, "SELECT count(*), count(*) FILTER (WHERE m = '1') FROM (SELECT "+MaskFunction+
				"('m' || i, '{\"n\":' || i || ',\"m\":}', 10 + strlen(i::VARCHAR), -1, 0, '"+spec+"') AS m FROM range(200000) t(i))").Scan(&n, &hit)
			if err != nil || n != 200000 || hit != 1 {
				t.Errorf("%d rows, %d met: %v", n, hit, err)
			}
		}()
	}
	wg.Wait()
}

// A line longer than the statement's limit is an error, whatever the
// row's line_bytes says, and one within it is compared.
func TestMaskFunction_Limit(t *testing.T) {
	setTestMatch(t)
	ctx := context.Background()
	c, err := Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// 100 control characters are 600 bytes in the line.
	message := strings.Repeat("\x01", 100)
	line := ingest.RebuildLine(message, `{"m":}`, 5)
	if len(line) != 608 {
		t.Fatalf("the line is %d bytes", len(line))
	}
	spec := "-1;" + hex.EncodeToString([]byte(line))
	for _, tc := range []struct {
		lineBytes, limit int64
		fails            bool
	}{
		{608, 608, false},
		{608, 0, false},
		{-1, 608, false},
		{608, 607, true},
		// A line_bytes that says less than the line has.
		{10, 106, true},
		{-1, 1, true},
	} {
		var got string
		err := c.DB().QueryRowContext(ctx, "SELECT "+maskCall(spec), []byte(message), []byte(`{"m":}`), 5, tc.lineBytes, tc.limit).Scan(&got)
		switch {
		case tc.fails && (err == nil || !strings.Contains(err.Error(), ErrLineTooLong.Error())):
			t.Errorf("line_bytes %d, limit %d: %q, %v; want %v", tc.lineBytes, tc.limit, got, err, ErrLineTooLong)
		case !tc.fails && (err != nil || got != "1"):
			t.Errorf("line_bytes %d, limit %d: %q, %v", tc.lineBytes, tc.limit, got, err)
		}
	}
	// A whole-line row is not built, so no limit applies to it.
	var got string
	if err := c.DB().QueryRowContext(ctx, "SELECT "+maskCall("-1;"+hex.EncodeToString([]byte("abc"))), []byte("m"), []byte("abc"), -1, -1, 1).Scan(&got); err != nil || got != "1" {
		t.Errorf("a whole-line row under a limit of a byte: %q, %v", got, err)
	}
}

// A sealing segment's reader builds no line longer than its limit for
// a statement that names none, and says so as an out of memory error;
// a statement's own limit stands, and whole lines are not built.
func TestMaskFunction_ReaderLimit(t *testing.T) {
	setTestMatch(t)
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "seg.duckdb")
	w, err := Open(ctx, path, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := OpenReader(ctx, path, ReaderOptions{MemoryLimit: 64 << 20, Threads: 1, MaxTempBytes: -1, LineLimit: 607})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	message := strings.Repeat("\x01", 100)
	line := ingest.RebuildLine(message, `{"m":}`, 5)
	spec := "-1;" + hex.EncodeToString([]byte(line))
	call := func(q string, args ...any) (string, error) {
		var got string
		rows, err := r.Query(ctx, q, args...)
		if err != nil {
			return "", err
		}
		defer rows.Close()
		for rows.Next() {
			if err := rows.Scan(&got); err != nil {
				return "", err
			}
		}
		return got, rows.Err()
	}
	if got, err := call("SELECT "+maskCall(spec), []byte(message), []byte(`{"m":}`), 5, -1, 0); err == nil || !strings.Contains(err.Error(), "Out of Memory Error") || !strings.Contains(err.Error(), "607") {
		t.Errorf("a line of 608 bytes on a reader that builds 607: %q, %v", got, err)
	}
	if got, err := call("SELECT "+maskCall(spec), []byte(message), []byte(`{"m":}`), 5, -1, 608); err != nil || got != "1" {
		t.Errorf("under the statement's own limit: %q, %v", got, err)
	}
	if got, err := call("SELECT "+maskCall(spec), []byte(message[:99]), []byte(`{"m":}`), 5, -1, 0); err != nil || got != "0" {
		t.Errorf("a line of 602 bytes: %q, %v", got, err)
	}
	if got, err := call("SELECT "+maskCall("-1;"+hex.EncodeToString([]byte(line))), []byte("m"), []byte(line), -1, -1, 0); err != nil || got != "1" {
		t.Errorf("a whole line of 608 bytes: %q, %v", got, err)
	}
}

// A panic in the conditions, when the statement is bound or while it
// runs, fails the statement: the process goes on and the connection
// answers the next one.
func TestMaskFunction_Panics(t *testing.T) {
	setTestMatch(t)
	ctx := context.Background()
	c, err := Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	conn, err := c.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, spec := range []string{"bind-panic", "-1;panic"} {
		var got string
		err := conn.QueryRowContext(ctx, "SELECT "+maskCall(spec), []byte("m"), []byte(`{"m":}`), 5, -1, 0).Scan(&got)
		if err == nil || !strings.Contains(err.Error(), "panics") {
			t.Errorf("%s: %q, %v", spec, got, err)
		}
		if err := conn.QueryRowContext(ctx, "SELECT "+maskCall("-1;"+hex.EncodeToString([]byte(`{"m":"m"}`))), []byte("m"), []byte(`{"m":}`), 5, -1, 0).Scan(&got); err != nil || got != "1" {
			t.Errorf("after %s: %q, %v", spec, got, err)
		}
	}
	// Conditions that are no constant are refused when bound.
	var got string
	if err := conn.QueryRowContext(ctx, "SELECT "+MaskFunction+"('m', '{}', 1, -1, 0, i::VARCHAR) FROM range(2) t(i)").Scan(&got); err == nil {
		t.Errorf("conditions from a column: %q", got)
	}
}

// buildLine gives the line's first bytes, at least as many as asked
// for, and the whole line when asked, in a buffer of the line's length
// that never passes the limit.
func TestBuildLine(t *testing.T) {
	rows := []struct {
		message, rest string
		at            int
	}{
		{"hi", `{"m":}`, 5},
		{"a\x00b \x1b[0m \"q\" \\ \n é K", `{"k":1,"m":,"z":"é"}`, 11},
		{"", `{"m":}`, 5},
		{strings.Repeat("\x01é", 40), `{"m":}`, 5},
		{"x", "", 0},
		{"x", "ab", 2},
	}
	for _, r := range rows {
		full := ingest.RebuildLine(r.message, r.rest, r.at)
		buf := new([]byte)
		line, whole, err := buildLine(buf, r.message, r.rest, r.at, -1, 0, nil)
		if err != nil || !whole || line != full {
			t.Fatalf("%q, %q, %d: %q, whole %v, %v", r.message, r.rest, r.at, line, whole, err)
		}
		if cap(*buf) != len(full) {
			t.Errorf("%q, %q, %d: a buffer of %d bytes for a line of %d", r.message, r.rest, r.at, cap(*buf), len(full))
		}
		for prefix := 0; prefix <= len(full)+8; prefix++ {
			buf := new([]byte)
			line, whole, err := buildLine(buf, r.message, r.rest, r.at, prefix, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(full, line) || len(line) < min(prefix, len(full)) || whole != (line == full) {
				t.Fatalf("%q, %q, %d, the first %d: %q, whole %v, of %q", r.message, r.rest, r.at, prefix, line, whole, full)
			}
			// No more is built than the bytes before the message and
			// six for each byte asked of it and of one character more.
			if most := r.at + 6*(max(prefix-r.at, 0)+4) + 2; len(line) > most {
				t.Errorf("%q, %q, %d, the first %d: %d bytes built", r.message, r.rest, r.at, prefix, len(line))
			}
		}
		if _, _, err := buildLine(new([]byte), r.message, r.rest, r.at, -1, int64(len(full))-1, nil); !errors.Is(err, ErrLineTooLong) && len(full) > 1 {
			t.Errorf("%q, %q, %d under a limit a byte short: %v", r.message, r.rest, r.at, err)
		}
	}
	// One buffer over lines of many lengths: never over the limit, and
	// not made again for a shorter line.
	buf := new([]byte)
	const limit = 4096
	made := 0
	for i := range 2000 {
		n := (i * 37) % 1300
		was := cap(*buf)
		line, _, err := buildLine(buf, strings.Repeat("\x02", n/6), strings.Repeat("r", n%600), 0, -1, limit, nil)
		if err != nil {
			t.Fatal(err)
		}
		if cap(*buf) > limit {
			t.Fatalf("a buffer of %d bytes under a limit of %d", cap(*buf), limit)
		}
		if cap(*buf) != was {
			made++
			if was >= len(line) {
				t.Fatalf("a buffer of %d bytes was made again for a line of %d", was, len(line))
			}
		}
	}
	if made > 12 {
		t.Errorf("the buffer was made %d times", made)
	}
}

// An instance opened with LazyFunctions has the function from the first
// call of Functions on, and any other instance from its open.
func TestFunctions_Lazy(t *testing.T) {
	setTestMatch(t)
	ctx := context.Background()
	q := `SELECT ` + MaskFunction + `('m', '{"a":}', 5, -1, 0, '-1;` + hex.EncodeToString([]byte(`{"a":"m"}`)) + `')`
	lazy, err := OpenWith(ctx, "", OpenOptions{LazyFunctions: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lazy.Close() }()
	var mask string
	if err := lazy.DB().QueryRowContext(ctx, q).Scan(&mask); err == nil {
		t.Fatalf("the function is there before Functions: %q", mask)
	}
	for range 2 {
		if err := lazy.Functions(ctx); err != nil {
			t.Fatal(err)
		}
		if err := lazy.DB().QueryRowContext(ctx, q).Scan(&mask); err != nil || mask != "1" {
			t.Fatalf("after Functions: %q, %v", mask, err)
		}
	}
	plain, err := Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = plain.Close() }()
	if err := plain.Functions(ctx); err != nil {
		t.Fatal(err)
	}
	if err := plain.DB().QueryRowContext(ctx, q).Scan(&mask); err != nil || mask != "1" {
		t.Fatalf("an instance opened with it: %q, %v", mask, err)
	}
}

// An open segment's database counts the line buffers over lineFree that
// its statements hold: one that does not fit fails with the out of
// memory error, a statement gives back what it took on every way out,
// and a line of an ordinary size is never counted or refused.
func TestMaskFunction_LineBudget(t *testing.T) {
	setTestMatch(t)
	ctx := context.Background()
	c, err := OpenWith(ctx, filepath.Join(t.TempDir(), "seg.duckdb"), OpenOptions{MemoryLimit: "256MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	lines := c.set.lines
	if lines == nil || lines.limit != 256_000_000 {
		t.Fatalf("the budget of a database opened with 256MB: %+v", lines)
	}
	mem, err := Open(ctx, "", "256MB")
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	// A message of n control characters makes a line of 6n+8 bytes.
	const big = 400_000
	q := func(spec, rows string, limit int) string {
		return fmt.Sprintf(`SELECT count(*) FILTER (WHERE %s(repeat(chr(1), n::BIGINT), '{"m":}', 5, -1, %d, '%s') = '1') FROM (VALUES %s) t(n)`, MaskFunction, limit, spec, rows)
	}
	line := hex.EncodeToString([]byte(ingest.RebuildLine("\x01", `{"m":}`, 5)))
	count := func(ctx context.Context, c *Connection, query string) (int, error) {
		var n int
		err := c.DB().QueryRowContext(ctx, query).Scan(&n)
		return n, err
	}
	used := func(what string, want int64) {
		t.Helper()
		if got := lines.used.Load(); got != want {
			t.Errorf("%s: %d bytes counted, want %d", what, got, want)
		}
	}
	rows := fmt.Sprintf("(1), (%d), (1)", big)

	if n, err := count(ctx, c, q("-1;"+line, rows, 0)); err != nil || n != 2 {
		t.Errorf("a line of %d bytes under the budget: %d, %v", 6*big+8, n, err)
	}
	used("after a statement", 0)

	// Other statements hold all but 2MB: the line's buffer does not fit.
	held := int(lines.limit) - 2<<20
	if !lines.take(held) {
		t.Fatal("the budget refuses what it has room for")
	}
	_, err = count(ctx, c, q("-1;"+line, rows, 0))
	if !errors.Is(errLineKind(err), ErrLineBuffers) || !strings.Contains(err.Error(), "Out of Memory Error") {
		t.Errorf("a buffer the budget has no room for: %v", err)
	}
	used("after a refused statement", int64(held))
	// A line of an ordinary size is not refused even then, nor is one
	// on an instance without a file, whose statements have a grant.
	if n, err := count(ctx, c, q("-1;"+line, fmt.Sprintf("(1), (%d), (%d), (1)", (lineFree-8)/6/3, (lineFree-8)/6), 0)); err != nil || n != 2 {
		t.Errorf("lines of up to %d bytes with the budget full: %d, %v", lineFree, n, err)
	}
	if n, err := count(ctx, mem, q("-1;"+line, rows, 0)); err != nil || n != 2 {
		t.Errorf("an instance without a file: %d, %v", n, err)
	}
	used("after ordinary lines", int64(held))
	lines.release(held)

	// A matcher that panics on a line whose buffer is counted: the
	// counted row comes first, and the count is read when the matcher
	// is called, before it panics.
	var inHand atomic.Int64
	holds := func(string, bool) { inHand.Store(max(inHand.Load(), lines.used.Load())) }
	testSeen.Store(&holds)
	_, err = count(ctx, c, q("-1;panic", fmt.Sprintf("(%d), (1)", big), 0))
	testSeen.Store(nil)
	if err == nil || !strings.Contains(err.Error(), "panics") {
		t.Errorf("a matcher that panics: %v", err)
	}
	if inHand.Load() < 6*big+8 {
		t.Errorf("the matcher panicked with %d bytes counted, want the line's %d", inHand.Load(), 6*big+8)
	}
	used("after a panic", 0)
	if _, err := count(ctx, c, q("-1;"+line, fmt.Sprintf("(%d), (%d)", big, 2*big), 6*big+8)); err == nil || !strings.Contains(err.Error(), "longer") {
		t.Errorf("a line longer than the statement reads: %v", err)
	}
	used("after an error", 0)

	// A statement that is cancelled with a counted buffer in hand: the
	// matcher says when the count is above zero and then waits for the
	// cancel, so the statement cannot finish first.
	cctx, cancel := context.WithCancel(ctx)
	counted := make(chan struct{})
	var once sync.Once
	waits := func(string, bool) {
		if lines.used.Load() > 0 {
			once.Do(func() { close(counted) })
			<-cctx.Done()
		}
	}
	testSeen.Store(&waits)
	done := make(chan error, 1)
	go func() {
		_, err := count(cctx, c, fmt.Sprintf(`SELECT count(*) FILTER (WHERE %s(repeat(chr(1), %d), '{"m":}', 5, -1, 0, '-1;%s') = '1') FROM range(5000)`, MaskFunction, big, line))
		done <- err
	}()
	select {
	case <-counted:
	case err := <-done:
		t.Fatalf("the statement ended with no buffer counted: %v", err)
	}
	cancel()
	err = <-done
	testSeen.Store(nil)
	if err == nil || !(errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "context canceled") || strings.Contains(err.Error(), "INTERRUPT")) {
		t.Errorf("a statement cancelled with a counted buffer: %v", err)
	}
	used("after a cancel", 0)

	// Many at once over a budget that holds one such buffer: each
	// is answered or refused, and nothing stays counted.
	lines.limit = 6*big + 8
	var wg sync.WaitGroup
	var ok, refused atomic.Int64
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 4 {
				n, err := count(ctx, c, q("-1;"+line, fmt.Sprintf("(1), (%d), (%d), (%d), (1)", big, big-1, big-2), 0))
				switch {
				case err == nil && n == 2:
					ok.Add(1)
				case err != nil && strings.Contains(err.Error(), ErrLineBuffers.Error()):
					refused.Add(1)
				default:
					t.Errorf("at once: %d, %v", n, err)
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("at once: %d answered, %d refused", ok.Load(), refused.Load())
	if ok.Load() == 0 {
		t.Error("at once: none answered, though a buffer that is alone fits")
	}
	used("after statements at once", 0)
}

// errLineKind is ErrLineBuffers when err's text holds it: an error of
// the function comes back through DuckDB as text.
func errLineKind(err error) error {
	if err != nil && strings.Contains(err.Error(), ErrLineBuffers.Error()) {
		return ErrLineBuffers
	}
	return err
}
