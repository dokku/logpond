package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
	"unsafe"

	duckdbdriver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/ingest"
)

// MaskFunction is the SQL function that answers every condition on raw
// of a statement for a row in one call (#394):
//
//	MaskFunction(message, rest, message_at, line_bytes, limit, conditions)
//
// is one character a condition, '1' where the row's line meets it. The
// line is rest with message's canonical encoding put back at
// message_at, as ingest.RebuildLine gives it; a negative offset is a
// whole-line row, whose line is rest. conditions is a constant that
// LineMatch prepares once when the statement is bound. The caller gives
// a message and a rest that are not NULL, an offset and a line_bytes
// that are -1 for none, and limit, the longest line a split row may
// have, 0 for any: a longer one is an error, so that the one buffer a
// thread builds lines in is never larger than what the statement was
// sized for. The values are read where DuckDB holds them; only a split
// row's line is built, and only as much of it as the conditions read.
// Every instance this package opens has the function.
const MaskFunction = "logpond_raw_mask"

// LineMatcher is the prepared conditions of one statement.
type LineMatcher interface {
	// Conds is the number of conditions.
	Conds() int
	// Prefix is how many bytes from the line's start decide every
	// condition, -1 for the whole line.
	Prefix() int
	// Skip reports whether a line of n bytes meets no condition, by
	// its length alone.
	Skip(n int64) bool
	// Match writes '1' or '0' a condition to out for line, which is
	// the whole line when whole is set and its first bytes otherwise.
	Match(line string, whole bool, out []byte)
}

// PartsMatcher is a LineMatcher that can answer for some split rows
// without their line: before and after are the two parts of the rest
// that the message's encoding goes between, both in the line as they
// are. MatchParts reports whether they decide every condition, and
// then has written out as Match does.
type PartsMatcher interface {
	MatchParts(before, after string, out []byte) bool
}

// partsGiveUp is how many split rows in a row the parts may fail to
// answer before the rest of a vector's rows are not tried: a value that
// is in no row's rest would have every row searched twice.
const partsGiveUp = 32

// LineMatch prepares a statement's conditions; internal/query sets it.
var LineMatch func(conditions string) (LineMatcher, error)

// ErrLineTooLong is a split row whose line is longer than the statement
// was sized for: its file's line_bytes statistics are false.
var ErrLineTooLong = errors.New("a line is longer than its file says")

type maskKey struct{}

// ErrRowSplit is a split row in a file that a statement reads as whole
// lines only, because its footer says that no row's message_at is 0 or
// more: the statement was given WholeOnlyAt for the row's offset. The footer of a
// file from elsewhere can say so of rows that are split, and the row's
// line would then be its rest alone. No file that Logpond wrote has one.
var ErrRowSplit = errors.New("a row is split where its file says none is")

// WholeOnlyAt is the offset a statement hands the function for a row
// whose message_at is 0 or more where the file's footer says none is.
const WholeOnlyAt = math.MinInt64

// WholeOnlyAtSQL is WholeOnlyAt as SQL.
const WholeOnlyAtSQL = "(-9223372036854775807 - 1)"

// ErrLineMemory is a split row whose line is longer than the instance
// builds (maskFunction.limit). Its text makes it an out of memory error
// to the readers of DuckDB's errors.
var ErrLineMemory = errors.New("Out of Memory Error: a line is longer than this reader builds")

// ErrLineBuffers is a statement on an open segment whose line buffer
// its database has no room for, beside those other statements hold
// (lineBudget). Its text starts as DuckDB's own out of memory error
// does, so that it is reported as one, with the setting to raise.
var ErrLineBuffers = errors.New("Out of Memory Error: the lines of raw filters running on this segment need more memory than it has")

// maskFunction is the function as an instance has it. limit, above 0,
// is the longest line the instance builds for a statement that names no
// limit of its own, which a statement on a segment's two files does
// not: the reader of a sealing segment, whose statements run under a
// grant, builds no line longer than one thread's share of it.
type maskFunction struct {
	limit int64
	// lines, when set, bounds the large line buffers the instance's
	// statements hold at a time.
	lines *lineBudget
}

// lineFree is the size up to which a line buffer is not counted: no
// ordinary event's line is longer, so ordinary searches never meet the
// budget.
const lineFree = 1 << 20

// lineBudget bounds the line buffers over lineFree that the statements
// of one database hold while they run (#394). A statement on an open
// segment has no grant, the buffers are outside DuckDB's memory_limit,
// and each thread of each statement has one, so without a bound enough
// searches at once over very long lines could take the process's
// memory. A buffer that does not fit fails its statement with
// ErrLineBuffers; nothing waits. A counted buffer is let go when its
// vector of rows is done, so what is counted is what is in use.
type lineBudget struct {
	limit int64
	used  atomic.Int64
}

// take counts a buffer of n bytes, or reports that it does not fit.
func (b *lineBudget) take(n int) bool {
	if b == nil || n <= lineFree {
		return true
	}
	if b.used.Add(int64(n)) > b.limit {
		b.used.Add(-int64(n))
		return false
	}
	return true
}

// release takes a buffer of n bytes off the count.
func (b *lineBudget) release(n int) {
	if b != nil && n > lineFree {
		b.used.Add(-int64(n))
	}
}

func (maskFunction) Config() duckdbdriver.ScalarFuncConfig {
	text, _ := duckdbdriver.NewTypeInfo(duckdbdriver.TYPE_VARCHAR)
	number, _ := duckdbdriver.NewTypeInfo(duckdbdriver.TYPE_BIGINT)
	return duckdbdriver.ScalarFuncConfig{
		InputTypeInfos:      []duckdbdriver.TypeInfo{text, text, number, number, number, text},
		ResultTypeInfo:      text,
		SpecialNullHandling: true,
		// Volatile, so that DuckDB leaves the call in the projection it
		// is written in and runs it once a row (query's maskSource). The
		// function gives the same result for the same arguments.
		Volatile: true,
	}
}

// maskBound is what a statement's call of the function keeps: its
// conditions, and the buffers lines are built in, one for each thread
// that is in the function at a time. A thread takes a buffer for a
// vector of rows and gives it back, so the statement holds as many
// buffers as it has threads, each no longer than its longest line, and
// they go when the statement does.
type maskBound struct {
	LineMatcher
	mu   sync.Mutex
	bufs []*[]byte
}

func (b *maskBound) take() *[]byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n := len(b.bufs); n > 0 {
		buf := b.bufs[n-1]
		b.bufs = b.bufs[:n-1]
		return buf
	}
	return new([]byte)
}

func (b *maskBound) give(buf *[]byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bufs = append(b.bufs, buf)
}

// guard turns a panic into an error: one on a thread of DuckDB's would
// end the process.
func guard(err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("%s: %v", MaskFunction, r)
	}
}

func (f maskFunction) Executor() duckdbdriver.ScalarFuncExecutor {
	return duckdbdriver.ScalarFuncExecutor{
		ScalarBinder: func(parent context.Context, args []duckdbdriver.ScalarUDFArg) (ctx context.Context, err error) {
			defer guard(&err)
			if len(args) != 6 || !args[5].Foldable {
				return nil, fmt.Errorf("%s: the conditions must be a constant", MaskFunction)
			}
			spec, ok := args[5].Value.(string)
			if !ok || LineMatch == nil {
				return nil, fmt.Errorf("%s: no conditions", MaskFunction)
			}
			m, err := LineMatch(spec)
			if err != nil {
				return nil, err
			}
			if parent == nil {
				parent = context.Background()
			}
			return context.WithValue(parent, maskKey{}, &maskBound{LineMatcher: m}), nil
		},
		ChunkContextExecutor: func(ctx context.Context, chunk *duckdbdriver.ChunkIteratorState) (err error) {
			defer guard(&err)
			m, _ := ctx.Value(maskKey{}).(*maskBound)
			if m == nil {
				return fmt.Errorf("%s: not bound", MaskFunction)
			}
			in := chunk.GetInputChunk()
			var views [2]duckdbdriver.VectorView[string]
			for i := range views {
				v, err := in.GetVector(i)
				if err != nil {
					return err
				}
				if views[i], err = duckdbdriver.GetVectorView[string](v); err != nil {
					return err
				}
			}
			out, err := duckdbdriver.GetVectorWriter[string](chunk.GetResultVector())
			if err != nil {
				return err
			}
			number := func(col, row int) (int64, error) {
				v, err := in.GetValue(col, row)
				if err != nil {
					return 0, err
				}
				n, ok := v.(int64)
				if !ok {
					return -1, nil
				}
				return n, nil
			}
			buf := m.take()
			// On every way out, a panic included: a counted buffer goes
			// off the count and is let go, a small one back to the
			// statement.
			defer func() {
				if f.lines != nil && cap(*buf) > lineFree {
					f.lines.release(cap(*buf))
					*buf = nil
				}
				m.give(buf)
			}()
			prefix := m.Prefix()
			parts, _ := m.LineMatcher.(PartsMatcher)
			res := make([]byte, m.Conds())
			none := strings.Repeat("0", m.Conds())
			missed := 0
			for row := 0; row < in.GetSize(); row++ {
				if err := ctx.Err(); err != nil {
					return err
				}
				rest, _, err := views[1].GetValueBorrowed(row)
				if err != nil {
					return err
				}
				at, err := number(2, row)
				if err != nil {
					return err
				}
				if at == WholeOnlyAt {
					return ErrRowSplit
				}
				line, whole := rest, true
				if at >= 0 {
					// A split row.
					size, err := number(3, row)
					if err != nil {
						return err
					}
					if size >= 0 && m.Skip(size) {
						if err := out.Set(row, none); err != nil {
							return err
						}
						continue
					}
					limit, err := number(4, row)
					if err != nil {
						return err
					}
					message, _, err := views[0].GetValueBorrowed(row)
					if err != nil {
						return err
					}
					at = min(at, int64(len(rest)))
					if parts != nil && prefix < 0 && missed < partsGiveUp {
						if parts.MatchParts(rest[:at], rest[at:], res) {
							missed = 0
							if err := out.Set(row, string(res)); err != nil {
								return err
							}
							continue
						}
						missed++
					}
					if prefix >= 0 && int64(prefix) <= at {
						// The conditions read no further than the
						// bytes of rest before the message.
						line, whole = rest[:prefix], false
					} else if limit <= 0 && f.limit > 0 {
						if line, whole, err = buildLine(buf, message, rest, int(at), prefix, f.limit, f.lines); errors.Is(err, ErrLineTooLong) {
							return fmt.Errorf("%w (at most %d bytes)", ErrLineMemory, f.limit)
						} else if err != nil {
							return err
						}
					} else if line, whole, err = buildLine(buf, message, rest, int(at), prefix, limit, f.lines); err != nil {
						return err
					}
				} else if size := int64(len(rest)); m.Skip(size) {
					if err := out.Set(row, none); err != nil {
						return err
					}
					continue
				}
				if prefix >= 0 && len(line) > prefix {
					line, whole = line[:prefix], false
				}
				m.Match(line, whole, res)
				if err := out.Set(row, string(res)); err != nil {
					return err
				}
			}
			return nil
		},
	}
}

// buildLine puts a split row's line in buf: all of it, or with prefix
// at 0 or more at least its first prefix bytes, and whether that is the
// whole line. For a prefix it encodes no more of the message than the
// prefix needs. What is built is sized first, so a buffer is never
// grown while it holds a line, and is never larger than limit: a line
// longer than limit, or a prefix that shows one, is ErrLineTooLong. The
// bytes are compared as they are: an offset inside a character, which
// only an imported file can have, leaves some that are no text. A
// buffer that budget has no room for is ErrLineBuffers.
func buildLine(buf *[]byte, message, rest string, at, prefix int, limit int64, budget *lineBudget) (string, bool, error) {
	if prefix >= 0 {
		if at >= prefix {
			// The bytes of rest before the message are enough.
			return rest[:prefix], false, nil
		}
		// The message's first bytes that give the line prefix bytes:
		// want bytes of its encoding, which starts with a quote and,
		// cut, is used without the quote that closes it.
		want := prefix - at + 1
		n := runeStart(message, min(len(message), want+utf8.UTFMax))
		enc := ingest.CanonicalStringLen(message[:n])
		if enc > want+2*utf8.UTFMax {
			// A byte can be six in the encoding: no more of the message
			// than the prefix needs, so that the buffer is the prefix's
			// size and not six times it.
			lo, hi := 0, n
			for lo < hi {
				mid := (lo + hi) / 2
				if ingest.CanonicalStringLen(message[:runeStart(message, mid)]) >= want {
					hi = mid
				} else {
					lo = mid + 1
				}
			}
			n = runeStart(message, lo)
			enc = ingest.CanonicalStringLen(message[:n])
		}
		cut := n < len(message)
		tail := 0
		if !cut {
			tail = min(len(rest)-at, max(prefix-at-enc, 0))
		}
		// The line has at least the bytes built: a cut message's
		// closing quote stands for the next byte of the message. So
		// what is longer than limit is of a line that is too.
		need := at + enc + tail
		if limit > 0 && int64(need) > limit {
			return "", false, fmt.Errorf("%w (%d bytes or more, at most %d)", ErrLineTooLong, need, limit)
		}
		line, ok := grow(buf, need, limit, budget)
		if !ok {
			return "", false, budget.full()
		}
		line = append(line, rest[:at]...)
		line = ingest.AppendCanonicalString(line, message[:n])
		if cut {
			// Without the quote that would close the cut message.
			line = line[:len(line)-1]
		}
		line = append(line, rest[at:at+tail]...)
		*buf = line
		return unsafe.String(unsafe.SliceData(line), len(line)), !cut && at+tail == len(rest), nil
	}
	need := len(rest) + ingest.CanonicalStringLen(message)
	if limit > 0 && int64(need) > limit {
		return "", false, fmt.Errorf("%w (%d bytes, at most %d)", ErrLineTooLong, need, limit)
	}
	line, ok := grow(buf, need, limit, budget)
	if !ok {
		return "", false, budget.full()
	}
	line = append(line, rest[:at]...)
	line = ingest.AppendCanonicalString(line, message)
	line = append(line, rest[at:]...)
	*buf = line
	return unsafe.String(unsafe.SliceData(line), len(line)), true, nil
}

// runeStart is the largest n of at most i at which a character of s
// starts, or its end.
func runeStart(s string, i int) int {
	for i < len(s) && i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return i
}

// grow is buf emptied, with room for need bytes, and false when budget
// has no room for a buffer that large. A buffer too small is
// let go, not copied, before the next is made: of twice its size or of
// need, whichever is more, and of no more than limit when there is one,
// so that a statement's buffer is never larger than its longest line.
func grow(buf *[]byte, need int, limit int64, budget *lineBudget) ([]byte, bool) {
	if cap(*buf) >= need {
		return (*buf)[:0], true
	}
	size := max(need, 2*cap(*buf))
	if limit > 0 && int64(size) > limit {
		size = max(need, int(limit))
	}
	if size > lineFree && budget != nil {
		// Counted buffers are not doubled: the count is what lines need.
		size = need
	}
	budget.release(cap(*buf))
	*buf = nil
	if !budget.take(size) {
		return nil, false
	}
	return make([]byte, 0, size), true
}

// full is the error of a buffer the budget has no room for.
func (b *lineBudget) full() error {
	return fmt.Errorf("%w (%d bytes)", ErrLineBuffers, b.limit)
}

// registerFunctions gives the instance behind db this package's SQL
// functions. A function belongs to the instance, so every connection
// of db has it. lineLimit is maskFunction.limit, 0 for none, and lines
// what bounds the instance's large line buffers, nil for no bound.
func registerFunctions(ctx context.Context, db *sql.DB, lineLimit int64, lines *lineBudget) error {
	// The driver registers a function only through a connection of its
	// own type, and the pool's connections are the connector's (#443).
	// The instance is the same whichever pool a connection is in, so the
	// function is registered through a pool of the driver's connector,
	// which holds the one connection and, being no io.Closer, leaves the
	// instance open when it is closed. Nothing else has the instance yet.
	if d, ok := db.Driver().(poolDriver); ok {
		db = sql.OpenDB(struct{ driver.Connector }{d.c.Connector})
		defer func() { _ = db.Close() }()
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if err := duckdbdriver.RegisterScalarUDF(conn, MaskFunction, &maskFunction{limit: lineLimit, lines: lines}); err != nil {
		return fmt.Errorf("registering %s: %w", MaskFunction, err)
	}
	return nil
}

// Functions registers this package's SQL functions on an instance opened
// with LazyFunctions, once; on any other it does nothing. Call it before
// a statement that uses MaskFunction.
func (c *Connection) Functions(ctx context.Context) error {
	if c.path != "" || !c.set.lazyFunctions {
		return nil
	}
	c.set.functionsMu.Lock()
	defer c.set.functionsMu.Unlock()
	if c.set.functions {
		return nil
	}
	if err := registerFunctions(ctx, c.DB(), 0, nil); err != nil {
		return err
	}
	c.set.functions = true
	return nil
}
