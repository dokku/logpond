package query

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A condition on raw of a version 2 segment compares the line as it was
// sent, which a split row stores as its message and the rest (#143).
// Every such condition of a clause is answered by one call of
// duckdb.MaskFunction a row (#394): the compiler gives each condition a
// column, named by what it compares, and the clause reads that column;
// the statement's source (maskSource) computes one text of '1's and
// '0's for all of them, once, and splits it into the columns. No
// statement reads such a source in more than one pass: facet_positions
// and fold_positions, whose clause form would, run the bitmap form or
// not at all (openForm, linesHeldOften). SQL never
// holds a line: DuckDB keeps every text a function returns for a vector
// of rows until the vector is done, outside memory_limit, and a line
// rebuilt in SQL was such a text for each condition.
//
// The function is given the stored values where DuckDB holds them and
// builds one line at a time. maskSource says what keeps DuckDB from
// copying a vector's texts on the way in, which it does for a vector
// that is a dictionary or a selection of another, and that none of it
// is DuckDB's promise: the memory tests of #394 fail when it stops
// being true, and a DuckDB upgrade has to pass them.

// maskText is the column that holds the function's result, and
// maskPrefix what the name of a condition's column starts with. No
// stored column may have either (judgeColumns).
const (
	maskText   = "__logpond_raw_mask"
	maskPrefix = "__logpond_raw_"
)

// ReservedColumn reports whether a stored column of this name would
// take the place of one a filter on raw computes. DuckDB ignores the
// case of ASCII letters in a name.
func ReservedColumn(name string) bool {
	return strings.HasPrefix(asciiLower(name), maskPrefix)
}

// maskCond is one condition on raw: its operator, whether it compares
// without case, and its value, or values for in.
type maskCond struct {
	Op     Op       `json:"op"`
	Fold   bool     `json:"fold,omitempty"`
	Values []string `json:"v"`
	// key is the condition's content, its JSON, and name the column's
	// (newMaskCond).
	key, name string
	// clash marks a condition whose name another with other content
	// has (addMask). A statement with one fails.
	clash bool
}

// errMaskClash is what a statement fails with in DuckDB when two of its
// conditions on raw have one column name, and opClash the operator the
// function is given for the second.
const (
	errMaskClash    = "two conditions on raw have one column name"
	opClash      Op = "clash"
)

// newMaskCond is the condition with its content and its name worked
// out once.
func newMaskCond(op Op, fold bool, values []string) maskCond {
	m := maskCond{Op: op, Fold: fold, Values: values}
	b, _ := json.Marshal(m)
	sum := sha256.Sum256(b)
	m.key, m.name = string(b), hex.EncodeToString(sum[:])
	return m
}

// id names the condition by what it compares, so that the same
// condition has the same column in every clause and two clauses join
// without renumbering: the SHA-256 of its JSON, whole.
func (m maskCond) id() string {
	if m.name == "" {
		m = newMaskCond(m.Op, m.Fold, m.Values)
	}
	return m.name
}

// addMask is conds with m, once. Two conditions are the same when
// their content is, which is compared here and not taken from the
// name: two that differed under one name would be answered by one
// column. It takes two texts with one SHA-256, which no request can
// make; if it happens the second is kept marked, and the statement
// fails in DuckDB (maskSource). It is no panic, since searches, exports
// and alerts compile on goroutines that recover from none.
func addMask(conds []maskCond, m maskCond) []maskCond {
	if m.name == "" {
		m = newMaskCond(m.Op, m.Fold, m.Values)
	}
	named := false
	for _, o := range conds {
		if o.id() != m.name {
			continue
		}
		if o.key == m.key || o.clash {
			return conds
		}
		named = true
	}
	m.clash = named
	return append(conds, m)
}

// maskRef adds the condition to the clause being compiled and returns
// its column, which is NULL for a row without a line.
func (c *compiler) maskRef(m maskCond) string {
	c.mask = addMask(c.mask, m)
	c.maskRefs++
	return quoteIdent(maskPrefix + m.id())
}

// joinMasks is the conditions of a and of b, each once.
func joinMasks(a, b []maskCond) []maskCond {
	if len(b) == 0 {
		return a
	}
	out := slices.Clone(a)
	for _, m := range b {
		out = addMask(out, m)
	}
	return out
}

// maskSpec is conds as the function's constant.
func maskSpec(conds []maskCond) string {
	if slices.ContainsFunc(conds, func(m maskCond) bool { return m.clash }) {
		conds = slices.Clone(conds)
		for i := range conds {
			if conds[i].clash {
				conds[i].Op = opClash
			}
		}
	}
	b, _ := json.Marshal(conds)
	return string(b)
}

// maskSource is src with a column for each condition on raw of where;
// src itself when where has none. l is the layout of the file or open
// segment src reads: the function is held to its longest line
// (Layout.lineLimit), is given no message when the conditions read none
// (maskReadsMessage), and no line_bytes unless Logpond wrote the rows
// (Layout.ownLengths).
//
// One call a row answers every condition: its result is a text with a
// character a condition, and each condition's column reads its own.
//
// The function is registered as volatile (duckdb.MaskFunction), which
// keeps the call where it is written, in a projection of its own: a
// column that a volatile function makes has one value a row, however
// often the clause reads it, so DuckDB may not write the call into the
// clause. It does that with a function that is not volatile, and the
// filter then holds a call for each condition, behind the clause's
// other conditions (TestRawMask394_OneCallARow). DuckDB documents of a
// volatile function that it runs for every row and that this limits
// optimisation, no more.
//
// What DuckDB 1.5 does besides is not a promise of its own. Conditions
// it can hand to the scan run below the function, which then sees only
// their rows: the time range, the positions, comparisons and contains
// on a stored column. A condition that can fail, as one on an attribute
// can, runs above it. The arguments go through coalesce, which hands
// the texts on where the scan put them; given a bare column that is a
// dictionary or a selection of a vector, DuckDB copies every text of
// the vector for the call, outside memory_limit. It removes a coalesce
// it can prove unneeded unless statistics_propagation is off, as it is
// for sealed reads (SealedDisabledOptimizers). The memory tests of #394
// (TestRawLeaf394_MemoryOfRawFilters) fail when the texts are copied,
// on one thread and on two.
func maskSource(src string, where Compiled, l Layout) string {
	if len(where.mask) == 0 {
		return src
	}
	message, lineBytes, limit := "coalesce(message, '')", "coalesce("+lineBytesSQL+", -1)", l.lineLimit()
	at := "coalesce(CAST(" + atSQL + " AS BIGINT), -1)"
	if !maskReadsMessage(where.mask, l) {
		message = "''"
	}
	if l.wholeClaimed() {
		// Nothing but the footer says that no row is split: a row that
		// is fails the statement, where its rest alone would be taken
		// for its line.
		at = "CASE WHEN " + wholeAtSQL + " THEN -1 ELSE " + duckdb.WholeOnlyAtSQL + " END"
	}
	if !l.ownLengths() {
		// A file from elsewhere: a length that is not the line's would
		// drop rows that eq and in should find.
		lineBytes = "-1"
	}
	var sb strings.Builder
	sb.WriteString("(SELECT * EXCLUDE (" + maskText + ")")
	for i, m := range where.mask {
		if m.clash {
			// It has no column, and the function refuses it when
			// DuckDB binds the statement (prepareLineMatch).
			continue
		}
		fmt.Fprintf(&sb, ", CASE WHEN rest IS NULL THEN NULL ELSE substr(%s, %d, 1) = '1' END AS %s", maskText, i+1, quoteIdent(maskPrefix+m.id()))
	}
	fmt.Fprintf(&sb, " FROM (SELECT *, %s(%s, coalesce(rest, ''), %s, %s, %d, '%s') AS %s FROM %s))",
		duckdb.MaskFunction, message, at, lineBytes, limit, escapeSingleQuotes(maskSpec(where.mask)), maskText, src)
	return sb.String()
}

func init() { duckdb.LineMatch = prepareLineMatch }

// lineMatcher is duckdb.LineMatcher over a statement's conditions.
type lineMatcher struct {
	conds []maskCond
	reach int
	// lens is the lengths a line that meets any condition can have, as
	// ranges, nil when one can have any.
	lens [][2]int64
	// contains is set when every condition is a contains.
	contains bool
}

// MatchParts answers a split row from the two parts of its rest when
// each condition's value is in one of them: the parts are in the line
// as they are, so what one of them holds the line holds. A value that
// neither holds may be in the message or across an edge, which only
// the line shows.
func (m *lineMatcher) MatchParts(before, after string, out []byte) bool {
	if !m.contains {
		return false
	}
	for i, c := range m.conds {
		found := false
		for _, v := range c.Values {
			if c.Fold {
				found = containsFold(before, v) || containsFold(after, v)
			} else {
				found = strings.Contains(before, v) || strings.Contains(after, v)
			}
			if found {
				break
			}
		}
		if !found {
			return false
		}
		out[i] = '1'
	}
	return true
}

func prepareLineMatch(spec string) (duckdb.LineMatcher, error) {
	var conds []maskCond
	if err := json.Unmarshal([]byte(spec), &conds); err != nil {
		return nil, fmt.Errorf("conditions on raw: %w", err)
	}
	if slices.ContainsFunc(conds, func(c maskCond) bool { return c.Op == opClash }) {
		return nil, errors.New(errMaskClash)
	}
	m := &lineMatcher{conds: conds, reach: maskReach(conds)}
	m.contains = !slices.ContainsFunc(conds, func(c maskCond) bool { return c.Op != OpContains })
	for _, c := range conds {
		switch c.Op {
		case OpEq, OpIn:
			for _, v := range c.Values {
				n := int64(len(v))
				if c.Fold {
					// Lowering maps a character to a character, of one
					// to four bytes each.
					m.lens = append(m.lens, [2]int64{n / utf8.UTFMax, n * utf8.UTFMax})
				} else {
					m.lens = append(m.lens, [2]int64{n, n})
				}
			}
		case OpContains, OpStartsWith, OpGt, OpGte, OpLt, OpLte:
			m.lens = nil
			return m, nil
		default:
			return nil, fmt.Errorf("conditions on raw: op %q", c.Op)
		}
	}
	return m, nil
}

// maskReach is how many bytes from a line's start decide every
// condition of conds, -1 when one reads the whole line.
//
// A range compares byte by byte, so one byte past its value decides
// it. starts_with without case compares character by character
// (hasPrefixFold): a character of the line that lowers to an ASCII one
// is that character, its capital, or one of U+0130 (two bytes, to i)
// and U+212A (three bytes, to k), so an ASCII value is decided within
// its length and one or two bytes more for each i and k; any other
// value within four bytes a character.
func maskReach(conds []maskCond) int {
	reach := 0
	for _, c := range conds {
		for _, v := range c.Values {
			n := len(v)
			switch c.Op {
			case OpGt, OpGte, OpLt, OpLte:
				n++
			case OpStartsWith:
				if c.Fold && isASCII(v) {
					low := strings.ToLower(v)
					n += strings.Count(low, "i") + 2*strings.Count(low, "k")
				} else if c.Fold {
					n = utf8.UTFMax * utf8.RuneCountInString(v)
				}
			default:
				return -1
			}
			reach = max(reach, n)
		}
	}
	return reach
}

func (m *lineMatcher) Conds() int  { return len(m.conds) }
func (m *lineMatcher) Prefix() int { return m.reach }

func (m *lineMatcher) Skip(n int64) bool {
	if m.lens == nil {
		return false
	}
	for _, l := range m.lens {
		if n >= l[0] && n <= l[1] {
			return false
		}
	}
	return true
}

func (m *lineMatcher) Match(line string, _ bool, out []byte) {
	for i, c := range m.conds {
		found := false
		for _, v := range c.Values {
			switch {
			case c.Op == OpContains && c.Fold:
				found = containsFold(line, v)
			case c.Op == OpContains:
				found = strings.Contains(line, v)
			case c.Op == OpStartsWith && c.Fold:
				found = hasPrefixFold(line, v)
			case c.Op == OpStartsWith:
				found = strings.HasPrefix(line, v)
			case c.Fold:
				found = equalFold(line, v)
			case c.Op == OpEq || c.Op == OpIn:
				found = line == v
			default:
				found = compareStrings(c.Op, line, v)
			}
			if found {
				break
			}
		}
		out[i] = '0'
		if found {
			out[i] = '1'
		}
	}
}

// Masked is src with a column for each condition on raw of where, for a
// statement over a file or an open segment with the given layout; src
// itself when where has none. The statement's FROM reads it, and its
// WHERE is where.
func (l Layout) Masked(src string, where Compiled) string {
	return maskSource(src, where, l)
}

// maskReadsMessage reports whether a statement with the conditions
// conds on raw reads the message column of a file or open segment with
// layout l. It does not when the file holds whole lines only, whose
// line is rest, or when every condition is decided by the bytes of rest
// before any message starts; both are known only from the footer of a
// file Logpond sealed (Layout.splitFrom). The statement's source and
// its memory need both go by this, so they cannot differ.
func maskReadsMessage(conds []maskCond, l Layout) bool {
	if l.wholeClaimed() {
		return false
	}
	from, ok := l.splitFrom()
	if !ok || from <= 0 {
		return true
	}
	if from == math.MaxInt32 {
		return false
	}
	p := maskReach(conds)
	return p < 0 || int64(p) > from
}

// filtered is src with where applied, as the text after FROM, and the
// statement's arguments up to there: src alone for an empty clause.
func (l Layout) filtered(src string, where Compiled) (string, []any) {
	if where.SQL == "" {
		return src, nil
	}
	return l.Masked(src, where) + " WHERE " + where.SQL, where.Args
}

// rowsBetween is where for the rows at positions lo to hi of a file.
func rowsBetween(lo, hi int64, where Compiled) Compiled {
	return CombineAnd(Compiled{SQL: "file_row_number BETWEEN ? AND ?", Args: []any{lo, hi}}, where)
}
