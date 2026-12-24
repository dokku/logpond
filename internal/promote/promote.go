// Package promote defines attribute promotion: chosen `attributes.*`
// fields that sealing also stores as typed top-level Parquet columns
// (PRD §7.2, §7.11.1 `promoted_attributes`).
//
// A promoted field has one definition of its value, the typed
// expression ValueSQL builds over the attributes JSON. Sealing writes
// that expression into a column named after the field, and the query
// compiler reads the column on segments that have it and evaluates the
// same expression on segments that don't (active segments, segments
// sealed before the field was promoted), so both give the same rows.
// Coerce mirrors the expression in Go for the live-tail matcher.
package promote

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/dokku/logpond/internal/fieldpath"
)

// AttributePrefix is the field prefix every promoted field carries; it
// matches query.AttributePrefix.
const AttributePrefix = "attributes."

// MaxFields caps how many fields one configuration may promote, which
// bounds the extra JSON extraction work each seal does.
const MaxFields = 32

// Type is the declared type of a promoted field.
type Type string

const (
	TypeString Type = "string"
	TypeNumber Type = "number"
	TypeBool   Type = "bool"
)

// Valid reports whether t is one of the supported types.
func (t Type) Valid() bool {
	switch t {
	case TypeString, TypeNumber, TypeBool:
		return true
	}
	return false
}

// SQLType is the DuckDB column type sealing writes for t.
func (t Type) SQLType() string {
	switch t {
	case TypeNumber:
		return "DOUBLE"
	case TypeBool:
		return "BOOLEAN"
	}
	return "VARCHAR"
}

// Field is one promoted attribute. Name is the full field path,
// for example "attributes.http.status_code", which is also the column
// name in sealed segments.
type Field struct {
	Name string
	Type Type
}

// Path returns the attribute path without the "attributes." prefix.
func (f Field) Path() string { return strings.TrimPrefix(f.Name, AttributePrefix) }

// ValidateName checks that name is an attributes path a promoted column
// can be built from: the "attributes." prefix, then a path in
// internal/fieldpath's syntax that the query engine can read
// (fieldpath.ParseQuery), so a key holding dots is written quoted:
// attributes.label."com.dokku.process-type" (#224).
func ValidateName(name string) error {
	_, err := CanonicalName(name)
	return err
}

// CanonicalName validates name like ValidateName and returns it in the
// canonical form promoted fields are stored and looked up by, so
// attributes."http".status and attributes.http.status are one field.
func CanonicalName(name string) (string, error) {
	if !strings.HasPrefix(name, AttributePrefix) {
		return "", fmt.Errorf("must start with %q", AttributePrefix)
	}
	path := name[len(AttributePrefix):]
	if path == "" {
		return "", fmt.Errorf("attribute path is empty")
	}
	canon, err := fieldpath.Canonical(path)
	if err != nil {
		var fe *fieldpath.Error
		if errors.As(err, &fe) {
			return "", errors.New(fe.Msg)
		}
		return "", err
	}
	return AttributePrefix + canon, nil
}

// textSQL is the attribute's text form, the expression unpromoted
// attribute filters compare against. The path goes to DuckDB as a JSON
// path in a SQL string literal; a name that doesn't parse (names are
// validated before they get here) reads as NULL rather than as broken
// SQL.
func textSQL(f Field) string {
	p, err := fieldpath.ParseQuery(f.Path())
	if err != nil {
		return "CAST(NULL AS VARCHAR)"
	}
	jp, err := p.JSONPath()
	if err != nil {
		return "CAST(NULL AS VARCHAR)"
	}
	return fmt.Sprintf("json_extract_string(attributes, '%s')", strings.ReplaceAll(jp, "'", "''"))
}

// numberPattern is the text a number field accepts: an optionally
// signed decimal with an optional exponent, surrounded by optional
// whitespace. JSON numbers and numeric strings ("42", " 1.5e3 ") match;
// "inf", "nan", hex and digit separators do not. DuckDB's regexp
// functions and Go's regexp package are both RE2, so the SQL and Go
// sides accept the same strings.
const numberPattern = `^\s*([-+]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][-+]?[0-9]+)?)\s*$`

var numberRE = regexp.MustCompile(numberPattern)

// ValueSQL is the typed value of f computed from the attributes JSON
// column: the text form for strings, the parsed number for numbers
// (NULL when the text is not a number), and true/false for the strings
// "true"/"false" in any case for bools (NULL otherwise). A missing key
// or a JSON null gives NULL for every type.
func ValueSQL(f Field) string {
	text := textSQL(f)
	switch f.Type {
	case TypeNumber:
		return fmt.Sprintf("TRY_CAST(regexp_extract(%s, '%s', 1) AS DOUBLE)", text, numberPattern)
	case TypeBool:
		return fmt.Sprintf("(CASE lower(%s) WHEN 'true' THEN true WHEN 'false' THEN false END)", text)
	}
	return text
}

// FormatSQL renders a typed value expression as the text facets and
// value suggestions show: whole numbers without a fraction ("200", not
// "200.0"), other numbers as DuckDB prints a DOUBLE, bools as
// "true"/"false", strings unchanged.
func FormatSQL(expr string, t Type) string {
	switch t {
	case TypeNumber:
		return fmt.Sprintf("(CASE WHEN %[1]s = trunc(%[1]s) AND abs(%[1]s) < 9007199254740992 THEN CAST(CAST(%[1]s AS BIGINT) AS VARCHAR) ELSE CAST(%[1]s AS VARCHAR) END)", expr)
	case TypeBool:
		return "CAST(" + expr + " AS VARCHAR)"
	}
	return expr
}

// CoerceText converts an attribute's text form to f's typed value the
// way ValueSQL does. ok is false where ValueSQL gives NULL.
func CoerceText(s string, t Type) (any, bool) {
	switch t {
	case TypeNumber:
		m := numberRE.FindStringSubmatch(s)
		if m == nil {
			return nil, false
		}
		n, err := strconv.ParseFloat(m[1], 64)
		if err != nil && !isRangeErr(err) {
			return nil, false
		}
		return n, true
	case TypeBool:
		switch strings.ToLower(s) {
		case "true":
			return true, true
		case "false":
			return false, true
		}
		return nil, false
	}
	return s, true
}

func isRangeErr(err error) bool {
	ne, ok := err.(*strconv.NumError)
	return ok && ne.Err == strconv.ErrRange
}

// CoerceValue converts a filter value (string, bool, int64, float64,
// as query.scalarValue returns them) to t's typed value, applying the
// lenient coercion of PRD §7.3.4: numeric strings become numbers and
// "true"/"false" become bools. ok is false when the value cannot be
// coerced; such a value matches no row. String fields take values as
// they are (they compare as text).
func CoerceValue(v any, t Type) (any, bool) {
	switch t {
	case TypeNumber:
		switch x := v.(type) {
		case int64:
			return float64(x), true
		case int:
			return float64(x), true
		case float64:
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return nil, false
			}
			return x, true
		case string:
			return CoerceText(x, TypeNumber)
		}
		return nil, false
	case TypeBool:
		switch x := v.(type) {
		case bool:
			return x, true
		case string:
			return CoerceText(x, TypeBool)
		}
		return nil, false
	}
	return v, true
}

// Snapshot is an immutable view of the promoted fields, keyed by name.
// The zero value promotes nothing.
type Snapshot struct {
	fields map[string]Field
}

// NewSnapshot builds a Snapshot from fields. Later duplicates win.
func NewSnapshot(fields []Field) Snapshot {
	if len(fields) == 0 {
		return Snapshot{}
	}
	m := make(map[string]Field, len(fields))
	for _, f := range fields {
		m[f.Name] = f
	}
	return Snapshot{fields: m}
}

// Lookup returns the promoted field with the given full name.
func (s Snapshot) Lookup(name string) (Field, bool) {
	f, ok := s.fields[name]
	return f, ok
}

// Len reports how many fields are promoted.
func (s Snapshot) Len() int { return len(s.fields) }

// Fields returns the promoted fields sorted by name.
func (s Snapshot) Fields() []Field {
	out := make([]Field, 0, len(s.fields))
	for _, f := range s.fields {
		out = append(out, f)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Set holds the current Snapshot and is safe for concurrent use. Config
// reloads Store a new list; readers take a Snapshot per operation so one
// query or one seal sees a single consistent list. A nil *Set promotes
// nothing.
type Set struct {
	v atomic.Pointer[Snapshot]
}

// NewSet returns a Set holding fields.
func NewSet(fields []Field) *Set {
	s := &Set{}
	s.Store(fields)
	return s
}

// Store replaces the promoted fields.
func (s *Set) Store(fields []Field) {
	snap := NewSnapshot(fields)
	s.v.Store(&snap)
}

// Snapshot returns the current promoted fields.
func (s *Set) Snapshot() Snapshot {
	if s == nil {
		return Snapshot{}
	}
	p := s.v.Load()
	if p == nil {
		return Snapshot{}
	}
	return *p
}
