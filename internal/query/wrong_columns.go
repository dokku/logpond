package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	driver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Files that searches cannot read, or read only in part (#411).
// readFooter judges a file by the columns DuckDB reports for it, for an
// import and for a search. An import refuses every column of a type that
// searches do not read as it is. A segment that an older version imported
// from such a file is read through a cast, and skipped when there is none:
// like an open segment that cannot be read, and listed with it in
// Unavailable, with what is wrong in WrongColumns.
//
// What is accepted was found by importing files from DuckDB, pyarrow,
// pandas, fastparquet and polars and running every kind of search on them
// (docs/internals/notes/411-import-races.md).

// WrongColumnsError is a segment skipped for what is wrong with its
// file.
type WrongColumnsError struct {
	Segment string
	Wrong   string
}

func (e *WrongColumnsError) Error() string {
	return fmt.Sprintf("segment %s cannot be searched: %s", e.Segment, e.Wrong)
}

// FileError is an import refused for what is wrong with its Parquet.
type FileError struct{ Wrong string }

func (e *FileError) Error() string { return "the Parquet cannot be searched: " + e.Wrong }

// damagedFooter is what is wrong with a file whose footer cannot be read.
const damagedFooter = "its footer is damaged"

// importCheckTime is how long an import's check may take, waiting for
// another's included. The guard bounds what a footer can ask of DuckDB,
// so only a busy host gets near it.
var importCheckTime = 30 * time.Second

// importChecks lets one import read a footer at a time, so that several
// do not add up their memory.
var importChecks = make(chan struct{}, 1)

// CheckImport reads the footer of the staged Parquet at path as a search
// would, on a DuckDB instance of its own that is as small as the footer
// reader's, and refuses the file when a search could not use it or its
// columns are not of m's schema version. An error that says nothing
// against the file matches segments.ErrImportRetry, or is ctx's.
func CheckImport(ctx context.Context, m segments.Manifest, path string) error {
	cctx, cancel := context.WithTimeout(ctx, importCheckTime)
	defer cancel()
	retry := func(err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &CheckError{err}
	}
	turn := sync.OnceFunc(func() { <-importChecks })
	select {
	case importChecks <- struct{}{}:
		defer turn()
	case <-cctx.Done():
		return retry(cctx.Err())
	}
	n, err := duckdb.ParquetFooterBytes(path)
	if err == nil {
		err = segments.GuardParquetFooter(path, segments.ImportFooterBudget)
	}
	if wrong := guardProblem(err); wrong != "" {
		return &FileError{wrong}
	}
	if err != nil {
		return retry(err)
	}
	limit := footerReaderLimit
	if n+4<<20 > limit {
		limit = n + 16<<20
	}
	db, err := duckdb.Open(cctx, "", duckdbBytes(limit))
	if err != nil {
		return retry(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.DB().ExecContext(cctx, "SET threads = 1"); err != nil {
		return retry(err)
	}
	f, err := readFooter(cctx, db.DB(), path)
	switch {
	case footerDamaged(cctx, err):
		return &FileError{damagedFooter}
	case isErrorType(err, driver.ErrorTypeOutOfMemory) && cctx.Err() == nil:
		// The footer reader has the same limit, so a search would run out
		// too.
		return &FileError{"reading its footer takes too much memory"}
	case err != nil:
		return retry(err)
	}
	if v := f.layout.SchemaVersion(); v != m.Schema() {
		return fmt.Errorf("schema_version %d does not match the Parquet, whose columns are schema version %d", m.Schema(), v)
	}
	if f.refused != "" {
		return &FileError{f.refused}
	}
	// The next import need not wait for this one's pages (#425).
	_ = db.Close()
	turn()
	return checkPages(ctx, path, f.layout.SchemaVersion())
}

// CheckError is an import whose Parquet could not be checked, for a
// reason that can pass and says nothing against the file. Its text is
// for whoever sent the file; Unwrap has the cause, with the server's
// path in it, for the log.
type CheckError struct{ Cause error }

func (e *CheckError) Error() string {
	return "the Parquet could not be checked now; try again, and see Logpond's log for the reason"
}

func (e *CheckError) Unwrap() []error { return []error{segments.ErrImportRetry, e.Cause} }

// guardProblem is what is wrong with the footer that gave err, from
// duckdb.ParquetFooterBytes or segments.GuardParquetFooter, or "" when
// err is nil or one of reading the file.
func guardProblem(err error) string {
	var fe *segments.ParquetFooterError
	switch {
	case errors.As(err, &fe):
		return fe.Why
	case errors.Is(err, duckdb.ErrParquetFooter):
		return damagedFooter
	}
	return ""
}

func isErrorType(err error, types ...driver.ErrorType) bool {
	var de *driver.Error
	if !errors.As(err, &de) {
		return false
	}
	for _, t := range types {
		if de.Type == t {
			return true
		}
	}
	return false
}

// footerDamaged reports whether err, from readFooter, is the fault of the
// file of an import, or of a segment that came from outside; footerFault
// is stricter, for one that Logpond sealed here. The file was opened and its footer read in Go just before, so
// an error of DuckDB's is, but for those that name something that can
// pass: a cancelled statement, memory, and opening or reading the file.
// DuckDB has no type of its own for the last, and puts the reason after
// the path; what it says about a footer's content does not start like
// that. The start is DuckDB's own text, never the file's.
func footerDamaged(ctx context.Context, err error) bool {
	var de *driver.Error
	if ctx.Err() != nil || !errors.As(err, &de) {
		return false
	}
	switch de.Type {
	case driver.ErrorTypeOutOfMemory, driver.ErrorTypeInterrupt, driver.ErrorTypePermission, driver.ErrorTypeConnection:
		return false
	case driver.ErrorTypeIO, driver.ErrorTypeInvalid:
		_, msg, _ := strings.Cut(de.Msg, "Error: ")
		for _, s := range passingErrors {
			if strings.HasPrefix(msg, s) {
				return false
			}
		}
	}
	return true
}

// passingErrors start the messages of DuckDB's file system
// (local_file_system.cpp), of a pattern that finds no file, and of
// malloc failing.
var passingErrors = []string{
	"Cannot open file",
	"No files found that match",
	"Could not read from file",
	"Could not seek to location",
	"Could not get file position",
	"Failed to get file size",
	"Failed to get last modified time",
	"Failed to get stats for file",
	"std::bad_alloc",
}

// columnNeed is a column searches read, the types they read it as, and
// what an import asks for when it is none of them.
type columnNeed struct {
	name string
	want string
	ok   func(typ string) bool
	// cast gives an expression for the column q of another type, for a
	// segment that is already imported; nil when there is none and the
	// segment is skipped. A column that has one is read as NULL when it is
	// missing.
	cast func(q, typ string) string
}

// neededColumns are the columns the statements of fetchCols.list, the
// filters and timeSumSQL read, in schema version v.
func neededColumns(v int) []columnNeed {
	text := func(typ string) bool { return typ == "VARCHAR" }
	integer := func(typ string) bool { return integerTypes[typ] }
	needs := []columnNeed{
		{"timestamp", "a timestamp", func(typ string) bool { return typ == "DATE" || strings.HasPrefix(typ, "TIMESTAMP") }, nil},
		{"service", "a string", text, castText},
		{"level", "a string", text, castText},
		{"message", "a string", text, castText},
		{"host", "a string", text, castText},
		{"source", "a string", text, castText},
		// attributes is read as JSON whichever of the two it is. In another
		// column a JSON value that is an object cannot be read as a string.
		{"attributes", "a string of JSON", func(typ string) bool { return typ == "VARCHAR" || typ == "JSON" }, castAttributes},
	}
	if v >= SchemaV2 {
		return append(needs, columnNeed{colRest, "a string", text, castText},
			columnNeed{colMessageAt, "an integer", integer, nil},
			columnNeed{colLineBytes, "an integer", integer, nil})
	}
	return append(needs, columnNeed{colRaw, "a string", text, castText})
}

// integerTypes are DuckDB's integers that a Parquet column can be.
var integerTypes = map[string]bool{"TINYINT": true, "SMALLINT": true, "INTEGER": true, "BIGINT": true,
	"UTINYINT": true, "USMALLINT": true, "UINTEGER": true, "UBIGINT": true}

func nestedType(typ string) bool {
	return strings.HasSuffix(typ, "]") || strings.HasPrefix(typ, "STRUCT(") || strings.HasPrefix(typ, "MAP(")
}

// blobText is a BLOB's text, with the bytes escaped when they are not
// UTF-8.
func blobText(q string) string { return "coalesce(TRY(decode(" + q + ")), " + q + "::VARCHAR)" }

// castText gives a column as text, a nested one as JSON.
func castText(q, typ string) string {
	switch {
	case nestedType(typ):
		return "to_json(" + q + ")::VARCHAR"
	case typ == "BLOB":
		return blobText(q)
	case typ == "JSON":
		return "(" + q + " ->> '$')"
	}
	return q + "::VARCHAR"
}

// castAttributes gives attributes as JSON, and NULL, which is read as no
// attributes, for a value that is none, such as pandas' NaN.
func castAttributes(q, typ string) string {
	text := q + "::VARCHAR"
	switch {
	case nestedType(typ):
		return "to_json(" + q + ")::VARCHAR"
	case typ == "BLOB":
		text = blobText(q)
	}
	// Not a CASE on json_valid: DuckDB runs a JSON function on every entry
	// of a column's dictionary, those that a CASE passed over too, and
	// fails on one that is not JSON (#425).
	return "TRY_CAST(" + text + " AS JSON)::VARCHAR"
}

// judgeColumns sets f's refused, wrong and casts for a file whose
// columns have the given types, by the names and in the words of DuckDB's
// DESCRIBE. src is the file's path, quoted for SQL.
//
// A column of the wrong type is cast where a statement reads it, rather
// than have each statement that filters, sorts or groups on it skip the
// segment: before #411 only those failed, and everything else returned
// the segment's events. The cast is in the one place that names the file,
// and answers those too.
func (f *footer) judgeColumns(ctx context.Context, db *sql.DB, src string, types map[string]string) error {
	// DuckDB ignores the case of ASCII letters in a name, and only that,
	// and has given a second column of one name another.
	byName := make(map[string]string, len(types))
	actual := make(map[string]string, len(types))
	for name, typ := range types {
		byName[asciiLower(name)], actual[asciiLower(name)] = typ, name
	}
	needs := neededColumns(f.layout.SchemaVersion())
	var maybeNull []string
	for _, need := range needs {
		if byName[need.name] == "INTEGER" && need.name != "timestamp" && !need.ok("INTEGER") {
			maybeNull = append(maybeNull, need.name)
		}
	}
	null, err := untyped(ctx, db, src, maybeNull)
	if err != nil {
		return err
	}
	var wrong, casts []string
	skip := false
	for _, need := range needs {
		typ, found := byName[need.name]
		if !found {
			wrong = append(wrong, fmt.Sprintf("column %q is missing", need.name))
			if need.cast == nil {
				skip = true
			} else {
				f.adds = append(f.adds, `NULL::VARCHAR AS "`+need.name+`"`)
			}
			continue
		}
		if need.ok(typ) || null[need.name] {
			continue
		}
		wrong = append(wrong, fmt.Sprintf("column %q is %s and must be %s", need.name, typeLabel(typ), need.want))
		if need.cast == nil {
			skip = true
			continue
		}
		casts = append(casts, need.cast(`"`+need.name+`"`, typ)+` AS "`+need.name+`"`)
		// Its statistics are those of the stored type.
		delete(types, actual[need.name])
	}
	// The one name DuckDB adds to a file it reads for a search. It refuses
	// the statement when the file has a column of that name.
	if _, taken := byName["file_row_number"]; taken {
		wrong, skip = append(wrong, `column "file_row_number" has a name that Logpond uses itself`), true
	}
	// And the names a filter on raw gives its own columns (maskSource):
	// a stored one would answer in their place.
	for name := range byName {
		if ReservedColumn(name) {
			wrong, skip = append(wrong, fmt.Sprintf("column %q has a name that Logpond uses itself", actual[name])), true
		}
	}
	f.refused = strings.Join(wrong, "; ")
	if skip {
		f.wrong, f.adds = f.refused, nil
	} else {
		f.casts = casts
	}
	return nil
}

// untyped reports which of the columns names have no type, as pyarrow
// writes one whose every value is null. DESCRIBE gives such a column as
// an INTEGER, but beside a BOOLEAN it takes that type, and an INTEGER
// does not. One statement asks for all, since each parses the footer.
func untyped(ctx context.Context, db *sql.DB, src string, names []string) (map[string]bool, error) {
	if len(names) == 0 {
		return nil, nil
	}
	list := make([]string, len(names))
	for i, n := range names {
		list[i] = fmt.Sprintf(`typeof(coalesce("%s", TRUE)) = 'BOOLEAN'`, n)
	}
	// Typed from the plan: LIMIT 0 reads no rows, and the outer row is
	// there for a file without any.
	q := "SELECT " + strings.Join(list, ", ") + " FROM (SELECT 1) LEFT JOIN (SELECT * FROM read_parquet('" + src + "') LIMIT 0) ON TRUE"
	vals := make([]bool, len(names))
	ptrs := make([]any, len(names))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := db.QueryRowContext(ctx, q).Scan(ptrs...); err != nil {
		return nil, fmt.Errorf("reading segment schema: %w", err)
	}
	out := map[string]bool{}
	for i, n := range names {
		out[n] = vals[i]
	}
	return out, nil
}

func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if 'A' <= r && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, s)
}

// typeLabel is typ without what is inside it, which for a nested type is
// the file's own text.
func typeLabel(typ string) string {
	if strings.HasSuffix(typ, "]") {
		return "a list"
	}
	typ, _, _ = strings.Cut(typ, "(")
	return strings.TrimSpace(typ)
}

// searchable returns f, or the *WrongColumnsError of segment id, whose
// file f was read from.
func (f *footer) searchable(id string) (*footer, error) {
	if f.wrong != "" {
		return nil, &WrongColumnsError{Segment: id, Wrong: f.wrong}
	}
	return f, nil
}

// skipWrongColumns reports whether err is a segment's wrong columns, and
// records the segment on the collector u, which may be nil.
func skipWrongColumns(u *Unavailable, err error) bool {
	var wc *WrongColumnsError
	if !errors.As(err, &wc) {
		return false
	}
	if u != nil {
		u.mu.Lock()
		defer u.mu.Unlock()
		u.ids[wc.Segment] = true
		if u.wrong == nil {
			u.wrong = map[string]string{}
		}
		u.wrong[wc.Segment] = wc.Wrong
	}
	return true
}

// WrongColumnsMessage is the text of a warning or an error about the
// segments in wrong, WrongColumns' result; "" for none.
func WrongColumnsMessage(wrong map[string]string) string {
	if len(wrong) == 0 {
		return ""
	}
	ids := make([]string, 0, len(wrong))
	for id := range wrong {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for i, id := range ids {
		ids[i] = fmt.Sprintf("segment %s cannot be searched: %s", id, wrong[id])
	}
	return strings.Join(ids, ". ")
}

// ReadableLater is ids without the segments in wrong: the open ones that
// can be read again once disk space frees.
func ReadableLater(ids []string, wrong map[string]string) []string {
	var out []string
	for _, id := range ids {
		if _, ok := wrong[id]; !ok {
			out = append(out, id)
		}
	}
	return out
}

// WrongColumns returns the segments among IDs that were skipped for
// their columns, with what is wrong; nil when none.
func (u *Unavailable) WrongColumns() map[string]string {
	if u == nil {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.wrong) == 0 {
		return nil
	}
	out := make(map[string]string, len(u.wrong))
	for id, w := range u.wrong {
		out[id] = w
	}
	return out
}
