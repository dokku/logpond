package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	driver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/segments"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Files whose columns are right and whose data is not (#425): damaged
// pages, text that is not UTF-8, rows the footer claims and the file does
// not have. Such a file is skipped like one with the wrong columns
// (#411), whose *WrongColumnsError every reader knows.
//
// A sealed statement reads one segment, so the segment at fault is known,
// and all of them run through runSealed. judgeRead looks at the error
// there, and nothing is looked at while reads succeed. What it finds is
// kept with the file's cached footer: from then on no statement reads the
// file, so that searches, counts, histograms, facets and exports agree
// on what is left out.
//
// JSON that is none, in attributes, does not cost the segment: the file
// is read with the cast that a file with another type of attributes gets,
// where such a value counts as no attributes.

// unreadableFor is how long a file found unreadable is left alone before
// a search tries it again. Damage stays, but what looked like it may have
// been the disk's or the memory's.
const unreadableFor = time.Hour

// skipsDamaged reports whether searches leave out segment s when its file
// is damaged, rather than fail: this is the one place that says for which
// segments. A sealed file, which Logpond wrote itself, is one.
func skipsDamaged(s catalog.Segment) bool {
	switch s.State {
	case catalog.StateRehydrated, catalog.StateSealed, catalog.StateArchived:
		return true
	}
	return false
}

// dataFault is what an error of DuckDB's says against a file's data.
type dataFault int

const (
	noFault dataFault = iota
	faultPages
	faultText
	faultJSON
	// faultJSONColumn is the same in a column that the file itself says is
	// JSON: DuckDB checks its values as it reads them, before any cast.
	faultJSONColumn
	// faultLines is a row whose line is longer than the file's footer
	// says a line can be (#394): a filter on raw is given memory for the
	// longest line the footer tells of, and the function that builds the
	// lines stops at a longer one (duckdb.ErrLineTooLong). No file that
	// Logpond wrote has one.
	faultLines
	// faultSplit is a split row in a file from elsewhere whose footer
	// says it has none, read as whole lines only (#394,
	// duckdb.ErrRowSplit). The file is then read as one with split
	// rows, and the statement runs again.
	faultSplit
)

// why is the fault for the warning. DuckDB's own text is not in it: that
// quotes the event.
func (d dataFault) why() string {
	switch d {
	case faultText:
		return "a text column holds bytes that are not UTF-8"
	case faultJSON, faultJSONColumn:
		return "its attributes hold text that is not JSON"
	case faultLines:
		return "a line is longer than its footer says"
	case faultSplit:
		return "a row is split where its footer says none is"
	}
	return "some of its data is damaged or missing"
}

// dataFaults are the starts of the messages with which DuckDB's Parquet
// reader and its JSON functions report bad data, after the type of the
// error. DuckDB has no type for it: most come as Invalid Input, as a bad
// regular expression does, the rest as Invalid, as std::bad_alloc and
// any other C++ exception does, and a short read as IO. What is not
// listed stays an error of the request.
//
// None of them is DuckDB's text for a shortage of memory: that has a type
// of its own or is std::bad_alloc. But a decompressor that cannot get its
// working memory reports a failure to decompress, so judgeRead has the
// statement fail twice, with an allocation that works in between.
var dataFaults = []struct {
	types []driver.ErrorType
	start string
	fault dataFault
}{
	{invalidInput, "Invalid string encoding found in Parquet file", faultText},
	{invalidInput, "Malformed JSON at byte", faultJSON},
	{invalidInput, "Invalid JSON found in Parquet file", faultJSONColumn},
	// A page's decompression, header, sizes or encoding.
	{invalidData, `Failed to read file "`, faultPages},
	{invalidData, "Out of buffer", faultPages}, // a read past a page's end
	{invalidData, "Page size mismatch", faultPages},
	{invalidData, "Failed to decompress GZIP block", faultPages},
	{invalidData, "Input is invalid/unsupported GZIP stream", faultPages},
	{invalidData, "Input is not a GZIP stream", faultPages},
	// A page header that is none.
	{invalidData, "don't know what type", faultPages},
	{invalidData, "TProtocolException: ", faultPages},
	{invalidData, "Payload value bigger than allowed", faultPages},
	{invalidData, "invalid TType", faultPages},
	// Encodings.
	{invalidData, "Parquet file is likely corrupted", faultPages},
	{invalidData, "Parquet file '", faultPages},     // metadata is corrupt
	{invalidData, "The parquet file '", faultPages}, // wrong page offsets
	{invalidData, "File '", faultPages},
	{invalidData, "Too many column in row group", faultPages},
	{invalidData, "Mismatch in parquet read for column", faultPages},
	{invalidData, "The width (", faultPages}, // of bit-packed values
	{invalidData, "Incorrect stats size for type", faultPages},
	{invalidData, "Parquet file has invalid block sizes", faultPages},
	{invalidData, "Parquet file has invalid number of miniblocks", faultPages},
	{invalidData, "DELTA_BYTE_ARRAY - ", faultPages},
	{invalidData, "DELTA_BYTE_ARRAY on FIXED_LEN_BYTE_ARRAY: ", faultPages},
	{invalidData, "DELTA_LENGTH_BYTE_ARRAY - ", faultPages},
	{invalidData, "DBP decode did not find enough values", faultPages},
	{invalidData, "RLE encoding is only supported for boolean data", faultPages},
	{invalidData, "BYTE_STREAM_SPLIT encoding is only supported", faultPages},
	{invalidData, "Data buffer size for the BYTE_STREAM_SPLIT encoding", faultPages},
	{invalidData, "Delta Byte Array encoding is only supported", faultPages},
	{invalidData, "Delta Length Byte Array encoding is only supported", faultPages},
	{invalidData, "DELTA_BINARY_PACKED should only be", faultPages},
	{invalidData, "Decode bit width too large", faultPages},
	{invalidData, "Varint-decoding found too large number", faultPages},
	{invalidData, "Variable-length int over 10 bytes", faultPages},
	// Data past the end of the file.
	{invalidData, "Prefetch registered for bytes outside file", faultPages},
	{invalidData, "Prefetch registered requested for bytes outside file", faultPages},
	{ioError, "Could not read enough bytes from file", faultPages},
	// What DuckDB 2.0 says besides (#453).
	{invalidData, "Parquet metadata is corrupt", faultPages},
	{invalidData, "Parquet row group ", faultPages}, // column count mismatch
	{invalidData, "Parquet file (", faultPages},     // page size mismatch
	{invalidData, "Parquet file is corrupt: ", faultPages},
	{invalidData, "Parquet file has invalid miniblocks", faultPages},
	{invalidData, "Corrupt Parquet file: ", faultPages},
	{invalidData, "DELTA_BYTE_ARRAY value count is too large", faultPages},
	{invalidData, "DELTA_BYTE_ARRAY encoding is only supported", faultPages},
	{invalidData, "Invalid decimal encoding in Parquet file", faultPages},
	{invalidData, "Invalid TIME value ", faultPages},
	{invalidData, "Int96 timestamp is out of range", faultPages},
	// What DuckDB 1.5 reports as IO besides.
	{ioError, "The width (", faultPages},
	{ioError, "Data corruption detected, read of ", faultPages},
	// lower() of a text that is not UTF-8. The error also makes the
	// instance useless.
	{internalError, "invalid code point detected in Utf8Proc::", faultText},
	// The function's own error, as the driver hands it to DuckDB.
	{invalidInput, "database/sql/driver: API error: " + duckdb.ErrLineTooLong.Error(), faultLines},
	{invalidInput, "database/sql/driver: API error: " + duckdb.ErrRowSplit.Error(), faultSplit},
}

var (
	invalidInput = []driver.ErrorType{driver.ErrorTypeInvalidInput}
	// The Parquet reader throws the same text as either type in places,
	// and since DuckDB 2.0 some as "Data Corruption", for which the driver
	// has no type and gives Invalid.
	invalidData = []driver.ErrorType{driver.ErrorTypeInvalid, driver.ErrorTypeInvalidInput}
	ioError     = []driver.ErrorType{driver.ErrorTypeIO}

	internalError = []driver.ErrorType{driver.ErrorTypeInternal}
)

// faultOf is what err says against the file a statement read.
func faultOf(err error) dataFault {
	var de *driver.Error
	if !errors.As(err, &de) {
		return noFault
	}
	_, msg, _ := strings.Cut(de.Msg, "Error: ")
	for _, f := range dataFaults {
		if strings.HasPrefix(msg, f.start) && isErrorType(err, f.types...) {
			return f.fault
		}
	}
	return noFault
}

// footerFaults are the starts of what else DuckDB says of a damaged
// footer, whatever type it gives them. No statement that reads a footer
// has a value of the request but the file's path.
var footerFaults = regexp.MustCompile(`^(Malformed Parquet schema in file` +
	`|Failed to read Parquet file ['"]` +
	`|Parquet reader: ` +
	`|Node '` +
	`|Root element of Parquet file must be a struct` +
	`|No magic bytes found at end of file` +
	`|Footer length error in file` +
	`|Invalid unicode ` +
	`|Unsupported converted type` +
	`|[A-Z0-9_]+ converted type can only be set for ` +
	`|MAP_KEY_VALUE ` +
	`|Geoparquet ` +
	`|[A-Z_]+ requires type info` +
	`|Unimplemented type for Parquet` +
	`|Unsupported ParquetColumnSchemaType` +
	`|Unsupported type for stats` +
	`|DECIMAL requires a length and scale specifier` +
	`|FIXED_LEN_BYTE_ARRAY requires length to be set` +
	`|Unimplemented TIMESTAMP encoding` +
	`|Unimplemented TIME encoding)`)

// footerFault reports whether err, from readFooter, is known as a damaged
// footer's.
func footerFault(ctx context.Context, err error) bool {
	var de *driver.Error
	if ctx.Err() != nil || !errors.As(err, &de) || de.Type == driver.ErrorTypeOutOfMemory {
		return false
	}
	_, msg, _ := strings.Cut(de.Msg, "Error: ")
	return faultOf(err) == faultPages || footerFaults.MatchString(msg)
}

// footerAtFault reports whether err, from readFooter, is the file's fault.
// A file from outside can hold anything, so for a rehydrated or imported
// segment every error is, as #411 has it, but one that can pass: one with
// a text not seen before must not fail every search over its range. A file
// that Logpond sealed was good once, so it takes a text that is known.
func footerAtFault(ctx context.Context, err error, imported bool) bool {
	if imported {
		return footerDamaged(ctx, err)
	}
	return footerFault(ctx, err)
}

// confirmDamaged is keepDamaged for a footer that a first read found
// wrong, once a second one, on an instance of its own, says the same and
// the file has not changed. Otherwise the first read's error stands.
func (e *Executor) confirmDamaged(ctx context.Context, s catalog.Segment, key, stat, wrong string, cause error) (*footer, error) {
	path := s.LocalPath.String
	if footerWrong(ctx, path, s.State == catalog.StateRehydrated) == wrong && ctx.Err() == nil && stat != "gone" && statKey(path) == stat {
		return e.keepDamaged(s.ID, key, stat, wrong, cause)
	}
	return nil, fmt.Errorf("reading segment footer: %w", cause)
}

// footerWrong reads the footer of the file at path as footerOf does, and
// is what is wrong with it: "" when nothing is, or it cannot tell.
func footerWrong(ctx context.Context, path string, imported bool) string {
	n, err := duckdb.ParquetFooterBytes(path)
	if imported && err == nil {
		err = segments.GuardParquetFooter(path, segments.StoredFooterBudget)
	}
	if err != nil {
		return guardProblem(err)
	}
	limit := footerReaderLimit
	if n+4<<20 > limit {
		limit = n + 16<<20
	}
	db, err := duckdb.Open(ctx, "", duckdbBytes(limit))
	if err != nil {
		return ""
	}
	defer func() { _ = db.Close() }()
	if _, err := db.DB().ExecContext(ctx, "SET threads = 1"); err != nil {
		return ""
	}
	if _, err := readFooter(ctx, db.DB(), path); footerAtFault(ctx, err, imported) {
		return damagedFooter
	}
	return ""
}

// IsDataError reports whether err says that the data of the file read
// cannot be read.
func IsDataError(err error) bool { return faultOf(err) != noFault }

// errReadAgain is judgeRead's answer for a statement to run again. It
// wraps the statement's error.
type errReadAgain struct{ error }

func (e errReadAgain) Unwrap() error { return e.error }

// again reports whether st, which failed with err, is to run again, and
// notes that it has. One that has handed something on is not.
func (st *sealedStmt) again(err error, emitted bool) bool {
	var ra errReadAgain
	if emitted || !errors.As(err, &ra) {
		return false
	}
	if fault := faultOf(err); fault == faultJSON && !st.recast {
		st.recast = true
	} else if fault == faultSplit && !st.resplit {
		st.resplit = true
	} else {
		st.failed = true
	}
	return true
}

// readError is err without errReadAgain.
func readError(err error) error {
	var ra errReadAgain
	if errors.As(err, &ra) {
		return ra.error
	}
	return err
}

// judgeRead turns err, of st on segment seg's file, which f describes and
// which is still held, into the segment's *WrongColumnsError when the
// file's data is at fault, and into errReadAgain when the statement is to
// run again: on the first failure, or with attributes cast. It returns
// any other err, and one whose file changed meanwhile, as it is.
func (e *Executor) judgeRead(ctx context.Context, sess *session, st sealedStmt, seg catalog.Segment, f *footer, stat string, err error) error {
	fault := faultOf(err)
	if err == nil || fault == noFault || ctx.Err() != nil || !skipsDamaged(seg) {
		return err
	}
	path := seg.LocalPath.String
	if key, kerr := footerKey(seg); kerr != nil || key != f.key || stat == "gone" || statKey(path) != stat {
		return err
	}
	if fault == faultJSON && !f.jsonCast {
		if st.recast {
			return err // the footer with the cast was lost meanwhile
		}
		e.logger.Warn("a segment has attributes that are not JSON; searches read them as none", "id", seg.ID, "path", path)
		nf := *f
		nf.jsonCast, nf.stat = true, stat
		nf.casts = append(append([]string{}, f.casts...), castAttributes(`"attributes"`, "VARCHAR")+` AS "attributes"`)
		e.footers.keep(f.key, seg.ID, &nf)
		return errReadAgain{err}
	}
	if fault == faultSplit && !f.wholeRefuted {
		if st.resplit {
			return err // the footer that says so was lost meanwhile
		}
		e.logger.Warn("a segment's footer says it holds whole lines only, and a row of it is split; filters on raw read its messages from now on", "id", seg.ID, "path", path)
		nf := f.splitFound()
		nf.stat = stat
		e.footers.keep(f.key, seg.ID, nf)
		e.forgetMatches(seg.ID)
		return errReadAgain{err}
	}
	if !st.failed || isErrorType(err, driver.ErrorTypeInternal) {
		// A new instance reads the file from the disk again. After an
		// internal error nothing works on the old one, neither
		// canAllocate nor the next segment's read.
		sess.mu.Lock()
		sess.closeInstanceLocked(closeUnreadable)
		sess.unlock()
	}
	if !st.failed {
		return errReadAgain{err}
	}
	if !e.canAllocate(ctx, sess) {
		return err
	}
	attrs := []any{"id", seg.ID, "state", seg.State, "path", path, "why", fault.why()}
	if fault == faultPages {
		attrs = append(attrs, "err", err) // the others quote the event
	}
	e.logger.Warn("a segment's file cannot be read; searches skip it", attrs...)
	nf := *f
	nf.wrong, nf.stat, nf.until = fault.why(), stat, time.Now().Add(unreadableFor)
	e.footers.keep(f.key, seg.ID, &nf)
	e.forgetMatches(seg.ID)
	return &WrongColumnsError{Segment: seg.ID, Wrong: nf.wrong}
}

// closeUnreadable is the reason of an instance closed to read a file
// again.
const closeUnreadable = "unreadable"

// allocateHook, when set by a test, replaces canAllocate's statement.
var allocateHook func() error

// canAllocate reports whether DuckDB can get more memory now than a
// decompressor asks for.
func (e *Executor) canAllocate(ctx context.Context, sess *session) bool {
	if allocateHook != nil {
		return allocateHook() == nil
	}
	sess.mu.Lock()
	defer sess.unlock()
	db, err := sess.reader(ctx)
	if err != nil {
		return false
	}
	var n int64
	err = db.Conn().QueryRowContext(ctx, "SELECT strlen(repeat('x', 2000000 + (random() * 0)::BIGINT))").Scan(&n)
	return err == nil && n == 2000000
}

// expired reports whether a file found unreadable is to be tried again.
func (f *footer) expired() bool { return !f.until.IsZero() && time.Now().After(f.until) }

// foundUnreadable reports whether segment s is one that searches leave
// out by what is known, without reading its footer: a histogram answered
// from stored counts asks it for every sealed segment.
func (e *Executor) foundUnreadable(s catalog.Segment) error {
	key, err := footerKey(s)
	if err != nil {
		return nil
	}
	if f, ok := e.footers.lookup(key, s.LocalPath.String); ok {
		_, err := f.searchable(s.ID)
		return err
	}
	return nil
}

// UnreadableFile is a segment that searches leave out for what is wrong
// with its file.
type UnreadableFile struct {
	ID, Path, Wrong, Advice string
}

// UnreadableFiles lists the segments that reads found so far to be
// unreadable, by id, for the Admin view.
func (e *Executor) UnreadableFiles(ctx context.Context) []UnreadableFile {
	if e == nil || e.cat == nil {
		return nil
	}
	found := map[string]string{}
	e.footers.mu.Lock()
	for _, ent := range e.footers.entries {
		if ent.f.wrong != "" {
			found[ent.id] = ent.f.key
		}
	}
	e.footers.mu.Unlock()
	var out []UnreadableFile
	for id, key := range found {
		s, err := e.cat.GetSegment(ctx, id)
		if err != nil || !hasLocalFile(s) {
			continue
		}
		if now, err := footerKey(s); err != nil || now != key {
			continue // another file since
		}
		var wc *WrongColumnsError
		if errors.As(e.foundUnreadable(s), &wc) {
			out = append(out, UnreadableFile{ID: id, Path: s.LocalPath.String, Wrong: wc.Wrong, Advice: adviceFor(s)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// What to do about a segment that searches leave out, by where a good
// copy of its file can come from.
const (
	adviceImport    = "copy the segment's Parquet out of rehydrated/, import a corrected file under another segment_id, and only then evict the segment"
	adviceRehydrate = "a good copy may be in the archive, so evict the segment and rehydrate it"
	adviceArchive   = "a good copy may be in the archive, so put it in place of the file that Logpond's log names"
	adviceBackup    = "Logpond wrote the file and has no other copy, so put one from a backup in place of the file that its log names"
)

func adviceFor(s catalog.Segment) string {
	archived := s.ArchiveRef.Valid && s.ArchiveRef.String != "" || s.S3URL.Valid && s.S3URL.String != ""
	switch {
	case s.State == catalog.StateRehydrated && archived:
		return adviceRehydrate
	case s.State == catalog.StateRehydrated:
		return adviceImport
	case archived:
		return adviceArchive
	}
	return adviceBackup
}

// WrongColumnsNotice is WrongColumnsMessage with what follows for the
// results and what to do about each kind of segment; "" for none.
func (e *Executor) WrongColumnsNotice(ctx context.Context, wrong map[string]string) string {
	if len(wrong) == 0 {
		return ""
	}
	byAdvice := map[string][]string{}
	for id := range wrong {
		advice := adviceImport
		if e != nil && e.cat != nil {
			if s, err := e.cat.GetSegment(ctx, id); err == nil {
				advice = adviceFor(s)
			} else if errors.Is(err, sql.ErrNoRows) {
				continue // removed since
			}
		}
		byAdvice[advice] = append(byAdvice[advice], id)
	}
	var parts []string
	for _, advice := range []string{adviceImport, adviceRehydrate, adviceArchive, adviceBackup} {
		ids := byAdvice[advice]
		if len(ids) == 0 {
			continue
		}
		if len(byAdvice) > 1 {
			sort.Strings(ids)
			advice = "for " + strings.Join(ids, ", ") + ", " + advice
		}
		parts = append(parts, advice)
	}
	events := "its"
	if len(wrong) > 1 {
		events = "their"
	}
	// Not all of them: a page's events can have come before its facets, or
	// an earlier page, found the damage.
	msg := WrongColumnsMessage(wrong) + ". Some or all of " + events + " events are missing from these results"
	if len(parts) > 0 {
		msg += ": " + strings.Join(parts, "; ")
	}
	return msg
}
