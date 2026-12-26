package query

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	driver "github.com/duckdb/duckdb-go/v2"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

// ForgetFooters425 makes e read every file's footer again.
func ForgetFooters425(e *Executor) {
	e.footers.mu.Lock()
	defer e.footers.mu.Unlock()
	e.footers.entries = nil
}

// ExpireUnreadable425 ends the time e leaves unreadable files alone.
func ExpireUnreadable425(e *Executor) {
	e.footers.mu.Lock()
	defer e.footers.mu.Unlock()
	for k, ent := range e.footers.entries {
		if !ent.f.until.IsZero() {
			f := *ent.f
			f.until = time.Now().Add(-time.Second)
			ent.f = &f
			e.footers.entries[k] = ent
		}
	}
}

// Statements425 has fn see each sealed statement's segment and form, and
// fail it; allocate replaces the look at the memory when it is set. The
// result undoes both.
func Statements425(fn func(segment, form string) error, allocate func() error) func() {
	old, oldAlloc := sealedStmtHook, allocateHook
	sealedStmtHook, allocateHook = func(r StmtRecord) error { return fn(r.Segment, r.Form) }, allocate
	return func() { sealedStmtHook, allocateHook = old, oldAlloc }
}

// DataFault425 is what err says against a file, "" for nothing.
func DataFault425(err error) string {
	if f := faultOf(err); f != noFault {
		return f.why()
	}
	return ""
}

func TestUnreadable425_AdviceFor(t *testing.T) {
	ref := sql.NullString{String: "x", Valid: true}
	for _, c := range []struct {
		seg  catalog.Segment
		want string
	}{
		{catalog.Segment{State: catalog.StateRehydrated}, adviceImport},
		{catalog.Segment{State: catalog.StateRehydrated, ArchiveRef: ref}, adviceRehydrate},
		{catalog.Segment{State: catalog.StateRehydrated, S3URL: ref}, adviceRehydrate},
		{catalog.Segment{State: catalog.StateSealed}, adviceBackup},
		{catalog.Segment{State: catalog.StateSealed, S3URL: ref}, adviceArchive},
		{catalog.Segment{State: catalog.StateArchived, ArchiveRef: ref}, adviceArchive},
	} {
		if got := adviceFor(c.seg); got != c.want {
			t.Errorf("%+v: %q, want %q", c.seg, got, c.want)
		}
	}
}

// #425: a footer is judged like the data: on texts known as the file's,
// after a second read that says the same, and for an hour.
func TestUnreadable425_Footer(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "one.parquet")
	put := func(b []byte) {
		t.Helper()
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	put(parquettest.Wrap("", []byte("not a footer")))
	e := NewExecutor(nil, nil, slog.New(slog.DiscardHandler))
	t.Cleanup(e.Close)
	seg := imported411(path)
	wrong := func(err error) bool { return errors.As(err, new(*WrongColumnsError)) }
	if _, err := e.footerOf(ctx, seg); !wrong(err) {
		t.Fatalf("damaged: %v", err)
	}
	key, err := footerKey(seg)
	if err != nil {
		t.Fatal(err)
	}
	f, ok := e.footers.lookup(key, path)
	if !ok || f.until.IsZero() || time.Until(f.until) > unreadableFor {
		t.Fatalf("the finding does not end: %+v", f)
	}
	ExpireUnreadable425(e)
	if _, ok := e.footers.lookup(key, path); ok {
		t.Error("the finding outlives its hour")
	}

	// The file changed meanwhile, or the second read disagrees.
	cause := &driver.Error{Type: driver.ErrorTypeInvalid, Msg: "Invalid Error: TProtocolException: Invalid data"}
	if _, err := e.confirmDamaged(ctx, seg, key, "1|2|3|4", damagedFooter, cause); err == nil || wrong(err) {
		t.Errorf("another file: %v", err)
	}
	seg.State = catalog.StateSealed // not looked at in Go
	if _, err := e.confirmDamaged(ctx, seg, key, statKey(path), damagedFooter, cause); !wrong(err) {
		t.Errorf("the same twice: %v", err)
	}
	put(parquettest.Bytes(""))
	if _, err := e.confirmDamaged(ctx, seg, key, statKey(path), damagedFooter, cause); err == nil || wrong(err) {
		t.Errorf("fine the second time: %v", err)
	}

	for _, c := range []struct {
		typ  driver.ErrorType
		msg  string
		want bool
	}{
		{driver.ErrorTypeInvalid, "Invalid Error: TProtocolException: Invalid data", true},
		{driver.ErrorTypeIO, "IO Error: UTF8 converted type can only be set for Type::(FIXED_LEN_)BYTE_ARRAY", true},
		{driver.ErrorTypeInvalidInput, "Invalid Input Error: Invalid unicode (byte sequence mismatch) detected in value construction", true},
		{driver.ErrorTypeInvalidInput, `Invalid Input Error: Failed to read Parquet file "/x": row group does not have enough columns`, true},
		{driver.ErrorTypeIO, `IO Error: Failed to read Parquet file "/x": no schema elements found`, true},
		{driver.ErrorTypeIO, "IO Error: The width (77) of the bitpacked data exceeds the maximum width (64)", true},
		{driver.ErrorTypeIO, "IO Error: what DuckDB says for the first time", false},
		{driver.ErrorTypeInvalid, "Invalid Error: std::bad_alloc", false},
		{driver.ErrorTypeOutOfMemory, "Out of Memory Error: Node '", false},
		{driver.ErrorTypeInternal, "INTERNAL Error: anything", false},
		{driver.ErrorTypeInternal, "INTERNAL Error: Unsupported type for stats INTERVAL", true},
	} {
		if got := footerFault(ctx, &driver.Error{Type: c.typ, Msg: c.msg}); got != c.want {
			t.Errorf("%q: %v", c.msg, got)
		}
	}
}

// #425: a look at one import's pages holds up no other import's check of
// its footer, and one that waits for its own look is imported in the end.
func TestUnreadable425_PagesDoNotBlockImports(t *testing.T) {
	path := filepath.Join(t.TempDir(), "one.parquet")
	if err := os.WriteFile(path, parquettest.Bytes(""), 0o600); err != nil {
		t.Fatal(err)
	}
	old := importPagesTime
	importPagesTime = 200 * time.Millisecond
	defer func() { importPagesTime = old }()
	importPages <- struct{}{} // another import's look
	defer func() { <-importPages }()
	check := func(ctx context.Context) error {
		return CheckImport(ctx, segments.Manifest{SchemaVersion: 1}, path)
	}
	if err := check(context.Background()); err != nil {
		t.Errorf("a good import: %v", err)
	}

	importPagesTime = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- check(ctx) }()
	held := func(want int) bool {
		for range 200000 {
			if len(importChecks) == want {
				return true
			}
			time.Sleep(50 * time.Microsecond)
		}
		return false
	}
	if !held(1) || !held(0) {
		t.Error("the turn at the footer check is held while the import waits for its pages")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
}

// NoFooterTexts425 has every text about a footer be one not seen before.
func NoFooterTexts425() func() {
	old := footerFaults
	footerFaults = regexp.MustCompile(`^\x00$`)
	return func() { footerFaults = old }
}

// ReadFooter425 reads the footer of the file at path, and says whether an
// error is known as a damaged footer's.
func ReadFooter425(db *sql.DB, path string) (err error, known bool) {
	_, err = readFooter(context.Background(), db, path)
	return err, footerFault(context.Background(), err)
}
