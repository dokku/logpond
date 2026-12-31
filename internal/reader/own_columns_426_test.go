package reader_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// write426 writes a segment-shaped Parquet with four events in one
// second, the last two at the same microsecond, and extra as further
// columns. Schema 2 has the line in rest.
func write426(t *testing.T, path, name string, schema int, extra string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	line := `'{"n":' || i || '}' AS raw`
	if schema == 2 {
		line = `'{"n":' || i || '}' AS rest, NULL::BIGINT AS message_at, 7::BIGINT AS line_bytes`
	}
	stmt := fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2026-05-12 10:00:00+00' + to_microseconds(least(i, 2)) AS "timestamp", 'api' AS service,
		'info' AS level, '%s ' || i AS message, 'web-1' AS host, 'default' AS source, CAST('{"n":' || i || '}' AS JSON) AS attributes, %s%s
		FROM range(4) t(i) ORDER BY i) TO '%s' (FORMAT PARQUET)`, name, line, extra, strings.ReplaceAll(path, "'", "''"))
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
}

// read426 is each event as "<file> <service> <host> <message> <raw>".
func read426(t *testing.T, desc bool, limit int, paths ...string) []string {
	t.Helper()
	var out []string
	for _, ev := range readAll(t, reader.Options{Paths: paths, Desc: desc}, limit) {
		out = append(out, strings.Join([]string{ev.SegmentID, ev.Service.String, ev.Host.String, ev.Message.String, ev.Raw}, " "))
	}
	return out
}

func events426(path, name string) []string {
	var out []string
	for i := range 4 {
		out = append(out, fmt.Sprintf(`%s api web-1 %s %d {"n":%d}`, path, name, i, i))
	}
	return out
}

func sorted(s []string) []string {
	s = slices.Clone(s)
	slices.Sort(s)
	return s
}

// #426: a file can have a column of its own with the name of one DuckDB
// or the reader adds. It reads the same as without it, alone and with
// other files, and every event keeps the name of its file.
func TestRead426_OwnColumns(t *testing.T) {
	for _, schema := range []int{1, 2} {
		for _, extra := range []string{
			`, 'mine' AS filename`,
			`, 'mine' AS "FileName"`,
			`, 7 AS file_row_number`,
			`, 7 AS "File_Row_Number"`,
			`, 'mine' AS "LP_File", 'mine' AS lp_file_, 7 AS lp_row, 7 AS file_index`,
			`, 'mine' AS "FILENAME", 'mine' AS lp_file, 7 AS file_row_number`,
		} {
			t.Run(fmt.Sprintf("v%d%s", schema, extra), func(t *testing.T) {
				dir := t.TempDir()
				a, b, plain := filepath.Join(dir, "a.parquet"), filepath.Join(dir, "b.parquet"), filepath.Join(dir, "c.parquet")
				write426(t, a, "a", schema, extra)
				write426(t, b, "b", schema, extra)
				write426(t, plain, "c", 1, "")
				if got, want := sorted(read426(t, false, 0, a)), events426(a, "a"); !reflect.DeepEqual(got, want) {
					t.Errorf("alone:\n%q\nwant\n%q", got, want)
				}
				all := slices.Concat(events426(a, "a"), events426(b, "b"), events426(plain, "c"))
				up := read426(t, false, 0, dir)
				if !reflect.DeepEqual(sorted(up), all) {
					t.Errorf("together:\n%q\nwant\n%q", up, all)
				}
				// Events of one microsecond keep one order: newest first is
				// oldest first turned round, and a limit takes its start.
				down := read426(t, true, 0, dir)
				slices.Reverse(up)
				if !reflect.DeepEqual(down, up) {
					t.Errorf("desc:\n%q\nis not asc reversed:\n%q", down, up)
				}
				for _, n := range []int{1, 5} {
					if got := read426(t, true, n, dir); !reflect.DeepEqual(got, down[:n]) {
						t.Errorf("limit %d: %q", n, got)
					}
				}
				if out := writeOutput(t, []string{a}, "@n:>=2", "csv", 1); !strings.HasPrefix(out, "timestamp,level,service,host,source,message,attributes.n\n") {
					t.Errorf("csv: %q", out)
				}
			})
		}
	}
}

// #426: DuckDB reads a folder named column=value as a column, which
// replaced the file's own values.
func TestRead426_FolderIsNotAColumn(t *testing.T) {
	dir := t.TempDir()
	a, b := filepath.Join(dir, "host=wrong", "service=wrong", "a.parquet"), filepath.Join(dir, "host=other", "timestamp=1", "b.parquet")
	write426(t, a, "a", 1, "")
	write426(t, b, "b", 1, "")
	want := sorted(append(events426(a, "a"), events426(b, "b")...))
	if got := sorted(read426(t, false, 0, dir)); !reflect.DeepEqual(got, want) {
		t.Errorf("got\n%q\nwant\n%q", got, want)
	}
	if out := writeOutput(t, []string{dir}, "host:web-1", "json", 0); strings.Count(out, "\n") != 8 {
		t.Errorf("filter on the file's own host: %s", out)
	}
}

// #414: DuckDB splits a pattern at a backslash, so a path with one and a
// pattern character can name a file in another folder. The file is read
// itself, alone and in a folder, or refused when DuckDB would read the
// other one, never the other one in its place.
func TestRead414_BackslashInAPattern(t *testing.T) {
	if filepath.Separator == '\\' {
		t.Skip("a backslash separates folders here")
	}
	for i, c := range []struct {
		name    string
		others  []string
		refused bool
	}{
		{`back\[1].parquet`, nil, false},
		{`d[1]/back\s.parquet`, []string{"d1/back/s.parquet"}, true},
		{`d[1]/back\s.parquet`, []string{"d[1]/back/s.parquet"}, false},
		{`..\secret[1].parquet`, []string{"../secret[1].parquet"}, false},
		{`..\secret[1].parquet`, []string{"../secret[1].parquet", "../secret1.parquet"}, true},
		{`sub\a[1].parquet`, []string{"sub/a[1].parquet"}, false},
		{`sub\a[1].parquet`, []string{"sub/a1.parquet"}, true},
		{`sub\b*.parquet`, []string{"sub/b*.parquet"}, true},
		{`sub\c?.parquet`, []string{"sub/c?.parquet"}, true},
		{`[x]\z/e.parquet`, []string{"[x]/z/e.parquet"}, false},
		{`..\out.parquet`, []string{"../out.parquet"}, false},
	} {
		root := t.TempDir()
		dir := filepath.Join(root, "in")
		path := filepath.Join(dir, c.name)
		for _, o := range c.others {
			write426(t, filepath.Join(dir, o), "other", 1, "")
		}
		// COPY may take the name for a pattern, so the file is moved there.
		plain := filepath.Join(root, "plain.parquet")
		write426(t, plain, "own", 1, "")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(plain, path); err != nil {
			t.Fatal(err)
		}
		if !c.refused {
			if got := read426(t, false, 0, path); !reflect.DeepEqual(got, events426(path, "own")) {
				t.Errorf("%d %s: %q", i, c.name, got)
			}
			var own []string
			for _, ev := range read426(t, false, 0, dir) {
				if strings.HasPrefix(ev, path+" ") {
					own = append(own, ev)
				}
			}
			if !reflect.DeepEqual(own, events426(path, "own")) {
				t.Errorf("%d %s in its folder: %q", i, c.name, own)
			}
			continue
		}
		for _, arg := range []string{path, dir} {
			r, err := reader.Open(context.Background(), reader.Options{Paths: []string{arg}})
			if err == nil {
				_ = r.Close()
			}
			if !reader.IsInputError(err) || !strings.HasPrefix(err.Error(), path+": ") || !strings.Contains(err.Error(), "match other files") {
				t.Errorf("%d %s: %v", i, arg, err)
			}
		}
		link := filepath.Join(root, "link.parquet")
		if err := os.Symlink(path, link); err != nil {
			t.Fatal(err)
		}
		if got := read426(t, false, 0, link); !reflect.DeepEqual(got, events426(link, "own")) {
			t.Errorf("%d %s through a link: %q", i, c.name, got)
		}
	}
}

// #414: DuckDB cannot match a pattern in a folder that can be entered but
// not listed. The file's path as it is still names it there.
func TestRead414_UnlistableFolder(t *testing.T) {
	if os.Geteuid() <= 0 {
		t.Skip("needs a user that folder permissions apply to")
	}
	for _, name := range []string{"k[1]/a.parquet", "a[1].parquet"} {
		dir := filepath.Join(t.TempDir(), "par")
		path := filepath.Join(dir, name)
		write426(t, path, "own", 1, "")
		write426(t, filepath.Join(dir, strings.Replace(name, "[1]", "1", 1)), "other", 1, "")
		if err := os.Chmod(dir, 0o111); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
		if got := read426(t, false, 0, path); !reflect.DeepEqual(got, events426(path, "own")) {
			t.Errorf("%s: %q", name, got)
		}
	}
}

// #426: an integer file_row_number of the file's own orders the events of
// one microsecond, in every pass and with a limit.
func TestRead426_OwnRowNumberOrders(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.parquet")
	for _, typ := range []string{"TINYINT", "BIGINT", "UBIGINT"} {
		write426(t, path, "a", 1, `, i::`+typ+` AS "File_Row_Number"`)
		up := events426(path, "a")
		if got := read426(t, false, 0, path); !reflect.DeepEqual(got, up) {
			t.Errorf("%s asc: %q", typ, got)
		}
		if got := read426(t, true, 1, path); !reflect.DeepEqual(got, up[3:]) {
			t.Errorf("%s newest: %q", typ, got)
		}
	}
}

// #414: a name with pattern characters names one file, not the ones the
// pattern matches.
func TestRead414_NameIsNotAPattern(t *testing.T) {
	dir := t.TempDir()
	write426(t, filepath.Join(dir, "a1.parquet"), "other", 1, ", 1 AS more")
	for i, name := range []string{"a[1].parquet", "a*.parquet", "a?.parquet", "it's [1].parquet", "[x]/a[1]*.parquet"} {
		path := filepath.Join(dir, name)
		id := fmt.Sprintf("f%d", i)
		// COPY writes to the name as it is.
		write426(t, path, id, 1, "")
		if got := read426(t, false, 0, path); !reflect.DeepEqual(got, events426(path, id)) {
			t.Errorf("%s: %q", name, got)
		}
	}
}

// #394: a filter on raw of a version 2 file is answered from columns
// that a function makes for the statement. A file with a column of such
// a name would answer for itself, so it is refused, with or without a
// filter, and on a version 1 file too.
func TestRead394_ReservedColumnIsRefused(t *testing.T) {
	for _, schema := range []int{1, 2} {
		for _, extra := range []string{
			`, '1' AS __logpond_raw_mask`,
			`, true AS "__LOGPOND_RAW_0123456789abcdef"`,
		} {
			for _, q := range []string{"", "raw:*n*"} {
				path := filepath.Join(t.TempDir(), "a.parquet")
				write426(t, path, "a", schema, extra)
				_, err := reader.Open(context.Background(), reader.Options{Paths: []string{path}, Query: q})
				if !reader.IsInputError(err) || !strings.Contains(err.Error(), "has a name that Logpond uses itself") {
					t.Errorf("v%d%s with %q: %v", schema, extra, q, err)
				}
			}
		}
	}
	// The same file without the column reads, with the filter.
	path := filepath.Join(t.TempDir(), "a.parquet")
	write426(t, path, "a", 2, "")
	if got := readAll(t, reader.Options{Paths: []string{path}, Query: "raw:*n*"}, 0); len(got) != 4 {
		t.Errorf("%d events from the file without the column, want 4", len(got))
	}
}
