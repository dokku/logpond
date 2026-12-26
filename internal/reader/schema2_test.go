package reader_test

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/reader"
	"github.com/dokku/logpond/internal/schema2test"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #143: `logpond read` reads row schema version 1 and version 2 files,
// together, and gives the same events for both.
func TestReadSchemaVersions(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	mixed := t.TempDir()
	var v1, mix, sealed []string
	for _, w := range fixtureWindows {
		dst := filepath.Join(mixed, filepath.Base(f.paths[w.hour]))
		copyFile(t, f.paths[w.hour], dst)
		// One legacy and one current file become version 2, one of each
		// stored split and one whole-line.
		switch w.hour {
		case 11:
			if n, err := schema2test.Rewrite(ctx, dst, schema2test.Split); err != nil || n != 11 {
				t.Fatalf("rewrite hour 11: %d split, %v", n, err)
			}
		case 12:
			if _, err := schema2test.Rewrite(ctx, dst, schema2test.WholeLine); err != nil {
				t.Fatal(err)
			}
		}
		v1, mix, sealed = append(v1, f.paths[w.hour]), append(mix, dst), append(sealed, f.sealedV2[w.hour])
	}
	for _, q := range []string{"", "request", `"in hour 11"`, "-request", "@status:500", "level:error hour", `"\"i\":3"`, "service:api OR nginx",
		// A filter on raw matches the line as sent on every file (#394).
		"raw:*request*", "-raw:*request*", "raw:*hour*", `raw:*msg*`} {
		for _, desc := range []bool{false, true} {
			want := readAll(t, reader.Options{Paths: v1, Query: q, Desc: desc}, 0)
			if strings.HasPrefix(q, "raw:") && len(want) == 0 {
				t.Fatalf("%q matches nothing in the version 1 files", q)
			}
			got := readAll(t, reader.Options{Paths: mix, Query: q, Desc: desc}, 0)
			if q == "" && len(want) != 48 {
				t.Fatalf("version 1 files hold %d events, want 48", len(want))
			}
			if !reflect.DeepEqual(keys(got), keys(want)) {
				t.Errorf("%q desc=%v: %d events from the mixed files, %d from version 1", q, desc, len(got), len(want))
			}
			// The files as this build seals them (#394).
			if got := readAll(t, reader.Options{Paths: sealed, Query: q, Desc: desc}, 0); !reflect.DeepEqual(keys(got), keys(want)) {
				t.Errorf("%q desc=%v: %d events from the files as sealed, %d from version 1", q, desc, len(got), len(want))
			}
		}
	}
	for _, format := range []string{"text", "json", "csv"} {
		if want, got := writeOutput(t, v1, "", format, 0), writeOutput(t, mix, "", format, 0); want != got {
			t.Errorf("%s output differs between version 1 and mixed files", format)
		}
		if want, got := writeOutput(t, v1, "", format, 0), writeOutput(t, sealed, "", format, 0); want != got {
			t.Errorf("%s output differs between version 1 files and the files as sealed", format)
		}
	}
	// A version 2 file reads alone.
	if _, err := reader.Open(ctx, reader.Options{Paths: []string{mix[1]}}); err != nil {
		t.Fatalf("version 2 file alone: %v", err)
	}
}

// A file with neither line column is not a segment. A file with a NULL
// source, which a hand-converted file can hold, reads as it did before
// #143, with an empty source.
func TestReadForeignFiles(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	src := f.paths[fixtureWindows[0].hour]
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	dir := t.TempDir()
	noLine, noSource := filepath.Join(dir, "noline.parquet"), filepath.Join(dir, "nosource.parquet")
	for path, sel := range map[string]string{
		noLine:   "* EXCLUDE (raw)",
		noSource: "* REPLACE (NULL::VARCHAR AS source)",
	} {
		if _, err := conn.DB().ExecContext(ctx, "COPY (SELECT "+sel+" FROM read_parquet('"+src+"')) TO '"+path+"' (FORMAT PARQUET)"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := reader.Open(ctx, reader.Options{Paths: []string{noLine}}); err == nil || !strings.Contains(err.Error(), "missing columns: raw") {
		t.Errorf("file with no line column: %v", err)
	}
	want := readAll(t, reader.Options{Paths: []string{src}}, 0)
	got := readAll(t, reader.Options{Paths: []string{noSource}}, 0)
	if len(got) != len(want) || len(got) == 0 {
		t.Fatalf("%d events from the file with a NULL source, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i].Source != "" || got[i].Raw != want[i].Raw || !got[i].Timestamp.Equal(want[i].Timestamp) {
			t.Fatalf("row %d: source %q line %q", i, got[i].Source, got[i].Raw)
		}
	}
	for _, format := range []string{"json", "csv"} {
		if out := writeOutput(t, []string{noSource}, "", format, 0); out == "" {
			t.Errorf("%s: no output", format)
		}
	}
}

// A sealed segment written by main before any of #143, with its
// manifest, reads as main returned it.
func TestReadMainFixture(t *testing.T) {
	ctx := context.Background()
	dataDir, events, err := schema2test.MainFixture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	got := readAll(t, reader.Options{Paths: []string{dataDir}}, 0)
	if len(got) != len(events.Sealed) || len(got) == 0 {
		t.Fatalf("%d events, want %d", len(got), len(events.Sealed))
	}
	for i, w := range events.Sealed {
		ev := got[i]
		if !ev.Timestamp.Equal(w.Timestamp) || ev.Message.String != w.Message || ev.Raw != w.Raw || ev.Attributes != w.Attributes || ev.Source != w.Source {
			t.Errorf("row %d: got %+v", i, ev)
		}
	}
}
