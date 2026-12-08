package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// writeSegment writes a small segment-shaped Parquet file with three
// events: info, error, info, a minute apart from 10:00 UTC.
func writeSegment(t *testing.T, dir string) string {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(dir, "segment-202605121000.parquet")
	conn, err := duckdb.Open(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	stmt := fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2026-05-12 10:00:00+00' + to_minutes(i) AS "timestamp", 'api' AS service,
		CASE WHEN i = 1 THEN 'error' ELSE 'info' END AS level, 'event ' || i AS message, 'web-1' AS host, 'default' AS source,
		CAST('{"status":' || (200 + i * 100) || '}' AS JSON) AS attributes, '{}' AS raw FROM range(3) t(i) ORDER BY 1)
		TO '%s' (FORMAT PARQUET)`, path)
	if _, err := conn.DB().ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
	return path
}

func runReadArgs(args ...string) (string, string, int) {
	var out, errOut bytes.Buffer
	err := runRead(args, &out, &errOut)
	code := 0
	if err != nil {
		code = 1
		var ee *exitError
		if errors.As(err, &ee) {
			code = ee.code
		}
		errOut.WriteString(err.Error())
	}
	return out.String(), errOut.String(), code
}

func TestRunRead(t *testing.T) {
	dir := t.TempDir()
	path := writeSegment(t, dir)
	notParquet := filepath.Join(dir, "notes.txt")
	if err := os.WriteFile(notParquet, []byte("not parquet at all"), 0o644); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		args  []string
		code  int
		lines int
		want  string
	}{
		{"all events newest first", []string{dir}, 0, 3, "2026-05-12T10:02:00.000000Z INFO  api web-1 event 2"},
		{"query flag", []string{"--query", "level:error", dir}, 0, 1, "event 1"},
		{"flags after paths", []string{dir, "-q", "@status:>=300", "--sort", "asc"}, 0, 2, "event 1"},
		{"positional query", []string{dir, "level:info"}, 0, 2, "event 2"},
		{"positional query after a file", []string{path, "@status:400"}, 0, 1, "event 2"},
		{"limit", []string{"--limit", "1", "--sort", "asc", dir}, 0, 1, "event 0"},
		{"time bounds", []string{"--from", "2026-05-12T10:01:00Z", "--to", "2026-05-12T10:01:00Z", dir}, 0, 1, "event 1"},
		{"date bound", []string{"--from", "2026-05-13", dir}, 0, 0, ""},
		{"json", []string{"--format", "json", "--limit", "1", dir}, 0, 1, `"attributes":{"status":400}`},
		{"csv", []string{"--format", "csv", "--limit", "1", dir}, 0, 2, "attributes.status"},
		{"double dash", []string{"--", dir, "level:error"}, 0, 1, "event 1"},
		{"missing file", []string{filepath.Join(dir, "missing.parquet")}, exitInput, 0, "no such file or directory"},
		{"not parquet", []string{notParquet}, exitInput, 0, "not a Parquet file"},
		{"bad query", []string{"-q", "level:(", dir}, exitUsage, 0, "invalid query at column"},
		{"bad from", []string{"--from", "yesterday-ish", dir}, exitUsage, 0, "--from"},
		{"to before from", []string{"--from", "2026-05-12", "--to", "2026-05-11", dir}, exitUsage, 0, "--to is before --from"},
		{"bad format", []string{"--format", "xml", dir}, exitUsage, 0, "--format"},
		{"bad sort", []string{"--sort", "up", dir}, exitUsage, 0, "--sort"},
		{"bad memory limit", []string{"--memory-limit", "lots", dir}, exitUsage, 0, "--memory-limit"},
		{"no paths", []string{}, exitUsage, 0, "no segment files given"},
		{"unknown flag", []string{"--bogus", dir}, exitUsage, 0, "bogus"},
	}
	for _, c := range cases {
		out, errOut, code := runReadArgs(c.args...)
		if code != c.code {
			t.Errorf("%s: exit %d, want %d (stderr %q)", c.name, code, c.code, errOut)
			continue
		}
		lines := 0
		if s := strings.TrimRight(out, "\n"); s != "" {
			lines = len(strings.Split(s, "\n"))
		}
		if lines != c.lines {
			t.Errorf("%s: %d lines, want %d:\n%s", c.name, lines, c.lines, out)
		}
		if c.want != "" && !strings.Contains(out+errOut, c.want) {
			t.Errorf("%s: output %q / %q does not contain %q", c.name, out, errOut, c.want)
		}
	}
}

func TestParseReadTime(t *testing.T) {
	now := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	for in, want := range map[string]time.Time{
		"":                          {},
		"2026-05-12T10:00:00Z":      time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC),
		"2026-05-12T12:00:00+02:00": time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC),
		"2026-05-12T10:00:00.5":     time.Date(2026, 5, 12, 10, 0, 0, 500000000, time.UTC),
		"2026-05-12 10:00:00":       time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC),
		"2026-05-12":                time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC),
		"2h":                        time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC),
		"1d":                        time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC),
	} {
		got, err := parseReadTime(in, now)
		if err != nil || !got.Equal(want) {
			t.Errorf("parseReadTime(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := parseReadTime("soon", now); err == nil {
		t.Error("parseReadTime(soon) did not fail")
	}
}
