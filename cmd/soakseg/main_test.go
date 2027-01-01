package main

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

func TestRunWritesLoadgenShapedSegment(t *testing.T) {
	for _, tc := range []struct{ method, filler string }{
		{"appender", "repeat"}, {"appender", "random"}, {"sql", "repeat"}, {"sql", "random"},
		{"appender", "words"}, {"sql", "words"},
	} {
		method, filler := tc.method, tc.filler
		t.Run(method+"-"+filler, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			start := time.Date(2026, 1, 2, 3, 17, 0, 0, time.UTC)
			path, rows, err := run(ctx, options{
				Out:          dir,
				Start:        start,
				Window:       time.Hour,
				Span:         2 * time.Second,
				Rate:         1500,
				MessageBytes: 4096,
				Filler:       filler,
				Method:       method,
				Services:     4,
				Source:       "default",
				Seed:         1,
				MemoryLimit:  "256MB",
				Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err != nil {
				t.Fatal(err)
			}
			if want := filepath.Join(dir, "202601020300.duckdb"); path != want {
				t.Fatalf("path = %s, want %s", path, want)
			}
			if rows != 3000 {
				t.Fatalf("rows = %d, want 3000", rows)
			}

			conn, err := duckdb.Open(ctx, path, "256MB")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			var n, distinct int64
			var minLen, maxLen int64
			var lo, hi time.Time
			err = conn.Conn().QueryRowContext(ctx, `SELECT count(*), count(DISTINCT substr(message, strpos(message, 'filler='))),
				min(strlen(message)), max(strlen(message)), min("timestamp"), max("timestamp") FROM events
				WHERE source = 'default' AND host = 'soakseg' AND attributes LIKE '%user_id%' AND rest LIKE '{"timestamp":%'`).
				Scan(&n, &distinct, &minLen, &maxLen, &lo, &hi)
			if err != nil {
				t.Fatal(err)
			}
			if n != 3000 {
				t.Fatalf("matching rows = %d, want 3000", n)
			}
			if minLen < 4096 || maxLen > 4096+40 {
				t.Fatalf("message lengths %d-%d, want about 4096", minLen, maxLen)
			}
			// The appender gives every random row its own filler; sql
			// picks each row's from 4,096, so a few of 3,000 repeat.
			switch {
			case filler == "repeat" && distinct != 1:
				t.Fatalf("distinct fillers = %d, want 1", distinct)
			case filler != "repeat" && method == "appender" && distinct != 3000:
				t.Fatalf("distinct fillers = %d, want 3000", distinct)
			case filler != "repeat" && distinct < 2000:
				t.Fatalf("distinct fillers = %d, want most of 3000", distinct)
			}
			// Words are loadgen's: letters in words of 2 to 10, one space
			// between them.
			if filler == "words" {
				var bad int64
				err = conn.Conn().QueryRowContext(ctx, `SELECT count(*) FROM events
					WHERE NOT regexp_full_match(substr(message, strpos(message, 'filler=') + 7), '([a-z]{2,10} )*[a-z]{0,10}')`).Scan(&bad)
				if err != nil {
					t.Fatal(err)
				}
				if bad != 0 {
					t.Fatalf("%d fillers are not words of 2 to 10 letters", bad)
				}
			}
			ws := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
			if !lo.Equal(ws) || hi.After(ws.Add(2*time.Second)) {
				t.Fatalf("timestamps %s-%s, want within 2s of %s", lo, hi, ws)
			}
			// #192: 4KB of filler makes lines over 4KB, which Logpond
			// writes in 2,048-row groups. Every row is in the first of the
			// segment's two files (#204).
			var largest int64
			err = conn.Conn().QueryRowContext(ctx, `SELECT max(c) FROM (
				SELECT row_group_id, max(start + count) - min(start) AS c
				FROM pragma_storage_info('a.events') WHERE column_name = 'timestamp' AND segment_type <> 'VALIDITY' GROUP BY row_group_id
				UNION ALL
				SELECT row_group_id, max(start + count) - min(start) AS c
				FROM pragma_storage_info('b.events') WHERE column_name = 'timestamp' AND segment_type <> 'VALIDITY' GROUP BY row_group_id)`).Scan(&largest)
			if err != nil {
				t.Fatal(err)
			}
			if largest != 2048 {
				t.Fatalf("largest row group %d rows, want 2,048", largest)
			}
		})
	}
}

func TestRunRefusesExistingFile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	opts := options{
		Out: dir, Start: time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC), Window: time.Hour,
		Span: time.Second, Rate: 10, MessageBytes: 64, Filler: "repeat", Services: 8, Method: "sql", Seed: 1,
		MemoryLimit: "64MB", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if _, _, err := run(ctx, opts); err != nil {
		t.Fatal(err)
	}
	if _, _, err := run(ctx, opts); err == nil {
		t.Fatal("second run over the same file succeeded")
	}
}

// TestRunAttrsM173 checks -attrs m173 (#322): every row has the read
// harness's k and request_id in its attributes and raw line, about 1%
// of messages hold needle173, and the appender refuses it.
func TestRunAttrsM173(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	opts := options{
		Out: dir, Start: time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC), Window: time.Hour,
		Span: 10 * time.Second, Rate: 1000, MessageBytes: 256, Filler: "words", Method: "sql", Seed: 1,
		Services: 4, Source: "default", MemoryLimit: "256MB", Attrs: "m173",
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	path, rows, err := run(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	if rows != 10000 {
		t.Fatalf("rows = %d, want 10000", rows)
	}
	conn, err := duckdb.Open(ctx, path, "256MB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var n, k3, ids, rawOK, needles int64
	err = conn.Conn().QueryRowContext(ctx, `SELECT count(*),
		count(*) FILTER (WHERE json_extract(attributes, '$.k')::INTEGER = 3),
		count(DISTINCT json_extract_string(attributes, '$.request_id')),
		count(*) FILTER (WHERE json_extract_string(left(rest, message_at) || '"' || message || '"' || substr(rest, message_at + 1), '$.request_id') = json_extract_string(attributes, '$.request_id')
			AND line_bytes = strlen(rest) + strlen(message) + 2),
		count(*) FILTER (WHERE message LIKE '% needle173 filler=%')
		FROM events`).Scan(&n, &k3, &ids, &rawOK, &needles)
	if err != nil {
		t.Fatal(err)
	}
	if n != 10000 || k3 != 1250 || ids != 10000 || rawOK != 10000 {
		t.Fatalf("rows %d, k=3 %d, request ids %d, raw matching %d; want 10000, 1250, 10000, 10000", n, k3, ids, rawOK)
	}
	if needles < 50 || needles > 150 {
		t.Fatalf("%d of 10,000 messages hold needle173, want about 100", needles)
	}

	opts.Out, opts.Method = t.TempDir(), "appender"
	if _, _, err := run(ctx, opts); err == nil {
		t.Fatal("-attrs m173 with -method appender succeeded")
	}
}

// TestRowGroupRows checks that the row group follows the whole line's
// size, not the filler's (#192).
func TestRowGroupRows(t *testing.T) {
	for _, c := range []struct{ msg, want int }{{500, 16384}, {1000, 14336}, {4096, 2048}, {32768, 2048}} {
		got := rowGroupRows(options{MessageBytes: c.msg, Services: 4, Filler: "repeat", Seed: 1})
		if got != c.want {
			t.Errorf("-message-bytes %d: %d rows, want %d", c.msg, got, c.want)
		}
	}
	if got := rowGroupRows(options{MessageBytes: 4096, RowGroupRows: 6144, Filler: "repeat"}); got != 6144 {
		t.Errorf("explicit rows = %d", got)
	}
}
