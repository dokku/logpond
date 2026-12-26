package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/reader"
)

// Exit codes of `logpond read` (documented in docs/reading-segments.md).
const (
	exitReadError = 1 // reading failed (DuckDB error, out of memory, write error)
	exitUsage     = 2 // bad flag, bad time bound or bad query
	exitInput     = 3 // missing path, not a Parquet file, not a Logpond segment
)

// exitError carries a process exit code out of a subcommand.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }
func (e *exitError) Unwrap() error { return e.err }

const readUsage = `Usage: logpond read [flags] <file|dir|glob>... ['<query>']

Reads sealed or archived Parquet segments without a running service,
catalog or config file, and prints the events that match a search query.

Paths may be Parquet files, segment manifests, directories (searched
recursively for *.parquet) or quoted glob patterns. When --query is not
given and there are two or more arguments, a last argument that is not
an existing path is the query.

Flags:
`

// visibleError writes the control characters of an error's text as
// escapes (#414). The text can hold names and values from the files read
// and from their manifests, which must not send commands to a terminal.
type visibleError struct{ err error }

func (e visibleError) Error() string { return reader.VisibleText(e.err.Error()) }
func (e visibleError) Unwrap() error { return e.err }

// runRead implements `logpond read`.
func runRead(args []string, stdout, stderr io.Writer) error {
	err := readCommand(args, stdout, stderr)
	var ee *exitError
	if errors.As(err, &ee) {
		return &exitError{code: ee.code, err: visibleError{ee.err}}
	}
	return err
}

// readCommand is runRead with errors as they are.
func readCommand(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("read", flag.ContinueOnError)
	// The flag package prints a bad flag as it is, and a glob can turn a
	// file name into one. The error is returned, so nothing is lost.
	fs.SetOutput(io.Discard)
	var q string
	fs.StringVar(&q, "query", "", "search query, in the search bar's syntax")
	fs.StringVar(&q, "q", "", "shorthand for --query")
	from := fs.String("from", "", "earliest event time: RFC 3339, YYYY-MM-DD, or a duration ago such as 2h or 7d")
	to := fs.String("to", "", "latest event time, same forms as --from")
	limit := fs.Int("limit", 100, "most events to print; 0 prints every match")
	sortOrder := fs.String("sort", "desc", "timestamp order: desc (newest first, as the search view) or asc")
	format := fs.String("format", reader.FormatText, "output format: text, json (NDJSON) or csv")
	memLimit := fs.String("memory-limit", "", "DuckDB memory limit (default 64MB, or more when a file needs it)")
	color := fs.String("color", "auto", "color levels in text output: auto, always or never")
	fs.Usage = func() {
		fmt.Fprint(stderr, readUsage)
		fs.SetOutput(stderr)
		fs.PrintDefaults()
		fs.SetOutput(io.Discard)
	}

	// Flags may come before or after the paths.
	var positional []string
	rest := args
	for {
		before := rest
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil
			}
			return &exitError{code: exitUsage, err: err}
		}
		rest = fs.Args()
		if len(rest) == 0 {
			break
		}
		if consumed := len(before) - len(rest); consumed > 0 && before[consumed-1] == "--" {
			positional = append(positional, rest...) // everything after -- is a path or the query
			break
		}
		positional = append(positional, rest[0])
		rest = rest[1:]
	}

	usage := func(format string, a ...any) error {
		return &exitError{code: exitUsage, err: fmt.Errorf(format, a...)}
	}
	if q == "" && len(positional) >= 2 && !reader.LooksLikePath(positional[len(positional)-1]) {
		q = positional[len(positional)-1]
		positional = positional[:len(positional)-1]
	}
	if len(positional) == 0 {
		fs.Usage()
		return usage("read: no segment files given")
	}
	now := time.Now().UTC()
	fromT, err := parseReadTime(*from, now)
	if err != nil {
		return usage("read: --from: %v", err)
	}
	toT, err := parseReadTime(*to, now)
	if err != nil {
		return usage("read: --to: %v", err)
	}
	if !fromT.IsZero() && !toT.IsZero() && toT.Before(fromT) {
		return usage("read: --to is before --from")
	}
	if *limit < 0 {
		return usage("read: --limit must be 0 or more")
	}
	if *sortOrder != "asc" && *sortOrder != "desc" {
		return usage("read: --sort must be asc or desc")
	}
	switch *format {
	case reader.FormatText, reader.FormatJSON, reader.FormatCSV:
	default:
		return usage("read: --format must be text, json or csv")
	}
	duckLimit := ""
	if *memLimit != "" {
		memBytes, err := config.ParseSize(*memLimit)
		if err != nil || memBytes <= 0 {
			return usage("read: --memory-limit %q is not a size such as 64MB", *memLimit)
		}
		duckLimit = fmt.Sprintf("%dKB", max(memBytes/1000, 1))
	}
	useColor := false
	switch *color {
	case "always":
		useColor = true
	case "never":
	case "auto":
		useColor = isTerminal(stdout) && os.Getenv("NO_COLOR") == ""
	default:
		return usage("read: --color must be auto, always or never")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	r, err := reader.Open(ctx, reader.Options{
		Paths:       positional,
		Query:       q,
		From:        fromT,
		To:          toT,
		Desc:        *sortOrder == "desc",
		MemoryLimit: duckLimit,
	})
	if err != nil {
		switch {
		case reader.IsQueryError(err):
			return &exitError{code: exitUsage, err: fmt.Errorf("read: %w", err)}
		case reader.IsInputError(err):
			return &exitError{code: exitInput, err: fmt.Errorf("read: %w", err)}
		}
		return &exitError{code: exitReadError, err: fmt.Errorf("read: %w", err)}
	}
	defer r.Close()

	if _, err := r.Write(ctx, stdout, reader.WriteOptions{Format: *format, Limit: *limit, Color: useColor}); err != nil {
		if errors.Is(err, syscall.EPIPE) {
			return nil // the reader of a pipe went away, as with `| head`
		}
		if ctx.Err() != nil {
			return &exitError{code: exitReadError, err: fmt.Errorf("read: interrupted")}
		}
		return &exitError{code: exitReadError, err: fmt.Errorf("read: %w", err)}
	}
	return nil
}

// parseReadTime parses a --from/--to value: RFC 3339 (with or without
// fractional seconds or a zone; no zone means UTC), a date (midnight
// UTC), or a duration ago (2h, 30m, 7d). Empty is the zero time.
func parseReadTime(s string, now time.Time) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, nil
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999", "2006-01-02T15:04", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	if d, err := config.ParseDuration(s); err == nil && d > 0 {
		return now.Add(-d), nil
	}
	return time.Time{}, fmt.Errorf("%q is not an RFC 3339 time, a date or a duration such as 2h", s)
}

// isTerminal reports whether w is a character device, such as a
// terminal.
func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}
