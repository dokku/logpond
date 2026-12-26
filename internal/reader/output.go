package reader

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/csvcell"
	"github.com/dokku/logpond/internal/flatattrs"
	"github.com/dokku/logpond/internal/query"
)

// Formats the read command writes.
const (
	FormatText = "text"
	FormatJSON = "json"
	FormatCSV  = "csv"
)

// WriteOptions configures Write.
type WriteOptions struct {
	Format string
	Limit  int  // <= 0: no limit
	Color  bool // text only: color the level
}

// csvCoreColumns matches the search view's CSV export.
var csvCoreColumns = []string{"timestamp", "level", "service", "host", "source", "message"}

// flushEvery bounds how many rows sit in the output buffer, so a slow
// reader at the other end of a pipe sees rows as they are read.
const flushEvery = 500

// Write reads every matching event and writes it to w in the chosen
// format, returning the number of events written.
func (r *Reader) Write(ctx context.Context, w io.Writer, opts WriteOptions) (int, error) {
	bw := bufio.NewWriterSize(w, 32<<10)
	var emit func(query.ResultEvent) error
	var cw *csv.Writer
	switch opts.Format {
	case "", FormatText:
		emit = func(ev query.ResultEvent) error {
			_, err := bw.WriteString(textLine(ev, opts.Color))
			return err
		}
	case FormatJSON:
		enc := json.NewEncoder(bw)
		enc.SetEscapeHTML(false)
		emit = func(ev query.ResultEvent) error { return enc.Encode(toJSONEvent(ev)) }
	case FormatCSV:
		// A first pass collects the attribute columns, as the search
		// view's CSV export does; it reads only timestamps and
		// attributes and holds only the set of names.
		c := flatattrs.NewCollector()
		if _, err := r.Each(ctx, AttributesOnly, opts.Limit, func(ev query.ResultEvent) error {
			c.Add(ev.Attributes)
			return nil
		}); err != nil {
			return 0, err
		}
		cols := c.Columns()
		cw = csv.NewWriter(bw)
		header := append([]string{}, csvCoreColumns...)
		for _, k := range cols.Names() {
			header = append(header, "attributes."+k)
		}
		if err := cw.Write(header); err != nil {
			return 0, err
		}
		record := make([]string, len(header))
		emit = func(ev query.ResultEvent) error {
			csvRecord(record, ev, cols)
			return cw.Write(record)
		}
	default:
		return 0, fmt.Errorf("unknown format %q (want text, json or csv)", opts.Format)
	}

	written := 0
	n, err := r.Each(ctx, AllColumns, opts.Limit, func(ev query.ResultEvent) error {
		if err := emit(ev); err != nil {
			return err
		}
		written++
		if written%flushEvery != 0 {
			return nil
		}
		if cw != nil {
			cw.Flush()
		}
		return bw.Flush()
	})
	if cw != nil {
		cw.Flush()
		if err == nil {
			err = cw.Error()
		}
	}
	if ferr := bw.Flush(); err == nil {
		err = ferr
	}
	return n, err
}

// textLine renders one event like a row of the search view's result
// list: time, level, service, host and message. An event without a
// message shows its raw line instead. Control characters in the event's
// text are written visibly (VisibleText).
func textLine(ev query.ResultEvent, color bool) string {
	var b strings.Builder
	b.WriteString(ev.Timestamp.UTC().Format("2006-01-02T15:04:05.000000Z"))
	if ev.Level.Valid && ev.Level.String != "" {
		b.WriteByte(' ')
		label := fmt.Sprintf("%-5s", VisibleText(strings.ToUpper(ev.Level.String)))
		if color {
			label = levelColor(ev.Level.String) + label + "\x1b[0m"
		}
		b.WriteString(label)
	}
	for _, f := range []struct {
		s     string
		valid bool
	}{{ev.Service.String, ev.Service.Valid}, {ev.Host.String, ev.Host.Valid}} {
		if f.valid && f.s != "" {
			b.WriteByte(' ')
			b.WriteString(VisibleText(f.s))
		}
	}
	msg := ev.Message.String
	if !ev.Message.Valid || msg == "" {
		msg = ev.Raw
	}
	if msg != "" {
		b.WriteByte(' ')
		b.WriteString(VisibleText(strings.TrimRight(msg, "\r\n")))
	}
	b.WriteByte('\n')
	return b.String()
}

// VisibleText writes the control characters of s (C0 but tab, DEL and
// C1) as escapes: a newline as `\n`, a carriage return as `\r` and the
// rest as `\x1b` or `\u009b`. Log text could otherwise send escape
// sequences to the reader's terminal, and a NUL makes grep treat the
// output as binary (#406). A byte that is not UTF-8, which a file name
// can hold, is written as `\x9b`: some terminals take it for a C1
// control (#414). A backslash in s is written as it is.
func VisibleText(s string) string {
	if strings.IndexFunc(s, hiddenControl) < 0 && utf8.ValidString(s) {
		return s
	}
	var b strings.Builder
	for i, r := range s {
		if r == utf8.RuneError {
			if _, size := utf8.DecodeRuneInString(s[i:]); size == 1 {
				fmt.Fprintf(&b, `\x%02x`, s[i])
				continue
			}
		}
		switch {
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case !hiddenControl(r):
			b.WriteRune(r)
		case r < utf8.RuneSelf:
			fmt.Fprintf(&b, `\x%02x`, r)
		default:
			fmt.Fprintf(&b, `\u%04x`, r)
		}
	}
	return b.String()
}

func hiddenControl(r rune) bool { return r != '\t' && unicode.IsControl(r) }

func levelColor(level string) string {
	switch strings.ToLower(level) {
	case "error":
		return "\x1b[31m"
	case "warn":
		return "\x1b[33m"
	case "info":
		return "\x1b[32m"
	}
	return "\x1b[2m"
}

// jsonEvent is one NDJSON line, the shape of the search view's NDJSON
// export (PRD §13.27).
type jsonEvent struct {
	Timestamp  string          `json:"timestamp"`
	Service    *string         `json:"service"`
	Level      *string         `json:"level"`
	Message    *string         `json:"message"`
	Host       *string         `json:"host"`
	Source     string          `json:"source"`
	Attributes json.RawMessage `json:"attributes"`
	Raw        string          `json:"raw"`
}

func toJSONEvent(ev query.ResultEvent) jsonEvent {
	out := jsonEvent{
		Timestamp:  ev.Timestamp.UTC().Format(time.RFC3339Nano),
		Source:     ev.Source,
		Attributes: json.RawMessage("{}"),
		Raw:        ev.Raw,
	}
	if ev.Service.Valid {
		out.Service = &ev.Service.String
	}
	if ev.Level.Valid {
		out.Level = &ev.Level.String
	}
	if ev.Message.Valid {
		out.Message = &ev.Message.String
	}
	if ev.Host.Valid {
		out.Host = &ev.Host.String
	}
	if a := strings.TrimSpace(ev.Attributes); a != "" && json.Valid([]byte(a)) {
		out.Attributes = json.RawMessage(a)
	}
	return out
}

func csvRecord(record []string, ev query.ResultEvent, cols *flatattrs.Columns) {
	record[0] = ev.Timestamp.UTC().Format(time.RFC3339Nano)
	record[1] = csvcell.Safe(ev.Level.String)
	record[2] = csvcell.Safe(ev.Service.String)
	record[3] = csvcell.Safe(ev.Host.String)
	record[4] = csvcell.Safe(ev.Source)
	record[5] = csvcell.Safe(ev.Message.String)
	cols.Fill(record[len(csvCoreColumns):], ev.Attributes, csvValue)
}

func csvValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return csvcell.Safe(x)
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return ""
	}
	return csvcell.Safe(strings.TrimRight(buf.String(), "\n"))
}
