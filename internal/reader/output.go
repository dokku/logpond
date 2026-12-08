package reader

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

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
		// attributes and holds only the set of keys.
		seen := map[string]bool{}
		if _, err := r.Each(ctx, AttributesOnly, opts.Limit, func(ev query.ResultEvent) error {
			for k := range flatAttributes(ev.Attributes) {
				seen[k] = true
			}
			return nil
		}); err != nil {
			return 0, err
		}
		keys := make([]string, 0, len(seen))
		for k := range seen {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		cw = csv.NewWriter(bw)
		header := append([]string{}, csvCoreColumns...)
		for _, k := range keys {
			header = append(header, "attributes."+k)
		}
		if err := cw.Write(header); err != nil {
			return 0, err
		}
		record := make([]string, len(header))
		emit = func(ev query.ResultEvent) error {
			csvRecord(record, ev, keys)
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
// message shows its raw line instead.
func textLine(ev query.ResultEvent, color bool) string {
	var b strings.Builder
	b.WriteString(ev.Timestamp.UTC().Format("2006-01-02T15:04:05.000000Z"))
	if ev.Level.Valid && ev.Level.String != "" {
		b.WriteByte(' ')
		label := fmt.Sprintf("%-5s", strings.ToUpper(ev.Level.String))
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
			b.WriteString(f.s)
		}
	}
	msg := ev.Message.String
	if !ev.Message.Valid || msg == "" {
		msg = ev.Raw
	}
	if msg != "" {
		b.WriteByte(' ')
		b.WriteString(strings.ReplaceAll(strings.TrimRight(msg, "\r\n"), "\n", `\n`))
	}
	b.WriteByte('\n')
	return b.String()
}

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

// flatAttributes flattens nested attribute objects into dotted paths,
// as the CSV export does.
func flatAttributes(raw string) map[string]any {
	out := map[string]any{}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var attrs map[string]any
	if err := dec.Decode(&attrs); err != nil {
		return out
	}
	var walk func(prefix string, m map[string]any)
	walk = func(prefix string, m map[string]any) {
		for k, v := range m {
			if child, ok := v.(map[string]any); ok && len(child) > 0 {
				walk(prefix+k+".", child)
				continue
			}
			out[prefix+k] = v
		}
	}
	walk("", attrs)
	return out
}

func csvRecord(record []string, ev query.ResultEvent, keys []string) {
	record[0] = ev.Timestamp.UTC().Format(time.RFC3339Nano)
	record[1] = csvText(ev.Level.String)
	record[2] = csvText(ev.Service.String)
	record[3] = csvText(ev.Host.String)
	record[4] = csvText(ev.Source)
	record[5] = csvText(ev.Message.String)
	if len(keys) == 0 {
		return
	}
	attrs := flatAttributes(ev.Attributes)
	for i, k := range keys {
		record[len(csvCoreColumns)+i] = csvValue(attrs[k])
	}
}

func csvValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return csvText(x)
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
	return csvText(strings.TrimRight(buf.String(), "\n"))
}

// csvText guards a text cell against spreadsheet formula injection the
// way the CSV export does: a cell starting with =, +, -, @, tab or
// carriage return gets a leading apostrophe.
func csvText(s string) string {
	if s == "" {
		return s
	}
	switch s[0] {
	case '=', '+', '-', '@', '\t', '\r':
		return "'" + s
	}
	return s
}
