package api

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
	"github.com/go-chi/chi/v5"
)

// Export of the current search as NDJSON or CSV (PRD §7.12.6, §13.27).
// The response streams rows as the executor reads them and stops at
// query.ExportMaxRows. Whether the export was cut short is known before
// the first byte is written and sent in the X-Logpond-Export-Truncated
// header.

func init() {
	registerRoutes(func(s *Server, r chi.Router) {
		r.Get("/api/query/export", s.handleQueryExport)
	})
}

const (
	// exportFlushEvery is how many rows are written between flushes, so
	// a slow download still makes progress without a flush per row.
	exportFlushEvery = 500
	// exportTruncatedHeader is "true" when the search matched more rows
	// than the cap, "false" when the export holds every matching row.
	exportTruncatedHeader = "X-Logpond-Export-Truncated"
	// exportWarningHeader names the open segments an export skipped
	// because they cannot be read while the disk is full (#144).
	exportWarningHeader = "X-Logpond-Warning"
	// exportRowCapHeader is the cap the export was cut at.
	exportRowCapHeader = "X-Logpond-Export-Row-Cap"
)

// exportWriteTimeout is how long one chunk of an export may take to
// write before the download fails (as the audit export's deadline).
var exportWriteTimeout = 5 * time.Minute

// exportCoreColumns are the CSV columns before the attribute columns.
var exportCoreColumns = []string{"timestamp", "level", "service", "host", "source", "message"}

// exportEvent is one NDJSON line: the §13.4 event object, with the
// attributes copied through as stored so numbers keep their precision.
type exportEvent struct {
	Timestamp  string          `json:"timestamp"`
	Service    *string         `json:"service"`
	Level      *string         `json:"level"`
	Message    *string         `json:"message"`
	Host       *string         `json:"host"`
	Source     string          `json:"source"`
	Attributes json.RawMessage `json:"attributes"`
	Raw        string          `json:"raw"`
}

func (s *Server) handleQueryExport(w http.ResponseWriter, r *http.Request) {
	params := r.URL.Query()

	format := params.Get("format")
	if format == "" {
		format = "ndjson"
	}
	if format != "ndjson" && format != "csv" {
		writeError(w, http.StatusBadRequest, "bad_request", "format must be ndjson or csv", map[string]any{"field": "format"})
		return
	}

	from, ferr := time.Parse(time.RFC3339Nano, params.Get("from"))
	to, terr := time.Parse(time.RFC3339Nano, params.Get("to"))
	if params.Get("from") == "" || params.Get("to") == "" || ferr != nil || terr != nil {
		writeError(w, http.StatusBadRequest, "invalid_time_range", "from and to are required RFC 3339 timestamps", nil)
		return
	}

	var sortKeys []query.SortKey
	switch params.Get("sort") {
	case "", "desc":
	case "asc":
		sortKeys = []query.SortKey{{Field: "timestamp", Order: "asc"}}
	default:
		writeError(w, http.StatusBadRequest, "bad_request", "sort must be asc or desc", map[string]any{"field": "sort"})
		return
	}

	req := query.Request{
		From:         from.UTC(),
		To:           to.UTC(),
		Sort:         sortKeys,
		Limit:        query.ExportMaxRows,
		MaxTimeRange: s.maxTimeRange,
	}
	if q := strings.TrimSpace(params.Get("q")); q != "" {
		pres, err := parser.Parse(q)
		if err != nil {
			var pe parser.ParseError
			if errors.As(err, &pe) {
				writeError(w, http.StatusBadRequest, "invalid_query_syntax", pe.Msg, map[string]any{"column": pe.Col})
				return
			}
			writeError(w, http.StatusBadRequest, "invalid_query_syntax", err.Error(), nil)
			return
		}
		req.Filter = pres.Filter
		req.Search = pres.Search
	}

	if s.executor == nil {
		writeError(w, http.StatusServiceUnavailable, "internal_error", "query executor not configured", nil)
		return
	}

	// Open segments that cannot be read while the disk is full are
	// skipped and named in a header; one that becomes unavailable during
	// the export fails it (#144).
	unavailable := s.executor.UnavailableNow()
	r = r.WithContext(query.WithExportUnavailable(r.Context(), unavailable))

	// Choose the export's rows before writing anything (#230), so
	// request errors still get the §13.1 envelope and the truncation
	// flag can go in a header. The CSV's first pass, which collects its
	// attribute columns, also runs before the headers. Both passes read
	// the rows chosen here, so the second writes exactly the rows whose
	// attributes the first collected (#217).
	x, err := s.executor.PrepareExport(r.Context(), req)
	if err != nil {
		s.writeQueryError(w, err)
		return
	}
	defer x.Close()
	var attrKeys []string
	if format == "csv" {
		attrKeys, err = exportCSVKeys(r, x)
		if err != nil {
			s.writeQueryError(w, err)
			return
		}
		if afterCSVKeys != nil {
			afterCSVKeys()
		}
	}

	h := w.Header()
	h.Set(exportTruncatedHeader, strconv.FormatBool(x.Truncated()))
	h.Set(exportRowCapHeader, strconv.Itoa(query.ExportMaxRows))
	if skipped := exportSkipped(unavailable, x.Skipped()); len(skipped) > 0 {
		h.Set(exportWarningHeader, "segment_unavailable; segments="+strings.Join(skipped, ","))
	}
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, exportFilename(req.From, req.To, format)))
	if format == "csv" {
		h.Set("Content-Type", "text/csv; charset=utf-8")
	} else {
		h.Set("Content-Type", "application/x-ndjson")
	}
	w.WriteHeader(http.StatusOK)

	bw := bufio.NewWriterSize(w, 32<<10)
	rc := http.NewResponseController(w)
	// A client that stops reading would block the export, and the
	// segments it holds, for as long as its connection lives; each write
	// deadline gives the next chunk exportWriteTimeout (#230).
	deadline := func() error {
		if err := rc.SetWriteDeadline(time.Now().Add(exportWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		return nil
	}
	if err := deadline(); err != nil {
		s.abortExport(err)
	}
	written := 0
	flush := func() error {
		if err := deadline(); err != nil {
			return err
		}
		if err := bw.Flush(); err != nil {
			return err
		}
		if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		return nil
	}

	var emit func(query.ResultEvent) error
	var cw *csv.Writer
	if format == "csv" {
		cw = csv.NewWriter(bw)
		header := append([]string{}, exportCoreColumns...)
		for _, k := range attrKeys {
			header = append(header, "attributes."+k)
		}
		if err := cw.Write(header); err != nil {
			s.abortExport(err)
		}
		record := make([]string, len(header))
		emit = func(ev query.ResultEvent) error {
			exportCSVRecord(record, ev, attrKeys)
			return cw.Write(record)
		}
	} else {
		enc := json.NewEncoder(bw)
		enc.SetEscapeHTML(false)
		emit = func(ev query.ResultEvent) error {
			return enc.Encode(toExportEvent(ev))
		}
	}

	_, err = x.Stream(r.Context(), query.StreamAll, func(ev query.ResultEvent) error {
		if err := emit(ev); err != nil {
			return err
		}
		written++
		if written%exportFlushEvery == 0 {
			if cw != nil {
				cw.Flush()
			}
			return flush()
		}
		return nil
	})
	if err == nil && cw != nil {
		cw.Flush()
		err = cw.Error()
	}
	if err == nil {
		err = flush()
	}
	if err != nil {
		s.abortExport(err)
	}
}

// abortExport ends a response whose status line is already sent. The
// connection is dropped instead of ending the body cleanly, so a client
// sees a failed download rather than a short file that looks complete.
func (s *Server) abortExport(err error) {
	s.logger.Warn("export aborted", "err", err)
	panic(http.ErrAbortHandler)
}

// afterCSVKeys, when set by a test, runs between the CSV export's two
// passes. It is an unsynchronized package variable: tests that set it
// must not run in parallel.
var afterCSVKeys func()

// exportCSVKeys is the CSV export's first pass: it reads the attributes
// of the rows the export holds, in no particular order, and returns the
// sorted union of their flattened attribute keys.
func exportCSVKeys(r *http.Request, x *query.Export) ([]string, error) {
	seen := map[string]bool{}
	err := x.EachAttributes(r.Context(), func(ev query.ResultEvent) error {
		for k := range exportFlatAttributes(ev.Attributes) {
			seen[k] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, nil
}

// exportFlatAttributes flattens an attributes object into dotted paths
// (`{"http":{"status":500}}` becomes `http.status`), the way the result
// rows show them. Leaf values are kept as decoded (json.Number for
// numbers). Arrays are leaves. Invalid JSON yields no attributes.
func exportFlatAttributes(raw string) map[string]any {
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

// exportCSVRecord fills record with one row: the core columns, then one
// column per attribute key (empty when the row lacks it).
func exportCSVRecord(record []string, ev query.ResultEvent, keys []string) {
	record[0] = ev.Timestamp.UTC().Format(time.RFC3339Nano)
	record[1] = exportCSVText(ev.Level.String)
	record[2] = exportCSVText(ev.Service.String)
	record[3] = exportCSVText(ev.Host.String)
	record[4] = exportCSVText(ev.Source)
	record[5] = exportCSVText(ev.Message.String)
	if len(keys) == 0 {
		return
	}
	attrs := exportFlatAttributes(ev.Attributes)
	for i, k := range keys {
		record[len(exportCoreColumns)+i] = exportCSVValue(attrs[k])
	}
}

// exportCSVValue renders one attribute value as a CSV cell: strings as
// text, numbers and booleans as written, null and missing as empty, and
// arrays or empty objects as compact JSON.
func exportCSVValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return exportCSVText(x)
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
	return exportCSVText(strings.TrimRight(buf.String(), "\n"))
}

// exportCSVText guards a text cell against spreadsheet formula
// injection: log text is written by whoever sends logs, and a cell that
// starts with =, +, -, @, tab or carriage return would run as a formula
// when the file is opened in a spreadsheet. Such cells get a leading
// apostrophe (OWASP's recommendation). Numbers are never text cells.
func exportCSVText(s string) string {
	if s == "" {
		return s
	}
	switch s[0] {
	case '=', '+', '-', '@', '\t', '\r':
		return "'" + s
	}
	return s
}

func toExportEvent(ev query.ResultEvent) exportEvent {
	out := exportEvent{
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

// exportFilename names the download after the time range, in UTC:
// logpond-20260512T100000Z-20260512T110000Z.ndjson.
func exportFilename(from, to time.Time, format string) string {
	const layout = "20060102T150405Z"
	return fmt.Sprintf("logpond-%s-%s.%s", from.UTC().Format(layout), to.UTC().Format(layout), format)
}

// exportSkipped is the sorted union of the segments unavailable when the
// export started and those it left out because the segment manager does
// not hold them (#230).
func exportSkipped(unavailable, skipped []string) []string {
	if len(skipped) == 0 {
		return unavailable
	}
	out := slices.Clone(unavailable)
	for _, id := range skipped {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}
