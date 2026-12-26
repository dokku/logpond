package ui

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/facets"
	"github.com/dokku/logpond/internal/fieldpath"
	"github.com/dokku/logpond/internal/query"
)

// pageData is the top-level template data shared by every full-page
// render (layout, top bar, page body).
type pageData struct {
	Title   string
	View    string
	Archive ArchiveInfo
	Page    any
	// Auth is the sign-in state for the banner, the user menu and the
	// masthead links (#157).
	Auth authView
	// AlertsFiring is the number of triggered alerts, shown on the
	// masthead's Alerts link.
	AlertsFiring int
	// Rehydrate156 is the rehydrate dialog's data for admins on the
	// Search and Admin views (#156); nil otherwise.
	Rehydrate156 *rehydrateDialogView
	// Unopened are the open segments that need more memory to open, for
	// admins on the Admin view (#443).
	Unopened []unopenedView
	// Unreadable are the segments whose file searches cannot read, for
	// the same view (#425).
	Unreadable []query.UnreadableFile
}

// tailPage is the body of the Live tail view.
type tailPage struct {
	// RateCap is live_tail.rate_cap (#310).
	RateCap int
	// TailRows is how many rows the list keeps (#142).
	TailRows int
}

// tailRows is how many rows the live tail list keeps, newest first
// (#142); 04-tail.js trims to it.
const tailRows = 500

// searchPage is the body of the Search view.
type searchPage struct {
	// Filled when a query was already submitted via traditional form
	// (no-JS fallback). Empty on first GET.
	InitialResults *resultsView
	// URL is the search state read from the GET / query string.
	URL searchURLState
}

// adminPage is the body of the Admin view (PRD §14.4). Only the active
// tab's panes are filled.
type adminPage struct {
	Tab         string // overview|segments|facets|sources|users|audit
	Tabs        []adminTabView
	Retention   retentionView
	Archive     archiveView
	Facets      facetTableView
	Storage     storageView
	Segments    segmentsTableView
	SampleSize  int
	FacetFields []string // candidate fields for the Add-facet modal
	Users       usersPane
	Audit       auditPane
	Sources     sourcesPane // #160
}

// adminTabView is one link in the Admin tab strip.
type adminTabView struct {
	Key    string
	Label  string
	URL    string
	Active bool
}

type retentionView struct {
	// Policy is the editable policy table (#158, retention_policy.go).
	Policy     retentionPolicyView
	LastResult *retentionResultView
}

// retentionResultView shapes a single retention pass for the result
// fragment.
type retentionResultView struct {
	DryRun    bool
	Evaluated int
	Actions   []retentionActionView
	Error     string
}

type retentionActionView struct {
	SegmentID string
	Action    string
	Reason    string
	Executed  bool
	Error     string
	// Skipped is why the run left the action for the next one (#156).
	Skipped string
}

// archiveView combines static config-derived data and live probe state
// so the admin pane can render both S3 and script variants.
type archiveView struct {
	Kind         string // "s3", "script", "none"
	Detail       string
	S3           *archiveS3View
	Script       *archiveScriptView
	Capabilities archiveCapsView
	LastVerify   *verifyResultView
	LastTest     *testInvocationView
}

type archiveS3View struct {
	Endpoint string
	Bucket   string
	Prefix   string
}

type archiveScriptView struct {
	Path    string
	Timeout string
}

type archiveCapsView struct {
	Archive  string // "yes" | "no" | "unknown"
	Retrieve string
	Verify   string
}

type verifyResultView struct {
	Backend  string
	Scanned  int
	Verified int
	Orphaned []string
	Dangling []string
	Missing  []string
	Failed   []verifyFailedView
	Error    string
}

type verifyFailedView struct {
	SegmentID string
	ExitCode  int
	Note      string
}

type testInvocationView struct {
	Capabilities archiveCapsView
	Error        string
	Stdout       string
	Stderr       string
}

// facetTableView wraps the list with a "kind grouping" hint the
// template uses for editable affordances.
type facetTableView struct {
	Items []facetRowView
}

type facetRowView struct {
	Name           string
	Field          string
	DisplayLabel   string
	CardinalityCap int
	ValueType      string
	Kind           string // "builtin" or "custom"
	Source         string // "" | "config" | "ui"
	Editable       bool   // ui-source facets are fully editable
	CapEditable    bool   // builtin facets can edit cap only

	// Built-in facets (#155): the cap set from the UI (0 for none), the
	// cap set in config (0 for none), whether config overrides a UI cap,
	// and the editor's placeholder ("default 50" or "config 10").
	UICap       int
	ConfigCap   int
	Conflict    bool
	Placeholder string

	// Config custom facets (#185): whether this one hides a UI facet of
	// the same name, and that facet's field and cap.
	HiddenUI    bool
	HiddenField string
	HiddenCap   int
}

// storageView is rendered for both the initial page and the 10s
// polling fragment.
type storageView struct {
	Active     storageBucket
	Sealed     storageBucket
	Rehydrated storageBucket
	Archived   storageBucket
	TotalLocal storageBucket
	MaxSize    string
	UpdatedAt  string
}

type storageBucket struct {
	Count       int
	SizeBytes   int64
	SizeDisplay string
}

// segmentsTableView shapes the paginated segments list.
type segmentsTableView struct {
	Items   []segmentRowView
	State   string // active filter
	Offset  int
	Limit   int
	Total   int
	HasPrev bool
	HasNext bool
	PrevURL string
	NextURL string
	States  []string
}

type segmentRowView struct {
	ID          string
	State       string
	StateLabel  string
	TimeStart   string
	TimeEnd     string
	TimeRange   string
	Rows        int64
	RowsDisplay string
	SizeBytes   int64
	SizeDisplay string
	Sources     []string
	IsCurrent   bool

	// Limit is a rehydrated segment's time limit (#156); nil otherwise.
	Limit *segmentLimitView

	// Action shapes the per-row affordance the template renders.
	Action segmentActionView
}

// segmentLimitView is the caption under a rehydrated segment's state
// badge (#156): "until Dec 16, 09:12", "kept until removed" or
// "expired, evicting soon". Times are UTC like the rest of the table.
type segmentLimitView struct {
	Persistent bool
	Expired    bool
	ISO        string // RFC3339 evict_after, for <time datetime> and the dialog
	Label      string // "Dec 16, 09:12", with the year when it isn't this year
	Title      string // full timestamp with "UTC"
}

type segmentActionView struct {
	Kind     string // "archive" | "rehydrate" | "evict" | "job" | "none"
	JobID    string
	Tooltip  string
	Disabled bool
}

// jobRowView is the small fragment used to replace a segment row's
// action cell when a job is running.
type jobRowView struct {
	SegmentID string
	JobID     string
	State     string
	Progress  string
	Done      bool
	Failed    bool
	Error     string
}

// importResultView is rendered into the import modal on success/failure.
type importResultView struct {
	OK         bool
	SegmentID  string
	State      string
	Rows       int64
	SizeBytes  int64
	Overlaps   []importOverlapView
	EvictAfter string
	Persistent bool
	Error      string
}

type importOverlapView struct {
	SegmentID string
	TimeRange string
}

// resultsView shapes /ui/query output for fragments/result_list.html.
type resultsView struct {
	Events     []eventView
	NextCursor string
	RequestB64 string
	Sidebar    []facetView
	Stats      query.Stats
	// Export holds the query, exact time range and sort of the results
	// shown, for the export links (export.go).
	Export    exportSearch
	Rehydrate *rehydrateBannerView // #39, nil when the range is all local
	// Unavailable lists the open segments the search skipped because
	// they cannot be read while the disk is full (#144).
	Unavailable []string
	// NeedsMemory lists those it skipped because they need more memory
	// to open (#443).
	NeedsMemory       []string
	NeedsMemoryAdvice string
	// Wrong says which segments the search skipped because their columns
	// cannot be read, and why (#411).
	Wrong string
	// TooLarge lists the sealed segments the search skipped because
	// reading them needs more than memory_limits.sealed_reads (#173).
	TooLarge []string
	// IsAdmin is true when the viewer may use admin actions, such as
	// the rehydrate banner's button (#157).
	IsAdmin bool
}

// eventView is a flat, template-friendly projection of query.ResultEvent.
type eventView struct {
	Timestamp        time.Time
	TimestampDisplay string
	TimestampISO     string
	Service          string
	HasService       bool
	Level            string
	HasLevel         bool
	LevelClass       string
	LevelLabel       string
	Message          string
	MessagePreview   string
	HasMessage       bool
	Host             string
	HasHost          bool
	Source           string
	Raw              string
	Attributes       map[string]any
	// ID names the event for /ui/event/{id} (#142), Place where it is
	// stored, and MessageBytes is message's full length.
	ID           string
	Place        string
	MessageBytes int64
	// MessageCut is set when the page read only the start of message.
	MessageCut bool
	// Tail marks a live tail row (#142).
	Tail bool
}

// attributeRow is one line of an expanded event's attribute list.
type attributeRow struct {
	// Key is the label the row shows: the keys joined with dots.
	Key string
	// Path is the row's attribute path in the search syntax's canonical
	// form, with a key holding dots quoted (label."com.dokku.app-name"),
	// which quick filters write after `@` (#224).
	Path  string
	Value string
}

// AttributeRows flattens Attributes for display. Nested objects become
// dotted keys (`{"http":{"status_code":500}}` renders as
// `http.status_code  500`), which is also the path the search syntax uses
// (`@http.status_code:500`). Arrays render as compact JSON. Rows are
// sorted by key.
func (v eventView) AttributeRows() []attributeRow {
	rows := make([]attributeRow, 0, len(v.Attributes))
	flattenAttributes(nil, v.Attributes, &rows)
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Key != rows[j].Key {
			return rows[i].Key < rows[j].Key
		}
		return rows[i].Path < rows[j].Path
	})
	return rows
}

func flattenAttributes(keys []string, m map[string]any, rows *[]attributeRow) {
	for k, val := range m {
		path := append(keys[:len(keys):len(keys)], k)
		if nested, ok := val.(map[string]any); ok && len(nested) > 0 {
			flattenAttributes(path, nested, rows)
			continue
		}
		*rows = append(*rows, attributeRow{Key: strings.Join(path, "."), Path: fieldpath.QueryPathOf(path), Value: attributeValueString(val)})
	}
}

func attributeValueString(val any) string {
	switch x := val.(type) {
	case nil:
		return "null"
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		// Arrays, empty objects and anything else: compact JSON.
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
		return fmt.Sprint(x)
	}
}

// facetView shapes a single facet for the sidebar.
type facetView struct {
	Name  string
	Label string
	// Field is the search-syntax path a click filters on: `@a.b` for an
	// attribute facet, the column name for a core one.
	Field string
	// ValueType decides whether a clicked value is quoted (string) or
	// left bare (number, bool).
	ValueType      string
	Values         []facetValueView
	Truncated      bool
	TruncatedCount int
	SampleSegments int
	// Approximate and DistinctEstimate describe a facet computed from
	// each segment's top values (#173); Unavailable is the reason one
	// could not be computed, with UnavailableText its sentence.
	Approximate      bool
	DistinctEstimate int64
	Unavailable      string
	UnavailableText  string
	// Promotable and EditInAdmin drive the facet header menu (#154; see
	// promote.go): an admin may promote this attribute field, and may
	// open the facet on the Admin page.
	Promotable  bool
	EditInAdmin bool
}

type facetValueView struct {
	Value string
	Count int64
}

// suggestionsView is the body of /ui/search-suggest.
type suggestionsView struct {
	Items []suggestionView
}

type suggestionView struct {
	Text        string
	Kind        string
	Description string
	Count       int64
	HasCount    bool
}

// countView shapes the live count indicator response.
type countView struct {
	Count      int64
	Display    string
	LowerBound bool
	DurationMs int64
	// Skipped is set when the count left out segments: open ones
	// unreadable while the disk is full (#144) or sealed ones too large
	// for memory_limits.sealed_reads (#173).
	Skipped bool
}

// tailEventView is the body of one event row in the live tail.
type tailEventView = eventView

func toEventView(ev query.ResultEvent) eventView {
	v := eventView{
		Timestamp:        ev.Timestamp,
		TimestampDisplay: ev.Timestamp.UTC().Format("15:04:05.000"),
		TimestampISO:     ev.Timestamp.UTC().Format(time.RFC3339Nano),
		Source:           ev.Source,
		Raw:              ev.Raw,
		ID:               ev.ID,
		Place:            ev.PlaceKey(),
		MessageBytes:     ev.MessageBytes,
		MessageCut:       ev.Cut.Message > 0,
	}
	if ev.Service.Valid {
		v.Service = ev.Service.String
		v.HasService = true
	}
	if ev.Level.Valid {
		v.Level = ev.Level.String
		v.HasLevel = true
		v.LevelClass = levelClass(&ev.Level.String)
		v.LevelLabel = levelLabel(&ev.Level.String)
	}
	if ev.Message.Valid {
		v.Message = ev.Message.String
		v.MessagePreview = previewText(ev.Message.String, previewBytes)
		v.HasMessage = true
	}
	if ev.Host.Valid {
		v.Host = ev.Host.String
		v.HasHost = true
	}
	if ev.Attributes != "" {
		// UseNumber keeps integers such as large IDs exact instead of
		// rounding them through float64.
		var m map[string]any
		dec := json.NewDecoder(bytes.NewReader([]byte(ev.Attributes)))
		dec.UseNumber()
		if err := dec.Decode(&m); err == nil {
			v.Attributes = m
		}
	}
	if v.Attributes == nil {
		v.Attributes = map[string]any{}
	}
	return v
}

func toFacetViews(defs []facets.Definition, results map[string]query.FacetResult) []facetView {
	out := make([]facetView, 0, len(defs))
	for _, d := range defs {
		fr, ok := results[d.Name]
		if !ok {
			continue
		}
		fv := facetView{
			Name:             d.Name,
			Label:            d.DisplayLabel,
			Field:            facetQueryField(d),
			ValueType:        d.ValueType,
			Truncated:        fr.Truncated,
			TruncatedCount:   fr.TruncatedCount,
			SampleSegments:   fr.SampleSegments,
			Approximate:      fr.Approximate,
			DistinctEstimate: fr.DistinctEstimate,
			Unavailable:      fr.Unavailable,
		}
		switch fr.Unavailable {
		case query.FacetNotSupported:
			fv.UnavailableText = "Message and raw can't be used as facets."
		case query.FacetOutOfMemory:
			fv.UnavailableText = "Too many values to count in memory. Narrow the search or the time range."
		case query.FacetInvalidField:
			fv.UnavailableText = "This facet's field can't be searched, so it isn't counted."
		}
		for _, v := range fr.Values {
			fv.Values = append(fv.Values, facetValueView{Value: v.Value, Count: v.Count})
		}
		out = append(out, fv)
	}
	return out
}

// facetQueryField returns the search-syntax field a facet filters on.
// Facet names are not part of the query language (docs/facets.md), so
// an attribute facet maps to its `@path` and a core facet to its column.
func facetQueryField(d facets.Definition) string {
	if rest, ok := strings.CutPrefix(d.Field, query.AttributePrefix); ok {
		return "@" + rest
	}
	if d.Field != "" {
		return d.Field
	}
	return d.Name
}
