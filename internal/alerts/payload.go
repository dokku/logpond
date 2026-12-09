package alerts

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// Notification events.
const (
	EventTriggered = "triggered"
	EventRecovered = "recovered"
	EventTest      = "test"
)

// PayloadVersion is the version of the notification payload shape.
const PayloadVersion = 1

// Payload is the JSON body of a webhook notification and the stdin of
// an alert script (PRD §7.13).
type Payload struct {
	Version       int          `json:"version"`
	Event         string       `json:"event"`
	State         string       `json:"state"`
	PreviousState string       `json:"previous_state"`
	SavedQuery    PayloadQuery `json:"saved_query"`
	Rule          PayloadRule  `json:"rule"`
	Count         int64        `json:"count"`
	CountExact    bool         `json:"count_exact"`
	WindowStart   string       `json:"window_start"`
	WindowEnd     string       `json:"window_end"`
	CheckedAt     string       `json:"checked_at"`
	TriggeredAt   string       `json:"triggered_at,omitempty"`
	Link          string       `json:"link"`
	Message       string       `json:"message"`
}

// PayloadQuery names the saved query an alert watches.
type PayloadQuery struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Q    string `json:"q"`
}

// PayloadRule is the alert's rule.
type PayloadRule struct {
	Comparator string `json:"comparator"`
	Threshold  int64  `json:"threshold"`
	Window     string `json:"window"`
}

// SearchLink is the shareable search URL (PRD §7.12.1) for q over
// [from, to]. baseURL (alerts.base_url) makes it absolute; without it
// the link is a path.
func SearchLink(baseURL, q string, from, to time.Time) string {
	// Same parameter order as the search view's own URLs.
	var b strings.Builder
	b.WriteString(strings.TrimRight(baseURL, "/") + "/?")
	if q != "" {
		b.WriteString("q=" + url.QueryEscape(q) + "&")
	}
	b.WriteString("range=custom&from=" + url.QueryEscape(from.UTC().Format(time.RFC3339)) +
		"&to=" + url.QueryEscape(to.UTC().Format(time.RFC3339)) + "&sort=desc")
	return b.String()
}

// RuleLabel is a short form of a rule: "above 50 in 5m".
func RuleLabel(comparator string, threshold int64, window string) string {
	return fmt.Sprintf("%s %d in %s", comparator, threshold, window)
}

// buildPayload describes alert a in the given event. count and
// checkedAt are the check's result; for a test they are the last check's
// values, or zero and now when it has none.
func buildPayload(a catalog.SavedQueryAlert, event, state, previous string, count int64, exact bool,
	checkedAt time.Time, triggeredAt time.Time, window time.Duration, baseURL string) Payload {
	q := QueryText(a.QueryJSON)
	from := checkedAt.Add(-window)
	p := Payload{
		Version:       PayloadVersion,
		Event:         event,
		State:         state,
		PreviousState: previous,
		SavedQuery:    PayloadQuery{ID: a.SavedQueryID, Name: a.Name, Q: q},
		Rule:          PayloadRule{Comparator: a.Comparator, Threshold: a.Threshold, Window: a.Window},
		Count:         count,
		CountExact:    exact,
		WindowStart:   from.UTC().Format(time.RFC3339),
		WindowEnd:     checkedAt.UTC().Format(time.RFC3339),
		CheckedAt:     checkedAt.UTC().Format(time.RFC3339),
		Link:          SearchLink(baseURL, q, from, checkedAt),
	}
	if !triggeredAt.IsZero() {
		p.TriggeredAt = triggeredAt.UTC().Format(time.RFC3339)
	}
	countText := fmt.Sprintf("%d", count)
	if !exact {
		countText = "at least " + countText
	}
	rule := RuleLabel(a.Comparator, a.Threshold, a.Window)
	switch event {
	case EventTriggered:
		p.Message = fmt.Sprintf("%s triggered: count %s is %s %d in the last %s", a.Name, countText, a.Comparator, a.Threshold, a.Window)
	case EventRecovered:
		p.Message = fmt.Sprintf("%s recovered: count %s is no longer %s %d in the last %s", a.Name, countText, a.Comparator, a.Threshold, a.Window)
	default:
		p.Message = fmt.Sprintf("Test notification for %s (%s)", a.Name, rule)
	}
	return p
}

// env is the payload as LOGPOND_ALERT_* variables for an alert script.
func (p Payload) env() map[string]string {
	return map[string]string{
		"LOGPOND_ALERT_EVENT":            p.Event,
		"LOGPOND_ALERT_STATE":            p.State,
		"LOGPOND_ALERT_PREVIOUS_STATE":   p.PreviousState,
		"LOGPOND_ALERT_SAVED_QUERY_ID":   p.SavedQuery.ID,
		"LOGPOND_ALERT_SAVED_QUERY_NAME": p.SavedQuery.Name,
		"LOGPOND_ALERT_QUERY":            p.SavedQuery.Q,
		"LOGPOND_ALERT_COMPARATOR":       p.Rule.Comparator,
		"LOGPOND_ALERT_THRESHOLD":        fmt.Sprintf("%d", p.Rule.Threshold),
		"LOGPOND_ALERT_WINDOW":           p.Rule.Window,
		"LOGPOND_ALERT_COUNT":            fmt.Sprintf("%d", p.Count),
		"LOGPOND_ALERT_COUNT_EXACT":      fmt.Sprintf("%t", p.CountExact),
		"LOGPOND_ALERT_WINDOW_START":     p.WindowStart,
		"LOGPOND_ALERT_WINDOW_END":       p.WindowEnd,
		"LOGPOND_ALERT_CHECKED_AT":       p.CheckedAt,
		"LOGPOND_ALERT_TRIGGERED_AT":     p.TriggeredAt,
		"LOGPOND_ALERT_LINK":             p.Link,
		"LOGPOND_ALERT_MESSAGE":          p.Message,
	}
}

// args are the script's command-line arguments: the mode, then the
// same values as flags (PRD §7.9.3 passes both).
func (p Payload) args() []string {
	return []string{
		"alert",
		"--event", p.Event,
		"--state", p.State,
		"--saved-query-id", p.SavedQuery.ID,
		"--count", fmt.Sprintf("%d", p.Count),
		"--comparator", p.Rule.Comparator,
		"--threshold", fmt.Sprintf("%d", p.Rule.Threshold),
		"--window", p.Rule.Window,
	}
}
