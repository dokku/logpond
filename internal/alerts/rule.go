// Package alerts checks the alerts set on saved queries (PRD §7.13):
// on a schedule it counts each enabled alert's query over its window,
// moves the alert between "ok" and "triggered", and sends one
// notification per change by webhook or by script.
package alerts

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/query/parser"
)

// Comparators and delivery kinds.
const (
	ComparatorAbove = "above"
	ComparatorBelow = "below"
	DeliveryWebhook = "webhook"
	DeliveryScript  = "script"
)

// Limits on a rule.
const (
	MinWindow       = time.Minute
	MaxThreshold    = 1_000_000_000
	maxTargetLength = 2048
)

// FieldError is a validation error that names the offending request
// field, for the API's error details.
type FieldError struct {
	Field string
	Msg   string
}

func (e *FieldError) Error() string { return e.Field + ": " + e.Msg }

func fieldErr(field, format string, args ...any) error {
	return &FieldError{Field: field, Msg: fmt.Sprintf(format, args...)}
}

// ParseWindow parses an alert window such as "5m", "1h" or "1d".
func ParseWindow(s string) (time.Duration, error) {
	d, err := config.ParseDuration(strings.TrimSpace(s))
	if err != nil {
		return 0, err
	}
	return d, nil
}

// NormalizeRule trims and checks a rule. maxWindow is
// query.max_time_range; zero leaves the window uncapped. The rule's
// target is checked as a webhook URL or a script path.
func NormalizeRule(r catalog.AlertRule, maxWindow time.Duration) (catalog.AlertRule, error) {
	r.Comparator = strings.ToLower(strings.TrimSpace(r.Comparator))
	r.Delivery = strings.ToLower(strings.TrimSpace(r.Delivery))
	r.Window = strings.TrimSpace(r.Window)
	r.Target = strings.TrimSpace(r.Target)

	switch r.Comparator {
	case ComparatorAbove, ComparatorBelow:
	default:
		return r, fieldErr("comparator", "must be above or below")
	}
	if r.Threshold < 0 || r.Threshold > MaxThreshold {
		return r, fieldErr("threshold", "must be between 0 and %d", MaxThreshold)
	}
	if r.Comparator == ComparatorBelow && r.Threshold == 0 {
		return r, fieldErr("threshold", "must be 1 or more with below (a count is never below 0)")
	}
	w, err := ParseWindow(r.Window)
	if err != nil || w <= 0 {
		return r, fieldErr("window", "invalid duration %q (want a duration such as 5m, 1h or 1d)", r.Window)
	}
	if w < MinWindow {
		return r, fieldErr("window", "must be at least %s", MinWindow)
	}
	if maxWindow > 0 && w > maxWindow {
		return r, fieldErr("window", "must be at most query.max_time_range (%s)", maxWindow)
	}
	switch r.Delivery {
	case DeliveryWebhook:
		if err := ValidateWebhookURL(r.Target); err != nil {
			return r, &FieldError{Field: "target", Msg: err.Error()}
		}
	case DeliveryScript:
		if err := ValidateScriptPath(r.Target); err != nil {
			return r, &FieldError{Field: "target", Msg: err.Error()}
		}
	default:
		return r, fieldErr("delivery", "must be webhook or script")
	}
	return r, nil
}

// ValidateWebhookURL accepts absolute http and https URLs only.
func ValidateWebhookURL(s string) error {
	if s == "" {
		return errors.New("a webhook URL is required")
	}
	if len(s) > maxTargetLength {
		return fmt.Errorf("is longer than %d characters", maxTargetLength)
	}
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("must be an http or https URL")
	}
	return nil
}

// ValidateScriptPath accepts an absolute, normalized path to an
// executable regular file, as the archive script backend does (PRD
// §7.9.3).
func ValidateScriptPath(p string) error {
	if p == "" {
		return errors.New("a script path is required")
	}
	if len(p) > maxTargetLength {
		return fmt.Errorf("is longer than %d characters", maxTargetLength)
	}
	if !filepath.IsAbs(p) {
		return errors.New("must be an absolute path")
	}
	if filepath.Clean(p) != p {
		return errors.New("must be normalized (no .., no //, no trailing /)")
	}
	fi, err := os.Stat(p)
	if err != nil {
		return errors.New("does not exist or cannot be read")
	}
	if !fi.Mode().IsRegular() {
		return errors.New("is not a regular file")
	}
	if fi.Mode().Perm()&0o111 == 0 {
		return errors.New("is not executable")
	}
	return nil
}

// RedactURL shortens a webhook URL to its scheme and host, so logs and
// lists never show a token in the path, query or user info. It differs
// from config.RedactURL, the secret:"url" rule for config values, which
// keeps the path and query names (#262).
func RedactURL(s string) string {
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return "(invalid URL)"
	}
	out := u.Scheme + "://" + u.Host
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		out += "/…"
	}
	return out
}

// Matches reports whether count meets the rule.
func Matches(comparator string, threshold, count int64) bool {
	if comparator == ComparatorBelow {
		return count < threshold
	}
	return count > threshold
}

// savedQueryBody is the part of a stored saved query the evaluator
// reads. The saved time_range is ignored: an alert counts over its own
// window.
type savedQueryBody struct {
	Q       string            `json:"q"`
	Filter  json.RawMessage   `json:"filter"`
	Filters []json.RawMessage `json:"filters"`
	Search  string            `json:"search"`
}

// QueryText is the saved query's search-bar text, or "" when it has
// none.
func QueryText(queryJSON string) string {
	var b savedQueryBody
	_ = json.Unmarshal([]byte(queryJSON), &b)
	return strings.TrimSpace(b.Q)
}

// BuildRequest turns a stored saved query into a count request over
// [from, to]. It accepts the same q, filter, filters and search fields
// as POST /api/query/count (§13.5).
func BuildRequest(queryJSON string, from, to time.Time, maxRange time.Duration) (query.Request, error) {
	var b savedQueryBody
	if err := json.Unmarshal([]byte(queryJSON), &b); err != nil {
		return query.Request{}, fmt.Errorf("saved query is not valid JSON: %w", err)
	}
	req := query.Request{From: from.UTC(), To: to.UTC(), Search: b.Search, MaxTimeRange: maxRange}
	switch {
	case strings.TrimSpace(b.Q) != "":
		// A stored query: an over-limit wildcard word is its literal
		// text rather than an error, so the alert keeps running (#321).
		res, err := parser.ParseStored(b.Q)
		if err != nil {
			return req, fmt.Errorf("invalid query: %w", err)
		}
		req.Filter = res.Filter
		// Each side's terms are written again (#321).
		req.Search = query.JoinSearch(req.Search, res.Search)
	case len(b.Filter) > 0 && string(b.Filter) != "null":
		n, err := query.UnmarshalNode(b.Filter)
		if err != nil {
			return req, fmt.Errorf("invalid filter: %w", err)
		}
		req.Filter = n
	case len(b.Filters) > 0:
		nodes := make([]query.Node, 0, len(b.Filters))
		for i, raw := range b.Filters {
			n, err := query.UnmarshalNode(raw)
			if err != nil {
				return req, fmt.Errorf("invalid filters[%d]: %w", i, err)
			}
			nodes = append(nodes, n)
		}
		req.Filter = query.Group{Op: query.OpAnd, Children: nodes}
	}
	return req, nil
}
