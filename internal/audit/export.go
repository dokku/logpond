package audit

import (
	"strconv"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// Export limits (section 14a): one export at a time server-wide, read
// in keyset batches, capped in rows.
const (
	ExportBatch   = 1000
	ExportMaxRows = 100000
)

// CSVHeader is the export's column row.
var CSVHeader = []string{"time", "who", "actor_kind", "method", "token", "ip", "action", "result", "status", "code", "target_type", "target", "request", "details"}

// CSVRecord renders one event as an export row, every cell made safe
// for spreadsheets.
func CSVRecord(e catalog.AuditEvent) []string {
	status := ""
	if e.Status != 0 {
		status = strconv.Itoa(e.Status)
	}
	cells := []string{
		e.At.UTC().Format(time.RFC3339), e.ActorName, e.ActorKind, e.AuthMethod, e.TokenName, e.ClientIP,
		e.Action, e.Outcome, status, e.ErrorCode, e.TargetType, e.TargetName, e.Request, e.DetailsJSON,
	}
	for i, c := range cells {
		cells[i] = SafeCell(c)
	}
	return cells
}

// SafeCell prefixes a cell that a spreadsheet would read as a formula
// (OWASP CSV injection rule): names are chosen by users, and anyone can
// type a username at sign-in.
func SafeCell(s string) string {
	if s == "" {
		return s
	}
	switch s[0] {
	case '=', '+', '-', '@', '\t', '\r':
		return "'" + s
	}
	return s
}
