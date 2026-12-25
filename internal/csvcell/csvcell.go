// Package csvcell makes text safe to write as a cell of a CSV file. The
// search export, `logpond read` and the audit export all use it.
package csvcell

import "strings"

// Safe guards a text cell against spreadsheet formula injection: log
// text is written by whoever sends logs, and anyone can type a username
// at sign-in. A cell that starts with =, +, -, @, tab or carriage return
// would run as a formula when the file is opened in a spreadsheet, so it
// gets a leading apostrophe (OWASP's recommendation). Leading NULs are
// looked past, since a spreadsheet may drop them (#406). Numbers are
// never text cells.
func Safe(s string) string {
	t := strings.TrimLeft(s, "\x00")
	if t == "" {
		return s
	}
	switch t[0] {
	case '=', '+', '-', '@', '\t', '\r':
		return "'" + s
	}
	return s
}
