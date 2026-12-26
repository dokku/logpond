// Package measure143 holds the measurement behind
// docs/internals/notes/143-body-storage.md: the same events stored as
// Logpond stores them (split: the message once, and the rest of the
// line), with the whole line beside the message (whole, the layout
// before #394), with one body, and with a preview in the segment and
// the body in a file beside it. It has no
// code outside its test, which builds only with the measure143 tag:
//
//	go test -tags measure143 ./internal/measure143 -run Measure143 -v \
//	  -m143-dir /some/dir -m143-size 1024 -m143-rows 3600000 -m143-layout split
package measure143
