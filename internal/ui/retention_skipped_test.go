package ui

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/retention"
)

// #230: a retention action skipped because a query reads the segment is
// labelled as such on the Overview tab.
func TestRetentionResult_SkippedLabels(t *testing.T) {
	t.Parallel()
	s, _ := newAdminServer(t)
	rr := httptest.NewRecorder()
	s.renderRetentionResult(rr, &retentionResultView{Actions: []retentionActionView{
		{SegmentID: "a", Action: retention.ActionDelete, Skipped: retention.SkippedBusy},
		{SegmentID: "b", Action: retention.ActionDelete, Skipped: retention.SkippedRehydrating},
		{SegmentID: "c", Action: retention.ActionDelete, Skipped: retention.SkippedChanged},
	}})
	body := rr.Body.String()
	for _, want := range []string{"skipped: being read", "skipped: being rehydrated", "skipped: changed since planning"} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in %s", want, body)
		}
	}
}
