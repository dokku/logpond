package query

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// The facet sample keeps the segments holding the newest events: a
// sealed segment whose range an old late event widened still counts as
// recent (#210).
func TestSelectFacetSample_LateWidened(t *testing.T) {
	at := func(h, m int) time.Time { return time.Date(2026, 5, 12, h, m, 0, 0, time.UTC) }
	path := sql.NullString{String: "x", Valid: true}
	// As the catalog returns them: time_start descending.
	segs := []catalog.Segment{
		{ID: "202605121400", State: catalog.StateSealed, TimeStart: at(14, 0), TimeEnd: at(14, 59), LocalPath: path},
		{ID: "202605121500", State: catalog.StateSealed, TimeStart: at(13, 30), TimeEnd: at(15, 58), LocalPath: path},
	}
	if got := selectFacetSample(segs, 1); len(got) != 1 || got[0].ID != "202605121500" {
		t.Fatalf("sample %v", got)
	}

	// Ties on TimeEnd go to the higher id.
	tied := []catalog.Segment{
		{ID: "a", State: catalog.StateSealed, TimeStart: at(14, 0), TimeEnd: at(14, 59), LocalPath: path},
		{ID: "b", State: catalog.StateSealed, TimeStart: at(13, 0), TimeEnd: at(14, 59), LocalPath: path},
	}
	var ids []string
	for _, s := range selectFacetSample(tied, 2) {
		ids = append(ids, s.ID)
	}
	if fmt.Sprint(ids) != "[b a]" {
		t.Fatalf("tie order %v", ids)
	}

	// An open segment widened by an old late event (its bounds come from
	// the manager) stays in the sample (guard).
	open := []catalog.Segment{
		{ID: "202605121400", State: catalog.StateSealed, TimeStart: at(14, 0), TimeEnd: at(14, 59), LocalPath: path},
		{ID: "202605121500", State: catalog.StateActive, TimeStart: at(11, 0), TimeEnd: at(16, 0)},
	}
	if got := selectFacetSample(open, 1); len(got) != 1 || got[0].ID != "202605121500" {
		t.Fatalf("open sample %v", got)
	}
}
