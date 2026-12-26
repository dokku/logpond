package query

import (
	"context"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #449: a list bound with a text that is not UTF-8 ends the process, so
// neither list Logpond binds may hold one.
func TestBoundList_InvalidUTF8(t *testing.T) {
	ctx := context.Background()
	c, err := duckdb.Open(ctx, "", "64MB")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	n := Leaf{Field: colTimestamp, Op: OpIn, Value: []any{"epoch", "a\xffb"}, CaseSensitive: true}
	if err := CheckTimestampFilter(ctx, c.DB(), n); err == nil || !strings.Contains(err.Error(), "is not a time") {
		t.Errorf("a time that is not UTF-8: %v, want it refused", err)
	}
	list, args := textList([]string{"ok", "a\xffb"})
	var got string
	if err := c.DB().QueryRowContext(ctx, "SELECT string_agg(v) FROM (SELECT "+list+" AS v)", args).Scan(&got); err == nil {
		t.Errorf("a list with a text that is not UTF-8 gave %q, want an error", got)
	}
}
