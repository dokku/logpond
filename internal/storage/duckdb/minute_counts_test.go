package duckdb_test

import (
	"context"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// MinuteCounts counts the rows of both files, by minute and level, a
// null level apart, and adds up to RowCount (#130).
func TestMinuteCounts_BothFiles(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	one := wide("one", 600, 0)
	for i := range one {
		one[i].Level = []string{"info", "error", ""}[i%3]
	}
	mustInsert(t, c, one)
	if !duckdb.WaitIdle(c, 30*time.Second) {
		t.Fatal("checkpoint did not finish")
	}
	two := wide("two", 600, 2*time.Hour) // an hour later, in the other file
	for i := range two {
		two[i].Level = "warn"
	}
	mustInsert(t, c, two)
	if a, b := catalogCount(t, c, "a"), catalogCount(t, c, "b"); a == 0 || b == 0 {
		t.Fatalf("a holds %d rows, b %d; want rows in both", a, b)
	}
	sc, err := c.MinuteCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := c.RowCount(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	levels := map[string]int64{}
	minutes := map[int64]bool{}
	for _, g := range sc.Entries {
		total += g.Count
		key := sc.Levels[g.Level].String
		if !sc.Levels[g.Level].Valid {
			key = "<null>"
		}
		levels[key] += g.Count
		minutes[g.Minute] = true
	}
	if total != rows || total != 1200 {
		t.Fatalf("counts add up to %d, rows %d", total, rows)
	}
	if levels["warn"] != 600 || levels["info"]+levels["error"]+levels["<null>"]+levels[""] != 600 {
		t.Fatalf("levels %v", levels)
	}
	if len(minutes) < 2 {
		t.Fatalf("minutes %v, want the two hours apart", minutes)
	}
}
