package duckdb_test

import (
	"context"
	"sync"
	"testing"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// A reopen stores which files hold the table of before #143 while a
// sealing reader asks for it (#394): run with -race.
func TestLegacyFiles394_ReadDuringReopen(t *testing.T) {
	ctx := context.Background()
	c, _, _ := openTwoFile(t, nil, nil)
	defer c.Close()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if got := c.LegacyFiles(); got != ([2]bool{}) {
				t.Errorf("LegacyFiles = %v for a new segment", got)
				return
			}
		}
	}()
	for i := 0; i < 3; i++ {
		if err := duckdb.ReopenForTest(ctx, c); err != nil {
			t.Error(err)
			break
		}
	}
	close(stop)
	wg.Wait()
}
