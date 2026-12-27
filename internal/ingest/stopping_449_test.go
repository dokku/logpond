package ingest

import (
	"context"
	"testing"
	"time"
)

// Only the flushes at a stop have a context that says so.
func TestFlusher_StoppingContext(t *testing.T) {
	buf := NewBuffer(1 << 20)
	ctx, cancel := context.WithCancel(context.Background())
	seen := make(chan bool, 2)
	f := NewFlusher(buf, 5*time.Millisecond, 0, func(ctx context.Context, batch []Event) ([]Event, error) {
		seen <- Stopping(ctx)
		if !Stopping(ctx) {
			cancel()
			return batch, ctx.Err()
		}
		return nil, nil
	}, nil)
	if err := buf.Append([]Event{{Message: "a"}}); err != nil {
		t.Fatal(err)
	}
	f.Run(ctx)
	if during, atStop := <-seen, <-seen; during || !atStop {
		t.Errorf("stopping %v while running and %v at the stop", during, atStop)
	}
}
