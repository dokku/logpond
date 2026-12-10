package segmentlock

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLockExcludesAndTryLock(t *testing.T) {
	unlock, err := Lock(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := TryLock("a"); ok {
		t.Fatal("TryLock succeeded while held")
	}
	if u, ok := TryLock("b"); !ok {
		t.Fatal("another ID must be free")
	} else {
		u()
	}
	got := make(chan struct{})
	go func() {
		u, err := Lock(context.Background(), "a")
		if err == nil {
			u()
		}
		close(got)
	}()
	select {
	case <-got:
		t.Fatal("second Lock did not wait")
	case <-time.After(50 * time.Millisecond):
	}
	unlock()
	unlock() // idempotent
	select {
	case <-got:
	case <-time.After(time.Second):
		t.Fatal("second Lock never acquired")
	}
	u, ok := TryLock("a")
	if !ok {
		t.Fatal("TryLock after unlock failed")
	}
	u()
	if n := held(); n != 0 {
		t.Fatalf("entries left: %d", n)
	}
}

func TestLockCancelled(t *testing.T) {
	unlock, _ := Lock(context.Background(), "c")
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := Lock(ctx, "c"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	unlock()
	if n := held(); n != 0 {
		t.Fatalf("entries left: %d", n)
	}
}
