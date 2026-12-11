package main

import "testing"

func TestDiskReserve_ExplicitBelowJournalWarns(t *testing.T) {
	const ring = 625 << 20
	if explicitReserveWarning(1<<30, ring) == "" {
		t.Error("no warning for a reserve below twice the ring buffer")
	}
	if got := explicitReserveWarning(2*ring, ring); got != "" {
		t.Errorf("warned for a reserve of twice the ring buffer: %s", got)
	}
	if got := explicitReserveWarning(0, ring); got != "" {
		t.Errorf("warned for a derived reserve: %s", got)
	}
}
