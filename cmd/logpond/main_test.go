package main

import "testing"

func TestRingBufferLimit(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"50MB", 50 << 20},
		{"1GB", 1 << 30},
		{"512KB", 512 << 10},
		{"0", 50 << 20},
	}
	for _, c := range cases {
		got, err := ringBufferLimit(c.in)
		if err != nil {
			t.Fatalf("%q: %v", c.in, err)
		}
		if got != c.want {
			t.Errorf("%q: got %d, want %d", c.in, got, c.want)
		}
	}
	if _, err := ringBufferLimit("lots"); err == nil {
		t.Error("invalid size: expected an error")
	}
}

func TestIngestRequestsLimit(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"32MB", 32 << 20},
		{"256MB", 256 << 20},
		{"0", 32 << 20},
	}
	for _, c := range cases {
		got, err := ingestRequestsLimit(c.in)
		if err != nil {
			t.Fatalf("%q: %v", c.in, err)
		}
		if got != c.want {
			t.Errorf("%q: got %d, want %d", c.in, got, c.want)
		}
	}
	if _, err := ingestRequestsLimit("lots"); err == nil {
		t.Error("invalid size: expected an error")
	}
}
