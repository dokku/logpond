package main

import (
	"net"
	"testing"
)

// #421: an IPv6 listen_address works with and without brackets, and
// other values as before.
func TestListenAddr(t *testing.T) {
	for addr, want := range map[string]string{
		"::":            "[::]:8080",
		"[::]":          "[::]:8080",
		"::1":           "[::1]:8080",
		"[::1]":         "[::1]:8080",
		"fe80::1%en0":   "[fe80::1%en0]:8080",
		"[fe80::1%en0]": "[fe80::1%en0]:8080",
		"0.0.0.0":       "0.0.0.0:8080",
		"192.0.2.1":     "192.0.2.1:8080",
		"localhost":     "localhost:8080",
		"":              ":8080",
	} {
		got := listenAddr(addr, 8080)
		if got != want {
			t.Errorf("listenAddr(%q) = %q, want %q", addr, got, want)
		}
		if _, _, err := net.SplitHostPort(got); err != nil {
			t.Errorf("listenAddr(%q) = %q: %v", addr, got, err)
		}
	}
	if l, err := net.Listen("tcp", "[::1]:0"); err != nil {
		t.Logf("no IPv6 loopback here: %v", err)
	} else {
		_ = l.Close()
		if l, err = net.Listen("tcp", listenAddr("::1", 0)); err != nil {
			t.Fatal(err)
		}
		_ = l.Close()
	}
}
