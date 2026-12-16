//go:build !soaksample

package main

import (
	"log/slog"
	"net"
	"net/http"
)

// soakTraceRequests returns ln unchanged in normal builds; build with
// -tags soaksample for the per-request trace (docs/soak-test.md).
func soakTraceRequests(_ *http.Server, ln net.Listener, _ *slog.Logger) net.Listener {
	return ln
}
