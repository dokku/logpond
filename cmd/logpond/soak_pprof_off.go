//go:build !soaksample

package main

import "log/slog"

// startSoakPprof is a no-op in normal builds; build with -tags
// soaksample for the soak pprof listener (docs/soak-test.md).
func startSoakPprof(*slog.Logger) {}
