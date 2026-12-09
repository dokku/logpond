//go:build !soaksample

package main

import (
	"context"
	"log/slog"

	"github.com/dokku/logpond/internal/segments"
)

// startSoakSampler is a no-op in normal builds; build with
// -tags soaksample for the soak memory sampler (docs/soak-test.md).
func startSoakSampler(context.Context, *segments.Manager, *slog.Logger) {}
