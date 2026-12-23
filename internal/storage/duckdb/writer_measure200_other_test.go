//go:build measure200 && !linux

package duckdb

import "time"

// threadCPU is not measured off Linux.
func threadCPU() time.Duration { return 0 }
