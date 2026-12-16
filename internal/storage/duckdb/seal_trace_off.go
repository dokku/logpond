//go:build !soaksample

package duckdb

import (
	"context"
	"database/sql"
)

// sealTrace does nothing in normal builds; build with -tags soaksample
// to log how long each step of ExportParquet takes (docs/soak-test.md).
type sealTrace struct{}

func newSealTrace(context.Context, *sql.Conn, string) *sealTrace { return nil }

func (*sealTrace) step(string) {}

func (*sealTrace) statement() {}

func (*sealTrace) done() {}

func (*sealTrace) plan(SealStats) {}

// soakSealLimitBytes is 0 in normal builds.
func soakSealLimitBytes() int64 { return 0 }

func (*sealTrace) parts(int, int64) {}

func (*sealTrace) copyOrder(bool) {}

// sealCopyKeepsOrder reports whether the final copy keeps insertion
// order; see sealCopyKeepsOrderDefault.
func sealCopyKeepsOrder() bool { return sealCopyKeepsOrderDefault }

// soakSealSliceDiv is 0 in normal builds.
func soakSealSliceDiv() int64 { return 0 }
