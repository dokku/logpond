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
