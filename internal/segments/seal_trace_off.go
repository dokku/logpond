//go:build !soaksample

package segments

import "log/slog"

// sealTrace does nothing in normal builds; build with -tags soaksample
// to log how long each step of a seal takes (docs/soak-test.md).
type sealTrace struct{}

func newSealTrace(*slog.Logger, string) *sealTrace { return nil }

func (*sealTrace) step(string) {}

func (*sealTrace) done(error) {}
