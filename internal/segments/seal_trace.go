//go:build soaksample

package segments

import (
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// sealTrace times the steps of sealOne (#129) and logs them as one
// "soak seal steps" line when the seal ends: freeze, rows, time_range,
// sources, hold_checkpoints, export (ExportParquet, which logs its own
// "soak seal export" line), hash, fsync, rename, catalog, remove and
// close. Built only with the soaksample tag; see docs/soak-test.md.
type sealTrace struct {
	logger   *slog.Logger
	id       string
	start    time.Time
	cur      string
	curStart time.Time
	order    []string
	steps    map[string]time.Duration
}

func newSealTrace(logger *slog.Logger, id string) *sealTrace {
	now := time.Now()
	return &sealTrace{logger: logger, id: id, start: now, cur: "start", curStart: now, steps: map[string]time.Duration{}}
}

// step ends the current step and starts the named one.
func (t *sealTrace) step(name string) {
	now := time.Now()
	if _, seen := t.steps[t.cur]; !seen {
		t.order = append(t.order, t.cur)
	}
	t.steps[t.cur] += now.Sub(t.curStart)
	t.cur, t.curStart = name, now
}

// done ends the last step and logs the trace.
func (t *sealTrace) done(err error) {
	t.step("end")
	parts := make([]string, 0, len(t.order))
	for _, name := range t.order {
		parts = append(parts, fmt.Sprintf("%s=%.2fs", name, t.steps[name].Seconds()))
	}
	attrs := []any{"id", t.id, "total", fmt.Sprintf("%.2fs", time.Since(t.start).Seconds()), "steps", strings.Join(parts, " ")}
	if err != nil {
		attrs = append(attrs, "err", err.Error())
	}
	t.logger.Info("soak seal steps", attrs...)
}
