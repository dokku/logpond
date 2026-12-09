//go:build soaksample

package duckdb

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"time"
)

// sealTrace times the steps of ExportParquet (#129) and logs them as one
// "soak seal export" line when the export ends: setup, slices (sizing
// the slices), sort (sorting each slice into the temporary table),
// check, copy (writing Parquet) and drop. With LOGPOND_SOAK_SEAL_PROFILE
// set, it also turns on DuckDB's JSON profiling for the sealing
// connection and adds up each operator's time per step (for example
// TABLE_SCAN, ORDER_BY and INSERT in sort, and TABLE_SCAN, PROJECTION
// and COPY_TO_FILE in copy). Profiling slows the export a little, so
// compare step times from runs with it off. Built only with the
// soaksample tag; see docs/soak-test.md.
type sealTrace struct {
	ctx     context.Context
	conn    *sql.Conn
	path    string
	profile string

	start     time.Time
	cur       string
	curStart  time.Time
	order     []string
	steps     map[string]time.Duration
	ops       map[string]map[string]float64
	profErr   error
	profCount int
	peakTemp  int64
}

func newSealTrace(ctx context.Context, conn *sql.Conn, path string) *sealTrace {
	now := time.Now()
	t := &sealTrace{
		ctx:      ctx,
		conn:     conn,
		path:     path,
		start:    now,
		cur:      "setup",
		curStart: now,
		order:    []string{"setup"},
		steps:    map[string]time.Duration{},
		ops:      map[string]map[string]float64{},
	}
	if os.Getenv("LOGPOND_SOAK_SEAL_PROFILE") != "" {
		t.profile = path + ".profile.json"
		for _, stmt := range []string{
			"SET enable_profiling='json'",
			"SET profiling_output=" + quoteString(t.profile),
		} {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				t.profErr = err
				t.profile = ""
				break
			}
		}
	}
	return t
}

// step ends the current step and starts the named one.
func (t *sealTrace) step(name string) {
	now := time.Now()
	t.steps[t.cur] += now.Sub(t.curStart)
	if _, seen := t.steps[name]; !seen {
		t.order = append(t.order, name)
		t.steps[name] = 0
	}
	t.cur, t.curStart = name, now
}

// statement adds the profile of the statement that just ran, if
// profiling is on, to the current step.
func (t *sealTrace) statement() {
	if t.profile == "" {
		return
	}
	b, err := os.ReadFile(t.profile)
	if os.IsNotExist(err) {
		return
	}
	if err != nil {
		t.profErr = err
		return
	}
	var root map[string]any
	if err := json.Unmarshal(b, &root); err != nil {
		t.profErr = err
		return
	}
	// The file holds the last statement's profile; an empty one (from a
	// SET) has no operators.
	_ = os.Remove(t.profile)
	t.profCount++
	m := t.ops[t.cur]
	if m == nil {
		m = map[string]float64{}
		t.ops[t.cur] = m
	}
	// latency is the statement's wall time. The part no operator
	// accounts for is mostly work done after an operator's input ends,
	// such as ORDER_BY sorting and merging what it collected, which
	// operator_timing leaves out.
	var inOps float64
	addOperators(root, m, &inOps)
	if v, ok := root["latency"].(float64); ok {
		m["latency"] += v
		m["outside_operators"] += v - inOps
	}
	if v, ok := root["system_peak_temp_dir_size"].(float64); ok && int64(v) > t.peakTemp {
		t.peakTemp = int64(v)
	}
}

func addOperators(node map[string]any, into map[string]float64, total *float64) {
	name, _ := node["operator_type"].(string)
	if name == "" {
		name, _ = node["operator_name"].(string)
	}
	if name != "" {
		if v, ok := node["operator_timing"].(float64); ok {
			into[strings.TrimSpace(name)] += v
			*total += v
		}
	}
	children, _ := node["children"].([]any)
	for _, c := range children {
		if cm, ok := c.(map[string]any); ok {
			addOperators(cm, into, total)
		}
	}
}

// done ends the last step and logs the trace.
func (t *sealTrace) done() {
	t.step("end")
	var steps []string
	for _, name := range t.order {
		if name == "end" {
			continue
		}
		steps = append(steps, fmt.Sprintf("%s=%.2fs", name, t.steps[name].Seconds()))
	}
	var ops []string
	for _, name := range t.order {
		m := t.ops[name]
		if len(m) == 0 {
			continue
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return m[keys[i]] > m[keys[j]] })
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%.2fs", k, m[k]))
		}
		ops = append(ops, name+":"+strings.Join(parts, ","))
	}
	attrs := []any{"path", t.path, "total", fmt.Sprintf("%.2fs", time.Since(t.start).Seconds()), "steps", strings.Join(steps, " ")}
	if len(ops) > 0 {
		attrs = append(attrs, "operators", strings.Join(ops, " "), "profiled_statements", t.profCount, "peak_temp_dir_bytes", t.peakTemp)
	}
	if t.profErr != nil {
		attrs = append(attrs, "profile_err", t.profErr.Error())
	}
	if t.profile != "" {
		_ = os.Remove(t.profile)
	}
	slog.Default().Info("soak seal export", attrs...)
}
