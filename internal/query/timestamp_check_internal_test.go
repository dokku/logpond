package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Every value plainTime takes is one DuckDB reads as the same time, to
// the microsecond (#406).
func TestPlainTime_DuckDBAgrees(t *testing.T) {
	c, err := duckdb.OpenWith(context.Background(), "", duckdb.OpenOptions{MemoryLimit: "128MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var vals []string
	for d := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC); d.Year() < 10000; d = d.AddDate(0, 0, 1) {
		if d.Year()%50 < 5 || d.Day() > 27 || d.Day() == 1 {
			vals = append(vals, d.Format("2006-01-02")+"T23:59:59Z")
		}
	}
	for h := 0; h <= 24; h++ {
		for m := 0; m <= 60; m++ {
			for _, day := range []string{"0000-01-01", "1969-12-31", "2026-02-28", "9999-12-31"} {
				vals = append(vals, fmt.Sprintf("%sT%02d:%02d:07+%02d:%02d", day, h, m, h, m), fmt.Sprintf("%sT%02d:%02d:%02d-%02d:%02d", day, h, m, m, h, m))
			}
		}
	}
	for _, sec := range []string{"0001-01-01T00:00:00", "1969-12-31T23:59:59", "1970-01-01T00:00:00", "2026-05-12T14:00:59", "9999-12-31T23:59:59"} {
		for _, digits := range []string{"999999999", "000000001", "123456789", "500500500", "000001000"} {
			for n := 1; n <= 9; n++ {
				vals = append(vals, sec+"."+digits[:n]+"Z", sec+"."+digits[:n]+"-05:30")
			}
		}
	}
	// Forms Go reads and DuckDB may not, or neither.
	odd := []string{"2026-05-12T1:00:00Z", "2026-05-12T14:00:00,5Z", "2026-05-12T14:00:00z", "2026-05-12t14:00:00Z", "2026-05-12T14:00:00.Z",
		"2026-05-12T14:00:60Z", "2026-05-12T24:00:00Z", "2026-02-30T00:00:00Z", "2026-05-12 14:00:00Z", "2026-05-12T14:00:00+5:30", "+026-05-12T14:00:00Z", "2026-05-12T14:00:00.1234567890Z"}
	vals = append(vals, odd...)

	taken := map[string]time.Time{}
	var ask []string
	for _, v := range vals {
		if plainTime(v) {
			taken[v], _ = time.Parse(time.RFC3339, v)
			ask = append(ask, v)
		}
	}
	if len(taken) < 400000 {
		t.Fatalf("only %d of %d values taken", len(taken), len(vals))
	}
	for _, v := range []string{"2026-05-12T14:00:00Z", "2026-05-12T14:00:00.123456789+05:30"} {
		if !plainTime(v) {
			t.Errorf("%q not taken", v)
		}
	}
	rows, err := c.Conn().QueryContext(context.Background(),
		`SELECT v, epoch_us(TRY_CAST(v AS TIMESTAMPTZ)) FROM (SELECT unnest(?::VARCHAR[]) AS v)`, ask)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	bad, n := 0, 0
	for rows.Next() {
		var v string
		var us sql.NullInt64
		if err := rows.Scan(&v, &us); err != nil {
			t.Fatal(err)
		}
		n++
		if want := taken[v].UnixMicro(); !us.Valid || us.Int64 != want {
			if bad++; bad < 20 {
				t.Errorf("%q: DuckDB %v, Go %d", v, us, want)
			}
		}
	}
	if err := rows.Err(); err != nil || n != len(ask) {
		t.Fatalf("%d of %d rows, %v", n, len(ask), err)
	}
}

func zoned(n int) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = fmt.Sprintf("2026-05-12 14:%02d:%02d America/Argentina/ComodRivadavia", i/60%60, i%60)
	}
	return out
}

func inTimes(vals []any) Leaf {
	return Leaf{Field: "timestamp", Op: OpIn, Value: vals, CaseSensitive: true}
}

func TestTimestampCheck_Limits(t *testing.T) {
	e := NewExecutor(nil, nil, nil)
	defer e.Close()
	check := func(n Node) error { return e.checkRequest(context.Background(), Request{Filter: n}) }
	if err := check(inTimes(zoned(MaxTimestampValues))); err != nil {
		t.Errorf("%d values: %v", MaxTimestampValues, err)
	}
	half := inTimes(zoned(MaxTimestampValues/2 + 1))
	for name, n := range map[string]Node{
		"one leaf":   inTimes(zoned(MaxTimestampValues + 1)),
		"two leaves": Group{Op: OpOr, Children: []Node{half, half}},
		"plain":      inTimes(strings2any(strings.Repeat("2026-05-12T14:00:00Z ", MaxTimestampValues+1))),
	} {
		if err := check(n); !errors.Is(err, ErrInvalidFilter) || !strings.Contains(err.Error(), "at most 1000") {
			t.Errorf("%s: %v", name, err)
		}
	}
	// DuckDB reads any number of digits, so only the length refuses the
	// longer one.
	long := "2026-05-12T14:00:00." + strings.Repeat("0", maxTimestampLen-20)
	if err := check(inTimes([]any{long})); err != nil {
		t.Errorf("%d bytes: %v", len(long), err)
	}
	if err := check(inTimes([]any{long + "0"})); !errors.Is(err, ErrInvalidFilter) {
		t.Errorf("%d bytes: %v", len(long)+1, err)
	}
}

func strings2any(s string) []any {
	var out []any
	for _, f := range strings.Fields(s) {
		out = append(out, f)
	}
	return out
}

// A caller waiting for the instance stops when its request ends, or
// after the check's deadline, and a plain time doesn't wait at all.
func TestTimestampCheck_WaitStops(t *testing.T) {
	e := NewExecutor(nil, nil, nil)
	l := &e.times
	defer e.Close()
	levels := &e.hcounts.levels
	for _, l := range []*levelEval{l, levels} {
		if err := l.lock(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	within := func(name string, max time.Duration, want error, fn func() error) {
		t.Helper()
		start := time.Now()
		if err := fn(); !errors.Is(err, want) {
			t.Errorf("%s: err = %v, want %v", name, err, want)
		}
		if d := time.Since(start); d > max {
			t.Errorf("%s: returned after %v", name, d)
		}
	}
	short := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 30*time.Millisecond)
	}
	req := Request{Filter: inTimes(zoned(1))}
	within("check", time.Second, context.DeadlineExceeded, func() error {
		ctx, cancel := short()
		defer cancel()
		return e.checkRequest(ctx, req)
	})
	within("level counts", time.Second, context.DeadlineExceeded, func() error {
		ctx, cancel := short()
		defer cancel()
		_, err := levels.keep(ctx, Compiled{SQL: "TRUE"}, []sql.NullString{{String: "info", Valid: true}})
		return err
	})
	within("check without a request deadline", timestampCheckTimeout+3*time.Second, ErrTimestampCheck, func() error {
		return e.checkRequest(context.Background(), req)
	})
	within("plain time", time.Second, nil, func() error {
		return e.checkRequest(context.Background(), Request{Filter: Leaf{Field: "timestamp", Op: OpGt, Value: "2026-05-12T14:00:00Z"}})
	})
	l.unlock()
	levels.unlock()
	if err := e.checkRequest(context.Background(), req); err != nil {
		t.Errorf("after the wait: %v", err)
	}
}

// A check that fails returns an error without the SQL, and the next one
// opens the instance again.
func TestTimestampCheck_Failure(t *testing.T) {
	e := NewExecutor(nil, nil, nil)
	l := &e.times
	defer e.Close()
	req := Request{Filter: inTimes(zoned(1))}
	if err := e.checkRequest(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	_ = l.conn.Conn().Close()
	if err := e.checkRequest(context.Background(), req); err != ErrTimestampCheck {
		t.Errorf("broken connection: %v, want ErrTimestampCheck alone", err)
	}
	if err := e.checkRequest(context.Background(), req); err != nil {
		t.Errorf("after a failure: %v", err)
	}

	levelEvalOpen = func(context.Context) (*duckdb.Connection, error) { return nil, errors.New("SELECT boom") }
	defer func() { levelEvalOpen = nil }()
	l.dropLocked()
	if err := e.checkRequest(context.Background(), req); err != ErrTimestampCheck {
		t.Errorf("open failure: %v, want ErrTimestampCheck alone", err)
	}

	c, err := duckdb.OpenWith(context.Background(), "", duckdb.OpenOptions{MemoryLimit: "8MB"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.Conn().Close()
	if err := CheckTimestampFilter(context.Background(), c.Conn(), req.Filter); err != ErrTimestampCheck {
		t.Errorf("reader path: %v, want ErrTimestampCheck alone", err)
	}
}

// A check whose request ends while it runs comes back at once, and the
// next one is answered: the limits keep the largest check short.
func TestTimestampCheck_CancelledWhileRunning(t *testing.T) {
	e := NewExecutor(nil, nil, nil)
	defer e.Close()
	req := Request{Filter: inTimes(zoned(MaxTimestampValues))}
	if err := e.checkRequest(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var stopped int
	var slowest time.Duration
	for i := 1; i <= 40; i++ {
		limit := time.Duration(i) * 100 * time.Microsecond
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		start := time.Now()
		err := e.checkRequest(ctx, req)
		over := time.Since(start) - limit
		cancel()
		if err != nil {
			if err != context.DeadlineExceeded {
				t.Errorf("deadline %v: %v", limit, err)
			}
			stopped++
			slowest = max(slowest, over)
		}
	}
	t.Logf("%d of 40 stopped, the slowest %v after its deadline", stopped, slowest)
	if stopped == 0 || slowest > 500*time.Millisecond {
		t.Errorf("%d stopped, the slowest %v after its deadline", stopped, slowest)
	}
	if err := e.checkRequest(context.Background(), req); err != nil {
		t.Errorf("next check: %v", err)
	}
}

// A level filter that holds its instance doesn't hold up a timestamp
// check, which has an instance of its own, opened on first use.
func TestTimestampCheck_BesideLevelCounts(t *testing.T) {
	e := NewExecutor(nil, nil, nil)
	defer e.Close()
	levels := &e.hcounts.levels
	if _, err := levels.keep(context.Background(), Compiled{SQL: "TRUE"}, []sql.NullString{{String: "info", Valid: true}}); err != nil {
		t.Fatal(err)
	}
	if err := e.checkRequest(context.Background(), Request{Filter: Leaf{Field: "timestamp", Op: OpGt, Value: "2026-05-12T14:00:00Z"}}); err != nil {
		t.Fatal(err)
	}
	if levels.conn == nil || e.times.conn != nil {
		t.Errorf("open before the first check: levels %v, times %v", levels.conn != nil, e.times.conn != nil)
	}
	if err := levels.lock(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer levels.unlock()
	if err := e.checkRequest(context.Background(), Request{Filter: inTimes(zoned(1))}); err != nil {
		t.Errorf("check beside a held level instance: %v", err)
	}
	if e.times.conn == nil {
		t.Error("the check used another instance")
	}
}
