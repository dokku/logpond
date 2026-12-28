package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// MaxTimestampValues is how many values a filter may compare
	// timestamp with, over all its leaves.
	MaxTimestampValues = 1000
	// maxTimestampLen is the most bytes one of them may have. The
	// longest zone name DuckDB knows makes a time of about 60.
	maxTimestampLen = 100
	// timestampCheckTimeout bounds the wait for the instance and the
	// check on it together.
	timestampCheckTimeout = 2 * time.Second
)

// ErrTimestampCheck is returned when a filter's timestamp values could
// not be checked, which says nothing about the values (503
// timestamp_check_busy).
var ErrTimestampCheck = errors.New("the filter's timestamp values could not be checked; try again")

// CheckTimestampFilter refuses a filter leaf on timestamp that DuckDB
// can't run (#406): a text comparison, or a value it does not read as a
// time. DuckDB takes more forms than RFC 3339 (a date alone, a zone
// name, "epoch"), so db itself is asked which of the others it reads.
// When db can't answer, the error is ErrTimestampCheck or ctx's.
func CheckTimestampFilter(ctx context.Context, db Queryer, n Node) error {
	values, err := uncheckedTimes(n)
	if err != nil || len(values) == 0 {
		return err
	}
	bad, found, err := firstBadTime(ctx, db, values)
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case err != nil:
		return ErrTimestampCheck
	case found:
		return badTimeValue(bad)
	}
	return nil
}

// firstBadTime returns the first of values DuckDB does not read as a
// time.
func firstBadTime(ctx context.Context, db Queryer, values []string) (bad string, found bool, err error) {
	err = db.QueryRowContext(ctx, `SELECT v FROM (SELECT unnest(?::VARCHAR[]) AS v)
		WHERE TRY_CAST(v AS TIMESTAMPTZ) IS NULL LIMIT 1`, values).Scan(&bad)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return bad, err == nil, err
}

func badTimeValue(v any) error {
	s := fmt.Sprint(v)
	if len(s) > 64 {
		s = CutText(s, 64) + "..."
	}
	return fmt.Errorf("timestamp: %q is not a time; use RFC 3339, such as 2026-05-12T14:00:00Z", s)
}

// plainTime reports whether v is a time in the RFC 3339 form most
// filters use, which DuckDB reads as the same time, so it need not be
// asked: a capital T and Z, up to nine digits after a point, and an
// offset under 16 hours. TestPlainTime_DuckDBAgrees compares the two.
func plainTime(v string) bool {
	if len(v) < len("2026-05-12T14:00:00Z") || len(v) > len("2026-05-12T14:00:00.123456789+05:30") ||
		v[10] != 'T' || v[13] != ':' || strings.IndexByte(v, ',') >= 0 {
		return false
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return false
	}
	_, offset := t.Zone()
	return offset > -16*3600 && offset < 16*3600
}

// uncheckedTimes returns the values n's timestamp leaves compare with
// that DuckDB must be asked about, and refuses a filter that can't run
// whatever it answers.
func uncheckedTimes(n Node) ([]string, error) {
	values, err := timestampValues(n, nil)
	if err != nil {
		return nil, err
	}
	var ask []string
	for _, v := range values {
		if !plainTime(v) {
			ask = append(ask, v)
		}
	}
	return ask, nil
}

// timestampValues appends the values n's timestamp leaves compare with,
// and refuses a leaf that can't run whatever its value, a value too long
// to be a time, and more than MaxTimestampValues of them.
func timestampValues(n Node, out []string) ([]string, error) {
	switch x := n.(type) {
	case Group:
		for _, c := range x.Children {
			var err error
			if out, err = timestampValues(c, out); err != nil {
				return nil, err
			}
		}
	case Leaf:
		if x.Field != colTimestamp {
			return out, nil
		}
		op, _ := positiveOp(x.Op)
		values := []any{x.Value}
		switch op {
		case OpExists:
			return out, nil
		case OpContains, OpStartsWith:
			return nil, fmt.Errorf("timestamp: op %q compares text; use gt, gte, lt or lte", x.Op)
		case OpIn:
			values, _ = x.Value.([]any)
		}
		if len(out)+len(values) > MaxTimestampValues {
			return nil, fmt.Errorf("timestamp: a filter can compare with at most %d values", MaxTimestampValues)
		}
		for _, v := range values {
			if v == nil {
				continue // IS NULL, or refused by the compiler
			}
			s, ok := v.(string)
			// A time never holds a NUL. A list bound with a text that is
			// not UTF-8 ends the process (textList).
			if !ok || len(s) > maxTimestampLen || strings.IndexByte(s, 0) >= 0 || !utf8.ValidString(s) {
				return nil, badTimeValue(v)
			}
			if (op == OpEq || op == OpIn) && !x.CaseSensitive {
				return nil, fmt.Errorf("timestamp: op %q needs \"case_sensitive\": true, since a time has no case", x.Op)
			}
			out = append(out, s)
		}
	}
	return out, nil
}

// checkRequest is validateRequest, the size and type checks (#416) and
// CheckTimestampFilter. The values are read on an instance of their own,
// which takes nothing from the sealed-read pool.
func (e *Executor) checkRequest(ctx context.Context, req Request) error {
	if err := validateRequest(req); err != nil {
		return err
	}
	if err := checkSortKeys(req.Sort); err != nil {
		return err
	}
	if err := checkFilterSize(req.Filter, req.Search); err != nil {
		return err
	}
	if err := CheckFilterTypes(req.Filter); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFilter, err)
	}
	values, err := uncheckedTimes(req.Filter)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFilter, err)
	}
	if len(values) == 0 {
		return nil
	}
	bad, found, err := e.times.firstBadTime(ctx, values)
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case err != nil:
		e.logger.Warn("checking a filter's timestamp values failed", "err", err)
		return ErrTimestampCheck
	case found:
		return fmt.Errorf("%w: %v", ErrInvalidFilter, badTimeValue(bad))
	}
	return nil
}

func (l *levelEval) firstBadTime(ctx context.Context, values []string) (string, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, timestampCheckTimeout)
	defer cancel()
	if err := l.lock(ctx); err != nil {
		return "", false, err
	}
	defer l.unlock()
	if err := l.openLocked(ctx); err != nil {
		return "", false, err
	}
	bad, found, err := firstBadTime(ctx, l.conn.Conn(), values)
	if err != nil {
		l.dropLocked()
	}
	return bad, found, err
}
