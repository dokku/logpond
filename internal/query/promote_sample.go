package query

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/promote"
)

// #154: the promote dialog suggests a type from a sample of recent
// values, and shows how many sampled values each type's column would
// leave NULL ("wouldn't fit").

// Sealed segments are sampled under the sealed-read pool (#173): one
// statement per segment, on one thread, with a grant sized from the
// file's footer (attributes at k = 4). A segment too large for the pool
// makes the sample partial; a pool busy past the sample's budget ends
// it, partial.

// promoteSampleSlot lets one sample run at a time in the process, so
// type suggestions add at most one small reader next to a seal.
var promoteSampleSlot = make(chan struct{}, 1)

// FitSample is the result of SamplePromoteFit.
type FitSample struct {
	// Sampled is how many values were read (events where the field has
	// a non-null value).
	Sampled int
	// Segments is how many segments were read.
	Segments int
	// Partial is true when the sample is incomplete: the context ended
	// (budget or cancel), the sampler or the sealed-read pool was busy,
	// or a segment was skipped (unreadable, or too large for
	// memory_limits.sealed_reads).
	Partial bool
	// WouldntFit counts the sampled values each type's column would
	// leave NULL. TypeString is always 0.
	WouldntFit map[promote.Type]int
}

// SamplePromoteFit reads up to maxValues values of field from up to
// maxSegments of the newest local segments, newest first, and counts
// with promote.ValueSQL (the expression sealing writes) how many would
// not fit each type. It waits for the process-wide sample slot within
// ctx; if ctx ends first it returns a partial, empty sample.
func (e *Executor) SamplePromoteFit(ctx context.Context, field string, maxValues, maxSegments int) (FitSample, error) {
	out := FitSample{WouldntFit: map[promote.Type]int{promote.TypeString: 0, promote.TypeNumber: 0, promote.TypeBool: 0}}
	if err := promote.ValidateName(field); err != nil {
		return out, err
	}
	if maxValues <= 0 {
		maxValues = 2000
	}
	if maxSegments <= 0 {
		maxSegments = 24
	}
	ctx, done := e.withSession(ctx)
	defer done()
	select {
	case promoteSampleSlot <- struct{}{}:
		defer func() { <-promoteSampleSlot }()
	case <-ctx.Done():
		out.Partial = true
		return out, nil
	}

	all, err := e.cat.ListSegments(ctx)
	if err != nil {
		if ctx.Err() != nil {
			out.Partial = true
			return out, nil
		}
		return out, fmt.Errorf("listing segments: %w", err)
	}
	segs := promoteSampleSegments(all, maxSegments)

	f := promote.Field{Name: field}
	text := promote.ValueSQL(promote.Field{Name: field, Type: promote.TypeString})
	f.Type = promote.TypeNumber
	num := promote.ValueSQL(f)
	f.Type = promote.TypeBool
	boolean := promote.ValueSQL(f)
	sqlFor := func(src string, limit int) string {
		return "SELECT count(*), count(*) FILTER (WHERE NOT num_ok), count(*) FILTER (WHERE NOT bool_ok) FROM (SELECT " +
			num + " IS NOT NULL AS num_ok, " + boolean + " IS NOT NULL AS bool_ok FROM " + src +
			" WHERE " + text + " IS NOT NULL LIMIT " + fmt.Sprint(limit) + ")"
	}

	for _, s := range segs {
		if out.Sampled >= maxValues {
			break
		}
		if ctx.Err() != nil {
			out.Partial = true
			break
		}
		remaining := maxValues - out.Sampled
		var n, notNum, notBool int
		var read bool
		var err error
		if s.State == catalog.StateActive {
			read, err = e.samplePromoteActive(ctx, s, sqlFor("events", remaining), &n, &notNum, &notBool)
		} else {
			read, err = e.samplePromoteSealed(ctx, s, func(src string) string { return sqlFor(src, remaining) }, &n, &notNum, &notBool)
		}
		if err != nil {
			out.Partial = true
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrSealedReadsBusy) {
				break
			}
			if errors.Is(err, ErrSegmentTooLarge) || errors.Is(err, errSegmentGone) {
				continue
			}
			e.logger.Warn("type suggestion: skipping a segment it couldn't read", "segment", s.ID, "field", field, "err", err)
			continue
		}
		if !read {
			continue
		}
		out.Segments++
		out.Sampled += n
		out.WouldntFit[promote.TypeNumber] += notNum
		out.WouldntFit[promote.TypeBool] += notBool
	}
	return out, nil
}

// promoteSampleSegments picks the newest segments with readable data:
// active, sealed and rehydrated ones, and archived ones that still have
// a local file. Never lost. Newest is by the segment's window (#231),
// which a late event can't move.
func promoteSampleSegments(all []catalog.Segment, n int) []catalog.Segment {
	out := make([]catalog.Segment, 0, len(all))
	for _, s := range all {
		switch s.State {
		case catalog.StateActive:
			out = append(out, s)
		case catalog.StateSealed, catalog.StateRehydrated, catalog.StateArchived:
			if s.LocalPath.Valid && s.LocalPath.String != "" {
				out = append(out, s)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].WindowStart.After(out[j].WindowStart) })
	if len(out) > n {
		out = out[:n]
	}
	return out
}

func (e *Executor) samplePromoteActive(ctx context.Context, s catalog.Segment, sqlText string, n, notNum, notBool *int) (bool, error) {
	if e.active == nil {
		return false, nil
	}
	release := e.acquireSegment(s.ID)
	defer release()
	rows, open, err := e.active.QueryActive(ctx, s.ID, sqlText)
	if err != nil {
		if errors.Is(err, diskspace.ErrSegmentUnavailable) {
			e.logger.Debug("promote fit: skipping an open segment unavailable while the disk is full", "segment_id", s.ID)
			return false, nil
		}
		return false, err
	}
	if !open {
		return false, nil
	}
	defer rows.Close()
	if !rows.Next() {
		return true, rows.Err()
	}
	if err := rows.Scan(n, notNum, notBool); err != nil {
		return false, err
	}
	return true, rows.Err()
}

// samplePromoteSealed samples one sealed segment under the pool: one
// thread, attributes at k = 4, and like any statement that parses JSON
// at least the aggregation floor.
func (e *Executor) samplePromoteSealed(ctx context.Context, s catalog.Segment, sqlFor func(src string) string, n, notNum, notBool *int) (bool, error) {
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formSample, threadCap: 1, aggJSON: true,
		reads: func(Layout) readSet { return readSet{colAttributes: readJSON} },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, _ *footer) (bool, error) {
			src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(seg.LocalPath.String))
			return false, conn.QueryRowContext(ctx, sqlFor(src)).Scan(n, notNum, notBool)
		},
	})
	if err != nil {
		return false, err
	}
	return true, nil
}

// SuggestType is the strict suggestion: bool when every sampled value
// is a bool, else number when every one is a number, else string. An
// empty sample suggests string.
func SuggestType(s FitSample) promote.Type {
	if s.Sampled == 0 {
		return promote.TypeString
	}
	if s.WouldntFit[promote.TypeBool] == 0 {
		return promote.TypeBool
	}
	if s.WouldntFit[promote.TypeNumber] == 0 {
		return promote.TypeNumber
	}
	return promote.TypeString
}
