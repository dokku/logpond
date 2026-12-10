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
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #154: the promote dialog suggests a type from a sample of recent
// values, and shows how many sampled values each type's column would
// leave NULL ("wouldn't fit").

// PromoteSampleMemoryLimit is the memory_limit of the reader the
// sampler opens for sealed segments. With threads=1 a read holds at most
// one row group's attributes chunk, and the query passes two booleans
// per row up, never the value.
const PromoteSampleMemoryLimit = "32MB"

// PromoteSampleMaxChunkBytes is the largest uncompressed attributes
// column chunk the sampler reads from a sealed segment. DuckDB's Parquet
// reader allocates a whole column chunk at once (rounded up to a power
// of two), and a sealed row group holds at least 2,048 rows, so 8KB and
// 32KB events give 17MB and 67MB chunks the 32MB reader can't hold. Such
// segments are skipped (from the footer, which is cheap to read) and the
// sample is partial; the active segment still counts.
const PromoteSampleMaxChunkBytes = 12 << 20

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
	// (budget or cancel), the sampler was busy, or a segment was skipped
	// (unreadable, or its attributes chunks are too large to read within
	// PromoteSampleMemoryLimit).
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

	var reader *duckdb.Connection
	defer func() {
		if reader != nil {
			_ = reader.Close()
		}
	}()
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
			if reader == nil {
				reader, err = openPromoteSampleReader(ctx)
				if err != nil {
					if ctx.Err() != nil {
						out.Partial = true
						break
					}
					return out, err
				}
			}
			src := fmt.Sprintf("read_parquet('%s')", escapeSingleQuotes(s.LocalPath.String))
			read, err = e.samplePromoteSealed(ctx, reader, s, sqlFor(src, remaining), &n, &notNum, &notBool)
		}
		if err != nil {
			out.Partial = true
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				break
			}
			if errors.Is(err, errPromoteSampleTooLarge) {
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
// a local file. Never lost.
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
	sort.SliceStable(out, func(i, j int) bool { return out[i].TimeStart.After(out[j].TimeStart) })
	if len(out) > n {
		out = out[:n]
	}
	return out
}

// openPromoteSampleReader opens the in-memory reader used for sealed
// segments: PromoteSampleMemoryLimit and one thread.
func openPromoteSampleReader(ctx context.Context) (*duckdb.Connection, error) {
	conn, err := duckdb.Open(ctx, "", PromoteSampleMemoryLimit)
	if err != nil {
		return nil, fmt.Errorf("opening sample reader: %w", err)
	}
	if _, err := conn.Conn().ExecContext(ctx, "SET threads=1"); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("configuring sample reader: %w", err)
	}
	return conn, nil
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

// errPromoteSampleTooLarge marks a sealed segment skipped for its
// column chunk size.
var errPromoteSampleTooLarge = errors.New("attributes column chunk too large to sample")

func (e *Executor) samplePromoteSealed(ctx context.Context, reader *duckdb.Connection, s catalog.Segment, sqlText string, n, notNum, notBool *int) (bool, error) {
	release := e.acquireSegment(s.ID)
	defer release()
	var chunk sql.NullInt64
	if err := reader.Conn().QueryRowContext(ctx, fmt.Sprintf(
		`SELECT max(total_uncompressed_size) FROM parquet_metadata('%s') WHERE path_in_schema = 'attributes'`,
		escapeSingleQuotes(s.LocalPath.String))).Scan(&chunk); err != nil {
		return false, err
	}
	if chunk.Int64 > PromoteSampleMaxChunkBytes {
		return false, errPromoteSampleTooLarge
	}
	if err := reader.Conn().QueryRowContext(ctx, sqlText).Scan(n, notNum, notBool); err != nil {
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
