package query

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/dokku/logpond/internal/ingest"
	"hash/fnv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// Event ids (#142). An id names one stored event, so a page can leave
// its bodies out and the full event can be read when a row opens. It is
// opaque and versioned; clients must not read it.
//
// A place id is minted for a row read from a sealed Parquet, which is
// never rewritten under its segment id: the segment, the file (6 bytes
// that tell apart the files one segment id has had, not a global id),
// the row's file_row_number, its time and a check over its core columns
// and the start of message. A time id is minted for a row of an open
// segment: its segment and rowid while it stays open, then its time,
// source and the first bytes of md5(raw), which find it again once the
// segment seals.

const (
	eventIDPrefix = "ev1."
	idPlace       = 'P'
	idTime        = 'T'
	fileIDBytes   = 6
	rawSumBytes   = 12
	checkBytes    = 8
	// formEvent names the lookup's statements for the test hook.
	formEvent stmtForm = "event"
)

// Lookup errors.
var (
	ErrInvalidEventID = errors.New("invalid event id")
	ErrEventNotFound  = errors.New("event not found")
)

// ArchivedError is the answer for an event no stored segment holds
// while a segment that covers its time is archived: rehydrating From to
// To, the second the event is in, may bring it back. Uncertain is set when the id does not name
// its segment, so the event may never have been in the archived ones.
type ArchivedError struct {
	Segments  []string
	From, To  time.Time
	Uncertain bool
}

func (e *ArchivedError) Error() string {
	if e.Uncertain {
		return "event not found; it may be archived"
	}
	return "the event's segment is archived"
}

// EventResult is a looked-up event and how many stored events fit its
// id: more than 1 only for a time id of events whose raw lines are
// identical, where the first is returned.
type EventResult struct {
	Event   ResultEvent
	Matches int
}

// eventID is an id's decoded record.
type eventID struct {
	kind    byte
	segment string
	ts      int64 // microseconds since the epoch
	// Place ids.
	fileID [fileIDBytes]byte
	pos    int64
	check  [checkBytes]byte
	// Time ids.
	hint      bool
	file, row int64
	source    string
	rawSum    [rawSumBytes]byte
}

func (id eventID) encode() string {
	var b []byte
	b = append(b, id.kind)
	b = binary.AppendUvarint(b, uint64(len(id.segment)))
	b = append(b, id.segment...)
	switch id.kind {
	case idPlace:
		b = append(b, id.fileID[:]...)
		b = binary.AppendUvarint(b, uint64(id.pos))
		b = binary.AppendVarint(b, id.ts)
		b = append(b, id.check[:]...)
	case idTime:
		if id.hint {
			b = append(b, 1)
			b = binary.AppendUvarint(b, uint64(id.file))
			b = binary.AppendUvarint(b, uint64(id.row))
		} else {
			b = append(b, 0)
		}
		b = binary.AppendVarint(b, id.ts)
		b = binary.AppendUvarint(b, uint64(len(id.source)))
		b = append(b, id.source...)
		b = append(b, id.rawSum[:]...)
	}
	return eventIDPrefix + base64.RawURLEncoding.EncodeToString(b)
}

// idReader reads an id's record, failing on the first short read.
type idReader struct {
	b   []byte
	bad bool
}

func (r *idReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.bad = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *idReader) varint() int64 {
	v, n := binary.Varint(r.b)
	if n <= 0 {
		r.bad = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *idReader) bytes(n uint64) []byte {
	if r.bad || n > uint64(len(r.b)) {
		r.bad = true
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

// maxIDField bounds an id's segment id and source.
const maxIDField = 1024

func parseEventID(s string) (eventID, error) {
	body, ok := strings.CutPrefix(s, eventIDPrefix)
	if !ok || len(body) > 4096 {
		return eventID{}, ErrInvalidEventID
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil || len(raw) == 0 {
		return eventID{}, ErrInvalidEventID
	}
	r := &idReader{b: raw[1:]}
	id := eventID{kind: raw[0]}
	n := r.uvarint()
	if n > maxIDField {
		return eventID{}, ErrInvalidEventID
	}
	id.segment = string(r.bytes(n))
	switch id.kind {
	case idPlace:
		copy(id.fileID[:], r.bytes(fileIDBytes))
		id.pos = int64(r.uvarint())
		id.ts = r.varint()
		copy(id.check[:], r.bytes(checkBytes))
		if id.segment == "" || id.pos < 0 {
			r.bad = true
		}
	case idTime:
		flag := r.bytes(1)
		if len(flag) == 1 && flag[0] == 1 {
			id.hint = true
			id.file = int64(r.uvarint())
			id.row = int64(r.uvarint())
			if id.segment == "" || (id.file != 0 && id.file != 1) || id.row < 0 {
				r.bad = true
			}
		} else if len(flag) == 1 && flag[0] != 0 {
			r.bad = true
		}
		id.ts = r.varint()
		n := r.uvarint()
		if n > maxIDField {
			r.bad = true
		}
		id.source = string(r.bytes(n))
		copy(id.rawSum[:], r.bytes(rawSumBytes))
	default:
		return eventID{}, ErrInvalidEventID
	}
	if r.bad || len(r.b) != 0 {
		return eventID{}, ErrInvalidEventID
	}
	return id, nil
}

// fileIdentity is 6 bytes that tell apart the files segment s has had:
// the start of its Parquet's sha256 when the catalog has it (the same
// at any path, so a rehydrated copy keeps its ids), else of an FNV-64
// over the file's cache key.
func fileIdentity(s catalog.Segment, key string) [fileIDBytes]byte {
	var out [fileIDBytes]byte
	if s.ParquetSHA256.Valid {
		if b, err := hex.DecodeString(s.ParquetSHA256.String); err == nil && len(b) >= fileIDBytes {
			copy(out[:], b)
			return out
		}
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	copy(out[:], h.Sum(nil))
	return out
}

// weakCheck is a place id's check: an FNV-64 over the event's time,
// source, service and host, the first CheckBytes bytes of message and
// message's full length. msg holds at least those bytes.
func weakCheck(ts int64, source string, service, host, msg sql.NullString, msgBytes int64) [checkBytes]byte {
	h := fnv.New64a()
	var num [8]byte
	writeStr := func(s string) {
		binary.LittleEndian.PutUint64(num[:], uint64(len(s)))
		_, _ = h.Write(num[:])
		_, _ = h.Write([]byte(s))
	}
	writeNull := func(s sql.NullString) {
		if !s.Valid {
			_, _ = h.Write([]byte{0})
			return
		}
		_, _ = h.Write([]byte{1})
		writeStr(s.String)
	}
	binary.LittleEndian.PutUint64(num[:], uint64(ts))
	_, _ = h.Write(num[:])
	writeStr(source)
	writeNull(service)
	writeNull(host)
	m := msg
	if len(m.String) > CheckBytes {
		m.String = m.String[:CheckBytes]
	}
	writeNull(m)
	binary.LittleEndian.PutUint64(num[:], uint64(msgBytes))
	_, _ = h.Write(num[:])
	var out [checkBytes]byte
	copy(out[:], h.Sum(nil))
	return out
}

// mintEventID is ev's id, or "" when the fetch did not record where it
// came from.
func mintEventID(ev ResultEvent) string {
	ts := ev.Timestamp.UnixMicro()
	switch ev.row.kind {
	case rowParquet:
		if !ev.mint.hasFile {
			return ""
		}
		return eventID{
			kind: idPlace, segment: ev.SegmentID, fileID: ev.mint.fileID, pos: ev.row.num, ts: ts,
			check: weakCheck(ts, ev.Source, ev.Service, ev.Host, ev.Message, ev.MessageBytes),
		}.encode()
	case rowOpen:
		sum, ok := rawSumOf(ev)
		if !ok {
			return ""
		}
		return eventID{
			kind: idTime, segment: ev.SegmentID, hint: true, file: ev.row.file, row: ev.row.num,
			ts: ts, source: ev.Source, rawSum: sum,
		}.encode()
	}
	return ""
}

func rawSumOf(ev ResultEvent) ([rawSumBytes]byte, bool) {
	if ev.mint.hasSum {
		return ev.mint.rawSum, true
	}
	var out [rawSumBytes]byte
	if !ev.mint.rawWhole {
		return out, false
	}
	at := ev.mint.splitAt
	if at < 0 {
		return TimeSum("", ev.Raw, -1), true
	}
	// A split row's sum is made of its rest: the line without the
	// message's encoding.
	end := at + ingest.CanonicalStringLen(ev.Message.String)
	if at > len(ev.Raw) || end > len(ev.Raw) {
		return out, false
	}
	return TimeSum(ev.Message.String, ev.Raw[:at]+ev.Raw[end:], at), true
}

// PlaceKey names where ev is stored: its segment and its position
// there. Two events with the same key are the same row.
func (ev ResultEvent) PlaceKey() string {
	if ev.row.kind == 0 {
		return ""
	}
	return fmt.Sprintf("%s|%c|%d|%d", ev.SegmentID, ev.row.kind, ev.row.file, ev.row.num)
}

// Event looks up the event an id names, whole. A place id reads its row
// by position while its segment still has the same file; a time id with
// an open segment reads its row by rowid while the segment is open. Any
// other id, or a row that no longer fits, is found by time: the stored
// events at its timestamp, in the segments that cover it, whose check
// fits. When none does, an archived covering segment gives an
// *ArchivedError, otherwise ErrEventNotFound. An open segment is read
// through its seal (#209). One that may hold the event but cannot be
// read now gives ErrSegmentSealing when its seal's reader cannot open,
// or diskspace.ErrSegmentUnavailable while the disk is full: both can be
// asked again.
func (e *Executor) Event(ctx context.Context, raw string) (_ EventResult, err error) {
	id, err := parseEventID(raw)
	if err != nil {
		return EventResult{}, err
	}
	ctx, done := e.withSession(ctx)
	defer done()
	defer func() { err = e.openOOM(ctx, err) }()
	if e.cat == nil {
		return EventResult{}, ErrEventNotFound
	}
	if id.segment != "" {
		res, ok, err := e.eventByPlace(ctx, id)
		if err != nil || ok {
			return res, err
		}
	}
	return e.eventByTime(ctx, id)
}

// hasLocalFile reports whether s has a local file to read.
func hasLocalFile(s catalog.Segment) bool {
	return s.LocalPath.Valid && s.LocalPath.String != ""
}

// isArchived reports whether s is only in the archive: archived, with
// no local file.
func isArchived(s catalog.Segment) bool {
	return s.State == catalog.StateArchived && !hasLocalFile(s)
}

// eventByPlace reads the id's row where the id says it is. ok is false
// when it is not there, so the lookup goes on by time.
//
// It reads the segment's catalog row without a lease (#209): a seal that
// finishes between the row and the read makes the read answer not open,
// and the lookup by time, which leases, finds the row in the Parquet.
func (e *Executor) eventByPlace(ctx context.Context, id eventID) (EventResult, bool, error) {
	seg, err := e.cat.GetSegment(ctx, id.segment)
	if errors.Is(err, sql.ErrNoRows) {
		return EventResult{}, false, nil
	}
	if err != nil {
		return EventResult{}, false, fmt.Errorf("reading segment %s: %w", id.segment, err)
	}
	if id.kind == idPlace {
		if isArchived(seg) {
			// The id's own file is in the archive: say so, rather
			// than find a lookalike elsewhere by time (#142 r2 N3).
			return EventResult{}, false, archivedError(id, seg)
		}
		if seg.State == catalog.StateActive || !hasLocalFile(seg) {
			return EventResult{}, false, nil
		}
		return e.placeRow(ctx, id, seg)
	}
	if !id.hint || seg.State != catalog.StateActive || e.active == nil {
		return EventResult{}, false, nil
	}
	// A sealing segment is read through its reader (#209).
	evs, miss, open, err := e.fetchActivePage(ctx, seg.ID, StreamAll, []rowKey{{id.file, id.row}})
	if err != nil {
		if errors.Is(err, duckdb.ErrReaderUnavailable) || skipUnavailable(ctx, seg.ID, err) {
			return EventResult{}, false, nil
		}
		return EventResult{}, false, err
	}
	if open && miss == nil && len(evs) == 1 && timeFits(id, evs[0]) {
		return EventResult{Event: finishEvent(evs[0]), Matches: 1}, true, nil
	}
	return EventResult{}, false, nil
}

// placeRow reads a place id's row from seg's file, if it is still the
// id's file.
func (e *Executor) placeRow(ctx context.Context, id eventID, seg catalog.Segment) (EventResult, bool, error) {
	f, err := e.footerOf(ctx, seg)
	if errors.Is(err, errSegmentGone) || skipWrongColumns(nil, err) {
		return EventResult{}, false, nil
	}
	if err != nil {
		return EventResult{}, false, err
	}
	if fileIdentity(seg, f.key) != id.fileID {
		return EventResult{}, false, nil
	}
	ts := time.UnixMicro(id.ts).UTC()
	evs, err := e.fetchSealedRows(ctx, seg, f.key, timeSpan(ts, ts), []int64{id.pos})
	if errors.Is(err, errSegmentGone) || errors.Is(err, errRowMissing) || skipWrongColumns(nil, err) {
		return EventResult{}, false, nil
	}
	if err != nil {
		return EventResult{}, false, err
	}
	if len(evs) != 1 || !placeFits(id, evs[0]) {
		return EventResult{}, false, nil
	}
	return EventResult{Event: finishEvent(evs[0]), Matches: 1}, true, nil
}

func placeFits(id eventID, ev ResultEvent) bool {
	ts := ev.Timestamp.UnixMicro()
	return ts == id.ts && weakCheck(ts, ev.Source, ev.Service, ev.Host, ev.Message, ev.MessageBytes) == id.check
}

func timeFits(id eventID, ev ResultEvent) bool {
	sum, ok := rawSumOf(ev)
	return ok && ev.Timestamp.UnixMicro() == id.ts && ev.Source == id.source && sum == id.rawSum
}

// finishEvent gives a looked-up event its id.
func finishEvent(ev ResultEvent) ResultEvent {
	ev.ID = mintEventID(ev)
	return ev
}

// eventFit is a row the lookup by time found that fits the id.
type eventFit struct {
	seg  catalog.Segment
	key  string // the sealed file the position is in
	file int64  // open segments
	pos  int64
}

// eventByTime finds the id's event among the stored events at its
// timestamp: the id's own segment first, then the others that cover
// the time, in a search's order. Each segment is read in two steps: the
// rows at the timestamp, with only the columns the check is made of,
// then the first that fits, whole. When the first fit's file changes
// between the two steps (a seal, a re-seal or a rehydrate swap), the
// lookup starts over once.
func (e *Executor) eventByTime(ctx context.Context, id eventID) (EventResult, error) {
	res, err := e.eventByTimeOnce(ctx, id)
	if errors.Is(err, errFitMoved) {
		res, err = e.eventByTimeOnce(ctx, id)
		if errors.Is(err, errFitMoved) {
			err = ErrEventNotFound
		}
	}
	return res, err
}

// errFitMoved is a lookup by time whose first fit was not where its
// first step found it when the second step read it.
var errFitMoved = errors.New("event moved between lookup steps")

// openState is what reading an open segment's candidates found.
type openState int

const (
	openRead        openState = iota // read
	openSealing                      // sealing, and its reader cannot open (#209): readable again once it is sealed
	openUnavailable                  // the disk is full, or it needs more memory (#443)
)

func (e *Executor) eventByTimeOnce(ctx context.Context, id eventID) (EventResult, error) {
	ts := time.UnixMicro(id.ts).UTC()
	segs, release, err := e.segmentsFor(ctx, ts, ts)
	defer release()
	if err != nil {
		return EventResult{}, fmt.Errorf("listing segments: %w", err)
	}
	segs = orderSegments(segs, []SortKey{{Field: "timestamp", Order: "desc"}})
	for i, s := range segs {
		if s.ID == id.segment && i > 0 {
			copy(segs[1:i+1], segs[:i])
			segs[0] = s
			break
		}
	}
	var fits []eventFit
	var archived []catalog.Segment
	var sealing, unavailable string
	var unreadable *WrongColumnsError // the first of them (#425)
	for _, s := range segs {
		var got []eventFit
		var err error
		switch {
		case s.State == catalog.StateActive:
			var st openState
			got, st, err = e.openCandidates(ctx, id, s)
			switch {
			case st == openSealing && sealing == "":
				sealing = s.ID
			case st == openUnavailable && unavailable == "":
				unavailable = s.ID
			}
		case isArchived(s):
			archived = append(archived, s)
			continue
		case !hasLocalFile(s):
			continue
		default:
			got, err = e.sealedCandidates(ctx, id, s)
			if wc := (*WrongColumnsError)(nil); errors.As(err, &wc) {
				if unreadable == nil || s.ID == id.segment {
					unreadable = wc
				}
				continue
			}
		}
		if err != nil {
			return EventResult{}, err
		}
		fits = append(fits, got...)
	}
	if len(fits) == 0 {
		// An open segment that could not be read may hold the event:
		// say it can be asked again, rather than that it is gone.
		if sealing != "" {
			return EventResult{}, fmt.Errorf("segment %s is sealing; retry once the seal has finished: %w", sealing, ErrSegmentSealing)
		}
		if unavailable != "" {
			return EventResult{}, fmt.Errorf("segment %s: %w", unavailable, e.unavailableErr(unavailable))
		}
		if e.segmentUnavailable(id.segment) {
			// The id names the segment that has it, whose event times
			// may not be known (#443).
			return EventResult{}, fmt.Errorf("segment %s: %w", id.segment, e.unavailableErr(id.segment))
		}
		if unreadable != nil {
			return EventResult{}, unreadable
		}
		if len(archived) > 0 {
			return EventResult{}, archivedError(id, archived...)
		}
		return EventResult{}, ErrEventNotFound
	}
	first := fits[0]
	var ev ResultEvent
	if first.seg.State == catalog.StateActive {
		evs, miss, open, err := e.fetchActivePage(ctx, first.seg.ID, StreamAll, []rowKey{{first.file, first.pos}})
		if err != nil {
			if errors.Is(err, duckdb.ErrReaderUnavailable) {
				return EventResult{}, fmt.Errorf("segment %s is sealing; retry once the seal has finished: %w", first.seg.ID, ErrSegmentSealing)
			}
			if skipUnavailable(ctx, first.seg.ID, err) {
				return EventResult{}, fmt.Errorf("segment %s: %w", first.seg.ID, err)
			}
			return EventResult{}, err
		}
		if !open || miss != nil || len(evs) != 1 {
			return EventResult{}, errFitMoved
		}
		ev = evs[0]
	} else {
		evs, err := e.fetchSealedRows(ctx, first.seg, first.key, timeSpan(ts, ts), []int64{first.pos})
		if errors.Is(err, errSegmentGone) || errors.Is(err, errRowMissing) || skipWrongColumns(nil, err) {
			return EventResult{}, errFitMoved
		}
		if err != nil {
			return EventResult{}, err
		}
		ev = evs[0]
	}
	return EventResult{Event: finishEvent(ev), Matches: len(fits)}, nil
}

// candidateCols is the lookup's first step's select list on a segment
// with the given layout: what the id's check is made of.
func candidateCols(id eventID, layout Layout) string {
	cols := fmt.Sprintf("source, service, host, left(message, %d), strlen(message)", CheckBytes)
	if id.kind == idTime {
		cols += ", " + layout.timeSumSQL()
	}
	return cols
}

// candidateReads is the first step's body columns.
func candidateReads(id eventID) readSet {
	r := readSet{colMessage: readSelect}
	if id.kind == idTime {
		r = r.add(colRaw, readSelect)
	}
	return r
}

// candidateFits reads one candidate row's check columns, after its
// position, and reports whether it fits the id.
func candidateFits(rows *sql.Rows, id eventID, pos ...any) (bool, error) {
	var source string
	var service, host, msg sql.NullString
	var msgBytes sql.NullInt64
	var sum sql.NullString
	dest := append(pos, &source, &service, &host, &msg, &msgBytes)
	if id.kind == idTime {
		dest = append(dest, &sum)
	}
	if err := rows.Scan(dest...); err != nil {
		return false, fmt.Errorf("scanning event candidates: %w", err)
	}
	if id.kind == idPlace {
		return weakCheck(id.ts, source, service, host, msg, msgBytes.Int64) == id.check, nil
	}
	if source != id.source {
		return false, nil
	}
	b, err := hex.DecodeString(sum.String)
	return err == nil && len(b) >= rawSumBytes && bytes.Equal(b[:rawSumBytes], id.rawSum[:]), nil
}

func (e *Executor) sealedCandidates(ctx context.Context, id eventID, s catalog.Segment) ([]eventFit, error) {
	ts := time.UnixMicro(id.ts).UTC()
	where := timeSpan(ts, ts)
	if id.kind == idTime {
		where = CombineAnd(where, Compiled{SQL: "source = ?", Args: []any{id.source}})
	}
	var out []eventFit
	err := e.runSealed(ctx, sealedStmt{
		seg: s, form: formEvent,
		where:   func(Layout) (Compiled, error) { return where, nil },
		reads:   func(Layout) readSet { return candidateReads(id) },
		skipped: func(*footer) { out = nil },
		run: func(ctx context.Context, conn *sql.Conn, seg catalog.Segment, f *footer) (bool, error) {
			out = nil
			from, args := f.layout.filtered(f.positions(seg.LocalPath.String), where)
			q := "SELECT file_row_number, " + candidateCols(id, f.layout) + " FROM " + from + " ORDER BY file_row_number"
			rows, err := conn.QueryContext(ctx, q, args...)
			if err != nil {
				return false, fmt.Errorf("finding event candidates: %w", err)
			}
			defer rows.Close()
			for rows.Next() {
				var pos int64
				ok, err := candidateFits(rows, id, &pos)
				if err != nil {
					return false, err
				}
				if ok {
					out = append(out, eventFit{seg: seg, key: f.key, pos: pos})
				}
			}
			return false, rows.Err()
		},
	})
	if errors.Is(err, errSegmentGone) {
		return nil, nil
	}
	return out, err
}

func (e *Executor) openCandidates(ctx context.Context, id eventID, s catalog.Segment) ([]eventFit, openState, error) {
	if e.active == nil {
		return nil, openRead, nil
	}
	ts := time.UnixMicro(id.ts).UTC()
	file, row := quoteIdent(duckdb.KeyFileColumn), quoteIdent(duckdb.KeyRowColumn)
	q := "SELECT " + file + ", " + row + ", " + candidateCols(id, openLayout) + " FROM " + duckdb.KeyedEventsView + ` WHERE "timestamp" = ?`
	args := []any{ts}
	if id.kind == idTime {
		q += " AND source = ?"
		args = append(args, id.source)
	}
	q += " ORDER BY " + file + ", " + row
	rows, open, err := e.openQuery(ctx, s.ID, q, args...)
	if err != nil {
		if errors.Is(err, duckdb.ErrReaderUnavailable) {
			return nil, openSealing, nil
		}
		if skipUnavailable(ctx, s.ID, err) {
			return nil, openUnavailable, nil
		}
		return nil, openRead, err
	}
	if !open {
		// The segment closed under its lease, 15 minutes after its seal
		// committed (#209): asked again, the lookup reads its Parquet.
		return nil, openSealing, nil
	}
	defer rows.Close()
	var out []eventFit
	for rows.Next() {
		var f, r int64
		ok, err := candidateFits(rows, id, &f, &r)
		if err != nil {
			return nil, openRead, err
		}
		if ok {
			out = append(out, eventFit{seg: s, file: f, pos: r})
		}
	}
	return out, openRead, rows.Err()
}
