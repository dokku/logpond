package ingest

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

// The ingest journal (#166) keeps accepted events that could not be
// stored when Logpond stops, and replays them at the next start before
// anything accepted after it. It is a directory of segment files,
// written only at a stop and deleted once every event in them is
// stored, plus a ledger of what each replay attempt stored. See
// docs/internals/notes/166-held-event-journal.md for the format.

// MaxBodyBytes caps a decoded ingest request body (PRD §7.1).
const MaxBodyBytes = 32 << 20

// MaxRecordBytes caps one journal record. The largest legal event holds
// its raw line (at most the body) and a message and attributes taken
// from the same line, which JSON escaping can grow at most sixfold:
// about 7 × the body, under 8 ×.
const MaxRecordBytes = 8 * MaxBodyBytes

const (
	journalHeaderLen = 8 + 16 + 8 + 8 + 8 + 4
	recordPrefixLen  = 1 + 4 + 4

	recEvent  byte = 1
	recEnd    byte = 2
	recIntent byte = 3
	recStored byte = 4

	segmentMagic = "LPJSEG01"
	ledgerMagic  = "LPJLDG01"
	ledgerName   = "ledger"
	segmentExt   = ".seg"

	maxSegmentBytes = 64 << 20
	minSegmentBytes = 1 << 20
)

// maxRecordBytes and ledgerRewriteBytes are variables so tests can
// lower them.
var (
	maxRecordBytes     int64 = MaxRecordBytes
	ledgerRewriteBytes int64 = 1 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// JournalObserver is told about the journal's state, for metrics.
type JournalObserver interface {
	JournalReplayed(n int)
	JournalPending(n int64)
	JournalBytes(n int64)
	JournalInDoubt(n int)
	JournalDiscarded(bytes int64)
	// JournalLost counts pending events given up with a segment that
	// could not be read during replay.
	JournalLost(n int64)
}

type noJournalObserver struct{}

func (noJournalObserver) JournalReplayed(int)    {}
func (noJournalObserver) JournalPending(int64)   {}
func (noJournalObserver) JournalBytes(int64)     {}
func (noJournalObserver) JournalInDoubt(int)     {}
func (noJournalObserver) JournalDiscarded(int64) {}
func (noJournalObserver) JournalLost(int64)      {}

// JournalOptions configures OpenJournal.
type JournalOptions struct {
	// Dir is the journal's directory, <data_dir>/ingest-journal.
	Dir string
	// RingBufferBytes is memory_limits.ring_buffer. The segments hold
	// at most twice it plus one segment; a segment is at most an eighth
	// of it (64MiB at most), and a replay chunk a quarter.
	RingBufferBytes int64
	// ChunkEvents and ChunkBytes cap a replay chunk like the flusher's
	// batch (#381), so a replay is stored in the same bounded
	// transactions; ChunkBytes only lowers the quarter of the ring
	// buffer. 0 leaves that cap off.
	ChunkEvents int
	ChunkBytes  int64
	Logger      *slog.Logger
	Observer    JournalObserver
}

// journalFile is the part of *os.File the journal writes through, so
// tests can make writes fail.
type journalFile interface {
	io.Writer
	Sync() error
	Truncate(size int64) error
	Close() error
}

// journalHooks are test seams, nil outside tests.
type journalHooks struct {
	afterRecord      func(n int) // after the n-th record of an append
	beforeStored     func()      // after a replay store, before STORED
	afterSegDelete   func()      // after a fully stored segment is removed
	betweenRemove    func()      // after the segments, before the ledger
	beforeLedgerSwap func()      // after ledger.tmp is written
}

type header struct {
	id          [16]byte
	created     int64
	baseSeq     uint64
	baseAttempt uint64
}

type segment struct {
	path  string
	first uint64 // from the file name
	id    [16]byte
	base  uint64
	lo    uint64 // events present are lo..lo+n-1
	n     uint64
	size  int64 // bytes in the file
}

func (s *segment) hi() uint64 { return s.lo + s.n - 1 }

// Journal is the ingest journal. It is used by one goroutine at a time
// (the flusher); Pending and Bytes are safe from any goroutine.
type Journal struct {
	dir                 string
	logger              *slog.Logger
	obs                 JournalObserver
	maxBytes            int64
	segBytes, chunkSize int64
	chunkEvents         int

	id    [16]byte
	hasID bool
	segs  []*segment
	// readFirst names the segment chunk loading reads (#326): the first
	// segment whose first sequence is at least readFirst. cursor is the
	// offset in that segment loading resumes at; it belongs to that
	// segment and never moves backward during a run, so a chunk never
	// holds a sequence behind it, and an event lent to the flusher's
	// quarantine is never loaded twice. Both reset only when loading
	// moves on to the next segment, and at load.
	readFirst uint64
	cursor    int64
	// readFailures counts reads of the read segment in a row that
	// failed; past maxJournalReadFailures the segment is set aside.
	readFailures int
	// loaned holds the sequences of journalled events the flusher keeps
	// in its quarantine (#326): pending, but out of the chunk flow.
	loaned map[uint64]struct{}

	stored      runSet
	intents     map[uint64][2]uint64 // unanswered INTENT ranges, by attempt
	nextSeq     uint64
	nextAttempt uint64
	ledger      journalFile
	ledgerSize  int64

	pending atomic.Int64
	bytes   atomic.Int64

	create func(path string) (journalFile, error)
	hooks  journalHooks
}

// OpenJournal reads the journal in opts.Dir, repairs a torn or damaged
// tail, removes what is fully stored, and returns it ready to replay.
// A missing directory is an empty journal. It returns an error only
// when the directory cannot be read; damage is logged and counted.
func OpenJournal(opts JournalOptions) (*Journal, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	obs := opts.Observer
	if obs == nil {
		obs = noJournalObserver{}
	}
	ring := max(opts.RingBufferBytes, 1)
	seg := min(int64(maxSegmentBytes), max(int64(minSegmentBytes), ring/8))
	j := &Journal{
		dir:         opts.Dir,
		logger:      logger,
		obs:         obs,
		segBytes:    seg,
		maxBytes:    2*ring + seg,
		chunkSize:   chunkBytes(ring, opts.ChunkBytes),
		chunkEvents: opts.ChunkEvents,
		intents:     map[uint64][2]uint64{},
		loaned:      map[uint64]struct{}{},
		nextSeq:     1,
		nextAttempt: 1,
		cursor:      journalHeaderLen,
		create: func(path string) (journalFile, error) {
			return os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		},
	}
	if err := j.load(); err != nil {
		return nil, err
	}
	return j, nil
}

// chunkBytes is a replay chunk's size cap: a quarter of the ring
// buffer, or the flusher's batch cap when that is lower (#381).
func chunkBytes(ring, capBytes int64) int64 {
	n := max(ring/4, 1)
	if capBytes > 0 {
		n = min(n, capBytes)
	}
	return n
}

// Dir returns the journal's directory.
func (j *Journal) Dir() string { return j.dir }

// Pending returns how many journalled events are not stored yet.
func (j *Journal) Pending() int64 {
	if j == nil {
		return 0
	}
	return j.pending.Load()
}

// Bytes returns the segments' total size.
func (j *Journal) Bytes() int64 {
	if j == nil {
		return 0
	}
	return j.bytes.Load()
}

func (j *Journal) load() error {
	_ = os.Remove(filepath.Join(j.dir, ledgerName+".tmp"))
	entries, err := os.ReadDir(j.dir)
	if errors.Is(err, os.ErrNotExist) {
		j.publish()
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading the ingest journal: %w", err)
	}
	var maxSeq, maxAttempt uint64
	var segs []*segment
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, segmentExt) {
			continue
		}
		var first uint64
		if _, err := fmt.Sscanf(strings.TrimSuffix(name, segmentExt), "%d", &first); err != nil {
			continue
		}
		s := &segment{path: filepath.Join(j.dir, name), first: first}
		if !j.readSegmentHeader(s) {
			continue
		}
		segs = append(segs, s)
	}
	sort.Slice(segs, func(a, b int) bool { return segs[a].first < segs[b].first })
	if len(segs) > 0 {
		// The newest segment's journal id wins; others are left from
		// damage and are set aside.
		j.id, j.hasID = segs[len(segs)-1].id, true
		kept := segs[:0]
		for _, s := range segs {
			if s.id != j.id {
				j.setAside(s.path, "its journal id differs from the newest segment's", s.size)
				continue
			}
			kept = append(kept, s)
		}
		segs = kept
	}
	for _, s := range segs {
		j.scanSegment(s)
		maxSeq = max(maxSeq, s.base-min(s.base, 1))
		if s.n > 0 {
			maxSeq = max(maxSeq, s.hi())
		}
	}
	j.segs = segs

	ls, la := j.readLedger()
	maxSeq = max(maxSeq, ls)
	maxAttempt = max(maxAttempt, la)
	j.nextSeq = maxSeq + 1
	j.nextAttempt = maxAttempt + 1

	var pending uint64
	for _, s := range j.segs {
		if s.n > 0 {
			pending += s.n - j.stored.countIn(s.lo, s.hi())
		}
	}
	j.pending.Store(int64(pending))
	j.dropStoredSegments()
	if pending == 0 {
		j.removeAll()
		j.publish()
		return nil
	}

	inDoubt := 0
	for _, r := range j.intents {
		inDoubt += int(j.pendingIn(r[0], r[1]))
	}
	j.logger.Warn("replaying the ingest journal",
		"path", j.dir, "pending", pending, "already_stored", j.stored.count(),
		"in_doubt", inDoubt, "last_write_complete", j.lastWriteComplete())
	if inDoubt > 0 {
		for a, r := range j.intents {
			if n := j.pendingIn(r[0], r[1]); n > 0 {
				j.logger.Warn("replaying journalled events whose last store was interrupted; they may be stored twice",
					"attempt", a, "first_seq", r[0], "last_seq", r[1], "count", n)
			}
		}
		j.obs.JournalInDoubt(inDoubt)
	}
	if j.ledgerSize > ledgerRewriteBytes {
		j.rewriteLedger()
	}
	j.readFirst, j.cursor = 0, journalHeaderLen
	j.publish()
	return nil
}

func (j *Journal) publish() {
	var b int64
	for _, s := range j.segs {
		b += s.size
	}
	j.bytes.Store(b)
	j.obs.JournalPending(j.pending.Load())
	j.obs.JournalBytes(b)
}

// pendingIn counts present, unstored events in lo..hi.
func (j *Journal) pendingIn(lo, hi uint64) uint64 {
	var n uint64
	for _, s := range j.segs {
		if s.n == 0 {
			continue
		}
		a, b := max(lo, s.lo), min(hi, s.hi())
		if a > b {
			continue
		}
		n += (b - a + 1) - j.stored.countIn(a, b)
	}
	return n
}

func (j *Journal) lastWriteComplete() bool {
	if len(j.segs) == 0 {
		return true
	}
	f, err := os.Open(j.segs[len(j.segs)-1].path)
	if err != nil {
		return false
	}
	defer f.Close()
	complete := false
	_, _ = readRecords(f, func(typ byte, _ []byte) error {
		complete = typ == recEnd
		return nil
	})
	return complete
}

// readSegmentHeader reads s's header. A file shorter than a header or
// with a header of zero bytes is a torn create and is removed; a bad
// header sets the file aside.
func (j *Journal) readSegmentHeader(s *segment) bool {
	data, size, err := readHead(s.path)
	if err != nil {
		j.logger.Error("reading an ingest journal segment failed", "path", s.path, "err", err)
		return false
	}
	s.size = size
	if size < journalHeaderLen || allZero(data) {
		j.logger.Warn("removing an ingest journal segment cut short when it was created", "path", s.path)
		_ = os.Remove(s.path)
		return false
	}
	h, ok := decodeHeader(data, segmentMagic)
	if !ok {
		j.setAside(s.path, "its header is damaged", size)
		return false
	}
	s.id, s.base = h.id, h.baseSeq
	return true
}

// scanSegment validates s's records and finds the events it holds,
// cutting a torn or damaged tail.
func (j *Journal) scanSegment(s *segment) {
	f, err := os.Open(s.path)
	if err != nil {
		j.logger.Error("reading an ingest journal segment failed", "path", s.path, "err", err)
		s.n = 0
		return
	}
	var prev uint64
	end, rerr := readRecords(f, func(typ byte, payload []byte) error {
		switch typ {
		case recEvent:
			seq, _, err := eventHead(payload)
			if err != nil {
				return err
			}
			if s.n == 0 {
				s.lo = seq
			} else if seq != prev+1 {
				return fmt.Errorf("sequence %d follows %d", seq, prev)
			}
			prev = seq
			s.n++
		case recEnd:
		default:
			return fmt.Errorf("unknown record type %d", typ)
		}
		return nil
	})
	_ = f.Close()
	j.repair(s.path, end, s.size, rerr)
	s.size = end
}

// repair cuts path at end after a torn or damaged record. A torn tail
// (cut short, or zero bytes) is the expected result of a stop that did
// not finish; damage is copied aside first.
func (j *Journal) repair(path string, end, size int64, rerr error) {
	if end >= size {
		return
	}
	cut := size - end
	if errors.Is(rerr, errTorn) {
		j.logger.Warn("cutting a torn write from the ingest journal", "path", path, "bytes", cut)
	} else {
		dst := damagedName(path)
		if err := copyTail(path, dst, end); err != nil {
			j.logger.Error("the ingest journal is damaged; copying the damaged bytes aside failed",
				"path", path, "offset", end, "bytes", cut, "reason", rerr, "err", err)
		} else {
			j.logger.Error("the ingest journal is damaged; replaying the records before the damage",
				"path", path, "offset", end, "bytes", cut, "reason", rerr, "copy", dst)
		}
		j.obs.JournalDiscarded(cut)
	}
	if err := os.Truncate(path, end); err != nil {
		j.logger.Error("cutting the ingest journal failed", "path", path, "err", err)
	}
}

// readLedger loads the ledger's stored runs and unanswered intents, and
// returns the highest sequence and attempt numbers it holds.
func (j *Journal) readLedger() (maxSeq, maxAttempt uint64) {
	path := filepath.Join(j.dir, ledgerName)
	data, size, err := readHead(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0
	}
	if err != nil {
		j.logger.Error("reading the ingest journal ledger failed", "path", path, "err", err)
		return 0, 0
	}
	if size < journalHeaderLen || allZero(data) {
		_ = os.Remove(path)
		return 0, 0
	}
	h, ok := decodeHeader(data, ledgerMagic)
	if !ok {
		j.setAside(path, "its header is damaged", size)
		return 0, 0
	}
	if !j.hasID || h.id != j.id {
		// A ledger left from an earlier journal, or with no segments.
		_ = os.Remove(path)
		return 0, 0
	}
	maxSeq = h.baseSeq - min(h.baseSeq, 1)
	maxAttempt = h.baseAttempt - min(h.baseAttempt, 1)
	f, err := os.Open(path)
	if err != nil {
		return maxSeq, maxAttempt
	}
	end, rerr := readRecords(f, func(typ byte, payload []byte) error {
		switch typ {
		case recIntent:
			a, lo, hi, err := decodeIntent(payload)
			if err != nil {
				return err
			}
			j.intents[a] = [2]uint64{lo, hi}
			maxAttempt, maxSeq = max(maxAttempt, a), max(maxSeq, hi)
		case recStored:
			a, runs, err := decodeStored(payload)
			if err != nil {
				return err
			}
			delete(j.intents, a)
			maxAttempt = max(maxAttempt, a)
			for _, r := range runs {
				j.stored.add(r.lo, r.hi)
				maxSeq = max(maxSeq, r.hi)
			}
		default:
			return fmt.Errorf("unknown record type %d", typ)
		}
		return nil
	})
	_ = f.Close()
	j.repair(path, end, size, rerr)
	j.ledgerSize = end
	return maxSeq, maxAttempt
}

// rewriteLedger keeps only the stored runs still covering a segment and
// the unanswered intents, under the same journal id and high-water
// marks. On failure the old ledger stays.
func (j *Journal) rewriteLedger() {
	path := filepath.Join(j.dir, ledgerName)
	tmp := path + ".tmp"
	low := uint64(0)
	if len(j.segs) > 0 {
		low = j.segs[0].lo
	}
	j.stored.clip(low)
	var buf []byte
	buf = append(buf, encodeHeader(ledgerMagic, header{id: j.id, created: time.Now().UnixNano(), baseSeq: j.nextSeq, baseAttempt: j.nextAttempt})...)
	buf = appendRecord(buf, recStored, encodeStored(0, j.stored.r))
	attempts := make([]uint64, 0, len(j.intents))
	for a := range j.intents {
		attempts = append(attempts, a)
	}
	sort.Slice(attempts, func(a, b int) bool { return attempts[a] < attempts[b] })
	for _, a := range attempts {
		r := j.intents[a]
		buf = append(buf, appendRecord(nil, recIntent, encodeIntent(a, r[0], r[1]))...)
	}
	err := writeFileSync(tmp, buf)
	if err == nil && j.hooks.beforeLedgerSwap != nil {
		j.hooks.beforeLedgerSwap()
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		j.logger.Info("rewriting the ingest journal ledger failed; keeping it as it is", "path", path, "err", err)
		return
	}
	syncDir(j.dir)
	j.ledgerSize = int64(len(buf))
}

// dropStoredSegments removes every segment whose events are all
// stored, wherever it is, so a segment held back by a pending event
// lent to the quarantine keeps no later stored segment on disk (#326).
// The read position names its segment by sequence, so removing segments
// never moves it.
func (j *Journal) dropStoredSegments() {
	kept := j.segs[:0]
	removed := false
	for _, s := range j.segs {
		full := s.n == 0 || j.stored.countIn(s.lo, s.hi()) == s.n
		if full {
			if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				j.logger.Warn("removing a stored ingest journal segment failed", "path", s.path, "err", err)
			}
			removed = true
			continue
		}
		kept = append(kept, s)
	}
	j.segs = kept
	if removed {
		syncDir(j.dir)
		if j.hooks.afterSegDelete != nil {
			j.hooks.afterSegDelete()
		}
	}
}

// removeAll removes the segments, then the ledger, then the directory,
// so a crash between never leaves a segment without its ledger.
func (j *Journal) removeAll() {
	for _, s := range j.segs {
		_ = os.Remove(s.path)
	}
	j.segs = nil
	entries, _ := os.ReadDir(j.dir)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), segmentExt) {
			_ = os.Remove(filepath.Join(j.dir, e.Name()))
		}
	}
	syncDir(j.dir)
	if j.hooks.betweenRemove != nil {
		j.hooks.betweenRemove()
	}
	if j.ledger != nil {
		_ = j.ledger.Close()
		j.ledger = nil
	}
	_ = os.Remove(filepath.Join(j.dir, ledgerName))
	syncDir(j.dir)
	if err := os.Remove(j.dir); err == nil {
		syncDir(filepath.Dir(j.dir))
	}
	j.hasID = false
	j.stored = runSet{}
	j.intents = map[uint64][2]uint64{}
	j.nextSeq, j.nextAttempt = 1, 1
	j.ledgerSize = 0
	j.readFirst, j.cursor = 0, journalHeaderLen
	j.loaned = map[uint64]struct{}{}
	j.pending.Store(0)
}

// finish removes the journal once nothing in it is pending, and reports
// whether it did.
func (j *Journal) finish() bool {
	if j.pending.Load() > 0 || len(j.loaned) > 0 {
		return false
	}
	if len(j.segs) > 0 || j.hasID {
		j.removeAll()
		j.logger.Info("stored every journalled event; removed the ingest journal", "path", j.dir)
	}
	j.publish()
	return true
}

// loadChunk reads the next pending events in sequence order, up to a
// quarter of the ring buffer by their recorded size (at least one), and
// never past the end of a segment. It never returns an event behind the
// read position, so events already loaded (held, or lent to the
// quarantine) are not loaded again; at the end of a segment it moves on
// to the next. It returns nil when nothing past the read position is
// pending.
func (j *Journal) loadChunk() ([]Event, error) {
	for {
		s := j.readSegment()
		if s == nil {
			return nil, nil
		}
		if s.n == 0 || j.stored.countIn(s.lo, s.hi()) == s.n || j.cursor >= s.size {
			j.nextReadSegment(s)
			continue
		}
		out, next, err := j.readChunk(s, j.cursor)
		if err != nil {
			// A record that does not decode, or a file that is gone, will
			// not read next time either: that segment alone is set aside
			// and the next one loads. Anything else may be passing (EIO,
			// EMFILE), so the segment is kept and the caller retries,
			// until it has failed maxJournalReadFailures times in a row.
			j.readFailures++
			var de *journalDecodeError
			if errors.As(err, &de) || errors.Is(err, fs.ErrNotExist) || j.readFailures >= maxJournalReadFailures {
				j.setAsideRead(s, err)
				continue
			}
			return nil, err
		}
		j.readFailures = 0
		j.cursor = next
		if len(out) == 0 {
			// The rest of this segment is stored, held or lent.
			j.nextReadSegment(s)
			continue
		}
		return out, nil
	}
}

// readSegment returns the segment loading reads, the first whose first
// sequence is at least readFirst, starting its cursor at the header when
// loading arrives at a new segment.
func (j *Journal) readSegment() *segment {
	for _, s := range j.segs {
		if s.first < j.readFirst {
			continue
		}
		if s.first != j.readFirst {
			j.readFirst, j.cursor, j.readFailures = s.first, journalHeaderLen, 0
		}
		return s
	}
	return nil
}

// nextReadSegment moves loading past s; fully stored segments go.
func (j *Journal) nextReadSegment(s *segment) {
	j.readFirst, j.cursor, j.readFailures = s.first+1, journalHeaderLen, 0
	j.dropStoredSegments()
	j.publish()
}

// lend records that ev, a journalled event, stays pending outside the
// chunk flow, in the flusher's quarantine (#326).
func (j *Journal) lend(ev Event) {
	if ev.journalSeq != 0 {
		j.loaned[ev.journalSeq] = struct{}{}
	}
}

// unlend ends a loan from lend: the event was stored, set aside, or
// taken back at a stop (where it stays pending on disk).
func (j *Journal) unlend(ev Event) {
	delete(j.loaned, ev.journalSeq)
}

// onlyLoaned reports whether every pending event is lent to the
// quarantine, so nothing is left to load.
func (j *Journal) onlyLoaned() bool {
	return j.pending.Load() > 0 && j.pending.Load() == int64(len(j.loaned))
}

// orphans returns copies, not journalled, of the journalled events whose
// segment is no longer on disk (set aside after a read failure while they
// were held or lent), and forgets them as pending, so a stop writes them
// again instead of losing them.
func (j *Journal) orphans(events []Event) []Event {
	var out []Event
	for _, ev := range events {
		if ev.journalSeq == 0 || j.onDisk(ev.journalSeq) || j.stored.has(ev.journalSeq) {
			continue
		}
		delete(j.loaned, ev.journalSeq)
		j.pending.Add(-1)
		ev.journalSeq = 0
		out = append(out, ev)
	}
	if len(out) > 0 {
		j.publish()
	}
	return out
}

// onDisk reports whether seq is in a segment the journal still has.
func (j *Journal) onDisk(seq uint64) bool {
	for _, s := range j.segs {
		if s.n > 0 && seq >= s.lo && seq <= s.hi() {
			return true
		}
	}
	return false
}

// loanedIn counts lent events in s not yet stored.
func (j *Journal) loanedIn(s *segment) uint64 {
	var n uint64
	for seq := range j.loaned {
		if s.n > 0 && seq >= s.lo && seq <= s.hi() && !j.stored.has(seq) {
			n++
		}
	}
	return n
}

func (j *Journal) readChunk(s *segment, from int64) ([]Event, int64, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return nil, from, err
	}
	defer f.Close()
	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return nil, from, err
	}
	r := bufio.NewReaderSize(f, 1<<20)
	off := from
	var out []Event
	var sum int64
	prefix := make([]byte, recordPrefixLen)
	for off < s.size {
		if _, err := io.ReadFull(r, prefix); err != nil {
			return nil, off, err
		}
		typ := prefix[0]
		n := int64(binary.LittleEndian.Uint32(prefix[1:5]))
		if typ != recEvent {
			if _, err := r.Discard(int(n)); err != nil {
				return nil, off, err
			}
			off += recordPrefixLen + n
			continue
		}
		if j.chunkEvents > 0 && len(out) >= j.chunkEvents {
			break
		}
		if len(out) > 0 {
			// Peek at the size before reading the whole record.
			head, err := r.Peek(16)
			if err != nil {
				return nil, off, err
			}
			seq := binary.LittleEndian.Uint64(head[0:8])
			size := int64(binary.LittleEndian.Uint64(head[8:16]))
			if !j.stored.has(seq) && sum+size > j.chunkSize {
				break
			}
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, off, err
		}
		off += recordPrefixLen + n
		seq, size, err := eventHead(payload)
		if err != nil {
			return nil, off, &journalDecodeError{err}
		}
		if j.stored.has(seq) {
			continue
		}
		ev, err := decodeEvent(payload)
		if err != nil {
			return nil, off, &journalDecodeError{err}
		}
		ev.journalSeq = seq
		out = append(out, ev)
		sum += size
	}
	return out, off, nil
}

// maxJournalReadFailures is how many reads of one segment in a row may
// fail before replay gives up on it (a variable for tests).
var maxJournalReadFailures = 5

// journalDecodeError is a record whose checksum matched but whose
// payload does not decode; reading it again will not help.
type journalDecodeError struct{ err error }

func (e *journalDecodeError) Error() string { return "decoding a journal record: " + e.err.Error() }
func (e *journalDecodeError) Unwrap() error { return e.err }

// setAsideRead gives up s, the segment loading reads, after a read
// error, setting it aside so the segments after it still replay and
// ingest is not stalled by one unreadable file. Its pending events are
// lost and counted, except those already lent to the quarantine, which
// are in memory and still counted pending until they resolve (#326).
func (j *Journal) setAsideRead(s *segment, cause error) {
	left := uint64(0)
	if s.n > 0 {
		left = s.n - j.stored.countIn(s.lo, s.hi()) - j.loanedIn(s)
	}
	j.logger.Error("reading the ingest journal failed; setting the segment aside",
		"path", s.path, "events", left, "err", cause)
	j.pending.Add(-int64(left))
	j.obs.JournalLost(int64(left))
	j.setAside(s.path, "it could not be read", s.size)
	kept := j.segs[:0]
	for _, x := range j.segs {
		if x != s {
			kept = append(kept, x)
		}
	}
	j.segs = kept
	j.readFirst, j.cursor, j.readFailures = s.first+1, journalHeaderLen, 0
	j.publish()
}

func (j *Journal) setAside(path, why string, size int64) {
	dst := damagedName(path)
	if err := os.Rename(path, dst); err != nil {
		j.logger.Error("the ingest journal is damaged; moving it aside failed", "path", path, "why", why, "err", err)
		_ = os.Remove(path)
	} else {
		j.logger.Error("the ingest journal is damaged; moved aside", "path", path, "why", why, "copy", dst)
	}
	j.obs.JournalDiscarded(size)
}

// openLedger returns the ledger for appending, creating it if needed.
func (j *Journal) openLedger() (journalFile, error) {
	if j.ledger != nil {
		return j.ledger, nil
	}
	path := filepath.Join(j.dir, ledgerName)
	if _, err := os.Stat(path); err == nil {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return nil, err
		}
		j.ledger = f
		return f, nil
	}
	f, err := j.create(path)
	if err != nil {
		return nil, err
	}
	h := encodeHeader(ledgerMagic, header{id: j.id, created: time.Now().UnixNano(), baseSeq: j.nextSeq, baseAttempt: j.nextAttempt})
	if _, err := f.Write(h); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	syncDir(j.dir)
	j.ledger, j.ledgerSize = f, int64(len(h))
	return f, nil
}

func (j *Journal) appendLedger(typ byte, payload []byte) error {
	return j.appendLedgerRecords(appendRecord(nil, typ, payload))
}

// appendLedgerRecords writes rec, one or more whole records, in one
// write and one fsync; a failed write is cut back whole.
func (j *Journal) appendLedgerRecords(rec []byte) error {
	f, err := j.openLedger()
	if err != nil {
		return err
	}
	if n, err := f.Write(rec); err != nil {
		if n > 0 {
			_ = f.Truncate(j.ledgerSize)
		}
		return err
	}
	j.ledgerSize += int64(len(rec))
	return f.Sync()
}

// intent records that batch, journalled events, is about to be stored,
// and returns the attempt's number.
func (j *Journal) intent(batch []Event) (uint64, error) {
	lo, hi := seqRange(batch)
	a := j.nextAttempt
	if err := j.appendLedger(recIntent, encodeIntent(a, lo, hi)); err != nil {
		return 0, err
	}
	j.nextAttempt++
	return a, nil
}

// markStored records which of batch were stored by attempt a: every
// event not in unstored.
func (j *Journal) markStored(a uint64, batch, unstored []Event) {
	lo, hi := seqRange(batch)
	j.markStoredAttempts([]journalAttempt{{a, lo, hi}}, batch, unstored)
}

func seqRange(batch []Event) (lo, hi uint64) {
	lo, hi = batch[0].journalSeq, batch[0].journalSeq
	for _, ev := range batch[1:] {
		lo, hi = min(lo, ev.journalSeq), max(hi, ev.journalSeq)
	}
	return lo, hi
}

// journalAttempt is one attempt of a replay store: an INTENT for the run
// lo..hi of the store's sequence numbers.
type journalAttempt struct{ a, lo, hi uint64 }

// maxAttemptRuns caps the runs of sequence numbers one store may cover,
// so one store writes at most that many INTENT and STORED records
// (#326); the flusher splits a store with more.
const maxAttemptRuns = 64

// intentRuns records that part, journalled events, is about to be
// stored: one attempt per run of its sequence numbers, so an attempt's
// INTENT range holds only events of this store and the in-doubt count
// after a kill is exact (#326). The INTENT records go out in one write.
func (j *Journal) intentRuns(part []Event) ([]journalAttempt, error) {
	seqs := make([]uint64, 0, len(part))
	for _, ev := range part {
		seqs = append(seqs, ev.journalSeq)
	}
	runs := runsOf(seqs)
	atts := make([]journalAttempt, 0, len(runs))
	var rec []byte
	for i, r := range runs {
		a := j.nextAttempt + uint64(i)
		atts = append(atts, journalAttempt{a, r.lo, r.hi})
		rec = appendRecord(rec, recIntent, encodeIntent(a, r.lo, r.hi))
	}
	if err := j.appendLedgerRecords(rec); err != nil {
		return nil, err
	}
	j.nextAttempt += uint64(len(runs))
	return atts, nil
}

// markStoredAttempts records which of part its attempts stored: every
// event not in unstored. Every attempt gets a STORED record, an empty
// one when nothing in its run stored, so no INTENT is left unanswered.
func (j *Journal) markStoredAttempts(atts []journalAttempt, part, unstored []Event) {
	if j.hooks.beforeStored != nil {
		j.hooks.beforeStored()
	}
	left := make(map[uint64]struct{}, len(unstored))
	for _, ev := range unstored {
		left[ev.journalSeq] = struct{}{}
	}
	seqs := make([]uint64, 0, len(part)-len(unstored))
	for _, ev := range part {
		if _, ok := left[ev.journalSeq]; !ok && ev.journalSeq != 0 {
			seqs = append(seqs, ev.journalSeq)
			// Stored, so no longer lent (#326).
			delete(j.loaned, ev.journalSeq)
		}
	}
	runs := runsOf(seqs)
	var rec []byte
	for _, at := range atts {
		var in []run
		for _, r := range runs {
			if lo, hi := max(r.lo, at.lo), min(r.hi, at.hi); lo <= hi {
				in = append(in, run{lo, hi})
			}
		}
		rec = appendRecord(rec, recStored, encodeStored(at.a, in))
	}
	j.recordDone(rec, runs, len(seqs), 0)
}

// markDead records events, journalled, as resolved without being stored:
// set aside in the dead-letter folder or dropped (#326). It writes one
// STORED record under a new attempt number with no INTENT, which an
// older Logpond reads the same way.
func (j *Journal) markDead(events []Event) {
	seqs := make([]uint64, 0, len(events))
	for _, ev := range events {
		if ev.journalSeq != 0 {
			seqs = append(seqs, ev.journalSeq)
			delete(j.loaned, ev.journalSeq)
		}
	}
	if len(seqs) == 0 {
		return
	}
	runs := runsOf(seqs)
	a := j.nextAttempt
	j.nextAttempt++
	j.recordDone(appendRecord(nil, recStored, encodeStored(a, runs)), runs, len(seqs), len(seqs))
}

// recordDone writes STORED records rec for runs, n events of which dead
// were not stored, and forgets them as pending.
func (j *Journal) recordDone(rec []byte, runs []run, n, dead int) {
	if err := j.appendLedgerRecords(rec); err != nil {
		j.logger.Error("recording stored journal events failed; they will be replayed again at the next start",
			"count", n, "err", err)
	}
	for _, r := range runs {
		j.stored.add(r.lo, r.hi)
	}
	if n > 0 {
		j.pending.Add(-int64(n))
		if n > dead {
			j.obs.JournalReplayed(n - dead)
		}
	}
	j.dropStoredSegments()
	j.publish()
}

// Append writes events at a stop, oldest first, into new segments, and
// returns the events it could not write (past the cap, over the record
// cap, or after a write error) with the error.
func (j *Journal) Append(events []Event) (dropped []Event, err error) {
	if len(events) == 0 {
		return nil, nil
	}
	if err := os.MkdirAll(j.dir, 0o755); err != nil {
		return events, err
	}
	syncDir(filepath.Dir(j.dir))
	if !j.hasID {
		if _, err := rand.Read(j.id[:]); err != nil {
			return events, err
		}
		j.hasID = true
	}
	var total int64
	for _, s := range j.segs {
		total += s.size
	}
	var cur *segment
	var f journalFile
	var written uint64
	closeCur := func(end bool) error {
		if f == nil {
			return nil
		}
		var err error
		if end {
			rec := appendRecord(nil, recEnd, binary.LittleEndian.AppendUint64(nil, written))
			if _, err = f.Write(rec); err == nil {
				cur.size += int64(len(rec))
			}
		}
		if serr := f.Sync(); err == nil {
			err = serr
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		f = nil
		return err
	}
	var overRecord int
	for i := range events {
		payload := encodeEvent(j.nextSeq, events[i])
		if int64(len(payload)) > maxRecordBytes {
			overRecord++
			dropped = append(dropped, events[i])
			continue
		}
		rec := appendRecord(nil, recEvent, payload)
		if total+int64(len(rec)) > j.maxBytes {
			dropped = append(dropped, events[i:]...)
			err = fmt.Errorf("the ingest journal is at its cap of %d bytes", j.maxBytes)
			break
		}
		if f == nil || (cur.n > 0 && cur.size+int64(len(rec)) > j.segBytes) {
			if cerr := closeCur(false); cerr != nil {
				dropped = append(dropped, events[i:]...)
				err = cerr
				break
			}
			cur, f, err = j.newSegment()
			if err != nil {
				dropped = append(dropped, events[i:]...)
				break
			}
			total += cur.size
		}
		n, werr := f.Write(rec)
		if werr != nil {
			if n > 0 {
				_ = f.Truncate(cur.size)
			}
			_ = f.Sync()
			dropped = append(dropped, events[i:]...)
			err = werr
			break
		}
		if cur.n == 0 {
			cur.lo = j.nextSeq
		}
		cur.n++
		cur.size += int64(len(rec))
		total += int64(len(rec))
		j.nextSeq++
		written++
		j.pending.Add(1)
		if j.hooks.afterRecord != nil {
			j.hooks.afterRecord(int(written))
		}
	}
	// No END after a failed write: the segment's tail may not be whole.
	if cerr := closeCur(err == nil); cerr != nil && err == nil {
		err = cerr
	}
	if err == nil && overRecord > 0 {
		err = fmt.Errorf("%d events were over the record cap of %d bytes", overRecord, maxRecordBytes)
	}
	j.publish()
	return dropped, err
}

func (j *Journal) newSegment() (*segment, journalFile, error) {
	path := filepath.Join(j.dir, fmt.Sprintf("%020d%s", j.nextSeq, segmentExt))
	f, err := j.create(path)
	if err != nil {
		return nil, nil, err
	}
	h := encodeHeader(segmentMagic, header{id: j.id, created: time.Now().UnixNano(), baseSeq: j.nextSeq})
	if _, err := f.Write(h); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, nil, err
	}
	syncDir(j.dir)
	s := &segment{path: path, first: j.nextSeq, id: j.id, base: j.nextSeq, size: int64(len(h))}
	j.segs = append(j.segs, s)
	if len(j.segs) == 1 {
		j.cursor = journalHeaderLen
	}
	return s, f, nil
}

// Close releases the ledger file.
func (j *Journal) Close() error {
	if j == nil || j.ledger == nil {
		return nil
	}
	err := j.ledger.Close()
	j.ledger = nil
	return err
}

// --- encoding ---

func encodeHeader(magic string, h header) []byte {
	b := make([]byte, 0, journalHeaderLen)
	b = append(b, magic...)
	b = append(b, h.id[:]...)
	b = binary.LittleEndian.AppendUint64(b, uint64(h.created))
	b = binary.LittleEndian.AppendUint64(b, h.baseSeq)
	b = binary.LittleEndian.AppendUint64(b, h.baseAttempt)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

func decodeHeader(b []byte, magic string) (header, bool) {
	var h header
	if len(b) < journalHeaderLen || string(b[:8]) != magic {
		return h, false
	}
	if crc32.Checksum(b[:journalHeaderLen-4], crcTable) != binary.LittleEndian.Uint32(b[journalHeaderLen-4:journalHeaderLen]) {
		return h, false
	}
	copy(h.id[:], b[8:24])
	h.created = int64(binary.LittleEndian.Uint64(b[24:32]))
	h.baseSeq = binary.LittleEndian.Uint64(b[32:40])
	h.baseAttempt = binary.LittleEndian.Uint64(b[40:48])
	return h, true
}

func appendRecord(dst []byte, typ byte, payload []byte) []byte {
	var p [recordPrefixLen]byte
	p[0] = typ
	binary.LittleEndian.PutUint32(p[1:5], uint32(len(payload)))
	c := crc32.Update(0, crcTable, p[:5])
	c = crc32.Update(c, crcTable, payload)
	binary.LittleEndian.PutUint32(p[5:9], c)
	dst = append(dst, p[:]...)
	return append(dst, payload...)
}

var errTorn = errors.New("torn write")

// readRecords calls fn for each record after the header and returns the
// offset after the last good one, with errTorn for a tail cut short or
// of zero bytes, or the reason the next record is damaged.
func readRecords(f *os.File, fn func(typ byte, payload []byte) error) (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return journalHeaderLen, err
	}
	size := st.Size()
	if _, err := f.Seek(journalHeaderLen, io.SeekStart); err != nil {
		return journalHeaderLen, err
	}
	r := bufio.NewReaderSize(f, 1<<20)
	off := int64(journalHeaderLen)
	prefix := make([]byte, recordPrefixLen)
	for off < size {
		left := size - off
		if left < recordPrefixLen {
			return off, errTorn
		}
		if _, err := io.ReadFull(r, prefix); err != nil {
			return off, errTorn
		}
		n := int64(binary.LittleEndian.Uint32(prefix[1:5]))
		if allZero(prefix) && zeroFrom(f, off, size) {
			return off, errTorn
		}
		if n > left-recordPrefixLen {
			return off, errTorn
		}
		if n > maxRecordBytes {
			return off, fmt.Errorf("record length %d is over the cap", n)
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return off, errTorn
		}
		c := crc32.Update(0, crcTable, prefix[:5])
		c = crc32.Update(c, crcTable, payload)
		if c != binary.LittleEndian.Uint32(prefix[5:9]) {
			if zeroFrom(f, off+recordPrefixLen, size) {
				return off, errTorn
			}
			return off, errors.New("checksum mismatch")
		}
		if err := fn(prefix[0], payload); err != nil {
			return off, err
		}
		off += recordPrefixLen + n
	}
	return off, nil
}

// encodeEvent is an EVENT payload: sequence number, EventSize, the
// timestamp as Unix seconds and nanoseconds, then seven length-prefixed
// byte fields. Strings are kept byte for byte (ingest has made them
// valid UTF-8 since #323; decodeEvent repairs older records), and
// attributes are the exact JSON the segment would store. The sixth
// field is the event's whole line, as before #143, so the format is
// unchanged and a replayed event is a whole-line event.
func encodeEvent(seq uint64, ev Event) []byte {
	attrs := EncodeAttributes(ev.Attributes)
	fields := [7]string{ev.Service, ev.Level, ev.Message, ev.Host, ev.Source, ev.RawLine(), attrs}
	n := 8 + 8 + 8 + 4 + 7*4
	for _, s := range fields {
		n += len(s)
	}
	b := make([]byte, 0, n)
	b = binary.LittleEndian.AppendUint64(b, seq)
	// A replayed event is a whole-line event, and its size is the same:
	// an event is charged its whole line either way (#143).
	b = binary.LittleEndian.AppendUint64(b, uint64(EventSize(ev)))
	b = binary.LittleEndian.AppendUint64(b, uint64(ev.Timestamp.Unix()))
	b = binary.LittleEndian.AppendUint32(b, uint32(ev.Timestamp.Nanosecond()))
	for _, s := range fields {
		b = binary.LittleEndian.AppendUint32(b, uint32(len(s)))
		b = append(b, s...)
	}
	return b
}

// eventHead returns an EVENT payload's sequence number and recorded
// size, checking that its fields are well formed.
func eventHead(p []byte) (uint64, int64, error) {
	if _, err := eventFields(p); err != nil {
		return 0, 0, err
	}
	return binary.LittleEndian.Uint64(p[0:8]), int64(binary.LittleEndian.Uint64(p[8:16])), nil
}

func eventFields(p []byte) ([7][]byte, error) {
	var out [7][]byte
	if len(p) < 28 {
		return out, errors.New("event record too short")
	}
	rest := p[28:]
	for i := range out {
		if len(rest) < 4 {
			return out, errors.New("event record cut short")
		}
		n := binary.LittleEndian.Uint32(rest[:4])
		rest = rest[4:]
		if uint64(n) > uint64(len(rest)) {
			return out, errors.New("event field past the record")
		}
		out[i], rest = rest[:n], rest[n:]
	}
	if len(rest) != 0 {
		return out, errors.New("bytes after the event's fields")
	}
	return out, nil
}

func decodeEvent(p []byte) (Event, error) {
	f, err := eventFields(p)
	if err != nil {
		return Event{}, err
	}
	sec := int64(binary.LittleEndian.Uint64(p[16:24]))
	nsec := int64(binary.LittleEndian.Uint32(p[24:28]))
	// A journal written before #323 can hold a raw line with invalid
	// UTF-8, which would fail its replay batch at every start; the
	// strings are made valid the way ingest makes them now.
	fix := validUTF8
	if !journalRepair {
		fix = func(b []byte) string { return string(b) }
	}
	ev := Event{
		Timestamp: time.Unix(sec, nsec).UTC(),
		Service:   fix(f[0]),
		Level:     fix(f[1]),
		Message:   fix(f[2]),
		Host:      fix(f[3]),
		Source:    fix(f[4]),
		Rest:      fix(f[5]),
	}
	if a := f[6]; !bytes.Equal(a, []byte("{}")) {
		dec := json.NewDecoder(bytes.NewReader(a))
		dec.UseNumber()
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			return Event{}, fmt.Errorf("decoding attributes: %w", err)
		}
		ev.Attributes = m
	}
	// A journal written before #324 can hold an event whose numeric
	// timestamp was read in the wrong unit and lies past what a segment
	// stores, which would fail its replay batch at every start. Its
	// ingest time is not recorded, so it takes the replay's time, marked
	// as a fallback; its raw line keeps the value it was sent with.
	if journalRepair && !Storable(ev.Timestamp) {
		ev.Timestamp = journalNow().UTC()
		if ev.Attributes == nil {
			ev.Attributes = map[string]any{}
		}
		ev.Attributes["logpond_timestamp_fallback"] = true
		ev.Attributes[TimestampOutOfRangeAttribute] = true
	}
	return ev, nil
}

// journalRepair turns off decodeEvent's repairs when false, so tests
// can replay a record a segment refuses (#326).
var journalRepair = true

// journalNow is the replay's clock for events whose timestamp cannot be
// stored (a variable for tests).
var journalNow = time.Now

// EncodeAttributes is the attributes column's JSON, used by both the
// segment write path in internal/storage/duckdb and the held-event
// journal. Attributes that do not encode (a NaN parsed from a logfmt
// value, say) are replaced by an object naming the error, so the event
// is still stored, with its raw line intact, instead of failing its
// whole batch on every retry.
func EncodeAttributes(attrs map[string]any) string {
	if len(attrs) == 0 {
		return "{}"
	}
	b, err := json.Marshal(attrs)
	if err != nil {
		b, _ = json.Marshal(map[string]string{"logpond_attributes_error": err.Error()})
	}
	return string(b)
}

func encodeIntent(a, lo, hi uint64) []byte {
	b := binary.LittleEndian.AppendUint64(nil, a)
	b = binary.LittleEndian.AppendUint64(b, lo)
	return binary.LittleEndian.AppendUint64(b, hi)
}

func decodeIntent(p []byte) (a, lo, hi uint64, err error) {
	if len(p) != 24 {
		return 0, 0, 0, errors.New("intent record has the wrong length")
	}
	return binary.LittleEndian.Uint64(p[0:8]), binary.LittleEndian.Uint64(p[8:16]), binary.LittleEndian.Uint64(p[16:24]), nil
}

func encodeStored(a uint64, runs []run) []byte {
	b := binary.LittleEndian.AppendUint64(nil, a)
	b = binary.AppendUvarint(b, uint64(len(runs)))
	for _, r := range runs {
		b = binary.AppendUvarint(b, r.lo)
		b = binary.AppendUvarint(b, r.hi-r.lo)
	}
	return b
}

func decodeStored(p []byte) (uint64, []run, error) {
	if len(p) < 8 {
		return 0, nil, errors.New("stored record too short")
	}
	a := binary.LittleEndian.Uint64(p[0:8])
	rest := p[8:]
	n, k := binary.Uvarint(rest)
	if k <= 0 || n > uint64(len(rest)) {
		return 0, nil, errors.New("stored record has a bad run count")
	}
	rest = rest[k:]
	runs := make([]run, 0, n)
	for i := uint64(0); i < n; i++ {
		lo, k1 := binary.Uvarint(rest)
		if k1 <= 0 {
			return 0, nil, errors.New("stored record cut short")
		}
		rest = rest[k1:]
		d, k2 := binary.Uvarint(rest)
		if k2 <= 0 {
			return 0, nil, errors.New("stored record cut short")
		}
		rest = rest[k2:]
		runs = append(runs, run{lo, lo + d})
	}
	if len(rest) != 0 {
		return 0, nil, errors.New("bytes after the stored runs")
	}
	return a, runs, nil
}

// --- runs of sequence numbers ---

type run struct{ lo, hi uint64 } // inclusive

// runSet is a sorted set of disjoint, non-adjacent runs.
type runSet struct{ r []run }

func (s *runSet) add(lo, hi uint64) {
	if lo > hi {
		return
	}
	// First run that ends at or after lo-1.
	i := sort.Search(len(s.r), func(k int) bool { return s.r[k].hi+1 >= lo })
	k := i
	for k < len(s.r) && s.r[k].lo <= hi+1 {
		lo, hi = min(lo, s.r[k].lo), max(hi, s.r[k].hi)
		k++
	}
	s.r = append(s.r[:i], append([]run{{lo, hi}}, s.r[k:]...)...)
}

func (s *runSet) has(x uint64) bool {
	i := sort.Search(len(s.r), func(k int) bool { return s.r[k].hi >= x })
	return i < len(s.r) && s.r[i].lo <= x
}

func (s *runSet) countIn(lo, hi uint64) uint64 {
	var n uint64
	i := sort.Search(len(s.r), func(k int) bool { return s.r[k].hi >= lo })
	for ; i < len(s.r) && s.r[i].lo <= hi; i++ {
		a, b := max(lo, s.r[i].lo), min(hi, s.r[i].hi)
		n += b - a + 1
	}
	return n
}

func (s *runSet) count() uint64 {
	var n uint64
	for _, r := range s.r {
		n += r.hi - r.lo + 1
	}
	return n
}

// clip drops what is below lo.
func (s *runSet) clip(lo uint64) {
	i := sort.Search(len(s.r), func(k int) bool { return s.r[k].hi >= lo })
	s.r = s.r[i:]
	if len(s.r) > 0 && s.r[0].lo < lo {
		s.r[0].lo = lo
	}
}

func runsOf(seqs []uint64) []run {
	if len(seqs) == 0 {
		return nil
	}
	sort.Slice(seqs, func(a, b int) bool { return seqs[a] < seqs[b] })
	out := []run{{seqs[0], seqs[0]}}
	for _, x := range seqs[1:] {
		last := &out[len(out)-1]
		if x == last.hi+1 {
			last.hi = x
		} else if x > last.hi {
			out = append(out, run{x, x})
		}
	}
	return out
}

// --- files ---

func readHead(path string) ([]byte, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, 0, err
	}
	b := make([]byte, journalHeaderLen)
	n, _ := io.ReadFull(f, b)
	return b[:n], st.Size(), nil
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// zeroFrom reports whether f is all zero bytes from off to size.
func zeroFrom(f *os.File, off, size int64) bool {
	buf := make([]byte, 64<<10)
	for off < size {
		n, err := f.ReadAt(buf[:min(int64(len(buf)), size-off)], off)
		if !allZero(buf[:n]) {
			return false
		}
		if err != nil && n == 0 {
			return false
		}
		off += int64(n)
	}
	return true
}

func damagedName(path string) string {
	return path + ".damaged-" + time.Now().UTC().Format("20060102T150405.000000000Z")
}

func copyTail(src, dst string, off int64) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if _, err := in.Seek(off, io.SeekStart); err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	return out.Close()
}

func writeFileSync(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}
