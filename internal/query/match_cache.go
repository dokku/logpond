package query

import (
	"container/list"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// The match cache (#269). A page of the Search view sends the search
// with facets, then the histogram and Load more over the same range, and
// each evaluated the term over the bodies of every sealed segment again.
// The statements that already evaluate it for a request's facets (the
// fold and facet_scan, and over facet_scan's bound facet_positions in
// its bitmap form, #332) also return the matching rows' positions and
// times, 8 bytes a row (#332), and the cache keeps them for a while: the
// histogram then buckets the times, the count takes their number, and a
// search sorted on timestamp alone reads only the timestamp of the rows
// its page can hold and fetches the page. None of them reads a body. A
// request with facets builds the entries but does not use them: its
// facets need their columns' values.
//
// Waiting: the histogram and the search wait for a build in flight for
// the same entry, up to what is left of the request's first-wait cap
// (FirstWait); the count, which a page sends before the search, and a
// second builder, which needs its own facet rows, do not.
//
// An entry is keyed by the segment, its file (the footer's key) and the
// compiled clause with its arguments, the time range included, so it
// serves only requests with the same filter and the same absolute range.
// A sealed file's rows never change; an entry goes when its file is
// removed (HoldForRemoval), when it has not been used for matchTTL, and
// when the pool needs its bytes: they are counted in the sealed-read
// pool as holds, which a statement that needs them takes back. The cache
// holds at most L_read / matchShare. The open segment, a filter that
// reads no body or JSON, and an executor without a pool have no cache.

// matchTTL is how long an unused entry is kept (a variable for tests).
var matchTTL = 60 * time.Second

// matchShare: the cache holds at most L_read / matchShare.
const matchShare = 8

// matchRowBytes is an entry's bytes a matching row: its position and its
// time, packed (#332).
const matchRowBytes = 8

// matchScanRowBytes is a statement's bytes a row it returns for the
// cache: its position and its time, as BIGINT.
const matchScanRowBytes = 16

// matchEntryOverhead is an entry's bytes besides its rows.
const matchEntryOverhead = 512

// matchRowsCap is the most matching rows a statement returns for the
// cache: with more, it returns none and nothing is stored (a variable
// for tests; see docs/internals/notes/269-facets-large-scans.md).
var matchRowsCap int64 = 1 << 17

// matchKey identifies an entry.
type matchKey struct{ seg, file, where string }

// matchRows is a segment's matching rows (#332): each one's position in
// the file and its time in epoch milliseconds less base, 8 bytes a row.
type matchRows struct {
	base int64
	pos  []uint32
	ms   []int32
}

func (r matchRows) len() int { return len(r.pos) }

// msAt is row i's time in epoch milliseconds, as duckdb.EpochMsSQL
// gives it.
func (r matchRows) msAt(i int) int64 { return r.base + int64(r.ms[i]) }

// packMatches packs rows given as positions and times in epoch
// milliseconds, base being the earliest time. ok is false, and nothing
// is packed, when a position is negative or past uint32, or the times
// span more than int32 milliseconds (about 24.8 days).
func packMatches(pos, ms []int64) (r matchRows, ok bool) {
	if len(pos) != len(ms) {
		return matchRows{}, false
	}
	if len(pos) == 0 {
		return matchRows{}, true
	}
	base := slices.Min(ms)
	r = matchRows{base: base, pos: make([]uint32, len(pos)), ms: make([]int32, len(ms))}
	for i := range pos {
		d := ms[i] - base
		if pos[i] < 0 || pos[i] > math.MaxUint32 || d < 0 || d > math.MaxInt32 {
			return matchRows{}, false
		}
		r.pos[i], r.ms[i] = uint32(pos[i]), int32(d)
	}
	return r, true
}

// matchEntry is a segment's matching rows for one clause, or the mark
// that they were more than a statement returns.
type matchEntry struct {
	key   matchKey
	rows  matchRows
	over  bool
	hold  *poolHold
	timer *time.Timer
	elem  *list.Element
	gone  bool
}

// valid reports whether the entry can still be used: not removed, and
// its bytes not taken back by the pool.
func (m *matchEntry) valid() bool {
	return m != nil && (m.hold == nil || !m.hold.revoked.Load())
}

// matchBuild is a statement in flight that will store an entry; done is
// closed when it ends, err set when it failed.
type matchBuild struct {
	done chan struct{}
	err  error
}

// matchCache is the executor's cache of matches.
type matchCache struct {
	pool  *grantPool
	share int64
	log   *slog.Logger // nil: no log (tests)

	mu      sync.Mutex
	entries map[matchKey]*matchEntry
	lru     *list.List // most recently used first
	bytes   int64      // the entries' holds
	builds  map[matchKey]*matchBuild
	// A segment's generation, kept while it has entries or builds:
	// removing the segment's file moves it, so a build that started
	// before stores nothing.
	gens    map[string]uint64
	refs    map[string]int
	counter uint64
	waiting atomic.Int64 // requests waiting on a build (tests)
}

func newMatchCache(pool *grantPool, limit int64) *matchCache {
	return &matchCache{pool: pool, share: limit / matchShare, entries: map[matchKey]*matchEntry{}, lru: list.New(),
		builds: map[matchKey]*matchBuild{}, gens: map[string]uint64{}, refs: map[string]int{}}
}

// matchCache is the executor's cache, nil without a pool.
func (e *Executor) matchCache() *matchCache {
	if e.sealed == nil {
		return nil
	}
	return e.sealed.matches
}

// whereKey is a compiled clause as a key: its SQL and its arguments with
// their types, so "1" and 1 differ, and its conditions on raw, which
// are in neither: the SQL names each by a sum of what it compares.
func whereKey(c Compiled) string {
	var b strings.Builder
	b.WriteString(c.SQL)
	if len(c.mask) > 0 {
		b.WriteByte(1)
		b.WriteString(maskSpec(c.mask))
	}
	for _, a := range c.Args {
		b.WriteByte(0)
		switch v := a.(type) {
		case time.Time:
			b.WriteString("t" + strconv.FormatInt(v.UTC().UnixNano(), 10))
		case string:
			b.WriteString("s" + strconv.Itoa(len(v)) + ":" + v)
		case int:
			b.WriteString("i" + strconv.Itoa(v))
		case int64:
			b.WriteString("i" + strconv.FormatInt(v, 10))
		case float64:
			b.WriteString("f" + strconv.FormatFloat(v, 'g', -1, 64))
		case bool:
			b.WriteString("b" + strconv.FormatBool(v))
		case []string:
			b.WriteString("S" + strconv.Itoa(len(v)))
			for _, s := range v {
				b.WriteString(":" + strconv.Itoa(len(s)) + ":" + s)
			}
		default:
			fmt.Fprintf(&b, "%T:%v", v, v)
		}
	}
	return b.String()
}

// matchKeyFor is the key of segment s's matches for w, and its footer;
// ok is false when the cache does not apply.
func (e *Executor) matchKeyFor(ctx context.Context, s catalog.Segment, w *segmentWhere) (matchKey, *footer, bool) {
	if e.matchCache() == nil || w == nil || s.State == catalog.StateActive || !s.LocalPath.Valid {
		return matchKey{}, nil, false
	}
	f, err := e.footerOf(ctx, s)
	if err != nil {
		return matchKey{}, nil, false
	}
	if r := w.reads(f.layout); !r.readsBody() && !r.readsJSON() {
		return matchKey{}, nil, false
	}
	where, err := w.forLayout(f.layout)
	if err != nil {
		return matchKey{}, nil, false
	}
	return matchKey{seg: s.ID, file: f.key, where: whereKey(where)}, f, true
}

// lookup is the entry for key, made the most recently used, or the build
// in flight for it.
func (c *matchCache) lookup(key matchKey) (*matchEntry, *matchBuild) {
	c.mu.Lock()
	m := c.entries[key]
	if m != nil && !m.valid() {
		c.removeLocked(m)
		if c.log != nil {
			c.log.Debug("match cache: the segment's matching rows were taken back by the sealed-read pool", "segment", key.seg)
		}
		m = nil
	}
	if m != nil {
		c.lru.MoveToFront(m.elem)
		m.timer.Reset(matchTTL)
	}
	b := c.builds[key]
	c.mu.Unlock()
	if m != nil {
		c.pool.touch(m.hold)
		return m, nil
	}
	return nil, b
}

// begin registers a build of key. ok is false when one is in flight.
func (c *matchCache) begin(key matchKey) (b *matchBuild, gen uint64, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b := c.builds[key]; b != nil {
		return b, 0, false
	}
	b = &matchBuild{done: make(chan struct{})}
	c.builds[key] = b
	c.refLocked(key.seg)
	return b, c.gens[key.seg], true
}

// finish ends build b of key, failed with err or not.
func (c *matchCache) finish(key matchKey, b *matchBuild, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.builds[key] == b {
		delete(c.builds, key)
	}
	b.err = err
	close(b.done)
	c.unrefLocked(key.seg)
}

func (c *matchCache) refLocked(seg string) {
	if c.refs[seg] == 0 {
		c.counter++
		c.gens[seg] = c.counter
	}
	c.refs[seg]++
}

func (c *matchCache) unrefLocked(seg string) {
	if c.refs[seg] <= 1 {
		delete(c.refs, seg)
		delete(c.gens, seg)
		return
	}
	c.refs[seg]--
}

// storeOver marks key's matches as more than a statement could hold.
func (c *matchCache) storeOver(key matchKey, gen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gens[key.seg] != gen {
		return
	}
	if old := c.entries[key]; old != nil {
		c.removeLocked(old)
	}
	c.insertLocked(&matchEntry{key: key, over: true})
}

// store keeps rows as key's entry out of a statement's grant of
// grant bytes, which it releases: kept reports that it did, the bytes
// it kept staying granted as the entry's hold. Nothing is stored when
// the segment's file was removed since the build began (gen), or when
// the entry is larger than the cache.
func (c *matchCache) store(key matchKey, gen uint64, rows matchRows, grant int64) (kept bool) {
	bytes := matchEntryOverhead + matchRowBytes*int64(rows.len())
	if bytes > c.share || bytes > grant {
		return false
	}
	// The pool's lock, then the cache's: never the other way round.
	h := c.pool.releaseKeeping(grant, bytes)
	c.mu.Lock()
	if c.gens[key.seg] != gen {
		c.mu.Unlock()
		c.pool.drop(h)
		return true
	}
	var evicted []*poolHold
	if old := c.entries[key]; old != nil {
		evicted = append(evicted, old.hold)
		c.removeLocked(old)
	}
	for c.bytes+bytes > c.share && c.lru.Len() > 0 {
		old := c.lru.Back().Value.(*matchEntry)
		evicted = append(evicted, old.hold)
		c.removeLocked(old)
	}
	c.insertLocked(&matchEntry{key: key, rows: rows, hold: h})
	c.mu.Unlock()
	for _, old := range evicted {
		c.pool.drop(old)
	}
	return true
}

func (c *matchCache) insertLocked(m *matchEntry) {
	c.entries[m.key] = m
	m.elem = c.lru.PushFront(m)
	if m.hold != nil {
		c.bytes += m.hold.bytes
	}
	c.refLocked(m.key.seg)
	m.timer = time.AfterFunc(matchTTL, func() { c.expire(m) })
}

// removeLocked takes m out of the cache; its hold is the caller's to
// drop.
func (c *matchCache) removeLocked(m *matchEntry) {
	if m.gone {
		return
	}
	m.gone = true
	if c.entries[m.key] == m {
		delete(c.entries, m.key)
	}
	c.lru.Remove(m.elem)
	if m.hold != nil {
		c.bytes -= m.hold.bytes
	}
	if m.timer != nil {
		m.timer.Stop()
	}
	c.unrefLocked(m.key.seg)
}

// expire removes m once it has gone unused for matchTTL.
func (c *matchCache) expire(m *matchEntry) {
	c.mu.Lock()
	if m.gone {
		c.mu.Unlock()
		return
	}
	c.removeLocked(m)
	c.mu.Unlock()
	c.pool.drop(m.hold)
}

// drop removes m, used and found stale.
func (c *matchCache) drop(m *matchEntry) { c.expire(m) }

// forget removes segment id's entries and moves its generation, so a
// build in flight stores nothing: its file is being removed.
func (c *matchCache) forget(id string) {
	c.mu.Lock()
	if c.refs[id] > 0 {
		c.counter++
		c.gens[id] = c.counter
	}
	var holds []*poolHold
	for _, m := range c.entries {
		if m.key.seg == id {
			holds = append(holds, m.hold)
			c.removeLocked(m)
		}
	}
	c.mu.Unlock()
	for _, h := range holds {
		c.pool.drop(h)
	}
}

// flush removes every entry. The executor stays usable, so a build in
// flight may still store its entry afterwards.
func (c *matchCache) flush() {
	c.mu.Lock()
	var holds []*poolHold
	for _, m := range c.entries {
		holds = append(holds, m.hold)
		c.removeLocked(m)
	}
	c.mu.Unlock()
	for _, h := range holds {
		c.pool.drop(h)
	}
}

// forgetMatches drops segment id's matches when it is removed.
func (e *Executor) forgetMatches(id string) {
	if c := e.matchCache(); c != nil {
		c.forget(id)
	}
}

// matchWait is whether a request waits for a build in flight: the
// search and the histogram do, the count does not.
type matchWait bool

const (
	waitBuild matchWait = true
	noWait    matchWait = false
)

// awaitMatch is key's entry, waiting for a build in flight when wait is
// set, on ctx, for at most what is left of the request's first-wait cap.
// nil: none (a miss, a failed build, or the wait ran out). A build that
// failed because the pool was busy, for a request that has had no grant
// yet and has already waited its cap (its waits on builds summed over
// its segments), answers ErrSealedReadsBusy; a request that has had a
// grant waits on its context alone, as in the pool.
func (e *Executor) awaitMatch(ctx context.Context, key matchKey, wait matchWait) (*matchEntry, error) {
	c := e.matchCache()
	sess := sessionFrom(ctx)
	capWait := e.sealed.opts.FirstWait
	for {
		m, b := c.lookup(key)
		if m != nil || b == nil || !wait || sess == nil {
			return m, nil
		}
		left := capWait - time.Duration(sess.buildWaited.Load())
		if left <= 0 {
			return nil, nil
		}
		start := time.Now()
		t := time.NewTimer(left)
		c.waiting.Add(1)
		var err error
		select {
		case <-b.done:
		case <-ctx.Done():
			err = ctx.Err()
		case <-t.C:
		}
		c.waiting.Add(-1)
		t.Stop()
		sess.buildWaited.Add(int64(time.Since(start)))
		if err != nil {
			return nil, err
		}
		select {
		case <-b.done:
		default:
			return nil, nil
		}
		if b.err != nil {
			if errors.Is(b.err, ErrSealedReadsBusy) && !sess.granted.Load() && time.Duration(sess.buildWaited.Load()) >= capWait {
				return nil, ErrSealedReadsBusy
			}
			m, _ := c.lookup(key)
			return m, nil
		}
	}
}

// checkMatch is the use-time check of a consumer that runs no statement
// on m (the histogram, the count): with the segment held, its row must
// still name m's file. release frees the hold; ok false skips the
// segment as removed, and drops m.
func (e *Executor) checkMatch(ctx context.Context, m *matchEntry) (release func(), ok bool, err error) {
	release = e.acquireSegment(m.key.seg)
	row, err := e.cat.GetSegment(ctx, m.key.seg)
	if err == nil && row.LocalPath.Valid && row.LocalPath.String != "" {
		if key, kerr := footerKey(row); kerr == nil && key == m.key.file {
			return release, true, nil
		}
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		release()
		return func() {}, false, err
	}
	release()
	e.matchCache().drop(m)
	return func() {}, false, nil
}

// matchBuilder is a fold or facet_scan statement's part in the cache:
// it asks the statement for the matching rows and stores them once it
// has succeeded. Its methods do nothing on a nil builder, which a
// statement the cache does not apply to has.
type matchBuilder struct {
	c     *matchCache
	key   matchKey
	gen   uint64
	build *matchBuild
	log   *slog.Logger
	err   error
	ended bool
	// A try's state: asked is set when it asked for the rows, rows or
	// tooMany once it got them or found them too many.
	asked   bool
	tooMany bool
	m       matchRows
	rows    bool
}

// beginMatch is the builder for segment s's matches of base, nil when
// the cache does not apply or another request is building them.
func (e *Executor) beginMatch(ctx context.Context, s catalog.Segment, base *segmentWhere) *matchBuilder {
	key, _, ok := e.matchKeyFor(ctx, s, base)
	if !ok {
		return nil
	}
	c := e.matchCache()
	if m, _ := c.lookup(key); m != nil {
		return nil
	}
	b, gen, ok := c.begin(key)
	if !ok {
		return nil
	}
	return &matchBuilder{c: c, key: key, gen: gen, build: b, log: e.logger}
}

// reset starts a try.
func (mb *matchBuilder) reset() {
	if mb == nil {
		return
	}
	mb.asked, mb.tooMany, mb.rows, mb.m = false, false, false, matchRows{}
}

// cap is how many rows a try on the file f describes may return for the
// cache: 0 when it is not the file the key names.
func (mb *matchBuilder) cap(f *footer) int64 {
	if mb == nil || f.key != mb.key.file {
		return 0
	}
	mb.asked = true
	return matchRowsCap
}

// found takes a try's rows: facet_positions' replace facet_scan's
// over() (#332).
func (mb *matchBuilder) found(buf *facetScanBuf) {
	if mb == nil || !mb.asked {
		return
	}
	if buf.matched {
		mb.m, mb.rows, mb.tooMany = buf.m, true, false
		return
	}
	mb.tooMany = true
}

// over marks a try's matches as more than its statement could hold.
func (mb *matchBuilder) over() {
	if mb != nil && mb.asked {
		mb.tooMany = true
	}
}

// keep is the statement's keep: it stores what the successful try found.
func (mb *matchBuilder) keep(grant int64) bool {
	if mb == nil {
		return false
	}
	switch {
	case mb.rows:
		kept := mb.c.store(mb.key, mb.gen, mb.m, grant)
		if kept {
			mb.log.Debug("match cache: keeping the segment's matching rows", "segment", mb.key.seg, "rows", mb.m.len())
		} else {
			mb.log.Debug("match cache: the segment's matching rows are larger than the cache or the statement's grant", "segment", mb.key.seg, "rows", mb.m.len())
		}
		return kept
	case mb.tooMany:
		mb.c.storeOver(mb.key, mb.gen)
		mb.log.Debug("match cache: the segment's matching rows are more than a statement returns", "segment", mb.key.seg)
	}
	return false
}

// done records the statement's error, for the requests waiting on it.
func (mb *matchBuilder) done(err error) {
	if mb != nil {
		mb.err = err
	}
}

// end ends the build; it does nothing after the first call.
func (mb *matchBuilder) end() {
	if mb != nil && !mb.ended {
		mb.ended = true
		mb.c.finish(mb.key, mb.build, mb.err)
	}
}
