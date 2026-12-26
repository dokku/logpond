package retention

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// #417: max_size takes imported and rehydrated segments before the ones
// this server collected.

var now417 = time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)

// file417 writes a file of size bytes and returns its path.
func file417(t *testing.T, dir, name string, size int) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, bytes.Repeat([]byte("x"), size), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// import417 registers the file at path as an import does.
func import417(t *testing.T, c *catalog.Catalog, id string, start time.Time, path string) {
	t.Helper()
	if err := c.InsertImportedSegment(context.Background(), catalog.ImportedSegment{
		ID: id, TimeStart: start, TimeEnd: start.Add(time.Hour), RowCount: 1, SizeBytes: 100 << 10, LocalPath: path,
	}); err != nil {
		t.Fatal(err)
	}
}

func evaluator417(t *testing.T, c *catalog.Catalog, o Options) *Evaluator {
	t.Helper()
	o.Catalog, o.Now, o.Logger = c, fixedNow(now417), silentLogger()
	e, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func ids417(as []Action) []string {
	out := []string{}
	for _, a := range as {
		out = append(out, a.SegmentID)
	}
	return out
}

// An import dated far ahead goes before the collected history, whatever
// its window, and a preview shows what the run then does.
func TestMaxSize417_ImportsBeforeCollected(t *testing.T) {
	const kb = 1 << 10
	c, dir := openCatalog(t), t.TempDir()
	for i := 3; i >= 1; i-- {
		id := fmt.Sprintf("collected-%d", i)
		insertSegment(t, c, id, now417.Add(-time.Duration(i)*24*time.Hour), segOpts{localPath: file417(t, dir, id, 100*kb), sizeBytes: 100 * kb})
	}
	import417(t, c, "import-2099", time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC), file417(t, dir, "f", 100*kb))
	import417(t, c, "import-2020", time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), file417(t, dir, "p", 100*kb))
	insertSegment(t, c, "rehydrated", now417.Add(-36*time.Hour), segOpts{state: catalog.StateRehydrated, hasArchive: true, localPath: file417(t, dir, "r", 100*kb)})

	order := []string{"import-2020", "rehydrated", "import-2099", "collected-3", "collected-2", "collected-1"}
	for n := range order {
		e := evaluator417(t, c, Options{MaxSize: int64(600-100*n) * kb})
		r, err := e.Plan(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got := ids417(r.Actions); !slices.Equal(got, order[:n]) {
			t.Errorf("%d over the cap: %v, want %v", n, got, order[:n])
		}
	}

	m, e, err := BuildManager(context.Background(), ManagerOptions{Catalog: c}, Options{Now: fixedNow(now417), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	// Two collected segments are left under a cap of 250KB; the API's
	// floor is 100MB, so the policy is given directly.
	st := m.state.Load()
	next := *st
	next.policy.MaxSize = 250 * kb
	p, err := m.preview(context.Background(), st, &next)
	if err != nil {
		t.Fatal(err)
	}
	e.SetPolicy(next.policy)
	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if got := ids417(r.Actions); !slices.Equal(got, order[:4]) || !slices.Equal(got, ids417(p.Actions)) {
		t.Errorf("ran %v, previewed %v, want %v", got, ids417(p.Actions), order[:4])
	}
	for _, a := range r.Actions {
		if !a.Executed {
			t.Errorf("%s not executed: %+v", a.SegmentID, a)
		}
	}
}

// What max_age removes counts toward the cap first, so no import goes
// for room that is made anyway.
func TestMaxSize417_CountsMaxAgeFirst(t *testing.T) {
	c, dir := openCatalog(t), t.TempDir()
	insertSegment(t, c, "aged", now417.Add(-72*time.Hour), segOpts{localPath: "/tmp/aged", sizeBytes: 4096})
	insertSegment(t, c, "recent", now417.Add(-3*time.Hour), segOpts{localPath: "/tmp/recent", sizeBytes: 4096})
	import417(t, c, "import", now417.Add(-100*time.Hour), file417(t, dir, "i", 4096))
	r, err := evaluator417(t, c, Options{MaxAge: 24 * time.Hour, MaxSize: 8192}).Plan(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := ids417(r.Actions); !slices.Equal(got, []string{"aged"}) {
		t.Errorf("actions %v, want only aged", got)
	}
}

// An import a query reads stays, and nothing collected goes in its place.
func TestMaxSize417_BusyImportSparesCollected(t *testing.T) {
	c, dir := openCatalog(t), t.TempDir()
	insertSegment(t, c, "collected", now417.Add(-72*time.Hour), segOpts{localPath: file417(t, dir, "c", 4096), sizeBytes: 4096})
	import417(t, c, "import", now417.Add(-3*time.Hour), file417(t, dir, "i", 4096))
	e := evaluator417(t, c, Options{MaxSize: 4096, Hold: func(string) (func(), bool) { return nil, false }})
	r, err := e.Run(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if got := ids417(r.Actions); !slices.Equal(got, []string{"import"}) || r.Actions[0].Skipped != SkippedBusy {
		t.Errorf("actions %+v, want import skipped", r.Actions)
	}
}

// Rows whose files are links to one file count as that file once, and go
// together at the turn of the newest, since only that frees it.
func TestMaxSize417_HardLinks(t *testing.T) {
	const kb = 1 << 10
	seed := func(t *testing.T) *catalog.Catalog {
		c, dir := openCatalog(t), t.TempDir()
		insertSegment(t, c, "collected", now417.Add(-72*time.Hour), segOpts{localPath: "/tmp/c", sizeBytes: 100 * kb})
		one := file417(t, dir, "link-0", 100*kb)
		for i := range 20 {
			p := one
			if i > 0 {
				p = filepath.Join(dir, fmt.Sprintf("link-%d", i))
				if err := os.Link(one, p); err != nil {
					t.Fatal(err)
				}
			}
			import417(t, c, fmt.Sprintf("link-%02d", i), now417.Add(time.Duration(i-60)*time.Hour), p)
		}
		import417(t, c, "own", now417.Add(-50*time.Hour), file417(t, dir, "own", 100*kb))
		return c
	}
	for _, tc := range []struct {
		name  string
		max   int64
		links int
		want  int
	}{
		{"all fit, counted once", 300 * kb, 0, 0},
		{"no link goes when that frees nothing", 200 * kb, 0, 1},
		{"all links go together", 100 * kb, 20, 21},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := evaluator417(t, seed(t), Options{MaxSize: tc.max}).Plan(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			links, size := 0, int64(0)
			for _, a := range r.Actions {
				if a.SegmentID == "collected" {
					t.Error("the collected segment goes")
				}
				if a.SegmentID != "own" {
					links++
				}
				size += a.SizeBytes
			}
			if len(r.Actions) != tc.want || links != tc.links || size != 300*kb-tc.max {
				t.Errorf("%d actions, %d of them links, %d bytes; want %d, %d and %d", len(r.Actions), links, size, tc.want, tc.links, 300*kb-tc.max)
			}
		})
	}
}

// Links left out of a plan, as removed by the pass before, do not take
// the file's size with them.
func TestPlanSegments417_ExcludedLinks(t *testing.T) {
	c, dir := openCatalog(t), t.TempDir()
	one := file417(t, dir, "one", 4096)
	if err := os.Link(one, one+"-2"); err != nil {
		t.Fatal(err)
	}
	import417(t, c, "one", now417.Add(-5*time.Hour), one)
	import417(t, c, "two", now417.Add(-4*time.Hour), one+"-2")
	e := evaluator417(t, c, Options{})
	segs, now, err := e.ListForPlan(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r := e.PlanSegments(segs, now, Policy{MaxSize: 1}, PlanOptions{Exclude: map[string]bool{"two": true}})
	if len(r.Actions) != 1 || r.Actions[0].SizeBytes != 4096 {
		t.Errorf("%+v", r.Actions)
	}
}

// An import whose file is gone counts for nothing, so removing it would
// free nothing, and max_size leaves it to its time limit.
func TestMaxSize417_NothingToFree(t *testing.T) {
	c := openCatalog(t)
	insertSegment(t, c, "collected", now417.Add(-72*time.Hour), segOpts{localPath: "/tmp/c", sizeBytes: 4096})
	import417(t, c, "gone", now417.Add(-100*time.Hour), filepath.Join(t.TempDir(), "gone"))
	r, err := evaluator417(t, c, Options{MaxSize: 1}).Plan(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := ids417(r.Actions); !slices.Equal(got, []string{"collected"}) {
		t.Errorf("actions %v", got)
	}
}

// A manifest takes disk too, and counts, but not so that a segment goes
// for its manifest alone while its file stays through another link.
func TestMaxSize417_CountsManifests(t *testing.T) {
	const kb = 1 << 10
	c, dir := openCatalog(t), t.TempDir()
	one := file417(t, dir, "segment-a.parquet", 100*kb)
	if err := os.Link(one, filepath.Join(dir, "segment-c.parquet")); err != nil {
		t.Fatal(err)
	}
	file417(t, dir, "segment-b.parquet", 100*kb)
	for i, id := range []string{"a", "b", "c"} {
		file417(t, dir, "segment-"+id+".manifest.json", 40*kb)
		import417(t, c, id, now417.Add(time.Duration(i-9)*time.Hour), filepath.Join(dir, "segment-"+id+".parquet"))
	}
	for max, want := range map[int64][]string{
		320 * kb: {}, // 2 files and 3 manifests
		319 * kb: {"b"},
		180 * kb: {"b"},
		179 * kb: {"a", "b", "c"},
	} {
		r, err := evaluator417(t, c, Options{MaxSize: max}).Plan(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		size := int64(0)
		for _, a := range r.Actions {
			size += a.SizeBytes
		}
		if got := ids417(r.Actions); !slices.Equal(got, want) || len(want) == 3 && size != 320*kb {
			t.Errorf("cap %d: %v of %d bytes, want %v", max, got, size, want)
		}
	}
}

// A row whose times an older version stored and the catalog could not
// read does not stop retention.
func TestRetention417_UnreadableTimes(t *testing.T) {
	c, dir := openCatalog(t), t.TempDir()
	insertSegment(t, c, "aged", now417.Add(-72*time.Hour), segOpts{localPath: file417(t, dir, "aged", 4096), sizeBytes: 4096})
	early, late := time.Date(-1, 12, 31, 0, 1, 0, 0, time.UTC), time.Date(10000, 1, 1, 23, 58, 59, 0, time.UTC)
	if err := c.InsertImportedSegment(context.Background(), catalog.ImportedSegment{
		ID: "import", TimeStart: early, TimeEnd: late, WindowStart: early, WindowEnd: late, RowCount: 1, LocalPath: file417(t, dir, "i", 4096),
	}); err != nil {
		t.Fatal(err)
	}
	r, err := evaluator417(t, c, Options{MaxAge: 24 * time.Hour, MaxSize: 1}).Run(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if got := ids417(r.Actions); !slices.Equal(got, []string{"import", "aged"}) || !r.Actions[0].Executed || !r.Actions[1].Executed {
		t.Errorf("%+v", r.Actions)
	}
}
