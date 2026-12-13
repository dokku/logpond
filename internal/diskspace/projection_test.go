package diskspace

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// defaultTerms are close to the default expected load (1,000 events/s
// of 1KB): about 1.6MB/s into the open segment, the 252s seal estimate
// and the sealed-read spill, so F is 2GiB.
func defaultTerms() Terms {
	return Terms{ExpectedGrowth: 1.6e6, SealSeconds: 252, QuerySpill: QuerySpillBytes, Window: time.Hour}
}

func at(h, m int) time.Time { return time.Date(2026, 5, 12, h, m, 0, 0, time.UTC) }

// run samples every 5 seconds until the clock reaches end, calling grow
// (when set) before each sample to change the segment state.
func run(m *Monitor, f *fakeFS, end time.Time, grow func(f *fakeFS)) Snapshot {
	var s Snapshot
	for f.clock().Before(end) {
		f.set(func(f *fakeFS) {
			f.now = f.now.Add(5 * time.Second)
			if grow != nil {
				grow(f)
			}
		})
		s = m.Sample()
	}
	return s
}

// #284: an idle instance with modest free space is not projected a
// window of expected load. Once ingest's rate has been watched for a
// sixth of the window it reads 0, nothing is projected for the open
// window and a job fits beside the reserve alone.
func TestProjection_IdleInstance(t *testing.T) {
	m, f := newFakeAt(t, 6*gib, defaultTerms(), at(14, 0), false)
	if s := m.Sample(); s.Projection != ProjectExpected || s.Level != LevelLow {
		t.Fatalf("just started: projection %q level %s, want expected_load and low", s.Projection, s.Level)
	}
	s := run(m, f, at(14, 10), nil)
	if s.Projection != ProjectObserved || s.Level != LevelOK || s.LowWatermark != s.Reserve || s.Reserve != 2*gib {
		t.Fatalf("idle 10 minutes: projection %q level %s low watermark %d reserve %d", s.Projection, s.Level, s.LowWatermark, s.Reserve)
	}
	tk, err := m.Admit(gib, "rehydrate")
	if err != nil {
		t.Fatalf("1GiB on an idle instance with 6GiB free: %v", err)
	}
	tk.Release()
	_, err = m.Admit(5*gib, "rehydrate")
	var re *RefusedError
	if !errors.As(err, &re) || re.Kind != RefusedFit || re.SealNeed != 0 {
		t.Fatalf("5GiB: %#v", err)
	}
	want := "not enough free disk for this rehydrate: it needs 5GiB, and 2GiB must stay free for the reserve, but 6GiB is free, short by 1GiB; rehydrate refused"
	if err.Error() != want {
		t.Fatalf("message\n%s\nwant\n%s", err, want)
	}
	// An idle hour after it: the same, from :00.
	if s := run(m, f, at(15, 1), nil); s.Projection != ProjectObserved || s.Level != LevelOK {
		t.Fatalf("next hour: projection %q level %s", s.Projection, s.Level)
	}
}

// Just started, the rest of the window is projected at the expected
// load: at :50 only the 10 minutes left, at :05 the 55 left.
func TestProjection_JustStarted(t *testing.T) {
	terms := defaultTerms()
	m, _ := newFakeAt(t, 8*gib, terms, at(14, 50), false)
	s := m.Sample()
	want := SealNeed(int64(terms.ExpectedGrowth*600), terms.ExpectedGrowth, terms.SealSeconds)
	if s.Projection != ProjectExpected || s.Left != 10*time.Minute || s.LowWatermark-s.Reserve != want {
		t.Fatalf("at :50: projection %q left %s need %d, want %d", s.Projection, s.Left, s.LowWatermark-s.Reserve, want)
	}
	tk, err := m.Admit(gib, "rehydrate")
	if err != nil {
		t.Fatalf("1GiB at :50 with 8GiB free: %v", err)
	}
	tk.Release()
	_, err = m.Admit(4*gib, "rehydrate")
	if err == nil || !strings.Contains(err.Error(), "for the open window's seal (projected from expected_load for the 10 minutes left)") || !strings.Contains(err.Error(), "short by") {
		t.Fatalf("4GiB at :50: %v", err)
	}

	m, _ = newFakeAt(t, 8*gib, terms, at(14, 5), false)
	if _, err := m.Admit(gib, "rehydrate"); err == nil || !strings.Contains(err.Error(), "the 55 minutes left") {
		t.Fatalf("1GiB at :05 just after a start: %v", err)
	}
}

// A burst late in a window that was idle is projected at its peak for
// the time left, not spread over the whole window.
func TestProjection_BurstAfterIdle(t *testing.T) {
	m, f := newFakeAt(t, 500*gib, defaultTerms(), at(14, 0), false)
	run(m, f, at(14, 40), nil)
	f.set(func(f *fakeFS) {
		f.st = SegmentState{Files: map[string]int64{"cur": 1 << 20}, Open: 1, Current: 1 << 20, Elapsed: 40 * time.Minute}
	})
	m.Sample()
	s := run(m, f, at(14, 41), func(f *fakeFS) {
		n := f.st.Files["cur"] + 5e6 // 1MB/s
		f.st.Files = map[string]int64{"cur": n}
		f.st.Current = n
		f.st.Elapsed = f.now.Sub(at(14, 0))
	})
	cur := s.Current
	want := SealNeed(cur+int64(s.Rate*s.Left.Seconds()), s.Growth, 252)
	if s.Rate < 0.9e6 || s.Projection != ProjectObserved || s.LowWatermark-s.Reserve != want {
		t.Fatalf("rate %.0f projection %q need %d, want %d", s.Rate, s.Projection, s.LowWatermark-s.Reserve, want)
	}
	if scaled := SealNeed(cur*60/41, s.Growth, 252); want <= scaled {
		t.Fatalf("the burst's projection %d is not above the window's scaling %d", want, scaled)
	}
}

// After a flood the senders' backlog arrives; for TrustAge the rest of
// the window is projected at the expected load, not at the rate seen
// while ingest was refused.
func TestProjection_BacklogAfterFlood(t *testing.T) {
	terms := defaultTerms()
	m, f := newFakeAt(t, 500*gib, terms, at(14, 0), false)
	f.set(func(f *fakeFS) {
		f.st = SegmentState{Files: map[string]int64{"cur": 1 << 20}, Open: 1, Current: 1 << 20}
	})
	run(m, f, at(14, 20), func(f *fakeFS) { f.st.Elapsed = f.now.Sub(at(14, 0)) })
	f.set(func(f *fakeFS) { f.free = gib })
	if s := run(m, f, at(14, 35), func(f *fakeFS) { f.st.Elapsed = f.now.Sub(at(14, 0)) }); s.Level != LevelFlood {
		t.Fatalf("level %s, want flood", s.Level)
	}
	f.set(func(f *fakeFS) { f.free = 500 * gib })
	s := run(m, f, at(14, 41), func(f *fakeFS) {
		n := f.st.Files["cur"] + 5e6
		f.st.Files = map[string]int64{"cur": n}
		f.st.Current = n
		f.st.Elapsed = f.now.Sub(at(14, 0))
	})
	want := SealNeed(s.Current+int64(terms.ExpectedGrowth*s.Left.Seconds()), s.Growth, terms.SealSeconds)
	if s.Projection != ProjectExpected || s.LowWatermark-s.Reserve != want {
		t.Fatalf("after the flood: projection %q need %d, want %d", s.Projection, s.LowWatermark-s.Reserve, want)
	}
	if s := run(m, f, at(14, 46), nil); s.Projection == ProjectExpected {
		t.Fatalf("still %q TrustAge after the flood", s.Projection)
	}
}

func TestTrustAge(t *testing.T) {
	if TrustAge(time.Hour) != 10*time.Minute || TrustAge(5*time.Minute) != 2*time.Minute || TrustAge(24*time.Hour) != 4*time.Hour {
		t.Fatal(TrustAge(time.Hour), TrustAge(5*time.Minute), TrustAge(24*time.Hour))
	}
}

// The window's own scaling still wins for steady ingest.
func TestProjection_SteadyWindow(t *testing.T) {
	m, f := newFakeAt(t, 500*gib, defaultTerms(), at(14, 0), false)
	s := run(m, f, at(14, 30), func(f *fakeFS) {
		n := f.st.Current + 8e6 // 1.6MB/s
		f.st = SegmentState{Files: map[string]int64{"cur": n}, Open: 1, Current: n, Elapsed: f.now.Sub(at(14, 0))}
	})
	if s.Projection != ProjectWindow {
		t.Fatalf("projection %q, want window", s.Projection)
	}
	if _, what := s.sealFor(); !strings.Contains(what, "projected from its") {
		t.Fatalf("seal text %q", what)
	}
}

// An import buffered on the data disk counts twice, and says so.
func TestAdmitUpload_DoubledMessage(t *testing.T) {
	m, _ := newFakeAt(t, 2*gib+gib/2, Terms{Explicit: gib, Window: time.Hour}, at(14, 0), true)
	r := httptest.NewRequest("POST", "/api/import", strings.NewReader("x"))
	r.ContentLength = gib
	_, err := m.AdmitUpload(r)
	if err == nil || !strings.Contains(err.Error(), "it needs 2GiB (twice the 1GiB upload, which is buffered on the data disk before it is copied)") || !strings.Contains(err.Error(), "import refused") {
		t.Fatalf("doubled upload: %v", err)
	}
}

func TestRefusedError_Messages(t *testing.T) {
	for _, c := range []struct {
		e    RefusedError
		want string
	}{
		{RefusedError{Kind: RefusedTempDir, What: "import", Need: 4 * gib, Free: gib + gib/5},
			"not enough free disk in the system temp folder for this import: it needs 4GiB but 1.2GiB is free there, short by 2.8GiB; import refused"},
		{RefusedError{Kind: RefusedFlood, What: "rehydrate", Free: gib, Reserve: 2 * gib, Release: 3 * gib},
			"disk is nearly full: 1GiB free, below the 2GiB reserve; rehydrate refused"},
		{RefusedError{Kind: RefusedFlood, What: "import", Free: 2*gib + gib/2, Reserve: 2 * gib, Release: 3 * gib},
			"disk is nearly full: 2.5GiB free, not yet back above the 3GiB it must reach after falling below the 2GiB reserve; import refused"},
		{RefusedError{Kind: RefusedFlood, What: "import", Free: 14 * gib, Reserve: 2 * gib, Release: 3 * gib},
			"disk is nearly full: free space reached the 2GiB reserve during this import (14GiB free now); import refused"},
		{RefusedError{Kind: RefusedFlood, What: "rehydrate", Free: 50 * gib, Reserve: 2 * gib, Deferred: 1},
			"disk is nearly full: recovery has writes waiting for free space; rehydrate refused"},
		{RefusedError{Kind: RefusedFit, What: "rehydrate", Need: 200, Free: 2*gib + 100, Held: 0, Reserve: 2 * gib},
			"not enough free disk for this rehydrate: it needs 200B, and 2GiB must stay free for the reserve, but 2GiB is free, short by 100B; rehydrate refused"},
		{RefusedError{Kind: RefusedFit, What: "rehydrate", Need: 4 * gib, Free: 9 * gib, Held: gib, Reserve: 2 * gib, SealNeed: 3 * gib, Seal: "the closed window waiting to seal"},
			"not enough free disk for this rehydrate: it needs 4GiB, and 2GiB must stay free for the reserve plus 3GiB for the closed window waiting to seal, but 9GiB is free and 1GiB of it is held by running jobs, short by 1GiB; rehydrate refused"},
	} {
		if got := c.e.Error(); got != c.want {
			t.Errorf("got\n%s\nwant\n%s", got, c.want)
		}
		if !errors.Is(&c.e, ErrDiskFull) {
			t.Error("not ErrDiskFull")
		}
	}
}
