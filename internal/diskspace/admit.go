package diskspace

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
)

// Ticket is an admitted rehydrate's reservation. Its methods are safe
// on a nil ticket, which a nil monitor hands out.
type Ticket struct {
	m       *Monitor
	release func()
	what    string

	mu       sync.Mutex
	cancelFn context.CancelCauseFunc
	done     bool
}

// Admit checks that a job writing n bytes fits (JobFits) and reserves
// them. A refusal is a *RefusedError. Call Release if the job is never
// started, and Bind first thing inside the job.
func (m *Monitor) Admit(n int64, what string) (*Ticket, error) {
	if m == nil {
		return nil, nil
	}
	d := m.JobFits(n)
	if !d.OK {
		return nil, &RefusedError{Free: d.Free, Reserved: d.Reserve, What: what}
	}
	return &Ticket{m: m, release: m.HoldBytes(n), what: what}, nil
}

// Bind derives the job's context from runCtx, cancelled with cause
// ErrDiskFull when the level reaches flood, and returns done, which
// releases the reservation. If flood began since Admit, the context is
// already cancelled.
func (t *Ticket) Bind(runCtx context.Context) (context.Context, func()) {
	if t == nil {
		return runCtx, func() {}
	}
	ctx, cancel := context.WithCancelCause(runCtx)
	t.mu.Lock()
	t.cancelFn = cancel
	t.mu.Unlock()
	t.m.mu.Lock()
	t.m.jobs[t] = struct{}{}
	t.m.mu.Unlock()
	if t.m.Level() == LevelFlood {
		cancel(ErrDiskFull)
	}
	return ctx, func() {
		t.Release()
		cancel(nil)
	}
}

// Release gives the reservation back and unregisters the job. It is
// idempotent.
func (t *Ticket) Release() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return
	}
	t.done = true
	t.mu.Unlock()
	t.m.mu.Lock()
	delete(t.m.jobs, t)
	t.m.mu.Unlock()
	t.release()
}

func (t *Ticket) cancel(cause error) {
	t.mu.Lock()
	fn := t.cancelFn
	t.mu.Unlock()
	if fn != nil {
		fn(cause)
	}
}

// Cause returns ErrDiskFull when ctx was cancelled for a full disk, so
// the job records disk_full rather than "context canceled"; otherwise
// err.
func Cause(ctx context.Context, err error) error {
	if err != nil && errors.Is(context.Cause(ctx), ErrDiskFull) {
		return ErrDiskFull
	}
	return err
}

// Upload is an admitted upload. Its methods are safe on nil.
type Upload struct {
	release func()
	stopped atomic.Bool
}

// Done releases the upload's reservation.
func (u *Upload) Done() {
	if u != nil {
		u.release()
	}
}

// IsDiskFull reports whether err is the upload stopped for a full disk:
// ErrDiskFull, or any error once the body reader stopped for it, in
// case the multipart parser dropped the wrap.
func (u *Upload) IsDiskFull(err error) bool {
	if err == nil {
		return false
	}
	if u != nil && u.stopped.Load() {
		return true
	}
	return IsDiskFull(err)
}

// IsDiskFull reports whether err is a stop or refusal for a full disk.
func IsDiskFull(err error) bool { return errors.Is(err, ErrDiskFull) }

// AdmitUpload checks an import's upload before its body is read: the
// level, and its Content-Length against the threshold, counted twice
// when os.TempDir() is on the data filesystem (the multipart spill and
// the copy), once against each filesystem otherwise. It reserves the
// bytes and replaces r.Body with a reader that stops with ErrDiskFull
// once the level reaches flood. A request without Content-Length is
// admitted on the level alone.
func (m *Monitor) AdmitUpload(r *http.Request) (*Upload, error) {
	if m == nil {
		return nil, nil
	}
	if err := m.Refusal("import"); err != nil {
		return nil, err
	}
	n := max(r.ContentLength, 0)
	onData := n
	if m.upload == 0 {
		onData = 2 * n
	}
	d := m.JobFits(onData)
	if !d.OK {
		return nil, &RefusedError{Free: d.Free, Reserved: d.Reserve, What: "import"}
	}
	if m.upload > 0 && n > 0 {
		s := m.Last()
		if s.Dirs[m.upload].Free < n {
			return nil, &RefusedError{Free: s.Dirs[m.upload].Free, What: "import"}
		}
	}
	u := &Upload{release: m.HoldBytes(onData)}
	r.Body = &levelReader{m: m, r: r.Body, u: u}
	return u, nil
}

type levelReader struct {
	m *Monitor
	r io.ReadCloser
	u *Upload
}

func (l *levelReader) Read(p []byte) (int, error) {
	if l.m.Level() == LevelFlood {
		l.u.stopped.Store(true)
		return 0, ErrDiskFull
	}
	return l.r.Read(p)
}

func (l *levelReader) Close() error { return l.r.Close() }

// Writer wraps w so a write at flood fails with ErrDiskFull; for the
// copy of an import into rehydrated/.
func (m *Monitor) Writer(w io.Writer) io.Writer {
	if m == nil {
		return w
	}
	return &levelWriter{m: m, w: w}
}

type levelWriter struct {
	m *Monitor
	w io.Writer
}

func (l *levelWriter) Write(p []byte) (int, error) {
	if l.m.Level() == LevelFlood {
		return 0, ErrDiskFull
	}
	return l.w.Write(p)
}
