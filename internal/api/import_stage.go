package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/dokku/logpond/internal/diskspace"
	"github.com/dokku/logpond/internal/query"
	"github.com/dokku/logpond/internal/segments"
)

// How the watched directory takes a file (#410). Whoever drops a file
// in import/ can still change it afterwards: through a symlink, an open
// file descriptor, a second hard link or by putting another file in its
// place. So the watcher opens each file once, copies what it reads into
// a private folder in rehydrated/, and checks and registers that copy.
// Moving the file instead would keep the same inode, which the process
// that dropped it can go on writing to.
//
// Everything in import/ is reached through an os.Root, so a link in
// that folder, or in imported/ and failed/ below it, cannot lead a read,
// a move or an error.txt out of it.

// watchStagePrefix starts the names of the watcher's staging folders in
// rehydrated/. The uploads' folders have their own, .import-.
const watchStagePrefix = ".watch-"

// removeWatchStages removes the staging folders a stopped process left
// in dir. Only Run calls it, before the watcher's first sweep.
func removeWatchStages(dir string) error {
	left, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	for _, e := range left {
		if e.IsDir() && strings.HasPrefix(e.Name(), watchStagePrefix) {
			err = errors.Join(err, os.RemoveAll(filepath.Join(dir, e.Name())))
		}
	}
	return err
}

// importNow is the watcher's clock.
var importNow = time.Now

// checkNotePrefix starts the names of the notes in rehydrated/ of a
// check that has started, one for each triplet.
const checkNotePrefix = ".check-"

// checkTries is how often the check of one triplet may end with the
// process: twice, since the first can be a restart, or a host that ran
// out of memory for another reason.
const checkTries = 2

// check is query.CheckImport with a note on disk while it runs (#411). A
// footer that got past the guard and still ended the process would do so
// again at each start, because the triplet stays in import/. The note is
// removed however the check ends, so one that is found was left by a
// process that ended during it. The second time the triplet is refused.
func (w *ImportWatcher) check(ctx context.Context, root *os.Root, stem string, m segments.Manifest, parquet, dir string) error {
	sum := sha256.Sum256([]byte(stem))
	note := filepath.Join(dir, checkNotePrefix+hex.EncodeToString(sum[:16]))
	sig := signature(root, stem)
	tries := 0
	if b, err := os.ReadFile(note); err == nil {
		// A changed triplet starts over.
		if n, old, ok := strings.Cut(string(b), " "); ok && old == sig {
			tries, _ = strconv.Atoi(n)
		}
	}
	if tries >= checkTries {
		_ = os.Remove(note)
		return fmt.Errorf("the Parquet may be damaged: Logpond stopped %d times while it checked this file. To try again, move the three files back to import/", tries)
	}
	if err := os.WriteFile(note, fmt.Appendf(nil, "%d %s", tries+1, sig), 0o600); err != nil {
		return fmt.Errorf("%w: %w", segments.ErrImportRetry, err)
	}
	defer os.Remove(note)
	if w.checking != nil {
		w.checking(stem)
	}
	return query.CheckImport(ctx, m, parquet)
}

// removeCheckNotes removes the notes of triplets that are no longer in
// import/.
func removeCheckNotes(dir string, ready map[string]bool) {
	notes, _ := filepath.Glob(filepath.Join(dir, checkNotePrefix+"*"))
	if len(notes) == 0 {
		return
	}
	for stem := range ready {
		sum := sha256.Sum256([]byte(stem))
		own := checkNotePrefix + hex.EncodeToString(sum[:16])
		notes = slices.DeleteFunc(notes, func(n string) bool { return filepath.Base(n) == own })
	}
	for _, n := range notes {
		_ = os.Remove(n)
	}
}

// part is what a message calls a file of a triplet: the suffix alone,
// since the rest of the name comes from whoever dropped it.
func part(name string) string {
	for _, s := range []string{".manifest.json", ".parquet", ".ready"} {
		if strings.HasSuffix(name, s) {
			return "the " + s + " file"
		}
	}
	return "the file"
}

// partError describes err for name's part, without the path a
// fs.PathError or os.LinkError repeats.
func partError(name string, err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}
	return fmt.Errorf("%s: %w", part(name), err)
}

// checkRegular returns name's Lstat in root, or an error when it is
// anything but a regular file.
func checkRegular(root *os.Root, name string) (fs.FileInfo, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, partError(name, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file (%s)", part(name), info.Mode().Type())
	}
	return info, nil
}

// openRegular opens the regular file name in root. The open file is
// compared with the Lstat, so a file swapped in between is refused; it
// does not block on a named pipe.
func openRegular(root *os.Root, name string) (*os.File, fs.FileInfo, error) {
	info, err := checkRegular(root, name)
	if err != nil {
		return nil, nil, err
	}
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, partError(name, err)
	}
	opened, err := f.Stat()
	if err == nil && (!opened.Mode().IsRegular() || !os.SameFile(info, opened)) {
		err = errors.New("changed while it was being opened")
	}
	if err != nil {
		_ = f.Close()
		return nil, nil, partError(name, err)
	}
	return f, opened, nil
}

// stagedFile is a file copied out of the watched directory.
type stagedFile struct {
	name   string      // in import/
	source fs.FileInfo // the file that was copied
	size   int64       // of the copy
	sha256 string      // of the copy
}

// stage copies the regular file name of root to dst and syncs it, since
// the original is deleted once the copy is registered. It copies the
// size the file has when opened, so one that is still growing cannot
// keep it going. The copy is admitted against free disk like an upload:
// an error that diskspace.IsDiskFull matches leaves the file for a later
// sweep.
//
// The copy keeps the original's permissions, less any beyond 0644, so a
// file its owner alone could read does not become readable by others.
// An original over limit bytes is refused unread; 0 is no limit.
func (w *ImportWatcher) stage(ctx context.Context, root *os.Root, name, dst string, limit int64) (stagedFile, error) {
	f, info, err := openRegular(root, name)
	if err != nil {
		return stagedFile{}, err
	}
	defer f.Close()
	if limit > 0 && info.Size() > limit {
		return stagedFile{}, segments.ErrManifestTooLarge
	}
	ticket, err := w.disk.Admit(info.Size(), "import")
	if err != nil {
		return stagedFile{}, err
	}
	defer ticket.Release()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm()&0o644|0o400)
	if err != nil {
		return stagedFile{}, err
	}
	h := sha256.New()
	src := ctxReader{ctx: ctx, r: io.LimitReader(f, info.Size())}
	n, err := io.CopyBuffer(io.MultiWriter(w.disk.Writer(out), h), src, make([]byte, 1<<20))
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if diskspace.IsDiskFull(err) || diskspace.IsFull(err) {
		return stagedFile{}, fmt.Errorf("%w: %w", diskspace.ErrDiskFull, err)
	}
	if err != nil {
		return stagedFile{}, partError(name, err)
	}
	if w.copied != nil {
		w.copied(name)
	}
	return stagedFile{name: name, source: info, size: n, sha256: hex.EncodeToString(h.Sum(nil))}, nil
}

// matches opens the original name of root and reports it as a stagedFile
// when its content hashes to sha.
func matches(ctx context.Context, root *os.Root, name, sha string) (stagedFile, bool) {
	f, info, err := openRegular(root, name)
	if err != nil {
		return stagedFile{}, false
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, ctxReader{ctx: ctx, r: io.LimitReader(f, info.Size())}); err != nil {
		return stagedFile{}, false
	}
	return stagedFile{name: name, source: info}, strings.EqualFold(hex.EncodeToString(h.Sum(nil)), sha)
}

// folderError is a folder in import/ the watcher cannot move files to.
// The triplet stays in import/ until the operator fixes the folder.
type folderError struct {
	dir string // from data_dir, such as import/failed
	err error
}

func (e *folderError) Error() string {
	return fmt.Sprintf("the folder %q cannot take files from import/ (%v), so they wait there: it must be a writable folder on the same filesystem as import/ and not a link that leads out of it; replace or remove it",
		e.dir, e.err)
}

func (e *folderError) Unwrap() error { return e.err }

// checkMoveDir reports whether a file can be moved from import/ to its
// folder dir, by moving an empty one there (#410). It runs before a
// Parquet is copied: a triplet that can be neither finished nor refused
// would otherwise be copied again on every sweep.
func checkMoveDir(root *os.Root, dir string) error {
	// A name nobody can have taken, and only ever a Remove: a fixed name
	// could be given to any folder in import/ by whoever can write there.
	probe := ".logpond-check-" + rand.Text()
	err := func() error {
		f, err := root.OpenFile(probe, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		to := filepath.Join(dir, probe)
		if err := root.Rename(probe, to); err != nil {
			return errors.Join(err, root.Remove(probe))
		}
		return root.Remove(to)
	}()
	if err == nil {
		return nil
	}
	var pe *fs.PathError
	var le *os.LinkError
	switch {
	case errors.As(err, &pe):
		err = pe.Err
	case errors.As(err, &le):
		err = le.Err
	}
	return &folderError{dir: filepath.Join("import", dir), err: err}
}

// checkParents checks import/failed and import/imported, creating them.
func checkParents(root *os.Root) error {
	var errs error
	for _, dir := range []string{"failed", "imported"} {
		// What MkdirAll cannot make, the check describes.
		_ = root.MkdirAll(dir, 0o755)
		errs = errors.Join(errs, checkMoveDir(root, dir))
	}
	return errs
}

// checkChild checks the folder of one triplet, dir, if it exists.
func checkChild(root *os.Root, dir string) error {
	if _, err := root.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return checkMoveDir(root, dir)
}

// failedNow is the clock makeFailedDir names folders by.
var failedNow = time.Now

// makeFailedDir makes the folder of failed/ a refused triplet goes to
// (#411): failed/<stem>, or, when an earlier refusal or anything else
// has that name, failed/<stem>-<time>, the time being UTC to the second,
// with -2 and so on after it when that is taken as well. It never uses a
// folder that is there, so no refusal touches another's files or reason.
func makeFailedDir(root *os.Root, stem string) (string, error) {
	at := ""
	for n := 1; ; n++ {
		suffix := at
		if n > 2 {
			suffix += fmt.Sprintf("-%d", n-1)
		}
		dir := filepath.Join("failed", cutName(stem, maxName-len(suffix))+suffix)
		err := root.Mkdir(dir, 0o755)
		if err == nil || !errors.Is(err, fs.ErrExist) {
			return dir, err
		}
		if at == "" {
			at = failedNow().UTC().Format("-20060102T150405Z")
		}
	}
}

// maxName is the longest file name file systems allow, in bytes.
const maxName = 255

// cutName is name cut to at most n bytes, between characters.
func cutName(name string, n int) string {
	if len(name) <= n {
		return name
	}
	for n > 0 && !utf8.RuneStart(name[n]) {
		n--
	}
	return name[:n]
}

// signature tells whether the triplet stem has changed since it was last
// looked at: the size, time and mode of its files.
func signature(root *os.Root, stem string) string {
	var b strings.Builder
	for _, suffix := range []string{".ready", ".manifest.json", ".parquet"} {
		if info, err := root.Lstat(stem + suffix); err == nil {
			fmt.Fprintf(&b, "%d %d %v", info.Size(), info.ModTime().UnixNano(), info.Mode())
		}
		b.WriteByte(';')
	}
	return b.String()
}

// removeSource deletes the original of a staged file, unless another
// file has taken its name since.
func (s stagedFile) removeSource(root *os.Root) error {
	info, err := root.Lstat(s.name)
	if err != nil {
		return partError(s.name, err)
	}
	if !os.SameFile(info, s.source) {
		return fmt.Errorf("%s was replaced during the import; the new one is left in place", part(s.name))
	}
	if err := root.Remove(s.name); err != nil {
		return partError(s.name, err)
	}
	return nil
}

// ctxReader stops a long copy when ctx ends, so a shutdown does not
// wait for it.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
