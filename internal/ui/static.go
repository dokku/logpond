package ui

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"time"
)

// staticServer serves embedded assets with ETag + Cache-Control headers.
// Assets under /static/vendor/ are dependency-pinned (htmx, alpine,
// open-props) and get a long max-age; Logpond's own CSS/JS get a short
// max-age so dev edits show up immediately. Both paths use ETag so
// repeat requests skip the body entirely.
//
// Logpond's own CSS and JS are written as one file per feature under
// css/ and js/ and served as a single minified bundle each (see
// assetBundles), so a new feature adds a file without editing a shared
// list and the page still makes one request per asset type.
//
// Open Props is served trimmed to the custom properties Logpond uses
// (trimOpenProps). The trimmed copy depends on Logpond's own sources,
// so it is short-cached like them even though it lives under vendor/.
type staticServer struct {
	fs      fs.FS
	logger  *slog.Logger
	etags   map[string]string
	bundles map[string][]byte
}

// assetBundle concatenates every file in Dir with the given extension,
// in file name order, and serves the result at Path. File names start
// with a number so the order is explicit: core files use 00-09, feature
// files use their issue number (see docs/internals/ui-layout.md).
type assetBundle struct {
	Path string // served path under /static/, e.g. "js/app.js"
	Dir  string // source directory under static/
	Ext  string // source file extension
}

// assetBundles lists the first-party bundles the head template loads.
var assetBundles = []assetBundle{
	{Path: "css/app.css", Dir: "css", Ext: ".css"},
	{Path: "js/app.js", Dir: "js", Ext: ".js"},
}

// newStaticHandler builds the bundles and the trimmed Open Props from
// the static files in f. templates holds the page templates, which are
// scanned for the custom properties they use; it may be nil.
func newStaticHandler(f fs.FS, templates fs.FS, logger *slog.Logger) (http.Handler, error) {
	if logger == nil {
		logger = slog.Default()
	}
	s := &staticServer{fs: f, logger: logger, etags: map[string]string{}, bundles: map[string][]byte{}}
	var sources []string
	for _, b := range assetBundles {
		body, err := buildBundle(f, b)
		if err != nil {
			return nil, err
		}
		sources = append(sources, string(body))
		minified, err := minifyBundle(b, body)
		if err != nil {
			return nil, err
		}
		s.bundles[b.Path] = minified
	}
	if err := s.addTrimmedOpenProps(templates, sources); err != nil {
		return nil, err
	}
	s.computeEtags()
	return s, nil
}

// addTrimmedOpenProps serves Open Props trimmed to the custom properties
// that the bundle sources and templates use. Without a vendored copy (a
// checkout where scripts/vendor.sh has not run) there is nothing to trim
// and the path stays a 404, as before.
func (s *staticServer) addTrimmedOpenProps(templates fs.FS, sources []string) error {
	full, err := fs.ReadFile(s.fs, openPropsPath)
	if err != nil {
		return nil
	}
	if templates != nil {
		err := fs.WalkDir(templates, ".", func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			data, err := fs.ReadFile(templates, p)
			if err != nil {
				return err
			}
			sources = append(sources, string(data))
			return nil
		})
		if err != nil {
			return err
		}
	}
	trimmed, err := trimOpenProps(full, sources)
	if err != nil {
		return err
	}
	s.bundles[openPropsPath] = trimmed
	return nil
}

// buildBundle joins the bundle's source files in name order. A file
// that does not end in a newline gets one, so the last line of one file
// never runs into the first line of the next. The bundle's own name is
// skipped in case a stray source file shares it.
func buildBundle(f fs.FS, b assetBundle) ([]byte, error) {
	entries, err := fs.ReadDir(f, b.Dir)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for _, e := range entries { // fs.ReadDir sorts by file name
		name := path.Join(b.Dir, e.Name())
		if e.IsDir() || !strings.HasSuffix(name, b.Ext) || name == b.Path {
			continue
		}
		data, err := fs.ReadFile(f, name)
		if err != nil {
			return nil, err
		}
		buf.Write(data)
		if len(data) > 0 && data[len(data)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}
	return buf.Bytes(), nil
}

func etagFor(data []byte) string {
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:])[:16] + `"`
}

func (s *staticServer) computeEtags() {
	_ = fs.WalkDir(s.fs, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		f, openErr := s.fs.Open(p)
		if openErr != nil {
			return nil
		}
		defer f.Close()
		h := sha256.New()
		if _, copyErr := io.Copy(h, f); copyErr != nil {
			return nil
		}
		s.etags[p] = `"` + hex.EncodeToString(h.Sum(nil))[:16] + `"`
		return nil
	})
	for p, body := range s.bundles {
		s.etags[p] = etagFor(body)
	}
}

func (s *staticServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	clean := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
	if clean == "" || strings.HasPrefix(clean, "..") {
		http.NotFound(w, r)
		return
	}

	var content io.ReadSeeker
	if body, ok := s.bundles[clean]; ok {
		content = bytes.NewReader(body)
	} else {
		f, err := s.fs.Open(clean)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		defer f.Close()

		info, err := f.Stat()
		if err != nil || info.IsDir() {
			http.NotFound(w, r)
			return
		}
		rs, ok := f.(io.ReadSeeker)
		if !ok {
			// embed.FS files implement Seek; this branch is for tests with
			// in-memory FS that don't.
			rs = readSeekerFallback(f)
		}
		content = rs
	}

	etag := s.etags[clean]
	if etag != "" {
		w.Header().Set("ETag", etag)
		if match := r.Header.Get("If-None-Match"); match != "" && strings.Contains(match, etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}

	// Vendor assets are pinned by URL - safe to cache aggressively.
	// First-party assets (css/, js/) and the trimmed Open Props, which
	// changes with them, are short-cached so edits land fast.
	if strings.HasPrefix(clean, "vendor/") && clean != openPropsPath {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	} else {
		w.Header().Set("Cache-Control", "public, max-age=300")
	}

	w.Header().Set("Content-Type", contentTypeFor(clean))
	http.ServeContent(w, r, clean, time.Time{}, content)
}

func contentTypeFor(p string) string {
	switch {
	case strings.HasSuffix(p, ".css"):
		return "text/css; charset=utf-8"
	case strings.HasSuffix(p, ".js"):
		return "application/javascript; charset=utf-8"
	case strings.HasSuffix(p, ".svg"):
		return "image/svg+xml"
	case strings.HasSuffix(p, ".html"):
		return "text/html; charset=utf-8"
	case strings.HasSuffix(p, ".json"):
		return "application/json"
	}
	return "application/octet-stream"
}

// readSeekerFallback buffers an fs.File into a bytes.Reader so
// http.ServeContent's Seek semantics work. embed.FS files already
// satisfy io.ReadSeeker; this exists for unit tests using a fstest.MapFS.
func readSeekerFallback(f fs.File) io.ReadSeeker {
	buf, _ := io.ReadAll(f)
	return &bytesSeeker{data: buf}
}

type bytesSeeker struct {
	data []byte
	pos  int64
}

func (b *bytesSeeker) Read(p []byte) (int, error) {
	if b.pos >= int64(len(b.data)) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.pos:])
	b.pos += int64(n)
	return n, nil
}

func (b *bytesSeeker) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		b.pos = offset
	case io.SeekCurrent:
		b.pos += offset
	case io.SeekEnd:
		b.pos = int64(len(b.data)) + offset
	}
	return b.pos, nil
}
