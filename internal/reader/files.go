package reader

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/dokku/logpond/internal/segments"
)

// InputError reports a path that cannot be read as a segment: it does
// not exist, matches nothing, holds no Parquet files, is not a Parquet
// file, or is a Parquet file without the segment columns.
type InputError struct {
	Path string
	Msg  string
}

func (e *InputError) Error() string { return e.Path + ": " + e.Msg }

// IsInputError reports whether err is an *InputError.
func IsInputError(err error) bool {
	var ie *InputError
	return errors.As(err, &ie)
}

// segmentFile is one Parquet file to read, with the manifest found next
// to it, if any.
type segmentFile struct {
	Path     string
	Manifest *segments.Manifest
	// Duck is the path as DuckDB is given it (duckPath).
	Duck string
}

// LooksLikePath reports whether arg names something on disk or a glob
// that matches something. The read command uses it to tell a trailing
// query argument from a path.
func LooksLikePath(arg string) bool {
	if _, err := os.Stat(arg); err == nil {
		return true
	}
	if strings.HasSuffix(arg, ".parquet") || strings.HasSuffix(arg, ".json") {
		return true
	}
	if hasGlobMeta(arg) {
		m, _ := filepath.Glob(arg)
		return len(m) > 0
	}
	return false
}

func hasGlobMeta(s string) bool { return strings.ContainsAny(s, "*?[") }

// resolve expands args (files, directories, manifests and globs) into
// the Parquet files to read, each once, in path order. A directory is
// walked recursively for *.parquet files. A manifest names the Parquet
// file next to it.
func resolve(args []string) ([]segmentFile, error) {
	seen := map[string]bool{}
	var paths []string
	add := func(p string) {
		abs, err := filepath.Abs(p)
		if err != nil {
			abs = p
		}
		if !seen[abs] {
			seen[abs] = true
			paths = append(paths, abs)
		}
	}
	for _, arg := range args {
		matches := []string{arg}
		if _, err := os.Stat(arg); err != nil {
			if !hasGlobMeta(arg) {
				return nil, &InputError{Path: arg, Msg: "no such file or directory"}
			}
			m, gerr := filepath.Glob(arg)
			if gerr != nil {
				return nil, &InputError{Path: arg, Msg: "bad pattern: " + gerr.Error()}
			}
			if len(m) == 0 {
				return nil, &InputError{Path: arg, Msg: "pattern matches no files"}
			}
			matches = m
		}
		for _, p := range matches {
			info, err := os.Stat(p)
			if err != nil {
				return nil, &InputError{Path: p, Msg: err.Error()}
			}
			switch {
			case info.IsDir():
				found, err := walkParquet(p)
				if err != nil {
					return nil, err
				}
				if len(found) == 0 {
					return nil, &InputError{Path: p, Msg: "no .parquet files in this directory"}
				}
				for _, f := range found {
					add(f)
				}
			case strings.HasSuffix(p, ".manifest.json"):
				m, err := segments.ReadManifestFile(p)
				if err != nil {
					return nil, &InputError{Path: p, Msg: "reading manifest: " + err.Error()}
				}
				if err := checkPlainName(m.ParquetFilename); err != nil {
					return nil, &InputError{Path: p, Msg: err.Error()}
				}
				add(filepath.Join(filepath.Dir(p), m.ParquetFilename))
			default:
				add(p)
			}
		}
	}
	sort.Strings(paths)
	out := make([]segmentFile, 0, len(paths))
	for _, p := range paths {
		if err := checkParquet(p); err != nil {
			return nil, err
		}
		out = append(out, segmentFile{Path: p, Manifest: findManifest(p)})
	}
	return out, nil
}

// maxFileName is the longest file name file systems allow, in bytes.
const maxFileName = 255

// checkPlainName reports why a manifest's parquet_filename may not name
// the file next to it, or nil. The manifest can come from anyone, so the
// name must not lead to another folder (#414). The separators and drive
// letters of every OS are refused on every OS: a manifest that is safe
// to read on one is safe on the others.
func checkPlainName(name string) error {
	drive := len(name) >= 2 && name[1] == ':' && (name[0]|0x20 >= 'a' && name[0]|0x20 <= 'z')
	if name != "" && name != "." && name != ".." && len(name) <= maxFileName &&
		!drive && !strings.ContainsAny(name, "/\\\x00") && filepath.IsLocal(name) {
		return nil
	}
	shown := name
	if len(shown) > maxFileName {
		shown = strings.ToValidUTF8(shown[:maxFileName], "") + "..."
	}
	return fmt.Errorf("its parquet_filename \"%s\" is not a plain file name", shown)
}

// dataDirSegments are the folders of a Logpond data dir that hold
// queryable segments. The rest of a data dir holds copies (the import
// folder keeps each imported file after copying it to rehydrated/) or
// work files, which would be read twice.
var dataDirSegments = []string{filepath.Join("segments", "sealed"), "rehydrated"}

// walkParquet returns the *.parquet files under dir. A Logpond data dir
// (one with a catalog.db) is read from its sealed and rehydrated
// segment folders only.
func walkParquet(dir string) ([]string, error) {
	roots := []string{dir}
	if _, err := os.Stat(filepath.Join(dir, "catalog.db")); err == nil {
		roots = roots[:0]
		for _, sub := range dataDirSegments {
			if info, err := os.Stat(filepath.Join(dir, sub)); err == nil && info.IsDir() {
				roots = append(roots, filepath.Join(dir, sub))
			}
		}
	}
	var out []string
	for _, root := range roots {
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return &InputError{Path: p, Msg: err.Error()}
			}
			if !d.IsDir() && strings.HasSuffix(d.Name(), ".parquet") {
				out = append(out, p)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

var parquetMagic = []byte("PAR1")

// checkParquet confirms path is a readable Parquet file by its magic
// bytes, which start and end every Parquet file.
func checkParquet(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return &InputError{Path: path, Msg: "no such file or directory"}
		}
		return &InputError{Path: path, Msg: err.Error()}
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return &InputError{Path: path, Msg: err.Error()}
	}
	if info.Size() < 12 {
		return &InputError{Path: path, Msg: "not a Parquet file"}
	}
	head := make([]byte, 4)
	tail := make([]byte, 4)
	if _, err := io.ReadFull(f, head); err != nil {
		return &InputError{Path: path, Msg: err.Error()}
	}
	if _, err := f.ReadAt(tail, info.Size()-4); err != nil {
		return &InputError{Path: path, Msg: err.Error()}
	}
	if !bytes.Equal(head, parquetMagic) || !bytes.Equal(tail, parquetMagic) {
		return &InputError{Path: path, Msg: "not a Parquet file"}
	}
	return nil
}

// findManifest returns the manifest stored next to a Parquet file:
// segment-<id>.manifest.json (the data dir and the archive backends) or
// manifest.json (an import folder), when its parquet_filename names the
// file. A missing or unreadable manifest is not an error: the file is
// read without it.
func findManifest(parquetPath string) *segments.Manifest {
	dir, base := filepath.Dir(parquetPath), filepath.Base(parquetPath)
	candidates := []string{filepath.Join(dir, "manifest.json")}
	if strings.HasPrefix(base, "segment-") && strings.HasSuffix(base, ".parquet") {
		id := strings.TrimSuffix(strings.TrimPrefix(base, "segment-"), ".parquet")
		candidates = append([]string{filepath.Join(dir, segments.ManifestFilename(id))}, candidates...)
	}
	for _, c := range candidates {
		m, err := segments.ReadManifestFile(c)
		if err == nil && m.ParquetFilename == base {
			return &m
		}
	}
	return nil
}

func describeFiles(files []segmentFile) string {
	if len(files) == 1 {
		return files[0].Path
	}
	return fmt.Sprintf("%d files", len(files))
}
