package schema2test

import (
	"context"
	"embed"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// The data directory under testdata/main-487c411 was written by
// Logpond at main 487c411, before any of #143: a sealed version 1
// segment (11:00) with its manifest, an open segment (12:00) as a crash
// leaves it, with its WAL, the catalog at migration 14, and an ingest
// journal. events.json lists what each holds. The catalog names the
// sealed file under the placeholder root fixtureRoot.
//
//go:embed all:testdata/main-487c411
var mainFixture embed.FS

const (
	mainFixtureDir = "testdata/main-487c411"
	fixtureRoot    = "/fixture-root"
)

// FixtureEvent is one event of the fixture, as main returned it, with
// the id a search page gave it and the id the live tail gives it.
type FixtureEvent struct {
	Timestamp  time.Time `json:"timestamp"`
	Service    string    `json:"service"`
	Level      string    `json:"level"`
	Message    string    `json:"message"`
	Host       string    `json:"host"`
	Source     string    `json:"source"`
	Attributes string    `json:"attributes"`
	Raw        string    `json:"raw"`
	PageID     string    `json:"page_id"`
	TailID     string    `json:"tail_id"`
}

// FixtureEvents is events.json: the sealed segment's events, the open
// segment's and the journal's.
type FixtureEvents struct {
	Sealed  []FixtureEvent `json:"sealed"`
	Open    []FixtureEvent `json:"open"`
	Journal []FixtureEvent `json:"journal"`
}

// MainFixture copies the fixture's data directory into dir, points
// its catalog's file paths at the copy, and returns the data directory
// and the fixture's events. Opening the catalog applies the migrations
// added since main 487c411.
func MainFixture(ctx context.Context, dir string) (dataDir string, events FixtureEvents, err error) {
	buf, err := mainFixture.ReadFile(mainFixtureDir + "/events.json")
	if err != nil {
		return "", events, err
	}
	if err := json.Unmarshal(buf, &events); err != nil {
		return "", events, err
	}
	dataDir = filepath.Join(dir, "data")
	src := mainFixtureDir + "/data"
	err = fs.WalkDir(mainFixture, src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		dst := filepath.Join(dataDir, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0o755)
		}
		b, err := mainFixture.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, b, 0o644)
	})
	if err != nil {
		return "", events, err
	}
	cat, err := catalog.Open(ctx, filepath.Join(dataDir, "catalog.db"), nil)
	if err != nil {
		return "", events, err
	}
	defer cat.Close()
	_, err = cat.DB().ExecContext(ctx, `UPDATE segments SET local_path = replace(local_path, ?, ?) WHERE local_path IS NOT NULL`, fixtureRoot, dataDir)
	return dataDir, events, err
}
