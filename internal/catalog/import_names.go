package catalog

import (
	"context"
	"fmt"
	"path/filepath"
)

// SegmentsNamed returns the segments an import as id may share a file
// with (#411): those whose id is id, the case of its letters aside, and
// those whose local file is called file, whatever its folder and case.
// The caller decides which of them count on its disk.
func (c *Catalog) SegmentsNamed(ctx context.Context, id, file string) ([]Segment, error) {
	tail := string(filepath.Separator) + file
	rows, err := c.db.QueryContext(ctx, `
        SELECT `+segmentColumns+` FROM segments
        WHERE id = ? COLLATE NOCASE
           OR substr(local_path, -length(?)) = ? COLLATE NOCASE`, id, tail, tail)
	if err != nil {
		return nil, fmt.Errorf("listing the segments named %s: %w", id, err)
	}
	defer rows.Close()
	var out []Segment
	for rows.Next() {
		s, err := scanSegment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
