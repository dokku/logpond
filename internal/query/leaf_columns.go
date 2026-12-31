package query

import (
	"context"
	"fmt"
	"strings"
)

// FileColumn is a column of a Parquet file, by DESCRIBE's name and type.
type FileColumn struct{ Name, Type string }

func columnTypes(columns []FileColumn) map[string]string {
	types := make(map[string]string, len(columns))
	for _, c := range columns {
		types[c.Name] = c.Type
	}
	return types
}

// leafColumns gives the column that each leaf of the file at src is in, by
// DuckDB's name of it. columns are the file's as DESCRIBE gives them, and
// paths its leaves as the metadata does, by column_id. It goes by
// position, as DuckDB does: DuckDB names the schema's top-level elements
// in their order, renames the later ones of a name in place, puts the
// columns it adds after them (a hive folder's, file_row_number, filename),
// and finds a leaf's data by its place among all leaves, which is the
// column_id. A path is only text: a nested column's leaf can have the path
// of another column, or of the name that DuckDB made up for one.
//
// In a plain file, such as any that Logpond sealed, every column is one
// leaf, so the leaves are the columns. For another one it reads the
// schema. It gives nil for a file whose schema doesn't fit.
func leafColumns(ctx context.Context, db Queryer, src string, columns []FileColumn, paths []string) ([]string, error) {
	out := make([]string, 0, len(paths))
	for i, p := range paths {
		if i == len(columns) || !columns[i].oneLeaf(p) {
			break
		}
		out = append(out, columns[i].Name)
	}
	if len(out) == len(paths) {
		return out, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT name, type IS NOT NULL, coalesce(num_children, 0) FROM parquet_schema('`+src+`') ORDER BY column_id`)
	if err != nil {
		return nil, fmt.Errorf("reading segment schema: %w", err)
	}
	defer rows.Close()
	// top is the top-level element being read, and open how many more
	// elements it has.
	out, fits := out[:0], true
	top, open := -1, int64(0)
	for root := true; rows.Next(); root = false {
		var name string
		var typed bool
		var children int64
		if err := rows.Scan(&name, &typed, &children); err != nil {
			return nil, fmt.Errorf("scanning segment schema: %w", err)
		}
		if root || !fits {
			continue
		}
		if open == 0 {
			top, open = top+1, 1
			if top == len(columns) || !nameFrom(columns[top].Name, name) {
				fits = false
				continue
			}
		}
		open += children - 1
		if children == 0 {
			fits = typed
			out = append(out, columns[top].Name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading segment schema: %w", err)
	}
	if !fits || open != 0 || len(out) != len(paths) {
		return nil, nil
	}
	return out, nil
}

// oneLeaf reports whether the column's type takes exactly one leaf, a
// value or a list of them, and path is what it is called. A STRUCT can
// have any number, and none.
func (c FileColumn) oneLeaf(path string) bool {
	typ := c.Type
	for strings.HasSuffix(typ, "[]") {
		typ = strings.TrimSuffix(typ, "[]")
	}
	if holdsOthers(typ) {
		return false
	}
	return path == c.Name || typ != c.Type && strings.HasPrefix(path, c.Name+", ")
}

// holdsOthers reports whether a column of type typ is more than its one
// leaf.
func holdsOthers(typ string) bool { return nestedType(typ) || typ == "VARIANT" }

// nameFrom reports whether DuckDB can have given the name to a column
// that the file calls column: that, or it with numbers added, x_1.
func nameFrom(name, column string) bool {
	rest, ok := strings.CutPrefix(name, column)
	return ok && (rest == "" || rest[0] == '_' && strings.Trim(rest, "_0123456789") == "")
}
