package reader

import "context"

// RuledOutForTest is, for each input file path, whether the query's
// WHERE rules it out (#305).
func (r *Reader) RuledOutForTest() map[string]bool {
	out := map[string]bool{}
	for _, f := range r.files {
		out[f.Path] = f.ruledOut
	}
	return out
}

// SettingForTest is a DuckDB setting of the reader's connection.
func (r *Reader) SettingForTest(ctx context.Context, name string) (string, error) {
	var v string
	err := r.conn.Conn().QueryRowContext(ctx, "SELECT current_setting('"+name+"')").Scan(&v)
	return v, err
}

// MemoryLimitForTest is the reader's memory limit.
func (r *Reader) MemoryLimitForTest() string { return r.opts.MemoryLimit }
