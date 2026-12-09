//go:build soaksample

package segments

import (
	"context"
	"database/sql"
	"strings"
)

// MemorySample sums duckdb_memory() over the open active segments and
// returns the total in bytes and, per segment, the tags over 1MiB as
// "tag:MiB" pairs (segments separated by "|"). It returns -1 when no
// segment is open. Built only with the soaksample tag; see
// docs/soak-test.md.
func (m *Manager) MemorySample(ctx context.Context) (int64, string) {
	dbs := m.activeDBs()
	if len(dbs) == 0 {
		return -1, ""
	}
	var total int64
	var tags []string
	for _, db := range dbs {
		var n sql.NullInt64
		var t sql.NullString
		err := db.QueryRowContext(ctx, "SELECT sum(memory_usage_bytes), string_agg(tag || ':' || (memory_usage_bytes>>20), ' ' ORDER BY memory_usage_bytes DESC) FILTER (WHERE memory_usage_bytes > 1048576) FROM duckdb_memory()").Scan(&n, &t)
		if err != nil {
			continue
		}
		total += n.Int64
		tags = append(tags, t.String)
	}
	return total, strings.Join(tags, "|")
}

// ExecActive runs stmt on every open active segment (soak experiments,
// LOGPOND_SOAK_SQL). Built only with the soaksample tag.
func (m *Manager) ExecActive(ctx context.Context, stmt string) error {
	for _, db := range m.activeDBs() {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// QueryActiveStrings runs q on one open active segment and returns the
// rows' first column, or nil when no segment is open. Built only with
// the soaksample tag.
func (m *Manager) QueryActiveStrings(ctx context.Context, q string) []string {
	dbs := m.activeDBs()
	if len(dbs) == 0 {
		return nil
	}
	rows, err := dbs[0].QueryContext(ctx, q)
	if err != nil {
		return []string{"error: " + err.Error()}
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s sql.NullString
		if rows.Scan(&s) == nil {
			out = append(out, s.String)
		}
	}
	return out
}

func (m *Manager) activeDBs() []*sql.DB {
	m.mu.Lock()
	defer m.mu.Unlock()
	dbs := make([]*sql.DB, 0, len(m.active))
	for _, s := range m.active {
		dbs = append(dbs, s.conn.DB())
	}
	return dbs
}
