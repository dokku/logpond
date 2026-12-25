package catalog

// #143: a segment's Parquet has a row schema version, and a version 2
// segment can have a bodies file beside it. The catalog records both
// so the code that archives, restores, deletes and reads a segment
// knows what it holds without opening the file.

// segmentSchemaMigration adds the schema version and the bodies file's
// columns. They are nullable: a row from before this migration, and
// every row of a version 1 segment, has NULL in all four.
func segmentSchemaMigration() Migration {
	return Migration{
		Version: 15,
		Stmts: []string{
			`ALTER TABLE segments ADD COLUMN schema_version INTEGER`,
			`ALTER TABLE segments ADD COLUMN bodies_size INTEGER`,
			`ALTER TABLE segments ADD COLUMN bodies_sha256 TEXT`,
			`ALTER TABLE segments ADD COLUMN bodies_window_bytes INTEGER`,
		},
	}
}

// Schema is the row schema version of the segment's Parquet: the
// stored version, or 1 for a row with none.
func (s Segment) Schema() int {
	if s.SchemaVersion.Valid && s.SchemaVersion.Int64 > 1 {
		return int(s.SchemaVersion.Int64)
	}
	return 1
}
