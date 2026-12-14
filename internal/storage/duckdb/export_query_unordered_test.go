package duckdb

// SetQueryScanHook sets the function QueryUnordered runs after scan has
// read a try's rows and before the reset, and returns a function that
// restores the old one.
func SetQueryScanHook(fn func()) func() {
	old := queryScanHook
	queryScanHook = fn
	return func() { queryScanHook = old }
}

// SetQueryReadHook sets the function QueryUnordered runs once insertion
// order is off and before the statement, and returns a function that
// restores the old one.
func SetQueryReadHook(fn func()) func() {
	old := queryReadHook
	queryReadHook = fn
	return func() { queryReadHook = old }
}
