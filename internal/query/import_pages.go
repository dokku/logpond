package query

import (
	"context"
	"errors"
	"time"

	"github.com/dokku/logpond/internal/segments"
)

// importPagesTime is how long an import's look at its page headers may
// take, waiting for another's included (#425). A file that needs longer,
// on a slow disk, is imported without the rest of the look: what it would
// have found, a search finds.
var importPagesTime = 10 * time.Second

// importPages lets one import look at page headers at a time: each holds
// its footer, and a header, in memory. It is not importChecks, so that a
// long look keeps no other import from being checked.
var importPages = make(chan struct{}, 1)

// checkPages refuses an import whose columns that searches read hold
// fewer values than its footer says.
func checkPages(ctx context.Context, path string, version int) error {
	pctx, cancel := context.WithTimeout(ctx, importPagesTime)
	defer cancel()
	var names []string
	for _, need := range neededColumns(version) {
		names = append(names, need.name)
	}
	var err error
	select {
	case importPages <- struct{}{}:
		err = segments.CheckParquetPages(pctx, path, names)
		<-importPages
	case <-pctx.Done():
		err = pctx.Err()
	}
	var fe *segments.ParquetFooterError
	switch {
	case errors.As(err, &fe):
		return &FileError{fe.Why}
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, context.DeadlineExceeded):
		return nil
	case err != nil:
		return &CheckError{err}
	}
	return nil
}
