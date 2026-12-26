package api

import (
	"log/slog"
	"net/http"
)

const internalErrorMessage = "the request failed; the server log has the details"

// writeInternalError answers 500 internal_error for a failure of the
// catalog, DuckDB or the disk. err can hold SQL, segment ids and file
// paths, so it goes to the log, with what failed, and the caller gets a
// general message (#416).
func writeInternalError(logger *slog.Logger, w http.ResponseWriter, what string, err error) {
	logger.Error(what, "err", err)
	writeError(w, http.StatusInternalServerError, "internal_error", internalErrorMessage, nil)
}

func (s *Server) writeInternalError(w http.ResponseWriter, what string, err error) {
	writeInternalError(s.logger, w, what, err)
}

// catalogError marks a failure of the catalog among errors that are
// otherwise the caller's.
type catalogError struct{ error }

func (e catalogError) Unwrap() error { return e.error }
