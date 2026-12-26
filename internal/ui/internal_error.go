package ui

import "net/http"

const internalErrorMessage = "The request failed. The server log has the details."

// internalError logs a failure of the catalog, DuckDB or the disk and
// returns the text the page shows for it. err can hold SQL, segment ids
// and file paths, so it stays in the log (#416).
func (s *Server) internalError(what string, err error) string {
	s.logger.Error(what, "err", err)
	return internalErrorMessage
}

func (s *Server) writeInternalError(w http.ResponseWriter, what string, err error) {
	http.Error(w, s.internalError(what, err), http.StatusInternalServerError)
}
