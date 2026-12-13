package ui

import (
	"net/http"
	"strconv"

	"github.com/dokku/logpond/internal/uploadbody"
)

// importCheckOverhead stands in for the multipart headers and
// boundaries around the two files, which the browser adds to their
// sizes. The real overhead is a few hundred bytes.
const importCheckOverhead = 16 << 10

func init() {
	registerRoutes(func(s *Server, r Router) {
		r.Get("/ui/admin/import/check", s.handleAdminImportCheck)
	})
}

// handleAdminImportCheck answers whether an import of `bytes` file
// bytes would be admitted, so the Admin form can refuse it before
// uploading (#287): 204 when it would, 409 with X-Import-Refused and
// the import result fragment when it would not. The form uploads on
// any other answer, and the upload is checked again.
func (s *Server) handleAdminImportCheck(w http.ResponseWriter, r *http.Request) {
	n, err := strconv.ParseInt(r.URL.Query().Get("bytes"), 10, 64)
	if err != nil || n < 0 {
		http.Error(w, "bytes must be a non-negative integer", http.StatusBadRequest)
		return
	}
	refuse := func(msg string) {
		w.Header().Set("X-Import-Refused", "true")
		s.renderHTML(w, "fragments/admin_import_result.html", importResultView{Error: msg}, http.StatusConflict)
	}
	// The cap applies to the files alone, so files the upload would
	// carry under it are never refused for size here.
	if n > uploadbody.MaxImportBody {
		refuse(uploadbody.TooLargeText)
		return
	}
	// The same admission an upload of that size gets. The reservation
	// it takes is released at once; while it is held, a concurrent
	// import only sees less room, never more.
	upload, err := s.disk.AdmitUpload(&http.Request{ContentLength: n + importCheckOverhead, Body: http.NoBody})
	if err != nil {
		refuse(err.Error())
		return
	}
	upload.Done()
	w.WriteHeader(http.StatusNoContent)
}
