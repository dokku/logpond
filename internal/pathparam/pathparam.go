// Package pathparam reads path parameters of the API and UI routes.
package pathparam

import (
	"net/http"
	"net/url"

	"github.com/go-chi/chi/v5"
)

// Get returns r's path parameter name, decoded. chi routes on
// r.URL.RawPath when Go set one, which it does when the path holds an
// escape it would write differently, such as %2F: the parameter then
// arrives still escaped and is decoded here. Otherwise chi routes on the
// decoded path, and decoding again would change a value that holds a %.
func Get(r *http.Request, name string) string {
	v := chi.URLParam(r, name)
	if r.URL.RawPath == "" {
		return v
	}
	// Go sets RawPath only to a valid encoding of the path.
	if d, err := url.PathUnescape(v); err == nil {
		return d
	}
	return v
}
