package api

import "github.com/go-chi/chi/v5"

// featureRoutes holds the route functions features add from their own
// files. New runs them after the core routes and middleware, in the
// order Go runs the package's init functions (file name order).
var featureRoutes []func(s *Server, r chi.Router)

// registerRoutes adds a feature's API routes. Call it from an init
// function in the feature's own file, so adding a feature never edits
// the route table in server.go:
//
//	func init() {
//		registerRoutes(func(s *Server, r chi.Router) {
//			r.Post("/api/query/export", s.handleQueryExport)
//		})
//	}
func registerRoutes(fn func(s *Server, r chi.Router)) {
	featureRoutes = append(featureRoutes, fn)
}
