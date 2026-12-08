package ui

// featureRoutes holds the route functions features add from their own
// files. Register runs them after the core routes, in the order Go runs
// the package's init functions (file name order).
var featureRoutes []func(s *Server, r Router)

// registerRoutes adds a feature's UI routes. Call it from an init
// function in the feature's own file, so adding a feature never edits
// the route table in ui.go:
//
//	func init() {
//		registerRoutes(func(s *Server, r Router) {
//			r.Get("/ui/saved-queries", s.handleSavedQueries)
//		})
//	}
func registerRoutes(fn func(s *Server, r Router)) {
	featureRoutes = append(featureRoutes, fn)
}
