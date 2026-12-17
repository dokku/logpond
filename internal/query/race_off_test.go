//go:build !race

package query

// raceEnabled reports whether the race detector is on. It slows the
// matchers several times over, so time bounds don't hold under it.
const raceEnabled = false
