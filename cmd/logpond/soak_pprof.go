//go:build soaksample

package main

import (
	"net/http"
	_ "net/http/pprof"
	"os"
)

// LOGPOND_SOAK_PPROF=<addr> serves net/http/pprof on addr in soak
// builds (#200), for CPU profiles of the ingest path under load.
func init() {
	if addr := os.Getenv("LOGPOND_SOAK_PPROF"); addr != "" {
		go func() { _ = http.ListenAndServe(addr, nil) }()
	}
}
