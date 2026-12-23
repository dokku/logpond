//go:build soaksample

package main

import (
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
)

// startSoakPprof serves Go's profiles (net/http/pprof) on the address in
// LOGPOND_SOAK_PPROF, in soak builds only (#200), so a soak can take CPU
// profiles of the ingest path under load. It has its own mux and
// listener, so nothing is added to the main server, which serves its own
// handler. (net/http/pprof registers itself on http.DefaultServeMux in
// every build, since chi's middleware package imports it; no listener
// serves that mux.) Inside a container set it to 0.0.0.0:6060 and
// publish it on the host's loopback only (-p 127.0.0.1:6060:6060),
// reached over an SSH tunnel; see docs/soak-test.md. It logs the address
// it listens on, and an error if it can't.
func startSoakPprof(logger *slog.Logger) {
	addr := os.Getenv("LOGPOND_SOAK_PPROF")
	if addr == "" {
		return
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("soak pprof listener not started", "addr", addr, "err", err)
		return
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	logger.Info("soak pprof listener on", "addr", ln.Addr().String())
	go func() {
		if err := http.Serve(ln, mux); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("soak pprof listener stopped", "addr", ln.Addr().String(), "err", err)
		}
	}()
}
