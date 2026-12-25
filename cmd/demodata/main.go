// Command demodata produces realistic demo data for a Logpond instance. It
// backs the UI test harness in tests/ui and is handy for
// exploring the UI locally.
//
// It has two subcommands:
//
// seed writes a span of history into an empty data directory before
// Logpond starts. Past segment windows are written through the real
// segment manager and sealed to Parquet, so the result looks exactly like
// an instance that has been running for that long:
//
//	go run ./cmd/demodata seed -config /etc/logpond/config.yaml -span 24h
//
// feed sends a low, steady stream of events stamped with the current time
// to a running instance, which keeps the live tail view moving:
//
//	go run ./cmd/demodata feed -url http://localhost:8080 -rate 5
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dokku/logpond/internal/config"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	var err error
	switch os.Args[1] {
	case "seed":
		err = seedCmd(ctx, logger, os.Args[2:])
	case "feed":
		err = feedCmd(ctx, logger, os.Args[2:])
	case "-h", "-help", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "demodata: unknown subcommand %q\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "demodata: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: demodata <seed|feed> [flags]")
	fmt.Fprintln(os.Stderr, "run `demodata <subcommand> -h` for the flags of each subcommand")
}

func seedCmd(ctx context.Context, logger *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	configPath := fs.String("config", os.Getenv("LOGPOND_CONFIG"), "Logpond config file (defaults to $LOGPOND_CONFIG)")
	source := fs.String("source", "", "source name to seed (defaults to the first configured source)")
	span := fs.Duration("span", 24*time.Hour, "how much history to write, ending now")
	perMinute := fs.Float64("per-minute", 40, "peak events per minute")
	seed := fs.Uint64("seed", 42, "RNG seed")
	sealedAgo := fs.Duration("sealed-ago", 0, "set every sealed segment's sealed_at to this long ago, so retention's protected hour does not cover the seeded segments (test stacks; for the newest windows it lands before the window's end)")
	_ = fs.Parse(args)

	if *configPath == "" {
		return fmt.Errorf("seed: -config or LOGPOND_CONFIG is required")
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}
	res, err := runSeed(ctx, seedOptions{
		Config:    cfg,
		Source:    *source,
		Span:      *span,
		PerMinute: *perMinute,
		Seed:      *seed,
		Now:       time.Now(),
		Logger:    logger,
		SealedAgo: *sealedAgo,
	})
	if err != nil {
		return err
	}
	logger.Info("seed complete", "events", res.Events, "sealed_segments", len(res.Sealed), "active_segment", res.Active)
	return nil
}

func feedCmd(ctx context.Context, logger *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("feed", flag.ExitOnError)
	url := fs.String("url", "http://localhost:8080", "Logpond base URL")
	source := fs.String("source", "default", "ingest source name")
	token := fs.String("token", "", "bearer token, if the source requires one")
	rate := fs.Float64("rate", 5, "events per second")
	interval := fs.Duration("interval", time.Second, "time between ingest requests")
	duration := fs.Duration("duration", 0, "how long to feed (0 = until interrupted)")
	seed := fs.Uint64("seed", 7, "RNG seed")
	_ = fs.Parse(args)

	res, err := runFeed(ctx, feedOptions{
		URL:      *url,
		Source:   *source,
		Token:    *token,
		Rate:     *rate,
		Interval: *interval,
		Duration: *duration,
		Seed:     *seed,
		Logger:   logger,
	})
	if err != nil {
		return err
	}
	logger.Info("feed stopped", "requests", res.Requests, "events", res.Events, "failures", res.Failures)
	return nil
}
