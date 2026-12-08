package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// feedOptions configures runFeed.
type feedOptions struct {
	URL      string
	Source   string
	Token    string
	Rate     float64
	Interval time.Duration
	Duration time.Duration
	Seed     uint64
	Client   *http.Client
	Now      func() time.Time
	Logger   *slog.Logger
}

// feedResult summarizes what runFeed sent.
type feedResult struct {
	Requests int
	Events   int
	Failures int
}

// runFeed posts generated events stamped with the current time to
// /ingest/{source} at roughly Rate events per second until Duration
// elapses (0 means until ctx is cancelled). Failed requests are logged and
// counted but do not stop the feed, so a slow-starting server does not
// kill a screenshot run. When Duration elapses the feed stops sending new
// batches but lets the one in flight finish, so the result counts every
// event the server accepted. Cancelling ctx aborts the in-flight request.
func runFeed(ctx context.Context, opts feedOptions) (feedResult, error) {
	var res feedResult
	if opts.Rate <= 0 {
		return res, errors.New("rate must be > 0")
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Second
	}
	if opts.Client == nil {
		opts.Client = &http.Client{Timeout: 10 * time.Second}
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	endpoint := strings.TrimRight(opts.URL, "/") + "/ingest/" + opts.Source

	// stop ends the loop; requests use ctx so the Duration deadline never
	// cuts off a batch the server may already have accepted.
	stop := ctx
	if opts.Duration > 0 {
		var cancel context.CancelFunc
		stop, cancel = context.WithTimeout(ctx, opts.Duration)
		defer cancel()
	}

	gen := NewGenerator(opts.Seed)
	ticker := time.NewTicker(opts.Interval)
	defer ticker.Stop()

	perTick := opts.Rate * opts.Interval.Seconds()
	carry := 0.0
	for {
		carry += perTick
		n := int(carry)
		carry -= float64(n)
		if n > 0 {
			end := opts.Now().UTC()
			start := end.Add(-opts.Interval)
			var body bytes.Buffer
			for i := 0; i < n; i++ {
				ts := start.Add(time.Duration(int64(opts.Interval) * int64(i+1) / int64(n)))
				body.Write(gen.Line(ts))
				body.WriteByte('\n')
			}
			err := postBatch(ctx, opts, endpoint, &body)
			if err != nil && ctx.Err() != nil {
				// Interrupted by shutdown; not a server failure.
				return res, nil
			}
			res.Requests++
			if err != nil {
				res.Failures++
				opts.Logger.Warn("feed request failed", "err", err)
			} else {
				res.Events += n
			}
		}

		select {
		case <-stop.Done():
			return res, nil
		case <-ticker.C:
			if stop.Err() != nil {
				return res, nil
			}
		}
	}
}

func postBatch(ctx context.Context, opts feedOptions, endpoint string, body io.Reader) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if opts.Token != "" {
		req.Header.Set("Authorization", "Bearer "+opts.Token)
	}
	resp, err := opts.Client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("POST %s: unexpected status %d", endpoint, resp.StatusCode)
	}
	return nil
}
