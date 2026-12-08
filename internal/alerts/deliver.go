package alerts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/dokku/logpond/internal/archive"
)

// Delivery defaults.
const (
	DefaultWebhookTimeout = 10 * time.Second
	DefaultScriptTimeout  = 30 * time.Second
	// webhookAttempts bounds retries of one notification: a failed
	// POST is retried twice, after 1s and 2s, and only for network
	// errors, 429 and 5xx. A notification that still fails is tried
	// again at the next check, not sooner.
	webhookAttempts = 3
	// scriptTerminationGrace is how long a timed-out script gets after
	// SIGTERM before SIGKILL.
	scriptTerminationGrace = 5 * time.Second
	scriptOutputCap        = 64 << 10
	webhookBodyDrainCap    = 64 << 10
)

// notifier sends payloads by webhook or script.
type notifier struct {
	client         *http.Client
	webhookTimeout time.Duration
	scriptTimeout  time.Duration
	scriptGrace    time.Duration
	backoff        time.Duration
	logger         *slog.Logger
	// scriptMu runs one alert script at a time, as the archive script
	// backend does (PRD §7.9.3, §8.2).
	scriptMu sync.Mutex
}

func newNotifier(client *http.Client, webhookTimeout, scriptTimeout, backoff time.Duration, logger *slog.Logger) *notifier {
	if client == nil {
		client = &http.Client{}
	}
	// A redirect would turn the POST into a GET; treat it as a failure.
	c := *client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if webhookTimeout <= 0 {
		webhookTimeout = DefaultWebhookTimeout
	}
	if scriptTimeout <= 0 {
		scriptTimeout = DefaultScriptTimeout
	}
	if backoff <= 0 {
		backoff = time.Second
	}
	return &notifier{client: &c, webhookTimeout: webhookTimeout, scriptTimeout: scriptTimeout,
		scriptGrace: scriptTerminationGrace, backoff: backoff, logger: logger}
}

// send delivers p to target. attempts bounds webhook retries; scripts
// run once.
func (n *notifier) send(ctx context.Context, delivery, target string, p Payload, attempts int) error {
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	switch delivery {
	case DeliveryWebhook:
		return n.postWebhook(ctx, target, body, attempts)
	case DeliveryScript:
		return n.runScript(ctx, target, p, body)
	}
	return fmt.Errorf("unknown delivery %q", delivery)
}

func (n *notifier) postWebhook(ctx context.Context, target string, body []byte, attempts int) error {
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			t := time.NewTimer(n.backoff << (i - 1))
			select {
			case <-ctx.Done():
				t.Stop()
				return lastErr
			case <-t.C:
			}
		}
		retry, err := n.postOnce(ctx, target, body)
		if err == nil {
			return nil
		}
		lastErr = err
		n.logger.Warn("alerts: webhook delivery failed", "url", RedactURL(target), "attempt", i+1, "err", err)
		if !retry {
			break
		}
	}
	return lastErr
}

// postOnce sends one POST. The error never includes the URL, which may
// carry a token.
func (n *notifier) postOnce(ctx context.Context, target string, body []byte) (retry bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, n.webhookTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return false, errors.New("invalid webhook URL")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "logpond-alerts/1")
	resp, err := n.client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return true, fmt.Errorf("webhook timed out after %s", n.webhookTimeout)
		}
		return true, fmt.Errorf("webhook request failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, webhookBodyDrainCap))
	_ = resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil
	}
	retry = resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
	return retry, fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
}

// runScript runs an alert script the way the archive script backend
// runs its script (PRD §7.9.3): mode and values as flags, the same
// values as LOGPOND_* variables in a scrubbed environment, a timeout
// with SIGTERM then SIGKILL, captured output in the log, and exit 0 as
// success. The payload JSON is also written to stdin.
func (n *notifier) runScript(ctx context.Context, path string, p Payload, body []byte) error {
	n.scriptMu.Lock()
	defer n.scriptMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, n.scriptTimeout)
	defer cancel()
	invocationID := uuid.NewString()
	cmd := exec.CommandContext(ctx, path, p.args()...)
	env := archive.ScrubInheritedEnv(os.Environ())
	env = append(env, "LOGPOND_MODE=alert", "LOGPOND_INVOCATION_ID="+invocationID)
	for k, v := range p.env() {
		env = append(env, k+"="+v)
	}
	cmd.Env = env
	cmd.Stdin = bytes.NewReader(body)
	cmd.WaitDelay = n.scriptGrace
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	stdout := &cappedWriter{limit: scriptOutputCap}
	stderr := &cappedWriter{limit: scriptOutputCap}
	cmd.Stdout, cmd.Stderr = stdout, stderr

	start := time.Now()
	err := cmd.Run()
	exitCode := 0
	switch {
	case err == nil:
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		exitCode = -1
	default:
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -2
		}
	}
	n.logger.Info("alerts: script invocation", "path", path, "event", p.Event,
		"saved_query_id", p.SavedQuery.ID, "invocation_id", invocationID,
		"exit_code", exitCode, "duration_ms", time.Since(start).Milliseconds())
	if s := strings.TrimSpace(stdout.String()); s != "" {
		n.logger.Info("alerts: script stdout", "invocation_id", invocationID, "stdout", s)
	}
	if s := strings.TrimSpace(stderr.String()); s != "" {
		n.logger.Warn("alerts: script stderr", "invocation_id", invocationID, "stderr", s)
	}
	switch exitCode {
	case 0:
		return nil
	case -1:
		return fmt.Errorf("script timed out after %s", n.scriptTimeout)
	case -2:
		return fmt.Errorf("script failed to start: %v", err)
	}
	if line := firstLine(stderr.String()); line != "" {
		return fmt.Errorf("script exited %d: %s", exitCode, line)
	}
	return fmt.Errorf("script exited %d", exitCode)
}

type cappedWriter struct {
	buf   bytes.Buffer
	limit int
}

func (c *cappedWriter) Write(p []byte) (int, error) {
	if room := c.limit - c.buf.Len(); room > 0 {
		if len(p) > room {
			c.buf.Write(p[:room])
		} else {
			c.buf.Write(p)
		}
	}
	return len(p), nil
}

func (c *cappedWriter) String() string { return c.buf.String() }

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}
