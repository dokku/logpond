package main

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"time"
)

// Generator produces realistic-looking application log events shaped like
// the JSON a Dokku host ships through Vector. Output is fully determined by
// the seed and the timestamps requested, so repeated runs with the same
// seed and anchor produce identical data.
type Generator struct {
	rng *rand.Rand

	// incidentStart/incidentEnd bound a window during which billing and
	// api errors spike, so facet counts and level distributions have
	// something worth looking at. Zero values disable the incident.
	incidentStart time.Time
	incidentEnd   time.Time
}

// NewGenerator returns a Generator seeded with seed.
func NewGenerator(seed uint64) *Generator {
	return &Generator{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

// SetIncident marks [start, end) as an incident window.
func (g *Generator) SetIncident(start, end time.Time) {
	g.incidentStart = start.UTC()
	g.incidentEnd = end.UTC()
}

func (g *Generator) inIncident(ts time.Time) bool {
	return !g.incidentStart.IsZero() && !ts.Before(g.incidentStart) && ts.Before(g.incidentEnd)
}

// Services is the pool of service names the generator emits.
var Services = []string{"web", "api", "worker", "billing", "auth", "scheduler"}

// Levels is the set of level strings the generator emits.
var Levels = []string{"debug", "info", "warn", "error"}

var serviceWeights = []int{30, 30, 15, 8, 10, 7}

var hosts = []string{"dokku-01", "dokku-02", "dokku-03"}

type endpoint struct {
	method string
	path   string
}

var webEndpoints = []endpoint{
	{"GET", "/"},
	{"GET", "/products"},
	{"GET", "/products/:id"},
	{"GET", "/cart"},
	{"POST", "/cart/items"},
	{"GET", "/checkout"},
	{"POST", "/checkout"},
	{"GET", "/account"},
}

var apiEndpoints = []endpoint{
	{"GET", "/api/users"},
	{"GET", "/api/users/:id"},
	{"GET", "/api/orders"},
	{"POST", "/api/orders"},
	{"GET", "/api/orders/:id"},
	{"PATCH", "/api/orders/:id"},
	{"GET", "/api/products"},
	{"POST", "/api/payments"},
	{"GET", "/api/health"},
}

var jobNames = []string{
	"SendReceiptEmail", "GenerateInvoicePDF", "SyncInventory",
	"ResizeProductImage", "ImportCatalog", "ReindexSearch",
}

var cronJobs = []string{"nightly-report", "cleanup-sessions", "refresh-exchange-rates", "expire-carts"}

var tables = []string{"orders", "order_items", "users", "products", "payments"}

var declineReasons = []string{"insufficient_funds", "card_expired", "do_not_honor", "incorrect_cvc"}

// Timestamps returns event timestamps in [from, to), sorted ascending.
// perMinute is the peak per-minute volume; a diurnal curve scales it down
// overnight (UTC) and the incident window scales it up.
func (g *Generator) Timestamps(from, to time.Time, perMinute float64) []time.Time {
	from, to = from.UTC(), to.UTC()
	var out []time.Time
	for m := from.Truncate(time.Minute); m.Before(to); m = m.Add(time.Minute) {
		rate := perMinute * diurnal(m)
		if g.inIncident(m) {
			rate *= 1.6
		}
		n := int(math.Round(rate * (0.8 + 0.4*g.rng.Float64())))
		for i := 0; i < n; i++ {
			ts := m.Add(time.Duration(g.rng.Int64N(int64(time.Minute))))
			if ts.Before(from) || !ts.Before(to) {
				continue
			}
			out = append(out, ts)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Before(out[j]) })
	return out
}

// diurnal returns a traffic multiplier in [0.3, 1.0] that peaks at 15:00
// UTC and bottoms out at 03:00 UTC.
func diurnal(t time.Time) float64 {
	h := float64(t.Hour()) + float64(t.Minute())/60
	return 0.65 - 0.35*math.Cos(2*math.Pi*(h-3)/24)
}

// Event returns one event as a JSON-ready map with the timestamp ts.
func (g *Generator) Event(ts time.Time) map[string]any {
	ts = ts.UTC()
	svc := Services[g.weighted(serviceWeights)]
	ev := map[string]any{
		"timestamp": ts.Format(time.RFC3339Nano),
		"service":   svc,
		"host":      hosts[g.rng.IntN(len(hosts))],
	}
	switch svc {
	case "web":
		g.httpEvent(ev, ts, svc, webEndpoints)
	case "api":
		if g.rng.IntN(40) == 0 {
			g.slowQuery(ev, svc)
		} else {
			g.httpEvent(ev, ts, svc, apiEndpoints)
		}
	case "worker":
		g.workerEvent(ev, ts)
	case "billing":
		g.billingEvent(ev, ts)
	case "auth":
		g.authEvent(ev)
	case "scheduler":
		g.schedulerEvent(ev)
	}
	return ev
}

// Line returns Event(ts) encoded as a single NDJSON line without the
// trailing newline.
func (g *Generator) Line(ts time.Time) []byte {
	b, err := json.Marshal(g.Event(ts))
	if err != nil {
		// Event only contains strings, ints and nested maps of those.
		panic(fmt.Sprintf("marshal generated event: %v", err))
	}
	return b
}

func (g *Generator) weighted(weights []int) int {
	total := 0
	for _, w := range weights {
		total += w
	}
	n := g.rng.IntN(total)
	for i, w := range weights {
		if n < w {
			return i
		}
		n -= w
	}
	return len(weights) - 1
}

func (g *Generator) hex(n int) string {
	const digits = "0123456789abcdef"
	b := make([]byte, n)
	for i := range b {
		b[i] = digits[g.rng.IntN(len(digits))]
	}
	return string(b)
}

func (g *Generator) userID() int {
	return 1000 + g.rng.IntN(9000)
}

func dokkuAttrs(svc, processType string) map[string]any {
	return map[string]any{"app": "shop-" + svc, "process_type": processType}
}

func (g *Generator) httpEvent(ev map[string]any, ts time.Time, svc string, endpoints []endpoint) {
	ep := endpoints[g.rng.IntN(len(endpoints))]
	status := g.httpStatus(ep, ts, svc)
	duration := int(math.Exp(3.2+0.8*g.rng.NormFloat64())) + 1
	if status >= 500 {
		duration += 2000 + g.rng.IntN(28000)
	}

	level := "info"
	switch {
	case status >= 500:
		level = "error"
	case status >= 400:
		level = "warn"
	case ep.path == "/api/health":
		level = "debug"
	}

	ev["level"] = level
	ev["message"] = fmt.Sprintf("%s %s %d %dms", ep.method, ep.path, status, duration)
	ev["http"] = map[string]any{
		"method":      ep.method,
		"endpoint":    ep.path,
		"status_code": status,
	}
	ev["duration_ms"] = duration
	ev["request_id"] = g.hex(16)
	if ep.path != "/" && ep.path != "/api/health" {
		ev["user_id"] = g.userID()
	}
	ev["dokku"] = dokkuAttrs(svc, "web")
}

func (g *Generator) httpStatus(ep endpoint, ts time.Time, svc string) int {
	if svc == "api" && g.inIncident(ts) && (ep.path == "/api/payments" || ep.path == "/api/orders") && g.rng.IntN(3) == 0 {
		return []int{502, 503, 504}[g.rng.IntN(3)]
	}
	n := g.rng.IntN(1000)
	switch {
	case n < 6:
		return 500
	case n < 30:
		return 404
	case n < 45:
		return 401
	case n < 55:
		return 422
	case n < 90 && ep.method == "GET":
		return 304
	case ep.method == "POST":
		return 201
	case ep.method == "PATCH":
		return 204
	default:
		return 200
	}
}

func (g *Generator) slowQuery(ev map[string]any, svc string) {
	table := tables[g.rng.IntN(len(tables))]
	d := 800 + g.rng.IntN(2400)
	ev["level"] = "warn"
	ev["message"] = fmt.Sprintf("Slow query on %s (%dms): SELECT * FROM %s WHERE customer_id = $1 ORDER BY created_at DESC", table, d, table)
	ev["duration_ms"] = d
	ev["db"] = map[string]any{"table": table}
	ev["dokku"] = dokkuAttrs(svc, "web")
}

func (g *Generator) workerEvent(ev map[string]any, ts time.Time) {
	job := jobNames[g.rng.IntN(len(jobNames))]
	jobID := g.hex(12)
	n := g.rng.IntN(100)
	switch {
	case n < 10:
		ev["level"] = "debug"
		ev["message"] = fmt.Sprintf("Polling queue default: %d jobs ready", g.rng.IntN(12))
	case n < 15 || (g.inIncident(ts) && n < 30):
		attempt := 1 + g.rng.IntN(4)
		ev["level"] = "error"
		ev["message"] = fmt.Sprintf("Job %s failed: context deadline exceeded (attempt %d/5)", job, attempt)
		ev["job"] = map[string]any{"name": job, "id": jobID, "attempt": attempt}
	default:
		d := 50 + g.rng.IntN(3000)
		ev["level"] = "info"
		ev["message"] = fmt.Sprintf("Processed job %s in %dms", job, d)
		ev["job"] = map[string]any{"name": job, "id": jobID}
		ev["duration_ms"] = d
	}
	ev["dokku"] = dokkuAttrs("worker", "worker")
}

func (g *Generator) billingEvent(ev map[string]any, ts time.Time) {
	customer := "cus_" + g.hex(10)
	n := g.rng.IntN(100)
	switch {
	case g.inIncident(ts) && n < 45:
		ev["level"] = "error"
		ev["message"] = fmt.Sprintf("Payment gateway returned 503 for customer %s after %dms", customer, 30000)
		ev["duration_ms"] = 30000
	case n < 12:
		reason := declineReasons[g.rng.IntN(len(declineReasons))]
		ev["level"] = "warn"
		ev["message"] = fmt.Sprintf("Payment declined for customer %s: %s", customer, reason)
		ev["decline_reason"] = reason
	default:
		cents := 500 + g.rng.IntN(25000)
		ev["level"] = "info"
		ev["message"] = fmt.Sprintf("Charged customer %s $%d.%02d", customer, cents/100, cents%100)
		ev["amount_cents"] = cents
	}
	ev["customer_id"] = customer
	ev["dokku"] = dokkuAttrs("billing", "worker")
}

func (g *Generator) authEvent(ev map[string]any) {
	user := g.userID()
	n := g.rng.IntN(100)
	switch {
	case n < 20:
		ev["level"] = "debug"
		ev["message"] = fmt.Sprintf("Session token refreshed for user %d", user)
	case n < 32:
		ev["level"] = "warn"
		ev["message"] = fmt.Sprintf("Failed login for user %d: invalid password", user)
	default:
		ev["level"] = "info"
		ev["message"] = fmt.Sprintf("User %d signed in", user)
	}
	ev["user_id"] = user
	ev["dokku"] = dokkuAttrs("auth", "web")
}

func (g *Generator) schedulerEvent(ev map[string]any) {
	job := cronJobs[g.rng.IntN(len(cronJobs))]
	if g.rng.IntN(100) < 8 {
		ev["level"] = "warn"
		ev["message"] = fmt.Sprintf("Cron job %s overran its 5m schedule", job)
	} else {
		ev["level"] = "info"
		ev["message"] = fmt.Sprintf("Enqueued cron job %s", job)
	}
	ev["cron"] = map[string]any{"job": job}
	ev["dokku"] = dokkuAttrs("scheduler", "clock")
}
