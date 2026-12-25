// Package audit records who changed what in Logpond (issue #157). Every
// write request is recorded automatically by the access middleware;
// handlers make an entry readable with Annotate and SetChange.
// Background work records through a Recorder. See docs/authentication.md.
package audit

import (
	"context"
	"sync"
)

// Actor kinds and auth methods.
const (
	KindPerson    = "person"
	KindService   = "service"
	KindAnonymous = "anonymous"
	KindSystem    = "system"

	MethodSession = "session"
	MethodToken   = "token"
	MethodProxy   = "proxy"
	MethodNone    = "none"
)

// Outcomes stored in audit_events.outcome.
const (
	OutcomeSuccess = "success"
	OutcomeFailure = "failure"
)

// Actor is who did it; the access middleware puts it in the request
// context.
type Actor struct {
	UserID    string
	Name      string
	Kind      string // person | service | anonymous | system
	Method    string // session | token | proxy | none
	TokenName string
	ClientIP  string
	// Key is the failure aggregation key for an actor with no user id
	// (the client address, or its /64 for IPv6).
	Key string
	// TokenID tells tokens with the same name apart when events are
	// merged. It is not stored.
	TokenID string
}

// System is the actor for background work.
var System = Actor{Name: "system", Kind: KindSystem, Method: MethodNone}

// Anonymous returns the actor for a request with no principal.
func Anonymous(clientIP, key string) Actor {
	return Actor{Name: "anonymous", Kind: KindAnonymous, Method: MethodNone, ClientIP: clientIP, Key: key}
}

// Target is what an event acted on.
type Target struct{ Type, ID, Name string }

type ctxKey int

const (
	actorKey ctxKey = iota
	pendingKey
)

// WithActor returns ctx carrying a. When ctx has a pending request
// event, its actor is updated too.
func WithActor(ctx context.Context, a Actor) context.Context {
	if p := pendingFrom(ctx); p != nil {
		p.mu.Lock()
		p.actor = a
		p.mu.Unlock()
	}
	return context.WithValue(ctx, actorKey, a)
}

// ActorFrom returns the actor in ctx, or an anonymous actor.
func ActorFrom(ctx context.Context) Actor {
	if a, ok := ctx.Value(actorKey).(Actor); ok {
		return a
	}
	if p := pendingFrom(ctx); p != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.actor
	}
	return Actor{Name: "anonymous", Kind: KindAnonymous, Method: MethodNone}
}

// Pending is the event holder for one write request. The middleware
// creates it with Begin and writes it with Recorder.Finish.
type Pending struct {
	mu      sync.Mutex
	actor   Actor
	action  string
	target  Target
	details map[string]any
	failed  string
	skip    bool
	request string
}

func pendingFrom(ctx context.Context) *Pending {
	p, _ := ctx.Value(pendingKey).(*Pending)
	return p
}

// Begin starts recording a write request with the given route pattern
// ("POST /api/saved-queries") and actor.
func Begin(ctx context.Context, request string, a Actor) (context.Context, *Pending) {
	p := &Pending{actor: a, request: request}
	ctx = context.WithValue(ctx, pendingKey, p)
	return context.WithValue(ctx, actorKey, a), p
}

// Recording reports whether ctx belongs to a write request that is
// being recorded.
func Recording(ctx context.Context) bool { return pendingFrom(ctx) != nil }

// Annotate names the current write request's audit event and adds its
// target and details. A later call merges: a non-empty action or target
// replaces the earlier one, and details keys merge with the later value
// winning. It is a no-op when the request is not being recorded.
func Annotate(ctx context.Context, action string, target Target, details map[string]any) {
	p := pendingFrom(ctx)
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if action != "" {
		p.action = action
	}
	if target != (Target{}) {
		p.target = target
	}
	if len(details) > 0 {
		if p.details == nil {
			p.details = map[string]any{}
		}
		for k, v := range details {
			p.details[k] = v
		}
	}
}

// SetChange attaches a before/after diff to the current request's
// event. Values are JSON-shaped maps with the API's field names; the
// missing side is nil (before on create, after on delete).
func SetChange(ctx context.Context, before, after map[string]any) {
	ch := Change(before, after)
	if len(ch) == 0 {
		return
	}
	Annotate(ctx, "", Target{}, ch)
}

// Fail marks the current request's event as a failure, for handlers
// that answer 2xx but report a failed operation.
func Fail(ctx context.Context, reason string) {
	p := pendingFrom(ctx)
	if p == nil {
		return
	}
	p.mu.Lock()
	p.failed = reason
	if reason != "" {
		if p.details == nil {
			p.details = map[string]any{}
		}
		p.details["error"] = reason
	}
	p.mu.Unlock()
}

// Skip drops the current request's event, for a write route that did
// nothing (for example the password form with auth off).
func Skip(ctx context.Context) {
	if p := pendingFrom(ctx); p != nil {
		p.mu.Lock()
		p.skip = true
		p.mu.Unlock()
	}
}
