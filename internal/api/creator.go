package api

import (
	"context"
	"net/http"

	"github.com/dokku/logpond/internal/auth"
)

// #157: who created saved queries, alerts and facet sets.

// creatorDTO is the created_by field: the creator's id and name, with
// name "deleted user" when the id no longer resolves. It is null when
// the creator is unknown (made before sign-in existed, or with auth
// off).
type creatorDTO struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// actorID returns the signed-in user's id, or "" (auth off).
func actorID(r *http.Request) string {
	if p := auth.FromContext(r.Context()); p != nil && !p.Anonymous {
		return p.User.ID
	}
	return ""
}

// creatorResolver maps creator ids to created_by values.
type creatorResolver func(id string) *creatorDTO

// creators resolves the given creator ids in one catalog read.
func (s *Server) creators(ctx context.Context, ids []string) creatorResolver {
	names := map[string]string{}
	if s.catalog != nil && len(ids) > 0 {
		if m, err := s.catalog.UsernamesByID(ctx, ids); err == nil {
			names = m
		}
	}
	return func(id string) *creatorDTO {
		if id == "" {
			return nil
		}
		if n, ok := names[id]; ok {
			return &creatorDTO{ID: id, Name: n}
		}
		return &creatorDTO{ID: id, Name: "deleted user"}
	}
}
