package auth

import (
	"context"
	"errors"
	"time"

	"github.com/dokku/logpond/internal/audit"
	"github.com/dokku/logpond/internal/catalog"
	"github.com/dokku/logpond/internal/config"
)

// User management errors. The API maps them to status codes.
var (
	ErrSelf             = errors.New("you can't change your own role or disable or delete yourself")
	ErrNotBuiltin       = errors.New("only built-in people have a password here")
	ErrConfirmMismatch  = errors.New("the typed username doesn't match")
	ErrInvalidUsername  = errors.New("usernames are 1-128 characters: letters, digits and . _ @ + - (starting with a letter or digit)")
	ErrInvalidRole      = errors.New("role must be viewer or admin")
	ErrInvalidKind      = errors.New("kind must be person or service")
	ErrInvalidTokenName = errors.New("token names are 1-200 characters with no control characters")
)

// NewUser is the input for CreateUser.
type NewUser struct {
	Username string
	Kind     string
	Role     string
	Password string
}

func userMap(u catalog.User) map[string]any {
	status := "active"
	switch {
	case u.Disabled:
		status = "disabled"
	case u.MustChangePassword:
		status = "must_change_password"
	}
	return map[string]any{"id": u.ID, "name": u.Username, "role": u.Role, "disabled": u.Disabled, "kind": u.Kind, "source": u.Source, "status": status}
}

func userTarget(u catalog.User) audit.Target {
	return audit.Target{Type: "user", ID: u.ID, Name: u.Username}
}

// CreateUser adds a built-in person (with a temporary password they must
// change at first sign-in) or a service account.
func (s *Service) CreateUser(ctx context.Context, by *Principal, in NewUser) (catalog.User, error) {
	audit.Annotate(ctx, "user.create", audit.Target{Type: "user", Name: cutName(in.Username)}, nil)
	if !config.ValidUsername(in.Username) {
		return catalog.User{}, ErrInvalidUsername
	}
	if in.Role != catalog.RoleViewer && in.Role != catalog.RoleAdmin {
		return catalog.User{}, ErrInvalidRole
	}
	u := catalog.User{ID: newID(), Username: in.Username, Kind: in.Kind, Role: in.Role, CreatedVia: catalog.CreatedViaAdmin}
	if by != nil {
		u.CreatedBy = by.User.ID
	}
	switch in.Kind {
	case catalog.UserKindPerson:
		if msg := config.PasswordProblem(in.Password); msg != "" {
			return catalog.User{}, PasswordError{Msg: "The initial password " + msg + "."}
		}
		hash, err := s.hasher.Hash(ctx, in.Password)
		if errors.Is(err, ErrBusy) {
			return catalog.User{}, RateLimitedError{Wait: time.Minute}
		}
		if err != nil {
			return catalog.User{}, err
		}
		u.Source, u.PasswordHash, u.MustChangePassword = catalog.UserSourceBuiltin, hash, true
	case catalog.UserKindService:
		u.Source = catalog.UserSourceService
	default:
		return catalog.User{}, ErrInvalidKind
	}
	if err := s.cat.CreateUser(ctx, u); err != nil {
		return catalog.User{}, err
	}
	got, err := s.cat.GetUser(ctx, u.ID)
	if err != nil {
		return catalog.User{}, err
	}
	audit.Annotate(ctx, "user.create", userTarget(got), nil)
	audit.SetChange(ctx, nil, userMap(got))
	s.logger.Info("auth: user created", "user", got.Username, "kind", got.Kind, "role", got.Role)
	return got, nil
}

// UpdateUser changes a user's role and/or disabled flag. You can't
// change your own role or disable yourself, and the last enabled admin
// can't be demoted or disabled (catalog.ErrLastAdmin).
func (s *Service) UpdateUser(ctx context.Context, by *Principal, id string, role *string, disabled *bool) (catalog.User, error) {
	before, err := s.cat.GetUser(ctx, id)
	if err != nil {
		audit.Annotate(ctx, "user.update", audit.Target{Type: "user", ID: id}, nil)
		return catalog.User{}, err
	}
	action := "user.update"
	switch {
	case role != nil:
		action = "role.change"
	case disabled != nil && *disabled:
		action = "user.disable"
	case disabled != nil:
		action = "user.enable"
	}
	audit.Annotate(ctx, action, userTarget(before), nil)
	if by != nil && by.User.ID == id && (role != nil || disabled != nil) {
		return catalog.User{}, ErrSelf
	}
	after := before
	if role != nil {
		if *role != catalog.RoleViewer && *role != catalog.RoleAdmin {
			return catalog.User{}, ErrInvalidRole
		}
		if after, err = s.cat.UpdateUserRole(ctx, id, *role); err != nil {
			return catalog.User{}, err
		}
	}
	if disabled != nil {
		var hashes []string
		if after, hashes, err = s.cat.SetUserDisabled(ctx, id, *disabled); err != nil {
			return catalog.User{}, err
		}
		s.streams.cancelSessions(hashes)
		if *disabled {
			s.streams.cancelUser(id)
		}
	}
	audit.SetChange(ctx, userMap(before), userMap(after))
	return after, nil
}

// ResetPassword gives a built-in person a temporary password they must
// change, and signs them out everywhere.
func (s *Service) ResetPassword(ctx context.Context, by *Principal, id, password string) error {
	u, err := s.cat.GetUser(ctx, id)
	audit.Annotate(ctx, "user.password_reset", audit.Target{Type: "user", ID: id, Name: u.Username}, nil)
	if err != nil {
		return err
	}
	if u.Kind != catalog.UserKindPerson || u.Source != catalog.UserSourceBuiltin {
		return ErrNotBuiltin
	}
	if msg := config.PasswordProblem(password); msg != "" {
		return PasswordError{Msg: "The password " + msg + "."}
	}
	hash, err := s.hasher.Hash(ctx, password)
	if errors.Is(err, ErrBusy) {
		return RateLimitedError{Wait: time.Minute}
	}
	if err != nil {
		return err
	}
	hashes, err := s.cat.SetUserPassword(ctx, id, hash, true, "")
	if err != nil {
		return err
	}
	s.streams.cancelSessions(hashes)
	return nil
}

// DeleteUser removes a user after the typed confirmation matches the
// stored name exactly. Their sessions and tokens go too; content they
// created stays.
func (s *Service) DeleteUser(ctx context.Context, by *Principal, id, confirm string) error {
	u, err := s.cat.GetUser(ctx, id)
	audit.Annotate(ctx, "user.delete", audit.Target{Type: "user", ID: id, Name: u.Username}, nil)
	if err != nil {
		return err
	}
	if by != nil && by.User.ID == id {
		return ErrSelf
	}
	if confirm != u.Username {
		return ErrConfirmMismatch
	}
	deleted, hashes, tokens, err := s.cat.DeleteUser(ctx, id)
	if err != nil {
		return err
	}
	s.streams.cancelSessions(hashes)
	s.streams.cancelTokens(tokens)
	s.streams.cancelUser(id)
	audit.SetChange(ctx, userMap(deleted), nil)
	s.logger.Info("auth: user deleted", "user", deleted.Username)
	return nil
}

// CreateToken makes an API token for owner and returns the secret, shown
// once.
func (s *Service) CreateToken(ctx context.Context, by *Principal, owner catalog.User, name string, readOnly bool) (string, catalog.APIToken, error) {
	name, ok := ValidTokenName(name)
	audit.Annotate(ctx, "token.create", audit.Target{Type: "token", Name: cutName(name)}, map[string]any{"owner": owner.Username})
	if !ok {
		return "", catalog.APIToken{}, ErrInvalidTokenName
	}
	tok, hash, prefix, err := NewToken()
	if err != nil {
		return "", catalog.APIToken{}, err
	}
	t := catalog.APIToken{ID: newID(), UserID: owner.ID, Name: name, TokenHash: hash, Prefix: prefix, ReadOnly: readOnly, CreatedAt: s.now().UTC()}
	if by != nil {
		t.CreatedBy = by.User.ID
	}
	if err := s.cat.CreateAPIToken(ctx, t); err != nil {
		return "", catalog.APIToken{}, err
	}
	audit.Annotate(ctx, "", audit.Target{Type: "token", ID: t.ID, Name: t.Name}, nil)
	audit.SetChange(ctx, nil, map[string]any{"name": t.Name, "read_only": t.ReadOnly, "prefix": t.Prefix})
	return tok, t, nil
}

// RevokeToken deletes one of owner's tokens and closes its streams.
func (s *Service) RevokeToken(ctx context.Context, ownerID, tokenID string) (bool, error) {
	t, err := s.cat.GetAPIToken(ctx, ownerID, tokenID)
	audit.Annotate(ctx, "token.revoke", audit.Target{Type: "token", ID: tokenID, Name: t.Name}, nil)
	if errors.Is(err, catalog.ErrUserNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	ok, err := s.cat.DeleteAPIToken(ctx, ownerID, tokenID)
	if err != nil || !ok {
		return ok, err
	}
	s.streams.cancelTokens([]string{tokenID})
	audit.SetChange(ctx, map[string]any{"name": t.Name, "read_only": t.ReadOnly, "prefix": t.Prefix}, nil)
	return true, nil
}
