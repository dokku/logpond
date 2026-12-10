package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"golang.org/x/crypto/argon2"
)

// Argon2id parameters: OWASP's listed equivalent of m=19MiB at lower
// memory, chosen for the 256MB budget (PRD §8.2). They are read back
// from the stored string, so they can be raised later.
const (
	argonMemory  = 7168
	argonTime    = 5
	argonThreads = 1
	argonSaltLen = 16
	argonKeyLen  = 32
)

// ErrBusy is returned when the hashing slot stays taken for HashWait.
var ErrBusy = errors.New("password hashing is busy")

// HashWait is how long a caller waits for the hashing slot.
const HashWait = 2 * time.Second

// hasher bounds password hashing to one at a time.
type hasher struct {
	slot  chan struct{}
	dummy string
}

func newHasher() *hasher {
	h := &hasher{slot: make(chan struct{}, 1)}
	h.dummy = hashWith([]byte("logpond-dummy-password"), []byte("logpond-dummy-sa"))
	return h
}

func (h *hasher) acquire(ctx context.Context) error {
	t := time.NewTimer(HashWait)
	defer t.Stop()
	select {
	case h.slot <- struct{}{}:
		return nil
	case <-t.C:
		return ErrBusy
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *hasher) release() { <-h.slot }

// Hash returns the PHC string for pw.
func (h *hasher) Hash(ctx context.Context, pw string) (string, error) {
	if err := h.acquire(ctx); err != nil {
		return "", err
	}
	defer h.release()
	salt := make([]byte, argonSaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	return hashWith([]byte(pw), salt), nil
}

func hashWith(pw, salt []byte) string {
	key := argon2.IDKey(pw, salt, argonTime, argonMemory, argonThreads, argonKeyLen)
	b64 := base64.RawStdEncoding
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s", argon2.Version, argonMemory, argonTime, argonThreads,
		b64.EncodeToString(salt), b64.EncodeToString(key))
}

// Verify checks pw against a PHC string. An empty stored hash (proxy
// users, service accounts, unknown names) is checked against a fixed
// dummy hash so timing doesn't reveal which names exist.
func (h *hasher) Verify(ctx context.Context, stored, pw string) (bool, error) {
	if err := h.acquire(ctx); err != nil {
		return false, err
	}
	defer h.release()
	real := stored != ""
	if !real {
		stored = h.dummy
	}
	ok := verifyPHC(stored, pw)
	return ok && real, nil
}

func verifyPHC(stored, pw string) bool {
	parts := strings.Split(stored, "$")
	if len(parts) != 6 || parts[1] != "argon2id" {
		return false
	}
	var v int
	if _, err := fmt.Sscanf(parts[2], "v=%d", &v); err != nil || v != argon2.Version {
		return false
	}
	var m, t uint32
	var p uint8
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &m, &t, &p); err != nil || m == 0 || t == 0 || p == 0 || m > 1<<20 || t > 64 {
		return false
	}
	b64 := base64.RawStdEncoding
	salt, err := b64.DecodeString(parts[4])
	if err != nil {
		return false
	}
	want, err := b64.DecodeString(parts[5])
	if err != nil || len(want) == 0 || len(want) > 128 {
		return false
	}
	got := argon2.IDKey([]byte(pw), salt, t, m, p, uint32(len(want)))
	return subtle.ConstantTimeCompare(got, want) == 1
}
