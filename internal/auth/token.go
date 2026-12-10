package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"
)

// API tokens are "lp_" + 48 lowercase hex characters (24 random bytes).
const (
	TokenPrefix   = "lp_"
	tokenHexLen   = 48
	tokenShownLen = 8
)

// NewToken returns a fresh token, its sha256 hex hash and its display
// prefix.
func NewToken() (token, hash, prefix string, err error) {
	b := make([]byte, tokenHexLen/2)
	if _, err := rand.Read(b); err != nil {
		return "", "", "", err
	}
	token = TokenPrefix + hex.EncodeToString(b)
	return token, HashToken(token), token[len(TokenPrefix) : len(TokenPrefix)+tokenShownLen], nil
}

// HashToken returns the stored form of a token or session id.
func HashToken(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// IsTokenShaped reports whether s looks like a Logpond API token. Any
// other bearer value (an IdP JWT forwarded by a proxy) is ignored.
func IsTokenShaped(s string) bool {
	if len(s) != len(TokenPrefix)+tokenHexLen || !strings.HasPrefix(s, TokenPrefix) {
		return false
	}
	for _, c := range s[len(TokenPrefix):] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// ExtractBearer returns the token from the request's
// `Authorization: Bearer` header, or "" when there is none.
func ExtractBearer(r *http.Request) string {
	tok, _ := ParseBearer(r.Header.Get("Authorization"))
	return tok
}

// ParseBearer pulls the token out of an `Authorization: Bearer <tok>`
// header value. The scheme is case-insensitive, and the token may not
// contain whitespace. Returns "" / false when the header is missing or
// malformed.
func ParseBearer(header string) (string, bool) {
	header = strings.TrimSpace(header)
	const scheme = "bearer "
	if len(header) <= len(scheme) || !strings.EqualFold(header[:len(scheme)], scheme) {
		return "", false
	}
	tok := strings.TrimSpace(header[len(scheme):])
	if tok == "" || strings.ContainsAny(tok, " \t\r\n") {
		return "", false
	}
	return tok, true
}

// ValidTokenName trims name and checks it is 1-200 runes with no
// control characters.
func ValidTokenName(name string) (string, bool) {
	name = strings.TrimSpace(name)
	n := utf8.RuneCountInString(name)
	if n == 0 || n > 200 || !utf8.ValidString(name) {
		return name, false
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return name, false
		}
	}
	return name, true
}

// signSession returns "<id>.<sig>" for a session id.
func signSession(secret []byte, id string) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(id))
	return id + "." + base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

// maxCookieLen bounds a session cookie value before any work.
const maxCookieLen = 128

// verifySession checks a cookie value and returns the session id. A bad
// value is rejected without a catalog read.
func verifySession(secret []byte, v string) (string, bool) {
	if len(v) > maxCookieLen || strings.Count(v, ".") != 1 {
		return "", false
	}
	i := strings.IndexByte(v, '.')
	id := v[:i]
	// Only the canonical encoding of a 32-byte id is accepted.
	if raw, err := base64.RawURLEncoding.Strict().DecodeString(id); err != nil || len(raw) != 32 {
		return "", false
	}
	want := signSession(secret, id)
	if !hmac.Equal([]byte(want), []byte(v)) {
		return "", false
	}
	return id, true
}

// newSessionID returns 32 random bytes, base64url.
func newSessionID() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
