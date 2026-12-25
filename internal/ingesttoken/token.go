// Package ingesttoken holds the ingest tokens of every source (#160):
// the ones from the config file and LOGPOND_INGEST_TOKEN__<source>, and
// the ones created from the Sources tab or the API, which live in the
// catalog as sha256 hashes. It publishes one read-only snapshot that the
// ingest handler checks requests against, and writes each token's last
// use back to the catalog in batches.
package ingesttoken

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
)

// Prefix starts every generated token (PRD §7.1.5).
const Prefix = "lpk_live_"

// randomBytes is the generated token's entropy: 24 bytes, 32 base64url
// characters.
const randomBytes = 24

// shownPrefix is how many characters of the random part the token's
// display prefix keeps ("lpk_live_4f8a").
const shownPrefix = 4

// New returns a new token with its hex sha256 and its display prefix.
func New() (token, hashHex, prefix string, err error) {
	token, err = Generate(Prefix, randomBytes)
	if err != nil {
		return "", "", "", err
	}
	return token, HashHex(token), token[:len(Prefix)+shownPrefix], nil
}

// Generate returns prefix plus n random bytes in base64url. `logpond
// gen-token` and New share it.
func Generate(prefix string, n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("reading random bytes: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

// Hash is the token's sha256.
func Hash(token string) [32]byte { return sha256.Sum256([]byte(token)) }

// HashHex is the token's sha256 in hex, the form the catalog stores.
func HashHex(token string) string {
	h := Hash(token)
	return hex.EncodeToString(h[:])
}

// Fingerprint is the first 8 hex characters of the token's sha256. The
// Sources tab shows it as "#3e1a07c2" for config tokens, and the ingest
// auth failure log uses it, so a failure can be matched to a row.
func Fingerprint(token string) string {
	h := Hash(token)
	return fingerprintOf(h)
}

func fingerprintOf(h [32]byte) string { return hex.EncodeToString(h[:4]) }
