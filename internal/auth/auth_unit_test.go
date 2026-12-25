package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestPassword_HashVerifyRoundTrip(t *testing.T) {
	h := newHasher()
	ctx := context.Background()
	stored, err := h.Hash(ctx, "correct horse battery")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(stored, "$argon2id$v=19$m=7168,t=5,p=1$") {
		t.Fatalf("unexpected PHC string %q", stored)
	}
	if ok, _ := h.Verify(ctx, stored, "correct horse battery"); !ok {
		t.Fatal("right password refused")
	}
	if ok, _ := h.Verify(ctx, stored, "correct horse batterY"); ok {
		t.Fatal("wrong password accepted")
	}
	// An empty stored hash runs against the dummy and is always false.
	if ok, _ := h.Verify(ctx, "", "anything at all"); ok {
		t.Fatal("empty stored hash accepted")
	}
	for _, bad := range []string{"plain", "$argon2i$v=19$m=7168,t=5,p=1$AAAA$AAAA", "$argon2id$v=19$m=x$a$b"} {
		if verifyPHC(bad, "x") {
			t.Fatalf("malformed hash %q accepted", bad)
		}
	}
}

func TestPassword_BusySlot(t *testing.T) {
	h := newHasher()
	if err := h.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer h.release()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := h.Hash(ctx, "x"); err == nil {
		t.Fatal("hash ran while the slot was taken")
	}
}

func TestToken_ShapeAndBearer(t *testing.T) {
	tok, hash, prefix, err := NewToken()
	if err != nil {
		t.Fatal(err)
	}
	if !IsTokenShaped(tok) || HashToken(tok) != hash || !strings.HasPrefix(tok, TokenPrefix+prefix) {
		t.Fatalf("token %q hash %q prefix %q", tok, hash, prefix)
	}
	for _, s := range []string{"", "lp_", "lp_xyz", "eyJhbGciOi.jwt.value", strings.ToUpper(tok), tok + "0"} {
		if IsTokenShaped(s) {
			t.Fatalf("%q read as a token", s)
		}
	}
	cases := map[string]string{
		"Bearer abc":   "abc",
		"bearer  abc ": "abc",
		"BEARER abc":   "abc",
		"Basic abc":    "",
		"Bearer":       "",
		"Bearer a b":   "",
		"":             "",
	}
	for in, want := range cases {
		if got, _ := ParseBearer(in); got != want {
			t.Errorf("ParseBearer(%q) = %q, want %q", in, got, want)
		}
	}
	if _, ok := ValidTokenName("deploy\x07"); ok {
		t.Error("control character accepted in a token name")
	}
	if n, ok := ValidTokenName("  deploy  "); !ok || n != "deploy" {
		t.Errorf("ValidTokenName trimmed to %q, %v", n, ok)
	}
	if _, ok := ValidTokenName(strings.Repeat("x", 201)); ok {
		t.Error("201-rune token name accepted")
	}
}

func TestSessionCookie_SignVerify(t *testing.T) {
	secret := []byte(strings.Repeat("k", 32))
	id, err := newSessionID()
	if err != nil {
		t.Fatal(err)
	}
	v := signSession(secret, id)
	if got, ok := verifySession(secret, v); !ok || got != id {
		t.Fatalf("verify(%q) = %q, %v", v, got, ok)
	}
	// flip swaps one character for a different one, so the value always
	// changes (replacing with a fixed letter is a no-op 1 time in 64).
	flip := func(s string, i int) string {
		c := byte('A')
		if s[i] == 'A' {
			c = 'B'
		}
		return s[:i] + string(c) + s[i+1:]
	}
	sig := strings.IndexByte(v, '.') + 1
	tampered := []string{
		flip(v, len(v)-1),
		flip(v, sig+len(v[sig:])/2),
		flip(v, len(id)/2),
		signSession(secret, id[:len(id)-1]+"_"),
		"x" + v,
		id,
		id + "." + "",
		v + ".extra",
		strings.Repeat("a", 200),
	}
	for _, s := range tampered {
		if _, ok := verifySession(secret, s); ok {
			t.Errorf("tampered cookie %q accepted", s)
		}
	}
	if _, ok := verifySession([]byte(strings.Repeat("o", 32)), v); ok {
		t.Error("cookie accepted under another secret")
	}
}

func TestClassify_Rules(t *testing.T) {
	cases := []struct {
		method, pattern string
		num, level      string
		access          string
		browser         bool
	}{
		{"GET", "/healthz", "1", LevelOpen, "", false},
		{"POST", "/ingest/{source_name}", "2", LevelOpen, "", false},
		{"POST", "/login", "3", LevelOpen, "", false},
		{"GET", "/static/*", "3", LevelOpen, "", false},
		{"GET", "/metrics", "4", LevelMetrics, AccessRead, false},
		{"GET", "/admin/alerts", "4a", LevelViewer, AccessRead, false},
		{"GET", "/admin/users", "5", LevelAdmin, AccessRead, false},
		{"POST", "/api/admin/users", "5", LevelAdmin, AccessWrite, true},
		{"GET", "/api/admin/audit", "5", LevelAdmin, AccessRead, false},
		// #159: a rules preview is a POST that only reads; the writes
		// are browser-only.
		{"POST", "/api/admin/sources/{source}/extract/preview", "5", LevelAdmin, AccessRead, false},
		{"POST", "/ui/admin/sources/{source}/extract/preview", "5", LevelAdmin, AccessRead, false},
		{"PUT", "/api/admin/sources/{source}/extract", "5", LevelAdmin, AccessWrite, true},
		{"DELETE", "/ui/admin/sources/{source}/extract/{field}", "5", LevelAdmin, AccessWrite, true},
		{"POST", "/api/admin/sources/{source}/extract/versions/{revision}/restore", "5", LevelAdmin, AccessWrite, true},
		{"GET", "/api/admin/sources/{source}/extract/versions", "5", LevelAdmin, AccessRead, false},
		{"GET", "/api/segments", "6", LevelAdmin, AccessRead, false},
		{"POST", "/api/rehydrate", "6", LevelAdmin, AccessWrite, false},
		{"POST", "/api/query", "7", LevelViewer, AccessRead, false},
		{"POST", "/api/saved-queries", "8", LevelViewer, AccessWrite, false},
		{"PUT", "/api/saved-queries/{id}/alert", "8", LevelViewer, AccessWrite, false},
		{"POST", "/api/account/tokens", "8", LevelViewer, AccessWrite, true},
		{"DELETE", "/api/account/tokens/{id}", "8", LevelViewer, AccessWrite, false},
		{"GET", "/", "10", LevelViewer, AccessRead, false},
		{"GET", "/api/facets", "10", LevelViewer, AccessRead, false},
		{"POST", "/api/made-up", "11", LevelAdmin, AccessWrite, false},
	}
	for _, c := range cases {
		r := Classify(c.method, c.pattern)
		if r.Num != c.num || r.Level != c.level || r.Access != c.access || r.BrowserOnly != c.browser {
			t.Errorf("%s %s = %+v, want rule %s %s %s browser=%v", c.method, c.pattern, r, c.num, c.level, c.access, c.browser)
		}
	}
}

// Every adminReadPosts key is a POST under an admin prefix that is not
// browser-only, so the map can only turn an admin write into an admin
// read, never open a route up.
func TestAdminReadPosts159(t *testing.T) {
	for key := range adminReadPosts {
		method, pattern, ok := strings.Cut(key, " ")
		if !ok || method != http.MethodPost {
			t.Errorf("%q is not a POST route key", key)
			continue
		}
		if !strings.HasPrefix(pattern, "/api/admin/") && !strings.HasPrefix(pattern, "/ui/admin/") {
			t.Errorf("%q is not under an admin prefix", key)
		}
		if browserOnly[key] {
			t.Errorf("%q is both a read and browser-only", key)
		}
		if r := Classify(method, pattern); r.Level != LevelAdmin || r.Access != AccessRead {
			t.Errorf("%q = %+v, want an admin read", key, r)
		}
	}
	// The same pattern with another method stays a write.
	if r := Classify(http.MethodPut, "/api/admin/sources/{source}/extract/preview"); r.Access != AccessWrite {
		t.Errorf("PUT on the preview pattern = %+v, want a write", r)
	}
}

func peerReq(remote string, headers map[string][]string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = remote
	for k, vs := range headers {
		for _, v := range vs {
			r.Header.Add(k, v)
		}
	}
	return r
}

func prefixes(s ...string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(s))
	for _, p := range s {
		out = append(out, netip.MustParsePrefix(p))
	}
	return out
}

func TestComputePeer_ClientIP(t *testing.T) {
	private := prefixes("127.0.0.0/8", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "::1/128", "fc00::/7")
	cases := []struct {
		name    string
		remote  string
		trusted []netip.Prefix
		xff     []string
		want    string
	}{
		{"untrusted peer ignores XFF", "203.0.113.9:5000", private, []string{"198.51.100.1"}, "203.0.113.9"},
		{"one trusted proxy", "10.0.0.2:5000", private, []string{"203.0.113.7"}, "203.0.113.7"},
		{"trusted LB and proxy", "10.0.0.2:5000", private, []string{"203.0.113.7, 10.0.0.3"}, "203.0.113.7"},
		{"spoofed entries left of the client", "10.0.0.2:5000", private, []string{"1.2.3.4, 203.0.113.7"}, "203.0.113.7"},
		{"all trusted takes leftmost", "10.0.0.2:5000", private, []string{"10.1.1.1, 10.0.0.3"}, "10.1.1.1"},
		{"two header lines", "10.0.0.2:5000", private, []string{"6.6.6.6", "203.0.113.7"}, "203.0.113.7"},
		{"ports stripped", "10.0.0.2:5000", private, []string{"203.0.113.5:4711"}, "203.0.113.5"},
		{"ipv6 port stripped", "10.0.0.2:5000", private, []string{"[2001:db8::1]:443"}, "2001:db8::1"},
		{"empty entries skipped", "10.0.0.2:5000", private, []string{"203.0.113.7, , "}, "203.0.113.7"},
		{"unknown stops the walk", "10.0.0.2:5000", private, []string{"203.0.113.7, unknown, 10.0.0.3"}, "10.0.0.3"},
		{"zoned hop stops the walk", "10.0.0.2:5000", private, []string{"203.0.113.7, fe80::1%evil"}, "10.0.0.2"},
		{"mapped v4 peer matches v4 prefix", "[::ffff:10.0.0.2]:5000", private, []string{"203.0.113.7"}, "203.0.113.7"},
		{"mapped v4 hop", "10.0.0.2:5000", private, []string{"203.0.113.7, ::ffff:10.0.0.1"}, "203.0.113.7"},
		{"nothing trusted", "10.0.0.2:5000", nil, []string{"203.0.113.7"}, "10.0.0.2"},
	}
	for _, c := range cases {
		r := peerReq(c.remote, map[string][]string{"X-Forwarded-For": c.xff})
		info := computePeer(r, c.trusted)
		if got := info.clientIP.String(); got != c.want {
			t.Errorf("%s: client %s, want %s", c.name, got, c.want)
		}
	}
}

func TestComputePeer_Proto(t *testing.T) {
	trusted := prefixes("10.0.0.0/8")
	r := peerReq("10.0.0.2:1", map[string][]string{"X-Forwarded-Proto": {"https"}})
	if !computePeer(r, trusted).https {
		t.Error("https from a trusted peer ignored")
	}
	r = peerReq("203.0.113.1:1", map[string][]string{"X-Forwarded-Proto": {"https"}})
	if computePeer(r, trusted).https {
		t.Error("https from an untrusted peer believed")
	}
	// The proto entry matching the chosen client hop wins.
	r = peerReq("10.0.0.2:1", map[string][]string{
		"X-Forwarded-For":   {"203.0.113.7, 10.0.0.3"},
		"X-Forwarded-Proto": {"https, http"},
	})
	if !computePeer(r, trusted).https {
		t.Error("proto for the client hop not used")
	}
}

func TestClientKey_IPv6Slash64(t *testing.T) {
	key := func(remote string) string {
		r := peerReq(remote, nil)
		return ClientKey(r)
	}
	a, b, c := key("[2001:db8:1:2::a]:1"), key("[2001:db8:1:2:ffff::b]:1"), key("[2001:db8:1:3::a]:1")
	if a != b || a == c {
		t.Fatalf("keys %q %q %q: want the same /64 to share and another to differ", a, b, c)
	}
	if got := key("192.0.2.4:1"); got != "192.0.2.4" {
		t.Fatalf("ipv4 key %q", got)
	}
}

func TestLimiter_PairBackoff(t *testing.T) {
	l := newLimiter(true)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < pairMaxFailures-1; i++ {
		l.fail(limitSignIn, "192.0.2.1", "vera", now)
	}
	if w := l.blocked(limitSignIn, "192.0.2.1", "vera", now); w != 0 {
		t.Fatalf("blocked after %d failures for %v", pairMaxFailures-1, w)
	}
	l.fail(limitSignIn, "192.0.2.1", "vera", now)
	if w := l.blocked(limitSignIn, "192.0.2.1", "vera", now); w != time.Minute {
		t.Fatalf("first block %v, want 1m", w)
	}
	if w := l.blocked(limitSignIn, "192.0.2.1", "other", now); w != 0 {
		t.Fatalf("another username blocked for %v", w)
	}
	now = now.Add(time.Minute)
	for i := 0; i < pairMaxFailures; i++ {
		l.fail(limitSignIn, "192.0.2.1", "vera", now)
	}
	if w := l.blocked(limitSignIn, "192.0.2.1", "vera", now); w != 2*time.Minute {
		t.Fatalf("second block %v, want 2m", w)
	}
	for i := 0; i < 10; i++ {
		now = now.Add(pairMaxBlock)
		for j := 0; j < pairMaxFailures; j++ {
			l.fail(limitSignIn, "192.0.2.1", "vera", now)
		}
	}
	if w := l.blocked(limitSignIn, "192.0.2.1", "vera", now); w != pairMaxBlock {
		t.Fatalf("capped block %v, want %v", w, pairMaxBlock)
	}
	l.success(limitSignIn, "192.0.2.1", "vera")
	if w := l.blocked(limitSignIn, "192.0.2.1", "vera", now); w != 0 {
		t.Fatalf("still blocked after success: %v", w)
	}
}

func TestLimiter_IPRule(t *testing.T) {
	l := newLimiter(true)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < ipMaxFailures; i++ {
		l.fail(limitSignIn, "192.0.2.1", "user"+string(rune('a'+i%26))+string(rune('a'+i/26)), now)
	}
	if w := l.blocked(limitSignIn, "192.0.2.1", "fresh", now); w != ipBlock {
		t.Fatalf("ip block %v, want %v", w, ipBlock)
	}
	if w := l.blocked(limitCurrent, "192.0.2.1", "fresh", now); w != 0 {
		t.Fatalf("current-password check blocked by the sign-in ip rule: %v", w)
	}
}

func TestLimiter_FailsClosedWhenFull(t *testing.T) {
	l := newLimiter(false)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < limiterMapCap; i++ {
		e := &limitEntry{blockedUntil: now.Add(time.Hour), lastSeen: now}
		l.pair.m[string(rune(i))+"\x00u"] = e
	}
	if !l.full(limitSignIn, "new", "u", now) {
		t.Fatal("a full map of blocked entries reported room")
	}
	if l.fail(limitSignIn, "new", "u", now) {
		t.Fatal("fail stored a key in a full map of blocked entries")
	}
	// Once one block expires there is room again.
	now = now.Add(2 * time.Hour)
	if l.full(limitSignIn, "new", "u", now) {
		t.Fatal("full after every block expired")
	}
}

func TestLimitUsername(t *testing.T) {
	if got := LimitUsername("Vera"); got != "vera" {
		t.Errorf("LimitUsername(Vera) = %q", got)
	}
	if got := LimitUsername(strings.Repeat("a", 200)); got != "<invalid>" {
		t.Errorf("long name keyed as %q", got)
	}
	if got := LimitUsername("bad name"); got != "<invalid>" {
		t.Errorf("invalid name keyed as %q", got)
	}
}

func TestLimiter_CurrentFailsClosedWhenFull(t *testing.T) {
	l := newLimiter(false)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < limiterMapCap; i++ {
		e := &limitEntry{blockedUntil: now.Add(time.Hour), lastSeen: now}
		l.current.m[string(rune(i))+"\x00u"] = e
	}
	if !l.full(limitCurrent, "new", "u", now) {
		t.Fatal("a full current map of blocked entries reported room")
	}
	if l.fail(limitCurrent, "new", "u", now) {
		t.Fatal("fail stored a key in a full current map of blocked entries")
	}
}

func TestSafeNext(t *testing.T) {
	cases := []struct{ in, want string }{
		{"", "/"},
		{"/", "/"},
		{"/search?q=a", "/search?q=a"},
		{"/admin/users?id=1#x", "/admin/users?id=1#x"},
		{"//evil.com", "/"},
		{"//evil.com/path", "/"},
		{"/\\evil.com", "/"},
		{"\\\\evil.com", "/"},
		{"/\t/evil.com", "/"},
		{"/\n/evil.com", "/"},
		{"/a\x00b", "/"},
		{"/a\x7fb", "/"},
		{"https://evil.com", "/"},
		{"javascript:alert(1)", "/"},
		{"evil.com", "/"},
		{"/" + strings.Repeat("a", 2047), "/" + strings.Repeat("a", 2047)},
		{"/" + strings.Repeat("a", 2048), "/"},
	}
	for _, c := range cases {
		if got := SafeNext(c.in); got != c.want {
			t.Errorf("SafeNext(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestUnauthorized_HTMXCurrentURL(t *testing.T) {
	cases := []struct{ current, want string }{
		{"https://logs.example.com/search?q=a", "/login?next=%2Fsearch%3Fq%3Da"},
		{"https://logs.example.com//evil.com/x", "/login?next=%2F"},
		{"https://logs.example.com/%5Cevil.com", "/login?next=%2F%255Cevil.com"}, // encoded, so a local path
		{"not a url\x00", "/login?next=%2F"},
		{"", "/login?next=%2F"},
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodGet, "/ui/search", nil)
		r.Header.Set("HX-Request", "true")
		if c.current != "" {
			r.Header.Set("HX-Current-URL", c.current)
		}
		w := httptest.NewRecorder()
		(&Service{}).unauthorized(w, r)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("%q: status %d", c.current, w.Code)
		}
		if got := w.Header().Get("HX-Redirect"); got != c.want {
			t.Errorf("HX-Current-URL %q: HX-Redirect %q, want %q", c.current, got, c.want)
		}
	}
}
