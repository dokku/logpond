package ui

import (
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// The colour tokens in 00-base.css must give every text/background pair
// the UI uses WCAG AA contrast in both themes (PRD §12.9): 4.5:1 for
// text, 3:1 for the marks that carry meaning without text (checkboxes,
// status dots). Each pair names its tokens; a translucent background is
// laid over the surface it sits on first.

type rgba struct{ r, g, b, a float64 }

var (
	tokenDeclPattern = regexp.MustCompile(`(--[a-z0-9-]+)\s*:\s*([^;]+);`)
	varOnlyPattern   = regexp.MustCompile(`^var\((--[a-z0-9-]+)\)$`)
	rgbaPattern      = regexp.MustCompile(`^rgba?\(\s*([\d.]+)\s*,\s*([\d.]+)\s*,\s*([\d.]+)\s*(?:,\s*([\d.]+)\s*)?\)$`)
)

// themeTokens reads the :root block of 00-base.css and returns its colour
// tokens resolved for one theme ("light" or "dark").
func themeTokens(t *testing.T, theme string) map[string]rgba {
	t.Helper()
	src, err := os.ReadFile("static/css/00-base.css")
	if err != nil {
		t.Fatal(err)
	}
	start := strings.Index(string(src), ":root {")
	if start < 0 {
		t.Fatal("00-base.css has no :root block")
	}
	block := string(src[start:])
	block = block[:strings.Index(block, "\n}")]
	raw := map[string]string{}
	for _, m := range tokenDeclPattern.FindAllStringSubmatch(block, -1) {
		raw[m[1]] = strings.TrimSpace(m[2])
	}
	var resolve func(name string, depth int) (string, bool)
	resolve = func(name string, depth int) (string, bool) {
		v, ok := raw[name]
		if !ok || depth > 8 {
			return "", false
		}
		if inner, ok := strings.CutPrefix(v, "light-dark("); ok {
			inner = strings.TrimSuffix(inner, ")")
			parts := splitTopLevel(inner)
			if len(parts) != 2 {
				t.Fatalf("%s: light-dark() needs two colours, got %q", name, v)
			}
			v = parts[0]
			if theme == "dark" {
				v = parts[1]
			}
		}
		if m := varOnlyPattern.FindStringSubmatch(v); m != nil {
			return resolve(m[1], depth+1)
		}
		return strings.TrimSpace(v), true
	}
	out := map[string]rgba{}
	for name := range raw {
		v, ok := resolve(name, 0)
		if !ok {
			continue
		}
		if c, ok := parseColor(v); ok {
			out[name] = c
		}
	}
	return out
}

// splitTopLevel splits at commas outside parentheses.
func splitTopLevel(s string) []string {
	var parts []string
	depth, start := 0, 0
	for i, c := range s {
		switch c {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	return append(parts, strings.TrimSpace(s[start:]))
}

func parseColor(v string) (rgba, bool) {
	if strings.HasPrefix(v, "#") && len(v) == 7 {
		n, err := strconv.ParseUint(v[1:], 16, 32)
		if err != nil {
			return rgba{}, false
		}
		return rgba{float64(n >> 16 & 0xff), float64(n >> 8 & 0xff), float64(n & 0xff), 1}, true
	}
	if m := rgbaPattern.FindStringSubmatch(v); m != nil {
		c := rgba{a: 1}
		c.r, _ = strconv.ParseFloat(m[1], 64)
		c.g, _ = strconv.ParseFloat(m[2], 64)
		c.b, _ = strconv.ParseFloat(m[3], 64)
		if m[4] != "" {
			c.a, _ = strconv.ParseFloat(m[4], 64)
		}
		return c, true
	}
	return rgba{}, false
}

// over lays c on an opaque base, like color-mix(in srgb, c a, base).
func over(c, base rgba) rgba {
	return rgba{
		c.r*c.a + base.r*(1-c.a),
		c.g*c.a + base.g*(1-c.a),
		c.b*c.a + base.b*(1-c.a),
		1,
	}
}

func luminance(c rgba) float64 {
	ch := func(v float64) float64 {
		v /= 255
		if v <= 0.03928 {
			return v / 12.92
		}
		return math.Pow((v+0.055)/1.055, 2.4)
	}
	return 0.2126*ch(c.r) + 0.7152*ch(c.g) + 0.0722*ch(c.b)
}

func contrastRatio(a, b rgba) float64 {
	la, lb := luminance(a), luminance(b)
	if la < lb {
		la, lb = lb, la
	}
	return (la + 0.05) / (lb + 0.05)
}

func TestContrastRatio(t *testing.T) {
	t.Parallel()
	black, white := rgba{0, 0, 0, 1}, rgba{255, 255, 255, 1}
	if got := contrastRatio(black, white); math.Abs(got-21) > 1e-9 {
		t.Errorf("black on white = %.2f, want 21", got)
	}
	grey, _ := parseColor("#767676")
	if got := contrastRatio(grey, white); math.Abs(got-4.54) > 0.01 {
		t.Errorf("#767676 on white = %.3f, want 4.54", got)
	}
	half, _ := parseColor("rgba(0, 0, 0, 0.5)")
	if got := over(half, white); math.Round(got.r) != 128 {
		t.Errorf("50%% black over white = %v, want 128 grey", got)
	}
}

// contrastPair is fg on bg, where bg is laid over base when it is
// translucent. tint, when set, mixes that token at the given share into
// base instead, for backgrounds written as color-mix(in srgb, tint N%,
// transparent).
type contrastPair struct {
	fg, bg, base string
	tint         float64
	min          float64
}

func TestThemeContrast(t *testing.T) {
	t.Parallel()
	const text, mark = 4.5, 3.0
	var pairs []contrastPair
	textOn := func(fgs []string, bgs ...string) {
		for _, fg := range fgs {
			for _, bg := range bgs {
				pairs = append(pairs, contrastPair{fg: fg, bg: bg, base: "--bg-surface", min: text})
			}
		}
	}
	// Body and muted text (labels, captions, table headers) on every
	// surface they appear on.
	textOn([]string{"--text-body", "--text-muted"},
		"--bg-page", "--bg-surface", "--bg-panel", "--bg-field", "--bg-row-hover", "--accent-soft", "--level-debug-bg")
	// Links and status words.
	textOn([]string{"--link", "--text-ok", "--text-warn", "--text-danger"}, "--bg-page", "--bg-surface", "--bg-panel")
	pairs = append(pairs,
		// The filled primary button and checked controls.
		contrastPair{fg: "--accent-on", bg: "--accent-fill", min: text},
		// The masthead's text (also the histogram tooltip's colours), and
		// the pressed side of Local | UTC.
		contrastPair{fg: "--masthead-ink", bg: "--masthead", min: text},
		contrastPair{fg: "--masthead-ink-strong", bg: "--masthead", min: text},
		contrastPair{fg: "--masthead-ink-strong", bg: "--masthead-on", base: "--masthead", min: text},
		// The ok badges (Admin states, alert states): color-mix 14%.
		contrastPair{fg: "--text-ok", bg: "--status-healthy", base: "--bg-surface", tint: 0.14, min: text},
		contrastPair{fg: "--text-ok", bg: "--status-healthy", base: "--bg-row-hover", tint: 0.14, min: text},
		// Checkboxes and radios, status dots: 3:1 non-text.
		contrastPair{fg: "--accent-fill", bg: "--bg-surface", min: mark},
		contrastPair{fg: "--accent-fill", bg: "--bg-panel", min: mark},
		contrastPair{fg: "--status-healthy", bg: "--bg-surface", min: mark},
		contrastPair{fg: "--status-failing", bg: "--bg-surface", min: mark},
		contrastPair{fg: "--status-degraded", bg: "--bg-surface", min: mark},
		// The focus ring's 1px edge (--accent-fill, #c8432f by day and
		// #6ca4f8 by night) on paper, on cards, on panels and next to its
		// own soft halo.
		contrastPair{fg: "--accent-fill", bg: "--bg-page", min: mark},
		contrastPair{fg: "--accent-fill", bg: "--bg-row-hover", min: mark},
		contrastPair{fg: "--accent-fill", bg: "--accent-soft", min: mark},
		// The rehydrate banner (#123): body and muted text and the info
		// icon on the panel, and the can't-retrieve text and warning icon
		// on the warn tint, inside the results card.
		contrastPair{fg: "--text-body", bg: "--bg-panel", min: text},
		contrastPair{fg: "--text-muted", bg: "--bg-panel", min: text},
		contrastPair{fg: "--level-warn-text", bg: "--level-warn-bg", base: "--bg-surface", min: text},
	)
	// The retention policy review (#158): the ok, warn and danger lines
	// and the confirm block on the panel's page background, and the
	// filled danger button.
	for _, lv := range []string{"info", "warn", "error"} {
		pairs = append(pairs, contrastPair{fg: "--level-" + lv + "-text", bg: "--level-" + lv + "-bg", base: "--bg-page", min: text})
	}
	pairs = append(pairs, contrastPair{fg: "--accent-on", bg: "--status-failing", min: text})
	// #159: a changed row of the rules preview is tinted green (14%);
	// it holds body text, the struck old value and the path in muted
	// text, a miss in the warn colour and the event's link.
	for _, fg := range []string{"--text-body", "--text-muted", "--text-warn", "--link"} {
		pairs = append(pairs, contrastPair{fg: fg, bg: "--status-healthy", base: "--bg-surface", tint: 0.14, min: text})
	}
	// Level badges, on a row and on a hovered row.
	for _, lv := range []string{"debug", "info", "warn", "error"} {
		for _, base := range []string{"--bg-surface", "--bg-row-hover"} {
			pairs = append(pairs, contrastPair{fg: "--level-" + lv + "-text", bg: "--level-" + lv + "-bg", base: base, min: text})
		}
	}

	for _, theme := range []string{"light", "dark"} {
		tokens := themeTokens(t, theme)
		get := func(name string) rgba {
			c, ok := tokens[name]
			if !ok {
				t.Fatalf("%s: token %s is not a colour in 00-base.css", theme, name)
			}
			return c
		}
		for _, p := range pairs {
			bg := get(p.bg)
			if p.tint > 0 {
				bg = over(rgba{bg.r, bg.g, bg.b, p.tint}, get(p.base))
			} else if bg.a < 1 {
				bg = over(bg, get(p.base))
			}
			fg := get(p.fg)
			if fg.a < 1 {
				fg = over(fg, bg)
			}
			ratio := contrastRatio(fg, bg)
			name := fmt.Sprintf("%s: %s on %s", theme, p.fg, p.bg)
			if p.base != "" && (p.tint > 0 || get(p.bg).a < 1) {
				name += " over " + p.base
			}
			if ratio < p.min {
				t.Errorf("%s = %.2f:1, want at least %.1f:1", name, ratio, p.min)
			} else if testing.Verbose() {
				t.Logf("%s = %.2f:1", name, ratio)
			}
		}
	}
}
