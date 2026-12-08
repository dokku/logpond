package ui

import (
	"bytes"
	"fmt"

	"github.com/tdewolff/minify/v2"
	"github.com/tdewolff/minify/v2/css"
	"github.com/tdewolff/minify/v2/js"
)

// bundleMinifier minifies the first-party bundles. The JS minifier only
// shortens names local to a function or block; it never renames a
// top-level declaration, so the helpers one file calls in another (and
// templates call through x-data) keep their names. TestMinifyBundle_
// KeepsTopLevelNames checks that against the real sources.
var bundleMinifier = func() *minify.M {
	m := minify.New()
	m.Add("text/css", &css.Minifier{})
	m.Add("application/javascript", &js.Minifier{})
	return m
}()

// minifyBundle returns the bundle minified for its type. A source that
// does not parse is an error, so a syntax error stops the server at
// startup instead of breaking the page in the browser.
func minifyBundle(b assetBundle, body []byte) ([]byte, error) {
	var mediatype string
	switch b.Ext {
	case ".css":
		mediatype = "text/css"
	case ".js":
		mediatype = "application/javascript"
	default:
		return body, nil
	}
	// The parser may write into its input buffer, so it gets a copy and
	// the caller's body stays as it was.
	out, err := bundleMinifier.Bytes(mediatype, bytes.Clone(body))
	if err != nil {
		return nil, fmt.Errorf("minify %s: %w", b.Path, err)
	}
	return out, nil
}
