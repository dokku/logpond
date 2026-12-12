package config

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"
)

// Secrets (#202). The startup log and GET /api/admin/config show the
// config with its secrets blanked, and the Admin view's archive info and
// the archive.s3.endpoint (#258) and alerts.base_url (#262) validation
// errors hide those URLs' credentials with the same URL rule. The config
// is blanked by one rule: every string is hidden unless the field
// holding it, or a field above it, is tagged secret:"false". So a new
// section, or a new string in archive, auth or sources, stays hidden
// until someone marks it public.
//
// The secret tag takes:
//
//	false     shown, and so is everything under it
//	true      hidden: a non-empty string becomes "***"
//	password  "name:password" keeps the name ("name:***")
//	url       credentials, query values and fragment in a URL become
//	          "***" ("https://***@host/p?token=***#***")
//
// A field without the tag inherits its parent's. Only strings are
// hidden: numbers and bools are always shown, map keys are kept, and an
// empty string stays empty so an unset secret reads as unset.

// RedactedValue replaces a hidden string.
const RedactedValue = "***"

type secretMode int

const (
	modeSecret secretMode = iota
	modePublic
	modePassword
	modeURL
)

// fieldMode is the mode a field's secret tag sets, or parent without
// one.
func fieldMode(f reflect.StructField, parent secretMode) (secretMode, error) {
	tag, ok := f.Tag.Lookup("secret")
	if !ok {
		return parent, nil
	}
	switch tag {
	case "false":
		return modePublic, nil
	case "true":
		return modeSecret, nil
	case "password":
		return modePassword, nil
	case "url":
		return modeURL, nil
	}
	return 0, fmt.Errorf("field %s: unknown secret tag %q", f.Name, tag)
}

// redactString applies mode to s.
func redactString(s string, mode secretMode) string {
	if s == "" {
		return s
	}
	switch mode {
	case modePublic:
		return s
	case modePassword:
		if i := strings.IndexByte(s, ':'); i > 0 {
			return s[:i+1] + RedactedValue
		}
		return RedactedValue
	case modeURL:
		return RedactURL(s)
	}
	return RedactedValue
}

// RedactURL replaces the credentials in a URL with "***", and the
// values in its query string and its fragment too (#262), keeping the
// query's parameter names: "https://u:p@host/p?token=abc&x=#f" becomes
// "https://***@host/p?token=***&x=#***". It does not parse the URL:
// "user:pass@minio:9000" has no scheme, and url.Parse reads "user" as
// one, and a password may hold a raw "?", "#" or "/". A leading
// "scheme://" is kept when the scheme is a valid one, and everything
// after it up to the last "@" in the string is hidden. A path or query
// with an "@" in it loses the host too, which hides more than needed and
// never less. The path is kept.
//
// The query is split into parameters on "&" and ";", and each at its
// first "=": a value is hidden whole, an empty value stays empty, so it
// reads as unset, and a parameter with no "=" is a value with no name
// and is hidden whole. The fragment starts at the first "#", and the
// query at the first "?" before it. When the span hidden up to the last
// "@" held a "?" or "#", that "@" may be in a query value or fragment,
// so when the text after it, up to the next "?" or "#", holds "&", ";"
// or "=", it is hidden as parameters too ("?email=a@b&token=x" becomes
// "***@***&token=***", "#state=a@b&access_token=x" becomes
// "***@***&access_token=***"). Otherwise the tail of a query value or
// fragment after its last "@" (the "b" in "?email=a@b", the "en" in
// "#tok@en") is still shown.
//
// It is the secret:"url" rule, and the Admin view's archive info and
// the archive.s3.endpoint and alerts.base_url validation errors use it.
// It differs from alerts.RedactURL, which shortens a webhook target to
// its scheme and host for alert logs and lists.
func RedactURL(s string) string {
	start := 0
	if i := strings.Index(s, "://"); i > 0 && urlScheme.MatchString(s[:i]) {
		start = i + 3
	}
	rest := s[start:]
	at := strings.LastIndexByte(rest, '@')
	if at < 0 {
		return s[:start] + redactQuery(rest)
	}
	out := s[:start] + RedactedValue + "@"
	tail := rest[at+1:]
	if strings.ContainsAny(rest[:at], "?#") {
		end := strings.IndexAny(tail, "?#")
		if end < 0 {
			end = len(tail)
		}
		if strings.ContainsAny(tail[:end], "&;=") {
			return out + redactParams(tail[:end]) + redactQuery(tail[end:])
		}
	}
	return out + redactQuery(tail)
}

// redactQuery hides the query values and the fragment of rest, a URL
// from its authority on.
func redactQuery(rest string) string {
	frag := ""
	if i := strings.IndexByte(rest, '#'); i >= 0 {
		if i+1 < len(rest) {
			frag = "#" + RedactedValue
		} else {
			frag = "#"
		}
		rest = rest[:i]
	}
	q := strings.IndexByte(rest, '?')
	if q < 0 {
		return rest + frag
	}
	return rest[:q+1] + redactParams(rest[q+1:]) + frag
}

// redactParams hides the values of the query parameters in q, which are
// separated by "&" or ";", keeping the names and separators.
func redactParams(q string) string {
	var b strings.Builder
	for {
		i := strings.IndexAny(q, "&;")
		part := q
		if i >= 0 {
			part = q[:i]
		}
		name, value, ok := strings.Cut(part, "=")
		switch {
		case ok && value != "":
			b.WriteString(name + "=" + RedactedValue)
		case !ok && part != "":
			b.WriteString(RedactedValue)
		default:
			b.WriteString(part)
		}
		if i < 0 {
			return b.String()
		}
		b.WriteByte(q[i])
		q = q[i+1:]
	}
}

// urlScheme is a URL scheme (RFC 3986 section 3.1).
var urlScheme = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*$`)

// redactCopy returns a deep copy of v with mode applied to every string
// in it. It fails on a kind it can't walk (interface, func, chan, a map
// with non-string keys, unexported fields), so nothing is shown that the
// rule did not see.
func redactCopy(v reflect.Value, mode secretMode) (reflect.Value, error) {
	t := v.Type()
	switch v.Kind() {
	case reflect.String:
		out := reflect.New(t).Elem()
		out.SetString(redactString(v.String(), mode))
		return out, nil
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return v, nil
	case reflect.Pointer:
		if v.IsNil() {
			return reflect.Zero(t), nil
		}
		elem, err := redactCopy(v.Elem(), mode)
		if err != nil {
			return reflect.Value{}, err
		}
		out := reflect.New(t.Elem())
		out.Elem().Set(elem)
		return out, nil
	case reflect.Slice:
		if v.IsNil() {
			return reflect.Zero(t), nil
		}
		out := reflect.MakeSlice(t, v.Len(), v.Len())
		for i := 0; i < v.Len(); i++ {
			e, err := redactCopy(v.Index(i), mode)
			if err != nil {
				return reflect.Value{}, err
			}
			out.Index(i).Set(e)
		}
		return out, nil
	case reflect.Array:
		out := reflect.New(t).Elem()
		for i := 0; i < v.Len(); i++ {
			e, err := redactCopy(v.Index(i), mode)
			if err != nil {
				return reflect.Value{}, err
			}
			out.Index(i).Set(e)
		}
		return out, nil
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return reflect.Value{}, fmt.Errorf("map with %s keys is not supported", t.Key())
		}
		if v.IsNil() {
			return reflect.Zero(t), nil
		}
		out := reflect.MakeMapWithSize(t, v.Len())
		iter := v.MapRange()
		for iter.Next() {
			e, err := redactCopy(iter.Value(), mode)
			if err != nil {
				return reflect.Value{}, err
			}
			out.SetMapIndex(iter.Key(), e)
		}
		return out, nil
	case reflect.Struct:
		out := reflect.New(t).Elem()
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() {
				return reflect.Value{}, fmt.Errorf("%s.%s: unexported fields are not supported", t.Name(), f.Name)
			}
			m, err := fieldMode(f, mode)
			if err != nil {
				return reflect.Value{}, err
			}
			fv, err := redactCopy(v.Field(i), m)
			if err != nil {
				return reflect.Value{}, fmt.Errorf("%s.%s: %w", t.Name(), f.Name, err)
			}
			out.Field(i).Set(fv)
		}
		return out, nil
	}
	return reflect.Value{}, fmt.Errorf("%s is not supported", v.Kind())
}

// checkRedactable reports a kind in t that redactCopy can't walk, so a
// new field of one fails a test rather than the route.
func checkRedactable(t reflect.Type) error {
	return checkType(t, map[reflect.Type]bool{})
}

func checkType(t reflect.Type, seen map[reflect.Type]bool) error {
	if seen[t] {
		return nil
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.String, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return nil
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return checkType(t.Elem(), seen)
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return fmt.Errorf("map with %s keys is not supported", t.Key())
		}
		return checkType(t.Elem(), seen)
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() {
				return fmt.Errorf("%s.%s: unexported fields are not supported", t.Name(), f.Name)
			}
			if _, err := fieldMode(f, modeSecret); err != nil {
				return err
			}
			if err := checkType(f.Type, seen); err != nil {
				return fmt.Errorf("%s.%s: %w", t.Name(), f.Name, err)
			}
		}
		return nil
	}
	return fmt.Errorf("%s is not supported", t.Kind())
}

// Redacted returns a deep copy of c with its secrets blanked, for the
// startup log. It fails, showing nothing, on a config the rule can't
// walk; TestSecret_ConfigKindsSupported keeps that out of a build.
func (c *Config) Redacted() (*Config, error) {
	out, err := redactCopy(reflect.ValueOf(c).Elem(), modeSecret)
	if err != nil {
		return nil, err
	}
	cp := out.Interface().(Config)
	return &cp, nil
}

// Effective returns c with its secrets blanked, keyed by YAML name and
// nested as in the config file, for GET /api/admin/config. Fields
// without a YAML name are left out.
func (c *Config) Effective() (map[string]any, error) {
	out, err := redactCopy(reflect.ValueOf(c).Elem(), modeSecret)
	if err != nil {
		return nil, err
	}
	m, _ := yamlKeyed(out).(map[string]any)
	return m, nil
}

// yamlKeyed converts a redacted value to plain maps and slices keyed by
// YAML name. Empty slices and maps are [] and {}, not null.
func yamlKeyed(v reflect.Value) any {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return yamlKeyed(v.Elem())
	case reflect.Slice, reflect.Array:
		out := make([]any, v.Len())
		for i := range out {
			out[i] = yamlKeyed(v.Index(i))
		}
		return out
	case reflect.Map:
		out := make(map[string]any, v.Len())
		iter := v.MapRange()
		for iter.Next() {
			out[iter.Key().String()] = yamlKeyed(iter.Value())
		}
		return out
	case reflect.Struct:
		t := v.Type()
		out := make(map[string]any, t.NumField())
		for i := 0; i < t.NumField(); i++ {
			name := strings.Split(t.Field(i).Tag.Get("yaml"), ",")[0]
			if name == "" || name == "-" {
				continue
			}
			out[name] = yamlKeyed(v.Field(i))
		}
		return out
	}
	return v.Interface()
}
