package query

import (
	"strings"

	"github.com/dokku/logpond/internal/fieldpath"
)

// Attribute paths (#224): the part of a field after "attributes." is
// written in internal/fieldpath's syntax, so a key holding dots is
// reached with a quoted segment (`attributes.label."com.dokku.app-name"`).
// Fields are kept in fieldpath's canonical query form, which every
// entry point (the search parser, UnmarshalNode, facet and promoted
// definitions) writes, so equal paths are equal strings.

// attrTextSQL is the text form of the attribute at path: a
// json_extract_string call over the attributes JSON with the path as a
// DuckDB JSON path in a SQL string literal ('$.a."b.c"', `'` doubled).
func attrTextSQL(path string) (string, error) {
	p, err := fieldpath.ParseQuery(path)
	if err != nil {
		return "", err
	}
	jp, err := p.JSONPath()
	if err != nil {
		return "", err
	}
	return "json_extract_string(attributes, '" + escapeSingleQuotes(jp) + "')", nil
}

// CanonicalField returns field with an attribute path in its canonical
// form. A core field, or any other field, comes back unchanged; an
// attribute path the query engine can't read is an error.
func CanonicalField(field string) (string, error) {
	path, ok := strings.CutPrefix(field, AttributePrefix)
	if !ok {
		return field, nil
	}
	canon, err := fieldpath.Canonical(path)
	if err != nil {
		return "", err
	}
	return AttributePrefix + canon, nil
}

// FacetFieldValid reports whether field names something a facet can
// read: a core column, or an attribute path ParseQuery accepts. Whether
// that column can be faceted (message and raw can't) is FacetSupported.
func FacetFieldValid(field string) bool {
	if path, ok := strings.CutPrefix(field, AttributePrefix); ok {
		_, err := fieldpath.ParseQuery(path)
		return err == nil
	}
	return CoreColumns[field]
}
