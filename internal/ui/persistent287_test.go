package ui

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/parquettest"
	"github.com/dokku/logpond/internal/segments"
)

// importFormBody is the Admin import form's upload of a valid segment
// id, with the form's other fields, the way TestAdminImport_Window
// builds it.
func importFormBody(t *testing.T, id string, fields map[string]string) (*bytes.Buffer, string) {
	t.Helper()
	parquet := parquettest.Bytes("payload")
	sum := sha256.Sum256(parquet)
	w := time.Date(2026, 4, 12, 1, 0, 0, 0, time.UTC)
	m := segments.Manifest{
		ManifestVersion: segments.ManifestVersion, SchemaVersion: 1, SegmentID: id,
		TimeStart: w, TimeEnd: w.Add(time.Hour), RowCount: 1, SizeBytes: int64(len(parquet)),
		ParquetFilename: segments.ParquetFilename(id), ParquetSHA256: hex.EncodeToString(sum[:]),
	}
	mbuf, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	body := &bytes.Buffer{}
	mw := multipart.NewWriter(body)
	pw, _ := mw.CreateFormFile("parquet", "segment.parquet")
	_, _ = pw.Write(parquet)
	mf, _ := mw.CreateFormFile("manifest", "manifest.json")
	_, _ = mf.Write(mbuf)
	for k, v := range fields {
		_ = mw.WriteField(k, v)
	}
	_ = mw.Close()
	return body, mw.FormDataContentType()
}

// #287: the import form's Persistent checkbox is a form field; it used
// to be read from the query string only, so it had no effect. Both now
// pin the segment.
func TestAdminImport_Persistent(t *testing.T) {
	cases := []struct {
		name       string
		id         string
		query      string
		fields     map[string]string
		persistent bool
	}{
		{"the form's checkbox", "202604120100", "", map[string]string{"persistent": "true"}, true},
		{"the query string", "202604120200", "?persistent=true", nil, true},
		{"neither", "202604120300", "", nil, false},
	}
	e := newRH156(t, 7*24*time.Hour)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, ct := importFormBody(t, tc.id, tc.fields)
			req := httptest.NewRequest(http.MethodPost, "/ui/admin/import"+tc.query, body)
			req.Header.Set("Content-Type", ct)
			req.Header.Set("HX-Request", "true")
			rr := httptest.NewRecorder()
			e.h.ServeHTTP(rr, req)
			seg, err := e.cat.GetSegment(context.Background(), tc.id)
			if err != nil {
				t.Fatalf("import: %v (%d %s)", err, rr.Code, rr.Body)
			}
			if got := !seg.EvictAfter.Valid; got != tc.persistent {
				t.Fatalf("persistent %v, want %v (evict_after %v)", got, tc.persistent, seg.EvictAfter)
			}
			if got := strings.Contains(rr.Body.String(), "persistent"); got != tc.persistent {
				t.Fatalf("fragment names persistent: %v, want %v: %s", got, tc.persistent, rr.Body)
			}
		})
	}
}
