package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/diskspace/disktest"
	"github.com/dokku/logpond/internal/uploadbody"
	"github.com/dokku/logpond/internal/uploadbody/uploadbodytest"
)

// #287: a refused import answers after the rest of the upload is read,
// so a client that sends its whole body before reading the answer gets
// the 429, on a connection that stays open, instead of a reset.
func TestImport_RefusalReadsTheUpload(t *testing.T) {
	cases := []struct {
		name        string
		floodBefore bool
	}{
		{"refused before the upload", true},
		{"refused partway through", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _, _ := newImportServer(t)
			mon, fs := disktest.New(t, 50*disktest.GiB)
			srv.disk = mon
			if tc.floodBefore {
				fs.Flood()
			}
			ts := httptest.NewServer(srv.Handler())
			defer ts.Close()

			body, ct := buildMultipartBody(t, parquetBytes(strings.Repeat("p", 16<<20)), []byte("{}"))
			c := uploadbodytest.Dial(t, ts.URL)
			req := uploadbodytest.Request{
				Method:        http.MethodPost,
				Path:          "/api/import",
				Header:        http.Header{"Content-Type": {ct}},
				Body:          bytes.NewReader(body.Bytes()),
				ContentLength: int64(body.Len()),
			}
			if !tc.floodBefore {
				req.AfterHalf = fs.Flood
			}
			res := c.Do(req)
			if res.Resp.StatusCode != http.StatusTooManyRequests || res.Resp.Header.Get("Retry-After") != "30" ||
				!strings.Contains(res.Body, "disk_full") {
				t.Fatalf("answer: %d Retry-After %q %s", res.Resp.StatusCode, res.Resp.Header.Get("Retry-After"), res.Body)
			}
			if !uploadbodytest.KeptAlive(res.Resp) {
				t.Fatalf("the refusal closes the connection: %v", res.Resp.Header)
			}
			res.Wait()
			if res.WriteErr != nil {
				t.Fatalf("the upload's write failed after %d bytes: %v", res.Wrote, res.WriteErr)
			}
			probe := c.Do(uploadbodytest.Request{Method: http.MethodGet, Path: "/healthz"})
			if probe.Resp.StatusCode == 0 {
				t.Fatal("no answer to a second request on the connection")
			}
			if mon.Reserved() != 0 {
				t.Fatalf("%d bytes still reserved", mon.Reserved())
			}
		})
	}
}

// With Expect: 100-continue the refusal comes before the body is sent,
// as curl gets it.
func TestImport_RefusalExpectContinue(t *testing.T) {
	srv, _, _ := newImportServer(t)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	fs.Flood()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	c := uploadbodytest.Dial(t, ts.URL)
	start := time.Now()
	res := c.Do(uploadbodytest.Request{
		Method:        http.MethodPost,
		Path:          "/api/import",
		Header:        http.Header{"Content-Type": {"multipart/form-data; boundary=x"}, "Expect": {"100-continue"}},
		ContentLength: 8 << 20,
	})
	if res.Resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("answer: %d %s", res.Resp.StatusCode, res.Body)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("the refusal took %v", d)
	}
}

// An upload declaring more than the 5GB cap is refused with 413 before
// anything is read or admitted.
func TestImport_OverCapRefusedUpFront(t *testing.T) {
	srv, _, _ := newImportServer(t)
	mon, _ := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	c := uploadbodytest.Dial(t, ts.URL)
	res := c.Do(uploadbodytest.Request{
		Method:        http.MethodPost,
		Path:          "/api/import",
		Header:        http.Header{"Content-Type": {"multipart/form-data; boundary=x"}},
		ContentLength: uploadbody.MaxImportBody + 1,
	})
	if res.Resp.StatusCode != http.StatusRequestEntityTooLarge || !strings.Contains(res.Body, "payload_too_large") ||
		!strings.Contains(res.Body, uploadbody.TooLargeText) {
		t.Fatalf("answer: %d %s", res.Resp.StatusCode, res.Body)
	}
	if uploadbodytest.KeptAlive(res.Resp) {
		t.Fatal("an over-cap refusal keeps the connection open")
	}
	if mon.Reserved() != 0 {
		t.Fatalf("%d bytes reserved", mon.Reserved())
	}
}
