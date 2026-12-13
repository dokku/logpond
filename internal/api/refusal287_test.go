package api

import (
	"bytes"
	"crypto/rand"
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

// #287: /ingest's 429 disk_full is answered after the batch is read and
// discarded, so a sender that writes the whole request before reading
// the answer gets the 429 and its Retry-After rather than a reset, on a
// connection that stays open. The accepted path is unchanged.
func TestIngest_DiskFullReadsTheBatch(t *testing.T) {
	random := make([]byte, 8<<20)
	_, _ = rand.Read(random)
	ndjson := []byte(strings.Repeat(`{"timestamp":"2026-05-12T14:32:01Z","level":"info","message":"hi"}`+"\n", (8<<20)/68))
	cases := []struct {
		name   string
		body   []byte
		length int64 // -1 chunked
		header http.Header
	}{
		{"with a length", ndjson, int64(len(ndjson)), nil},
		{"chunked", ndjson, -1, nil},
		{"gzip", random, int64(len(random)), http.Header{"Content-Encoding": {"gzip"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, buf, _ := newTestServerWithTokens(t, 1<<20, nil)
			mon, fs := disktest.New(t, 50*disktest.GiB)
			srv.disk = mon
			fs.Flood()
			ts := httptest.NewServer(srv.Handler())
			defer ts.Close()

			h := http.Header{"Content-Type": {"application/x-ndjson"}}
			for k, v := range tc.header {
				h[k] = v
			}
			c := uploadbodytest.Dial(t, ts.URL)
			res := c.Do(uploadbodytest.Request{
				Method: http.MethodPost, Path: "/ingest/default", Header: h,
				Body: bytes.NewReader(tc.body), ContentLength: tc.length,
			})
			if res.Resp.StatusCode != http.StatusTooManyRequests || res.Resp.Header.Get("Retry-After") != "30" ||
				!strings.Contains(res.Body, "disk_full") {
				t.Fatalf("answer: %d Retry-After %q %s", res.Resp.StatusCode, res.Resp.Header.Get("Retry-After"), res.Body)
			}
			if !uploadbodytest.KeptAlive(res.Resp) {
				t.Fatalf("the refusal closes the connection: %v", res.Resp.Header)
			}
			res.Wait()
			if res.WriteErr != nil {
				t.Fatalf("the batch's write failed after %d bytes: %v", res.Wrote, res.WriteErr)
			}
			if probe := c.Do(uploadbodytest.Request{Method: http.MethodGet, Path: "/healthz"}); probe.Resp.StatusCode == 0 {
				t.Fatal("no answer to a second request on the connection")
			}
			if buf.Len() != 0 {
				t.Fatalf("buffer holds %d events after a disk_full refusal", buf.Len())
			}

			// Space back: a batch on the same kind of connection is
			// accepted as before.
			fs.SetFree(50 * disktest.GiB)
			c2 := uploadbodytest.Dial(t, ts.URL)
			line := []byte(`{"timestamp":"2026-05-12T14:32:01Z","level":"info","message":"hi"}` + "\n")
			ok := c2.Do(uploadbodytest.Request{
				Method: http.MethodPost, Path: "/ingest/default", Header: http.Header{"Content-Type": {"application/x-ndjson"}},
				Body: bytes.NewReader(line), ContentLength: int64(len(line)),
			})
			if ok.Resp.StatusCode != http.StatusAccepted || !uploadbodytest.KeptAlive(ok.Resp) {
				t.Fatalf("after release: %d %v %s", ok.Resp.StatusCode, ok.Resp.Header, ok.Body)
			}
		})
	}
}

// With Expect: 100-continue the 429 comes before the batch is sent.
func TestIngest_DiskFullExpectContinue(t *testing.T) {
	srv, _, _ := newTestServerWithTokens(t, 1<<20, nil)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	fs.Flood()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	c := uploadbodytest.Dial(t, ts.URL)
	start := time.Now()
	res := c.Do(uploadbodytest.Request{
		Method: http.MethodPost, Path: "/ingest/default",
		Header:        http.Header{"Content-Type": {"application/x-ndjson"}, "Expect": {"100-continue"}},
		ContentLength: 8 << 20,
	})
	if res.Resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("answer: %d %s", res.Resp.StatusCode, res.Body)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("the refusal took %v", d)
	}
}

// A batch larger than the cap is not read: a declared length gets the
// 429 at once, a chunked one is read up to the cap; either way the
// connection closes after the answer.
func TestIngest_DiskFullOverCap(t *testing.T) {
	srv, _, _ := newTestServerWithTokens(t, 1<<20, nil)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	srv.disk = mon
	fs.Flood()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	c := uploadbodytest.Dial(t, ts.URL)
	res := c.Do(uploadbodytest.Request{
		Method: http.MethodPost, Path: "/ingest/default",
		Header:        http.Header{"Content-Type": {"application/x-ndjson"}},
		ContentLength: maxIngestWireBody + 1,
	})
	if res.Resp.StatusCode != http.StatusTooManyRequests || uploadbodytest.KeptAlive(res.Resp) {
		t.Fatalf("declared over the cap: %d close %v", res.Resp.StatusCode, res.Resp.Close)
	}

	// 40MB chunked: the server stops reading past the cap and closes,
	// so the write may fail with a reset; that is expected.
	c2 := uploadbodytest.Dial(t, ts.URL)
	big := c2.Do(uploadbodytest.Request{
		Method: http.MethodPost, Path: "/ingest/default",
		Header: http.Header{"Content-Type": {"application/x-ndjson"}},
		Body:   bytes.NewReader(make([]byte, 40<<20)), ContentLength: -1,
	})
	if big.Resp.StatusCode != http.StatusTooManyRequests || uploadbodytest.KeptAlive(big.Resp) {
		t.Fatalf("chunked over the cap: %d close %v", big.Resp.StatusCode, big.Resp.Close)
	}
}
