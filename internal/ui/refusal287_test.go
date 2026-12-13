package ui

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

// #287: the Admin form's refused import answers after the rest of the
// upload is read, so the browser, which sends the whole body before it
// reads the answer, shows the refusal instead of a reset. The
// connection stays open: a second request on it is answered.
func TestAdminImport_RefusalReadsTheUpload(t *testing.T) {
	cases := []struct {
		name        string
		floodBefore bool
		want        string
	}{
		{"refused before the upload", true, "import refused"},
		{"refused partway through", false, "disk is nearly full"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newRH156(t, 0)
			mon, fs := disktest.New(t, 50*disktest.GiB)
			e.srv.disk = mon
			if tc.floodBefore {
				fs.Flood()
			}
			ts := httptest.NewServer(e.h)
			defer ts.Close()

			body, ct := adminImportBody(t, 16<<20)
			c := uploadbodytest.Dial(t, ts.URL)
			req := uploadbodytest.Request{
				Method:        http.MethodPost,
				Path:          "/ui/admin/import",
				Header:        http.Header{"Content-Type": {ct}, "Hx-Request": {"true"}},
				Body:          bytes.NewReader(body),
				ContentLength: int64(len(body)),
			}
			if !tc.floodBefore {
				req.AfterHalf = fs.Flood
			}
			res := c.Do(req)
			if res.Resp.StatusCode != http.StatusOK || !strings.Contains(res.Body, "Import failed:") ||
				!strings.Contains(res.Body, "disk is nearly full") || !strings.Contains(res.Body, tc.want) {
				t.Fatalf("answer: %d %s", res.Resp.StatusCode, res.Body)
			}
			if !uploadbodytest.KeptAlive(res.Resp) {
				t.Fatalf("the refusal closes the connection: %v", res.Resp.Header)
			}
			res.Wait()
			if res.WriteErr != nil {
				t.Fatalf("the upload's write failed after %d bytes: %v", res.Wrote, res.WriteErr)
			}

			// A second refused upload on the same connection parses and
			// is answered.
			small, ct2 := adminImportBody(t, 1<<10)
			probe := c.Do(uploadbodytest.Request{
				Method:        http.MethodPost,
				Path:          "/ui/admin/import",
				Header:        http.Header{"Content-Type": {ct2}, "Hx-Request": {"true"}},
				Body:          bytes.NewReader(small),
				ContentLength: int64(len(small)),
			})
			if !strings.Contains(probe.Body, "disk is nearly full") {
				t.Fatalf("second request: %d %s", probe.Resp.StatusCode, probe.Body)
			}
			if mon.Reserved() != 0 {
				t.Fatalf("%d bytes still reserved", mon.Reserved())
			}
		})
	}
}

// With Expect: 100-continue the refusal comes before the body is sent.
func TestAdminImport_RefusalExpectContinue(t *testing.T) {
	e := newRH156(t, 0)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	e.srv.disk = mon
	fs.Flood()
	ts := httptest.NewServer(e.h)
	defer ts.Close()

	c := uploadbodytest.Dial(t, ts.URL)
	start := time.Now()
	res := c.Do(uploadbodytest.Request{
		Method: http.MethodPost,
		Path:   "/ui/admin/import",
		Header: http.Header{"Content-Type": {"multipart/form-data; boundary=x"}, "Hx-Request": {"true"},
			"Expect": {"100-continue"}},
		ContentLength: 8 << 20,
	})
	if res.Resp.StatusCode != http.StatusOK || !strings.Contains(res.Body, "disk is nearly full") {
		t.Fatalf("answer: %d %s", res.Resp.StatusCode, res.Body)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("the refusal took %v", d)
	}
}

// An upload declaring more than the 5GB cap is refused up front.
func TestAdminImport_OverCapRefusedUpFront(t *testing.T) {
	e := newRH156(t, 0)
	mon, _ := disktest.New(t, 50*disktest.GiB)
	e.srv.disk = mon
	ts := httptest.NewServer(e.h)
	defer ts.Close()

	c := uploadbodytest.Dial(t, ts.URL)
	res := c.Do(uploadbodytest.Request{
		Method:        http.MethodPost,
		Path:          "/ui/admin/import",
		Header:        http.Header{"Content-Type": {"multipart/form-data; boundary=x"}, "Hx-Request": {"true"}},
		ContentLength: uploadbody.MaxImportBody + 1,
	})
	if !strings.Contains(res.Body, "Import failed: "+uploadbody.TooLargeText) {
		t.Fatalf("answer: %d %s", res.Resp.StatusCode, res.Body)
	}
	if uploadbodytest.KeptAlive(res.Resp) {
		t.Fatal("an over-cap refusal keeps the connection open")
	}
	if mon.Reserved() != 0 {
		t.Fatalf("%d bytes reserved", mon.Reserved())
	}
}
