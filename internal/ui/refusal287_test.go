package ui

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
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

// The Admin form's check before uploading (#287) runs the upload's own
// admission: 204 when it fits, 409 with X-Import-Refused and the
// refusal when it does not, and holds nothing afterwards.
func TestAdminImportCheck(t *testing.T) {
	e := newRH156(t, 0)
	mon, fs := disktest.New(t, 50*disktest.GiB)
	e.srv.disk = mon
	check := func(q string) *httptest.ResponseRecorder {
		t.Helper()
		rr := e.do(http.MethodGet, "/ui/admin/import/check?"+q, nil)
		if mon.Reserved() != 0 {
			t.Fatalf("%s: %d bytes still reserved", q, mon.Reserved())
		}
		return rr
	}
	refused := func(rr *httptest.ResponseRecorder, want string) {
		t.Helper()
		if rr.Code != http.StatusConflict || rr.Header().Get("X-Import-Refused") != "true" ||
			!strings.Contains(rr.Body.String(), "Import failed:") || !strings.Contains(rr.Body.String(), want) {
			t.Fatalf("want a refusal naming %q: %d %v %s", want, rr.Code, rr.Header(), rr.Body)
		}
	}

	if rr := check("bytes=1048576"); rr.Code != http.StatusNoContent || rr.Header().Get("X-Import-Refused") != "" {
		t.Fatalf("fits: %d %v %s", rr.Code, rr.Header(), rr.Body)
	}
	// Right at the cap the files fit; one byte more does not.
	fs.SetFree(50 * disktest.GiB)
	refused(check("bytes="+strconv.FormatInt(uploadbody.MaxImportBody+1, 10)), uploadbody.TooLargeText)
	if rr := check("bytes=" + strconv.FormatInt(uploadbody.MaxImportBody, 10)); rr.Code != http.StatusNoContent {
		t.Fatalf("at the cap: %d %s", rr.Code, rr.Body)
	}
	fs.SetFree(2 * disktest.GiB)
	refused(check("bytes="+strconv.FormatInt(4*disktest.GiB, 10)), "not enough free disk for this import")
	fs.Flood()
	refused(check("bytes=1048576"), "disk is nearly full")
	for _, q := range []string{"", "bytes=", "bytes=-1", "bytes=x"} {
		if rr := check(q); rr.Code != http.StatusBadRequest {
			t.Fatalf("%q: %d", q, rr.Code)
		}
	}
}
