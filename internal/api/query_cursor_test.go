package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A cursor with more than one sort key is refused with 400, as a bad sort is
// (#232), and a page sorted on more than one key hands none out.
func TestQuery_CursorWithTwoSortKeys(t *testing.T) {
	srv := newQueryServerWithData(t)
	post := func(body string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/query", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		srv.Handler().ServeHTTP(rr, req)
		return rr
	}
	const tr = `"time_range":{"from":"2026-05-12T14:00:00Z","to":"2026-05-12T15:00:00Z"}`
	rr := post(`{` + tr + `,"limit":1}`)
	var first queryResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &first); err != nil || rr.Code != http.StatusOK || first.NextCursor == "" {
		t.Fatalf("first page: %d %s %v", rr.Code, rr.Body, err)
	}
	const two = `"sort":[{"field":"timestamp","order":"desc"},{"field":"level","order":"asc"}]`
	rr = post(`{` + tr + `,"limit":1,` + two + `}`)
	var multi queryResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &multi); err != nil || rr.Code != http.StatusOK || multi.NextCursor != "" {
		t.Fatalf("two keys: %d %s %v", rr.Code, rr.Body, err)
	}
	rr = post(`{` + tr + `,"limit":1,` + two + `,"cursor":"` + first.NextCursor + `"}`)
	if rr.Code != http.StatusBadRequest || !bytes.Contains(rr.Body.Bytes(), []byte(`"code":"bad_request","message":"invalid_sort: a cursor needs a single sort key"`)) {
		t.Fatalf("cursor with two keys: %d %s", rr.Code, rr.Body)
	}
}
