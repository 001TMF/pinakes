package cbioportal

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fakeDoer is a hermetic httpDoer: it serves recorded testdata keyed by HTTP
// method + URL and can synthesize 404/429/500 responses plus the cBioPortal
// "total-count" response HEADER (the authoritative total). It performs zero network
// I/O so the whole suite runs in CI, and records every request so a test can prove
// (a) Plan never calls upstream and (b) the walk hit the expected URLs.
//
// cBioPortal's per-record bodies are JSON, but the AUTHORITATIVE TOTAL lives in the
// "total-count" header (never in the body), so this fake serves both a body and an
// optional total-count header per route. The connector must read the header for
// reconciliation while NEVER hashing it.
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp // key: METHOD + " " + URL
	calls        int
	requests     []string        // METHOD + " " + URL, in order
	throttleOnce map[string]bool // route -> serve one 429 before the real route
}

// fakeResp is a recorded response: a status, optional body bytes, and an optional
// total-count header (hasTotal distinguishes "header absent" from "header == 0").
// rawTotal, when set, writes the total-count header value VERBATIM (so a test can
// inject a non-numeric or negative header like "abc" or "-1" that setWithTotal's
// int64 path physically cannot express); it takes precedence over total/hasTotal.
type fakeResp struct {
	status      int
	body        []byte
	total       int64
	hasTotal    bool
	rawTotal    string
	hasRawTotal bool
}

func newFakeDoer() *fakeDoer {
	return &fakeDoer{
		routes:       make(map[string]fakeResp),
		throttleOnce: make(map[string]bool),
	}
}

func routeKey(method, u string) string { return method + " " + u }

// set registers a (status, body) response WITHOUT a total-count header (UNKNOWN total).
func (f *fakeDoer) set(method, u string, status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, u)] = fakeResp{status: status, body: body}
}

// setWithTotal registers a (status, body, total-count header) response.
func (f *fakeDoer) setWithTotal(method, u string, status int, body []byte, total int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, u)] = fakeResp{status: status, body: body, total: total, hasTotal: true}
}

// setWithRawTotal registers a (status, body) response whose total-count header is
// written VERBATIM from headerValue (e.g. "abc", "-1", " 5 "), so a test can exercise
// the unparseable/negative header boundary that the int64 setWithTotal path cannot.
func (f *fakeDoer) setWithRawTotal(method, u string, status int, body []byte, headerValue string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, u)] = fakeResp{status: status, body: body, rawTotal: headerValue, hasRawTotal: true}
}

// throttleThen marks a route to return one 429 (header-less) before serving the
// registered route.
func (f *fakeDoer) throttleThen(method, u string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.throttleOnce[routeKey(method, u)] = true
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := routeKey(req.Method, req.URL.String())
	f.calls++
	f.requests = append(f.requests, key)

	// One-shot 429 before the real route (header-less, no Retry-After).
	if f.throttleOnce[key] {
		delete(f.throttleOnce, key)
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{},
			Body:       io.NopCloser(bytes.NewReader(nil)),
		}, nil
	}

	r, ok := f.routes[key]
	if !ok {
		// Unrouted request: surface a 404 so a test that forgets a fixture fails
		// loudly rather than hanging. (404 is also a known-zero/known-missing to the
		// connector, so tests must register every page they expect.)
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("unrouted: " + key)),
		}, nil
	}
	return buildResp(r), nil
}

func buildResp(r fakeResp) *http.Response {
	h := http.Header{}
	switch {
	case r.hasRawTotal:
		h.Set("total-count", r.rawTotal) // verbatim, possibly non-numeric/negative
	case r.hasTotal:
		h.Set("total-count", strconv.FormatInt(r.total, 10))
	}
	return &http.Response{
		StatusCode: r.status,
		Header:     h,
		Body:       io.NopCloser(bytes.NewReader(r.body)),
	}
}

func (f *fakeDoer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// requestURLs returns a copy of the recorded "METHOD URL" request keys, in order.
func (f *fakeDoer) requestURLs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.requests...)
}

// --- testdata loading -------------------------------------------------------

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("load fixture %q: %v", name, err)
	}
	return b
}

// --- URL builders mirroring the connector's request construction ------------

const restBase = "https://www.cbioportal.org/api"

// studiesURL builds the /studies list GET for a given keyword (empty => omitted),
// pageNumber, and pageSize, with the forced sortBy=studyId&direction=ASC and
// projection=SUMMARY. It MUST match the connector's url.Values encoding exactly
// (alphabetical key order, which url.Values.Encode guarantees).
func studiesURL(keyword string, pageNum, pageSize int64) string {
	q := url.Values{}
	q.Set("pageNumber", strconv.FormatInt(pageNum, 10))
	q.Set("pageSize", strconv.FormatInt(pageSize, 10))
	q.Set("sortBy", forcedSortBy)
	q.Set("direction", forcedDirection)
	q.Set("projection", summaryProjection)
	if keyword != "" {
		q.Set("keyword", keyword)
	}
	return restBase + studiesPath + "?" + q.Encode()
}

// studyURL builds the /studies/{studyId} get-by-id GET.
func studyURL(id string) string {
	return restBase + studiesPath + "/" + url.PathEscape(id)
}
