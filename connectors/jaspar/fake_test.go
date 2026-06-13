package jaspar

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
// method + URL and can synthesize 400/404/429/500 responses. It performs zero
// network I/O so the whole suite runs in CI, and records every request so a test
// can prove (a) Plan never calls upstream and (b) the walk hit the expected pages.
//
// JASPAR carries the authoritative total ("count") and the next-page presence
// ("next") in the response BODY, and pages by a NUMBERED page param, so every page
// of a walk is a DISTINCT URL — this fake therefore only needs a status + body per
// route (plus an optional Retry-After header for the throttle path).
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp // key: METHOD + " " + URL
	calls        int
	requests     []string        // METHOD + " " + URL, in order
	throttleOnce map[string]bool // route -> serve one 429 before the real route
}

// fakeResp is a recorded response: a status, optional body bytes, and an optional
// Retry-After header value (seconds).
type fakeResp struct {
	status     int
	body       []byte
	retryAfter string
}

func newFakeDoer() *fakeDoer {
	return &fakeDoer{
		routes:       make(map[string]fakeResp),
		throttleOnce: make(map[string]bool),
	}
}

func routeKey(method, u string) string { return method + " " + u }

// set registers a (status, body) response for a method+URL.
func (f *fakeDoer) set(method, u string, status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, u)] = fakeResp{status: status, body: body}
}

// throttleThen marks a route to return one 429 (with the given Retry-After seconds
// header, "" for none) before serving the registered route.
func (f *fakeDoer) throttleThen(method, u, retryAfter string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.throttleOnce[routeKey(method, u)] = true
	if retryAfter != "" {
		f.routes[routeKey(method, u)+"#retryafter"] = fakeResp{retryAfter: retryAfter}
	}
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := routeKey(req.Method, req.URL.String())
	f.calls++
	f.requests = append(f.requests, key)

	// One-shot 429 before the real route.
	if f.throttleOnce[key] {
		delete(f.throttleOnce, key)
		h := http.Header{}
		if ra, ok := f.routes[key+"#retryafter"]; ok && ra.retryAfter != "" {
			h.Set("Retry-After", ra.retryAfter)
		}
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     h,
			Body:       io.NopCloser(bytes.NewReader(nil)),
		}, nil
	}

	r, ok := f.routes[key]
	if !ok {
		// Unrouted request: surface a 404 so a test that forgets a fixture fails loudly
		// rather than hanging. (404 is a missing-profile signal to the connector, so
		// tests must register every page/profile they expect.)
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
	if r.retryAfter != "" {
		h.Set("Retry-After", r.retryAfter)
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

// requestURLs returns a copy of the recorded "METHOD URL" request keys, in order,
// so a test can prove the connector hit exactly the expected pages.
func (f *fakeDoer) requestURLs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.requests...)
}

// sawRequest reports whether any recorded request key contains substr.
func (f *fakeDoer) sawRequest(substr string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.requests {
		if strings.Contains(r, substr) {
			return true
		}
	}
	return false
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

const restBase = "https://jaspar.elixir.no/api/v1"

// listURL builds the /matrix/ list GET for a page, page size, and optional encoded
// filter query. It MUST match the connector's construction exactly: the connector
// appends "&" + listQuery (a url.Values.Encode string) after the fixed params.
func listURL(listQuery string, page, pageSize int64) string {
	u := restBase + "/matrix/?format=json&page=" + strconv.FormatInt(page, 10) +
		"&page_size=" + strconv.FormatInt(pageSize, 10)
	if listQuery != "" {
		u += "&" + listQuery
	}
	return u
}

// profileURL builds the single-profile GET for a matrix_id.
func profileURL(id string) string {
	return restBase + "/matrix/" + url.PathEscape(id) + "/?format=json"
}
