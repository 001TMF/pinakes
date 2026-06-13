package interpro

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
// method + URL and can synthesize 204/400/429/500 responses. It performs zero
// network I/O so the whole suite runs in CI, and records every request so a test
// can prove (a) Plan never calls upstream and (b) the walk hit the expected pages.
//
// InterPro carries the total (`count`) and the continuation cursor (the full `next`
// URL) in the response BODY, so this fake only needs a status + body per route
// (plus an optional Retry-After header for the throttle path).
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

// setRetryAfter registers a response carrying a Retry-After header (seconds).
func (f *fakeDoer) setRetryAfter(method, u string, status int, body []byte, retryAfter string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, u)] = fakeResp{status: status, body: body, retryAfter: retryAfter}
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
		// Unrouted request: surface a 500 so a test that forgets a fixture fails
		// loudly rather than silently treating it as a missing-entry 204.
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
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

const restBase = "https://www.ebi.ac.uk/interpro/api"

// listURL builds the first-page /entry/interpro/ list GET for a given set of query
// params + page_size. It MUST match the connector's url.Values encoding exactly
// (alphabetical key order). `extra` carries any forced filter params (e.g.
// type=family).
func listURL(extra map[string]string, pageSize int64) string {
	q := url.Values{}
	for k, v := range extra {
		q.Set(k, v)
	}
	q.Set("page_size", strconv.FormatInt(pageSize, 10))
	return restBase + listPath + "?" + q.Encode()
}

// entryURL builds the single-entry GET for an accession.
func entryURL(id string) string {
	return restBase + listPath + url.PathEscape(id) + "/"
}

// rootURL builds the API-root GET used to read the release version.
func rootURL() string { return restBase + rootPath }
