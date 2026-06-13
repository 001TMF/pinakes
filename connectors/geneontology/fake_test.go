package geneontology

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
// method + URL and can synthesize 400/429/500 responses. It performs zero network
// I/O so the whole suite runs in CI, and records every request so a test can prove
// (a) Plan never calls upstream and (b) the page walk hit exactly the expected URLs
// (and did not over-walk past pageInfo.total).
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp // key: METHOD + " " + URL
	calls        int
	requests     []string        // METHOD + " " + URL, in order
	throttleOnce map[string]bool // route -> serve one 429 before the real route
}

// fakeResp is a recorded response: a status, an optional body, and an optional
// Retry-After header value.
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
		// loudly rather than silently treating it as an honest empty page.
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

// requestURLs returns a copy of the recorded "METHOD URL" request keys, in order,
// so a test can prove the connector hit exactly the expected pages.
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

const restBase = "https://www.ebi.ac.uk/QuickGO/services"

// listURL builds the list page GET for a given page + limit. It MUST match the
// connector's url.Values encoding exactly (alphabetical key order).
func listURL(page, limit int64) string {
	q := url.Values{}
	q.Set("page", strconv.FormatInt(page, 10))
	q.Set("limit", strconv.FormatInt(limit, 10))
	return restBase + termsPath + "?" + q.Encode()
}

// getURL builds the by-id GET for the comma-joined, path-escaped id list (":" kept
// literal). It MUST match fetchByID's URL construction exactly.
func getURL(ids ...string) string {
	encoded := make([]string, len(ids))
	for i, id := range ids {
		encoded[i] = pathEscapeSegment(id)
	}
	return restBase + termsPath + "/" + strings.Join(encoded, ",")
}
