package openfda

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// fakeDoer is a hermetic httpDoer: it serves recorded testdata keyed by HTTP
// method + URL and can synthesize 404/429/500 responses and a Link header (the
// openFDA search_after cursor source). It performs zero network I/O so the whole
// suite runs in CI, and records every request so a test can prove (a) Plan never
// calls upstream and (b) the walk hit the expected URLs.
//
// openFDA's total + offset pagination live in the response BODY
// (meta.results.total), but the search_after cursor lives in the Link HEADER, so
// this fake serves both a body and (optionally) a Link header per route.
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp // key: METHOD + " " + URL
	calls        int
	requests     []string        // METHOD + " " + URL, in order
	throttleOnce map[string]bool // route -> serve one 429 before the real route
}

// fakeResp is a recorded response: a status, optional body bytes, and an optional
// Link header value.
type fakeResp struct {
	status int
	body   []byte
	link   string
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

// setWithLink registers a (status, body, Link-header) response for a method+URL.
// The Link value is the rel="next" entry whose search_after param drives the
// deep-pagination walk.
func (f *fakeDoer) setWithLink(method, u string, status int, body []byte, link string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, u)] = fakeResp{status: status, body: body, link: link}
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
		// loudly rather than hanging. (404 is also a known-zero to the connector, so
		// tests must register every page they expect.)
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
	if r.link != "" {
		h.Set("Link", r.link)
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
// so a test can prove the connector hit exactly the expected pages (and did NOT
// over-walk past the skip cap).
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

const restBase = "https://api.fda.gov"

// searchURL builds the offset (skip/limit) search GET for a given search
// expression, skip, and limit, with the forced sort=id:asc. It MUST match the
// connector's url.Values encoding exactly (alphabetical key order).
func searchURL(searchExpr string, skip, limit int64) string {
	q := url.Values{}
	q.Set("search", searchExpr)
	q.Set("sort", forcedSort)
	q.Set("limit", itoa(limit))
	q.Set("skip", itoa(skip))
	return restBase + endpointPath + "?" + q.Encode()
}

// searchAfterURL builds the deep-pagination GET (search_after, NO skip).
func searchAfterURL(searchExpr, cursor string, limit int64) string {
	q := url.Values{}
	q.Set("search", searchExpr)
	q.Set("sort", forcedSort)
	q.Set("limit", itoa(limit))
	q.Set("search_after", cursor)
	return restBase + endpointPath + "?" + q.Encode()
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}
