package hpo

import (
	"bytes"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// fakeDoer is a hermetic httpDoer: it serves recorded testdata keyed by HTTP
// method + URL and can synthesize 404/429/500 responses. It performs zero network
// I/O so the whole suite runs in CI, and records every request so a test can prove
// (a) Plan never calls upstream and (b) the walk hit the expected URLs.
//
// Because the HPO term-list walk calls GET /api/hp/terms TWICE (the start listing
// and the end re-list used to detect mid-walk mutation), a route may carry a QUEUE
// of responses served in order: the first GET pops the first body, the second pops
// the next. A route with a single registered body serves that body every time.
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string][]fakeResp // key: METHOD + " " + URL -> queue
	calls        int
	requests     []string        // METHOD + " " + URL, in order
	throttleOnce map[string]bool // route -> serve one 429 before the real route
}

// fakeResp is a recorded response: a status and optional body bytes.
type fakeResp struct {
	status int
	body   []byte
}

func newFakeDoer() *fakeDoer {
	return &fakeDoer{
		routes:       make(map[string][]fakeResp),
		throttleOnce: make(map[string]bool),
	}
}

func routeKey(method, u string) string { return method + " " + u }

// set registers (or appends) a (status, body) response for a method+URL. Multiple
// set calls on the same route build a queue served in registration order.
func (f *fakeDoer) set(method, u string, status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := routeKey(method, u)
	f.routes[k] = append(f.routes[k], fakeResp{status: status, body: body})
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

	q, ok := f.routes[key]
	if !ok || len(q) == 0 {
		// Unrouted request: surface a 404 so a test that forgets a fixture fails
		// loudly rather than hanging.
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("unrouted: " + key)),
		}, nil
	}
	// Pop the head of the queue unless it is the only remaining response, in which
	// case it stays (so a single-body route serves repeatably).
	r := q[0]
	if len(q) > 1 {
		f.routes[key] = q[1:]
	}
	return buildResp(r), nil
}

func buildResp(r fakeResp) *http.Response {
	return &http.Response{
		StatusCode: r.status,
		Header:     http.Header{},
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

const restBase = "https://ontology.jax.org"

func listURL() string          { return restBase + "/api/hp/terms" }
func termURL(id string) string { return restBase + "/api/hp/terms/" + id }
