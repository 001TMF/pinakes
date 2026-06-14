package complexportal

import (
	"bytes"
	"encoding/json"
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

// fakeDoer is a hermetic httpDoer: it serves recorded testdata keyed by HTTP method +
// URL and can synthesize 404/429/500/400 responses. It performs zero network I/O so the
// whole suite runs in CI, and records every request so a test can prove (a) Plan never
// calls upstream and (b) the walk hit the expected URLs.
//
// Unlike cBioPortal (total in a header), Complex Portal's authoritative total lives in
// the JSON search-envelope BODY (totalNumberOfResults), so the fake's search routes
// serve a full envelope body built by searchEnvelope/searchEnvelopeUnknownTotal. Each
// stored RawRecord is one ELEMENT, never the envelope, so the connector reads the total
// from the body but must never hash it.
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp // key: METHOD + " " + URL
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
		routes:       make(map[string]fakeResp),
		throttleOnce: make(map[string]bool),
	}
}

func routeKey(method, u string) string { return method + " " + u }

// set registers a (status, body) response.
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
		// Unrouted request: surface a 404 so a test that forgets a fixture fails loudly
		// rather than hanging. (404 is also a known-missing/known-empty to the connector,
		// so tests must register every page they expect.)
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("unrouted: " + key)),
		}, nil
	}
	return &http.Response{
		StatusCode: r.status,
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewReader(r.body)),
	}, nil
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

// --- search-envelope builders ----------------------------------------------

// searchEnvelope builds a /search response BODY: the elements (verbatim element
// fixtures) plus totalNumberOfResults set to total and size set to len(elements). The
// connector reads totalNumberOfResults as the authoritative total but must never hash
// it (only the per-element canonical bytes are hashed).
func searchEnvelope(total int64, elements ...json.RawMessage) []byte {
	return mustJSON(map[string]any{
		"size":                 len(elements),
		"totalNumberOfResults": total,
		"elements":             elements,
		"facets":               nil,
	})
}

// searchEnvelopeUnknownTotal builds a /search response BODY with NO totalNumberOfResults
// (an absent total => UNKNOWN, never 0), to exercise the unknown-total downgrade.
func searchEnvelopeUnknownTotal(elements ...json.RawMessage) []byte {
	return mustJSON(map[string]any{
		"size":     len(elements),
		"elements": elements,
		"facets":   nil,
	})
}

// emptyEnvelope builds a /search response BODY with zero elements and a given total.
func emptyEnvelope(total int64) []byte {
	return mustJSON(map[string]any{
		"size":                 0,
		"totalNumberOfResults": total,
		"elements":             []json.RawMessage{},
		"facets":               nil,
	})
}

// --- URL builders mirroring the connector's request construction ------------

const restBase = "https://www.ebi.ac.uk/intact/complex-ws"

// searchURL builds the /search/{query} list GET for a given query, page, and number
// (page size). It MUST match the connector's url.PathEscape(query) + url.Values encoding
// exactly (alphabetical key order, which url.Values.Encode guarantees).
func searchURL(query string, page, number int64) string {
	q := url.Values{}
	q.Set("page", strconv.FormatInt(page, 10))
	q.Set("number", strconv.FormatInt(number, 10))
	return restBase + searchPath + url.PathEscape(query) + "?" + q.Encode()
}

// complexURL builds the /complex/{complexAC} get-by-id GET.
func complexURL(id string) string {
	return restBase + complexPath + url.PathEscape(id)
}
