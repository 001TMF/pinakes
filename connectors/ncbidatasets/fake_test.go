package ncbidatasets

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
// NCBI Datasets v2 gene carries the total (total_count) and the continuation cursor
// (next_page_token) in the response BODY, so this fake only needs a status + body per
// route (plus an optional Retry-After header for the throttle path).
type fakeDoer struct {
	mu                sync.Mutex
	routes            map[string]fakeResp // key: METHOD + " " + URL
	calls             int
	requests          []string          // METHOD + " " + URL, in order
	throttleOnce      map[string]bool   // route -> serve one 429 before the real route
	throttleOnceAfter map[string]string // route -> serve one 429 carrying this Retry-After before the real route
	alwaysThrottle    map[string]bool   // route -> ALWAYS serve a 429 (exercises the retry-cap exhaustion path)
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
		routes:            make(map[string]fakeResp),
		throttleOnce:      make(map[string]bool),
		throttleOnceAfter: make(map[string]string),
		alwaysThrottle:    make(map[string]bool),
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

// throttleThenRetryAfter marks a route to return one 429 carrying the given
// Retry-After header (seconds) before serving the registered route, so a test can
// prove readBody parsed the header and backoff honored it. Use "0" to keep the test
// fast.
func (f *fakeDoer) throttleThenRetryAfter(method, u, retryAfter string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.throttleOnceAfter[routeKey(method, u)] = retryAfter
}

// alwaysThrottle429 marks a route to ALWAYS return a 429 (with the given Retry-After,
// "0" to stay fast), exercising the maxThrottleRetries exhaustion path where a 429
// never recovers and Retrieve returns a hard error.
func (f *fakeDoer) alwaysThrottle429(method, u, retryAfter string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.alwaysThrottle[routeKey(method, u)] = true
	f.throttleOnceAfter[routeKey(method, u)] = retryAfter // reuse the header carrier
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := routeKey(req.Method, req.URL.String())
	f.calls++
	f.requests = append(f.requests, key)

	// Always-429 route: never recovers (exercises the retry-cap exhaustion path).
	if f.alwaysThrottle[key] {
		return buildResp(fakeResp{status: http.StatusTooManyRequests, retryAfter: f.throttleOnceAfter[key]}), nil
	}

	// One-shot 429 carrying a Retry-After before the real route (exercises the
	// readBody Retry-After parse + backoff honoring it).
	if ra, ok := f.throttleOnceAfter[key]; ok {
		delete(f.throttleOnceAfter, key)
		return buildResp(fakeResp{status: http.StatusTooManyRequests, retryAfter: ra}), nil
	}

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
		// loudly rather than hanging. (404 is a missing-gene signal to the connector,
		// so tests must register every page they expect.)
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

const restBase = "https://api.ncbi.nlm.nih.gov/datasets/v2"

// searchURL builds the /gene/taxon/{taxon}/dataset_report GET for a given set of
// query params, page_token, and page_size. It MUST match the connector's url.Values
// encoding exactly (alphabetical key order).
func searchURL(taxon string, queryParams map[string]string, token string, pageSize int64) string {
	q := url.Values{}
	for k, v := range queryParams {
		q.Set(k, v)
	}
	q.Set("page_size", strconv.FormatInt(pageSize, 10))
	if token != "" {
		q.Set("page_token", token)
	}
	return restBase + genePathBase + "/taxon/" + url.PathEscape(taxon) + dataReportSuffix + "?" + q.Encode()
}

// geneURL builds the single-gene GET for a gene_id.
func geneURL(id string) string {
	return restBase + genePathBase + "/id/" + url.PathEscape(id) + dataReportSuffix
}
