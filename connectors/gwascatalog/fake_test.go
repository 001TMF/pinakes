package gwascatalog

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
// URL and can synthesize 404/429/500. It performs ZERO network I/O so the whole suite
// runs in CI, and records every request so a test can prove (a) Plan never calls upstream
// and (b) the walk hit the expected URLs.
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp
	calls        int
	requests     []string
	throttleOnce map[string]bool
}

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

func (f *fakeDoer) set(method, u string, status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, u)] = fakeResp{status: status, body: body}
}

// throttleThen marks a route to return one 429 (header-less) before serving the route.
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
		// rather than hanging. (404 is also a known-zero/known-missing to the connector.)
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

// --- HAL page envelope builders ---------------------------------------------

const restBase = "https://www.ebi.ac.uk/gwas/rest/api"

// halPage builds a Spring-Data-REST HAL page body for the given collection embedded key,
// the row fixtures, and a page.totalElements. When total < 0 the "totalElements" key is
// OMITTED (an unknown-total page); the connector must treat that as UNKNOWN, never 0.
func halPage(embeddedKey string, total int64, rows ...[]byte) []byte {
	raw := make([]json.RawMessage, 0, len(rows))
	for _, r := range rows {
		raw = append(raw, json.RawMessage(r))
	}
	page := map[string]any{"size": 200, "number": 0}
	if total >= 0 {
		page["totalElements"] = total
	}
	m := map[string]any{
		"_embedded": map[string]any{embeddedKey: raw},
		"page":      page,
	}
	return mustJSON(m)
}

// halPageRawTotal builds a HAL page whose totalElements is written VERBATIM (e.g. a
// non-numeric or negative value) so a test can exercise the unparseable-total boundary.
func halPageRawTotal(embeddedKey, rawTotal string, rows ...[]byte) []byte {
	raw := make([]json.RawMessage, 0, len(rows))
	for _, r := range rows {
		raw = append(raw, json.RawMessage(r))
	}
	m := map[string]any{
		"_embedded": map[string]any{embeddedKey: raw},
		"page":      map[string]any{"size": 200, "number": 0, "totalElements": json.RawMessage(rawTotal)},
	}
	return mustJSON(m)
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// --- URL builders mirroring the connector's request construction ------------

// searchURL builds the HAL search list GET. It MUST match the connector's url.Values
// encoding exactly (alphabetical key order, which url.Values.Encode guarantees).
func searchURL(collPath, searchPath, param, value, idField string, page, size int64) string {
	q := url.Values{}
	q.Set(param, value)
	q.Set("page", strconv.FormatInt(page, 10))
	q.Set("size", strconv.FormatInt(size, 10))
	q.Set("sort", idField+",asc")
	return restBase + collPath + searchPath + "?" + q.Encode()
}

// byIDURL builds the by-id GET for a collection path + id.
func byIDURL(collPath, id string) string {
	return restBase + collPath + "/" + url.PathEscape(id)
}
