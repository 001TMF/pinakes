package alphafold

import (
	"bytes"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// fakeDoer is a hermetic, HEADER-AWARE httpDoer: it serves recorded testdata keyed
// by HTTP method + URL and can synthesize 400/404/429/500 responses. It sets the EBI
// Search RESPONSE HEADERS (X-EBI-Search-Total-Results, X-EBI-Search-Version,
// X-EBI-Search-RetrievableHits) because the AlphaFold total, index version, and
// paging ceiling all live in headers. It performs zero network I/O and records every
// request so a test can prove Plan never calls upstream.
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp
	calls        int
	requests     []string
	throttleOnce map[string]bool
}

// fakeResp is a recorded response: a status, optional body bytes, and optional
// headers (e.g. X-EBI-Search-Total-Results / X-EBI-Search-Version / Retry-After).
type fakeResp struct {
	status  int
	body    []byte
	headers map[string]string
}

func newFakeDoer() *fakeDoer {
	return &fakeDoer{
		routes:       make(map[string]fakeResp),
		throttleOnce: make(map[string]bool),
	}
}

func routeKey(method, url string) string { return method + " " + url }

// set registers a response (status + body + headers) for a method+URL.
func (f *fakeDoer) set(method, url string, status int, body []byte, headers map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, url)] = fakeResp{status: status, body: body, headers: headers}
}

// throttleThen marks a route to return one 429 (with the given Retry-After seconds
// header, "" for none) before serving the registered route.
func (f *fakeDoer) throttleThen(method, url string, retryAfter string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.throttleOnce[routeKey(method, url)] = true
	if retryAfter != "" {
		f.routes[routeKey(method, url)+"#retryafter"] = fakeResp{headers: map[string]string{"Retry-After": retryAfter}}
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
		hdr := http.Header{}
		if ra, ok := f.routes[key+"#retryafter"]; ok {
			for k, v := range ra.headers {
				hdr.Set(k, v)
			}
		}
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     hdr,
			Body:       io.NopCloser(bytes.NewReader(nil)),
		}, nil
	}

	r, ok := f.routes[key]
	if !ok {
		// Unrouted request: surface as a 404 so a test that forgets a fixture fails
		// loudly rather than hanging.
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(bytes.NewReader([]byte("{}"))),
		}, nil
	}
	return buildResp(r), nil
}

func buildResp(r fakeResp) *http.Response {
	hdr := http.Header{}
	for k, v := range r.headers {
		hdr.Set(k, v)
	}
	body := io.NopCloser(bytes.NewReader(r.body))
	return &http.Response{StatusCode: r.status, Header: hdr, Body: body}
}

func (f *fakeDoer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// --- testdata loading ------------------------------------------------------

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("load fixture %q: %v", name, err)
	}
	return b
}

// --- standard spec + URL constants used across tests -----------------------

const (
	restBase   = "https://alphafold.ebi.ac.uk"
	searchBase = "https://www.ebi.ac.uk"
)

// searchURL builds the first-page EBI Search URL the connector forms from an empty
// (match-all) filter set at the given page size, so a test can register a fake route
// under the exact key the connector will request (start=0).
func searchURL(pageSize int64) string {
	c := &Connector{rest: restBase, search: searchBase, pageSize: pageSize}
	u, err := c.buildSearchURL(nil, 0)
	if err != nil {
		panic(err)
	}
	return u
}

// pageURL builds the EBI Search URL for a given start offset and size, mirroring the
// connector's rePaginate, so a multi-page test can register each offset page.
func pageURL(pageSize, start int64) string {
	c := &Connector{rest: restBase, search: searchBase, pageSize: pageSize}
	return c.rePaginate(searchURL(pageSize), start, pageSize)
}

func predURL(id string) string { return restBase + "/api/prediction/" + id }
