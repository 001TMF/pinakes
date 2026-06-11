package ncbivirus

import (
	"bytes"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// fakeDoer is a hermetic, HEADER-AWARE httpDoer: it serves recorded testdata keyed
// by HTTP method + URL and can synthesize 204/404/429/500 responses. Like UniProt's
// fake (and unlike PDB's), it sets RESPONSE HEADERS (x-ncbi-total-count,
// x-ncbi-next-page-token, x-datasets-version) because the NCBI Virus total,
// continuation token, and source version all live in headers. It performs zero
// network I/O, so the whole suite runs in CI, and records every request so a test can
// prove Plan never calls upstream.
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp // key: METHOD + " " + URL
	calls        int
	requests     []string        // METHOD + " " + URL, in order
	throttleOnce map[string]bool // route -> fire one 429 before the real route
}

// fakeResp is a recorded response: a status, optional body bytes, and optional
// headers (e.g. x-ncbi-total-count / x-ncbi-next-page-token / x-datasets-version /
// Retry-After).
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
			Body:       io.NopCloser(strings.NewReader("unrouted: " + key)),
		}, nil
	}
	return buildResp(r), nil
}

// buildResp materializes a fakeResp into an *http.Response with a fresh body and the
// recorded headers set (so x-ncbi-total-count / x-ncbi-next-page-token /
// x-datasets-version are readable exactly as NCBI would deliver them).
func buildResp(r fakeResp) *http.Response {
	hdr := http.Header{}
	for k, v := range r.headers {
		hdr.Set(k, v)
	}
	var body io.ReadCloser
	if r.status == http.StatusNoContent {
		body = io.NopCloser(bytes.NewReader(nil))
	} else {
		body = io.NopCloser(bytes.NewReader(r.body))
	}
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

const restBase = "https://api.ncbi.nlm.nih.gov"

// listURLForTaxon builds the first-page dataset_report list URL the connector forms
// from a single organism_taxon_id filter at the default page size, so a test can
// register a fake route under the exact key the connector will request.
func listURLForTaxon(t *testing.T, taxon string, pageSize int64) string {
	t.Helper()
	c := &Connector{rest: restBase, pageSize: pageSize}
	u, err := c.buildListURL([]contract.Filter{{Field: "organism_taxon_id", Operator: "eq", Value: taxon}})
	if err != nil {
		t.Fatalf("buildListURL: %v", err)
	}
	return u
}

// reportURL is the per-accession report URL the connector forms for an accession.
func reportURL(id string) string {
	return restBase + "/datasets/v2/virus/accession/" + id + "/dataset_report"
}
