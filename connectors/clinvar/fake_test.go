package clinvar

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// fakeDoer is a hermetic httpDoer: it serves recorded testdata keyed by HTTP
// method + URL and can synthesize 200/206/404/429/500 responses. It performs zero
// network I/O, so the whole suite runs in CI. It is BODY-driven (ClinVar's
// authoritative count lives in the esearch JSON body and the source version in the
// gzipped release-header body, not in headers) with ONE header-aware case: a 429
// may carry a Retry-After header to exercise the Governor throttle path. It records
// every request so a test can prove Plan never calls upstream and a pinned read
// does not re-hit upstream.
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp   // key: METHOD + " " + URL
	seqs         map[string][]fakeResp // key -> ordered responses consumed one per call
	calls        int
	requests     []string        // METHOD + " " + URL, in order
	throttleOnce map[string]bool // route -> fire one 429 before the real route
}

// fakeResp is a recorded response: a status, optional body bytes, and optional
// headers (e.g. Retry-After on a 429).
type fakeResp struct {
	status  int
	body    []byte
	headers map[string]string
}

func newFakeDoer() *fakeDoer {
	return &fakeDoer{
		routes:       make(map[string]fakeResp),
		seqs:         make(map[string][]fakeResp),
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

// setSequence registers an ordered list of responses for a method+URL, consumed
// one per call. After the list is exhausted the last response repeats, so a walk
// that over-requests degrades gracefully rather than 404-ing.
func (f *fakeDoer) setSequence(method, url string, responses []fakeResp) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seqs[routeKey(method, url)] = responses
}

// throttleThen marks a route to return one 429 (with the given Retry-After
// seconds header, "" for none) before serving the registered route.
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

	// A registered sequence is consumed one response per call (last repeats).
	if seq, ok := f.seqs[key]; ok && len(seq) > 0 {
		r := seq[0]
		if len(seq) > 1 {
			f.seqs[key] = seq[1:]
		}
		return buildResp(r), nil
	}

	r, ok := f.routes[key]
	if !ok {
		// Unrouted request: surface as a 404 so a test that forgets a fixture fails
		// loudly rather than hanging.
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(bytes.NewReader([]byte("unrouted: " + key))),
		}, nil
	}
	return buildResp(r), nil
}

// buildResp materializes a fakeResp into an *http.Response with a fresh body.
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

// requestList returns a copy of the recorded request keys, in order.
func (f *fakeDoer) requestList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.requests...)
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

// --- standard URL constants used across tests ------------------------------

const (
	eutilsBase = "https://eutils.ncbi.nlm.nih.gov"
	ftpBase    = "https://ftp.ncbi.nlm.nih.gov"
)

// esearchURL builds the exact esearch page URL the connector forms for a given
// term/retstart/retmax, so a test can register a fake route under the precise key
// the connector will request (url.Values.Encode sorts keys alphabetically).
func esearchURL(term string, retstart, retmax int64) string {
	c := &Connector{eutils: eutilsBase}
	return c.buildEsearchURL(term, retstart, retmax)
}

// efetchURL builds the exact efetch URL the connector forms for one VariationID.
func efetchURL(id string) string {
	c := &Connector{eutils: eutilsBase}
	return c.buildEfetchURL(id)
}

// releaseURL is the bulk release-header URL the connector range-reads.
func releaseURL() string { return ftpBase + releaseFile }

// gzipBytes gzips raw bytes so a test can synthesize a release-header body the
// connector will gunzip (mirroring the real .xml.gz the FTP host serves).
func gzipBytes(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}
