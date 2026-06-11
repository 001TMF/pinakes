package chembl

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
// method + URL and can synthesize 204/404/429/500 responses. It performs zero
// network I/O, so the whole suite runs in CI. It also records every request so a
// test can prove Plan never calls upstream. ChEMBL's total/version both live in
// the response body (not headers), so this is the body-only PDB-shaped fake.
type fakeDoer struct {
	mu       sync.Mutex
	routes   map[string]fakeResp   // key: METHOD + " " + URL
	seqs     map[string][]fakeResp // key -> ordered responses consumed one per call
	calls    int
	requests []string // METHOD + " " + URL, in order
	// throttleOnce maps a route key to a 429 that fires exactly once before the
	// real route is served, exercising the throttle-then-succeed path.
	throttleOnce map[string]bool
}

// fakeResp is a recorded response: a status, optional body bytes, and optional
// headers (e.g. Retry-After).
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

// set registers a (status, body) response for a method+URL.
func (f *fakeDoer) set(method, url string, status int, body []byte, headers map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, url)] = fakeResp{status: status, body: body, headers: headers}
}

// setSequence registers an ordered list of responses for a method+URL, consumed
// one per call. After the list is exhausted the last response repeats.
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
			Body:       io.NopCloser(strings.NewReader("unrouted: " + key)),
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

const restBase = "https://www.ebi.ac.uk/chembl/api/data"

// listURL builds the /molecule.json page URL the connector forms for a given
// offset (the forced order_by/only query is canonical via url.Values.Encode).
func listURL(offset, limit int64) string {
	q := buildMustQuery()
	return restBase + "/molecule.json?" + q + "&limit=" + itoa(limit) + "&offset=" + itoa(offset)
}

func statusURL() string { return restBase + "/status.json" }

func moleculeURL(id string) string { return restBase + "/molecule/" + id + ".json" }

// buildMustQuery returns the canonical match-all list query (order_by + only).
func buildMustQuery() string {
	q, err := buildListQuery(nil)
	if err != nil {
		panic(err)
	}
	return q
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
