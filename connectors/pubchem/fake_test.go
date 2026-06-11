package pubchem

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
// method + URL and can synthesize 404/503/500 responses. It performs zero network
// I/O, so the whole suite runs in CI. It also records every request so a test can
// prove (a) Plan never calls upstream and (b) a pinned read does not re-hit
// upstream.
//
// PubChem's total + pagination live in the response BODY (IdentifierList.Size /
// .CID), not in headers, so a body-only fake suffices (no Retry-After header is
// ever served — a 503 throttle is header-less).
type fakeDoer struct {
	mu           sync.Mutex
	routes       map[string]fakeResp   // key: METHOD + " " + URL
	seqs         map[string][]fakeResp // key -> ordered responses consumed one per call
	calls        int
	requests     []string        // METHOD + " " + URL, in order
	throttleOnce map[string]bool // route -> serve one 503 before the real route
}

// fakeResp is a recorded response: a status and optional body bytes.
type fakeResp struct {
	status int
	body   []byte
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
func (f *fakeDoer) set(method, url string, status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, url)] = fakeResp{status: status, body: body}
}

// setSequence registers an ordered list of responses for a method+URL, consumed
// one per call. After the list is exhausted the last response repeats.
func (f *fakeDoer) setSequence(method, url string, responses []fakeResp) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seqs[routeKey(method, url)] = responses
}

// throttleThen marks a route to return one 503 (header-less, the PubChem throttle
// mechanism) before serving the registered route.
func (f *fakeDoer) throttleThen(method, url string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.throttleOnce[routeKey(method, url)] = true
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := routeKey(req.Method, req.URL.String())
	f.calls++
	f.requests = append(f.requests, key)

	// One-shot 503 before the real route (header-less, no Retry-After).
	if f.throttleOnce[key] {
		delete(f.throttleOnce, key)
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{},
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
		// Unrouted request: surface a 404 so a test that forgets a fixture fails
		// loudly rather than hanging.
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("unrouted: " + key)),
		}, nil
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

// --- testdata loading -------------------------------------------------------

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("load fixture %q: %v", name, err)
	}
	return b
}

// --- standard URL constants used across tests -------------------------------

const restBase = "https://pubchem.ncbi.nlm.nih.gov/rest/pug"

// searchURL is the listkey search GET for the canonical name=aspirin fixture.
const searchURL = restBase + "/compound/name/aspirin/cids/JSON?list_return=listkey"

// listKeyURL builds the listkey paging GET for a given start/count. The ListKey
// value matches testdata/search_listkey.json.
func listKeyURL(listKey string, start, count int64) string {
	return restBase + "/compound/listkey/" + listKey + "/cids/JSON?listkey_start=" +
		itoa(start) + "&listkey_count=" + itoa(count)
}

func recordURL(cid int64) string {
	return restBase + "/compound/cid/" + itoa(cid) + "/record/JSON"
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
