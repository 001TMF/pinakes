package gtex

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

// fakeDoer is a hermetic httpDoer: it serves recorded bodies keyed by HTTP method +
// URL and can synthesize 429/500 responses. It performs zero network I/O so the whole
// suite runs in CI, and records every request so a test can prove (a) Plan never calls
// upstream and (b) the walk hit the expected URLs.
//
// GTEx carries the AUTHORITATIVE TOTAL in the response BODY (paging_info.
// totalNumberOfItems), so this fake serves only a body per route — no total-count
// header is needed (unlike cBioPortal). The connector reads the body envelope for
// reconciliation while NEVER hashing it.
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

// set registers a (status, body) response for a route.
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
		// Unrouted request: surface a 500 so a test that forgets a fixture fails loudly
		// rather than hanging or silently zeroing. (The connector treats a non-200 page
		// as a hard error, so an unrouted URL is an immediate, obvious test failure.)
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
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

// --- envelope + URL builders mirroring the connector's request construction --

const restBase = "https://gtexportal.org"

// envelope wraps a list of record bodies in the GTEx {data, paging_info} envelope.
// total is totalNumberOfItems; numPages is numberOfPages (-1 omits it, exercising the
// short-page-termination branch). A nil records slice serializes as an empty data
// array (an honest empty page).
func envelope(t *testing.T, records [][]byte, total, numPages int64) []byte {
	t.Helper()
	data := make([]json.RawMessage, 0, len(records))
	for _, r := range records {
		data = append(data, json.RawMessage(r))
	}
	paging := map[string]any{"totalNumberOfItems": total}
	if numPages >= 0 {
		paging["numberOfPages"] = numPages
	}
	env := map[string]any{"data": data, "paging_info": paging}
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("envelope: marshal: %v", err)
	}
	return b
}

// envelopeRawTotal builds an envelope whose totalNumberOfItems is written VERBATIM
// (e.g. "not-a-number", "-1", or omitted via ""), so a test can exercise the
// unparseable/negative/absent-total boundary the int64 envelope path cannot express.
func envelopeRawTotal(t *testing.T, records [][]byte, rawTotal string, numPages int64) []byte {
	t.Helper()
	data := make([]json.RawMessage, 0, len(records))
	for _, r := range records {
		data = append(data, json.RawMessage(r))
	}
	var pagingFields []string
	if rawTotal != "" {
		pagingFields = append(pagingFields, `"totalNumberOfItems":`+rawTotal)
	}
	if numPages >= 0 {
		pagingFields = append(pagingFields, `"numberOfPages":`+strconv.FormatInt(numPages, 10))
	}
	dataBytes, err := json.Marshal(data)
	if err != nil {
		t.Fatalf("envelopeRawTotal: marshal data: %v", err)
	}
	return []byte(`{"data":` + string(dataBytes) + `,"paging_info":{` + strings.Join(pagingFields, ",") + `}}`)
}

// exprURL builds the medianGeneExpression GET for a gencodeId set, optional tissue,
// datasetId, page, and itemsPerPage. It MUST match the connector's url.Values encoding
// exactly (url.Values.Encode sorts keys alphabetically; repeated gencodeId params keep
// insertion order).
func exprURL(gencodeIDs []string, tissue, datasetID string, page, itemsPerPage int64) string {
	q := url.Values{}
	for _, g := range gencodeIDs {
		q.Add("gencodeId", g)
	}
	if tissue != "" {
		q.Set("tissueSiteDetailId", tissue)
	}
	q.Set("datasetId", datasetID)
	q.Set("page", strconv.FormatInt(page, 10))
	q.Set("itemsPerPage", strconv.FormatInt(itemsPerPage, 10))
	return restBase + endpointPath + "?" + q.Encode()
}
