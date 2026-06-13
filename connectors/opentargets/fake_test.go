package opentargets

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
)

// fakeDoer is a hermetic httpDoer for the Open Targets GraphQL endpoint. Because
// Open Targets has a SINGLE endpoint URL, the request BODY discriminates which call
// this is: the fake keys recorded fixtures by the GraphQL QUERY string plus a route
// discriminator extracted from the variables — the entity id, and for an
// association walk the page index. It performs zero network I/O, so the whole suite
// runs in CI, and records every request body so a test can prove (a) Plan never
// calls upstream and (b) the FROZEN query string is the one actually sent.
type fakeDoer struct {
	mu       sync.Mutex
	routes   map[string]fakeResp // key: query + "\x00" + discriminator
	calls    int
	bodies   []string // verbatim request bodies, in order
	throttle map[string]bool
}

// fakeResp is a recorded response: a status, optional body bytes, optional headers.
type fakeResp struct {
	status  int
	body    []byte
	headers map[string]string
}

func newFakeDoer() *fakeDoer {
	return &fakeDoer{
		routes:   make(map[string]fakeResp),
		throttle: make(map[string]bool),
	}
}

// routeKey derives the fixture key from a GraphQL query + a discriminator (the
// entity id, optionally with a page index suffix for an association walk).
func routeKey(query, disc string) string { return query + "\x00" + disc }

// setDetail registers a response for a get-by-id detail query (target or disease)
// for one entity id (no page).
func (f *fakeDoer) setDetail(query, id string, status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(query, id)] = fakeResp{status: status, body: body}
}

// setAssocPage registers a response for an association walk query for (id, pageIdx).
func (f *fakeDoer) setAssocPage(query, id string, pageIdx int64, status int, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(query, id+"#p"+strconv.FormatInt(pageIdx, 10))] = fakeResp{status: status, body: body}
}

// throttleThen marks a route to return one 429 before serving its real route. The
// disc is the same discriminator used by set* (id, or id+"#p<idx>").
func (f *fakeDoer) throttleThen(query, disc, retryAfter string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := routeKey(query, disc)
	f.throttle[k] = true
	if retryAfter != "" {
		f.routes[k+"#retryafter"] = fakeResp{headers: map[string]string{"Retry-After": retryAfter}}
	}
}

// reqDiscriminator parses a GraphQL request body into (query, discriminator). The
// discriminator is the variables.id, suffixed with "#p<index>" when a page variable
// is present (an association walk).
func reqDiscriminator(body []byte) (string, string) {
	var req struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	_ = json.Unmarshal(body, &req)
	disc := ""
	if id, ok := req.Variables["id"].(string); ok {
		disc = id
	}
	if page, ok := req.Variables["page"].(map[string]any); ok {
		// json numbers decode as float64.
		if idx, ok := page["index"].(float64); ok {
			disc += "#p" + strconv.FormatInt(int64(idx), 10)
		}
	}
	return req.Query, disc
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(req.Body)
	_ = req.Body.Close()

	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.bodies = append(f.bodies, string(body))

	query, disc := reqDiscriminator(body)
	key := routeKey(query, disc)

	// One-shot 429 before the real route.
	if f.throttle[key] {
		delete(f.throttle, key)
		hdr := http.Header{}
		if ra, ok := f.routes[key+"#retryafter"]; ok {
			for k, v := range ra.headers {
				hdr.Set(k, v)
			}
		}
		return &http.Response{StatusCode: http.StatusTooManyRequests, Header: hdr, Body: io.NopCloser(bytes.NewReader(nil))}, nil
	}

	r, ok := f.routes[key]
	if !ok {
		return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{},
			Body: io.NopCloser(bytes.NewReader([]byte("unrouted: " + key)))}, nil
	}
	return buildResp(r), nil
}

func buildResp(r fakeResp) *http.Response {
	hdr := http.Header{}
	for k, v := range r.headers {
		hdr.Set(k, v)
	}
	return &http.Response{StatusCode: r.status, Header: hdr, Body: io.NopCloser(bytes.NewReader(r.body))}
}

func (f *fakeDoer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// sentBodies returns a copy of every request body the fake observed, in order.
func (f *fakeDoer) sentBodies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.bodies...)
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
