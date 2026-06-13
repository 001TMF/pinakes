package reactome

import (
	"bytes"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/contract"
)

// fakeDoer is a hermetic httpDoer: it serves recorded responses keyed by HTTP
// method+URL and can synthesize 404/429/500 responses. It performs ZERO network
// I/O (FIXTURE data only). It records every request so a test can prove Plan never
// calls upstream and that the throttle path replays correctly.
type fakeDoer struct {
	mu       sync.Mutex
	routes   map[string]fakeResp   // key: METHOD + " " + URL -> single response
	seqs     map[string][]fakeResp // key -> ordered responses, one consumed per call
	requests []string
}

type fakeResp struct {
	status  int
	body    []byte
	headers map[string]string
}

func newFakeDoer() *fakeDoer {
	return &fakeDoer{
		routes: make(map[string]fakeResp),
		seqs:   make(map[string][]fakeResp),
	}
}

func routeKey(method, url string) string { return method + " " + url }

func (f *fakeDoer) set(method, url string, status int, body []byte, headers map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[routeKey(method, url)] = fakeResp{status: status, body: body, headers: headers}
}

// setSequence registers ordered responses for a route, one consumed per call.
// After exhaustion the last response repeats so an over-walk degrades gracefully.
func (f *fakeDoer) setSequence(method, url string, responses ...fakeResp) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seqs[routeKey(method, url)] = responses
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := routeKey(req.Method, req.URL.String())
	f.requests = append(f.requests, key)

	var resp fakeResp
	if seq, ok := f.seqs[key]; ok && len(seq) > 0 {
		if len(seq) == 1 {
			resp = seq[0]
		} else {
			resp = seq[0]
			f.seqs[key] = seq[1:]
		}
	} else if r, ok := f.routes[key]; ok {
		resp = r
	} else {
		resp = fakeResp{status: http.StatusNotFound}
	}

	h := make(http.Header)
	for k, v := range resp.headers {
		h.Set(k, v)
	}
	var body io.ReadCloser = io.NopCloser(bytes.NewReader(resp.body))
	return &http.Response{
		StatusCode: resp.status,
		Header:     h,
		Body:       body,
	}, nil
}

func (f *fakeDoer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

// --- shared test helpers ----------------------------------------------------

const testBase = "https://reactome.org/ContentService"

func mustRead(t *testing.T, name string) []byte {
	t.Helper()
	b, err := readFixture(name)
	if err != nil {
		t.Fatalf("read fixture %q: %v", name, err)
	}
	return b
}

// readFixture loads a testdata file (no *testing.T so it is usable from TestMain).
func readFixture(name string) ([]byte, error) {
	return os.ReadFile(filepath.Join("testdata", name))
}

func topURL(species string) string { return testBase + "/data/pathways/top/" + species }
func queryURL(id string) string    { return testBase + "/data/query/" + id }
func versionURL() string           { return testBase + "/data/database/version" }

// newTestConnector builds a Connector over the fake with reconcile on.
func newTestConnector(t *testing.T, f *fakeDoer) *Connector {
	t.Helper()
	c, err := New(testSpec(true), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// testSpec returns a minimal valid Spec for the connector under test; reconcile
// toggles count reconciliation so the no-authoritative-total downgrade is testable.
func testSpec(reconcile bool) connectors.Spec {
	return connectors.Spec{
		ID:        sourceID,
		Endpoints: map[string]string{"rest": testBase},
		Pagination: connectors.PaginationSpec{
			Style:          "offset",
			ReconcileCount: reconcile,
		},
	}
}

// noopGovernor is an unlimited Governor (the rate budget is exercised elsewhere;
// here we only need AcquireWithOutcome to succeed).
func noopGovernor() *contract.Governor {
	return contract.NewGovernor("test-tenant", func(string, int) error { return nil })
}
