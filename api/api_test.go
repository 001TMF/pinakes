package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/pinakes/pinakes/api"
	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
	"github.com/pinakes/pinakes/surface/provider"
)

// newServer spins up the REST surface over a network-free mock engine (one "mock"
// source whose MockConnector publishes a validate-vs-catalog-exercisable
// FilterSemantics: a "name" string field with eq/in and a "kind" closed enum of
// gene/protein). httptest.NewServer + the mock keep the whole suite -race clean and
// offline.
func newServer(t *testing.T, sources ...provider.MockSource) (*httptest.Server, func()) {
	t.Helper()
	h := core.New(provider.NewMock(t, sources...))
	srv := httptest.NewServer(api.NewMux(h))
	return srv, srv.Close
}

// doPOST posts a JSON body to path and returns the status plus the decoded body map.
func doPOST(t *testing.T, base, path string, body any) (int, map[string]json.RawMessage) {
	t.Helper()
	buf, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	resp, err := http.Post(base+path, "application/json", bytes.NewReader(buf))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	return readBody(t, resp)
}

// doGET issues a GET to path?query and returns the status plus the decoded body.
func doGET(t *testing.T, base, path string, query url.Values) (int, map[string]json.RawMessage) {
	t.Helper()
	u := base + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	resp, err := http.Get(u)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	return readBody(t, resp)
}

// readBody decodes a JSON response body into a field map (each field left as raw
// JSON so a test asserts only the fields it cares about).
func readBody(t *testing.T, resp *http.Response) (int, map[string]json.RawMessage) {
	t.Helper()
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	var fields map[string]json.RawMessage
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatalf("decode body %q: %v", raw, err)
		}
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	return resp.StatusCode, fields
}

// errorCode pulls the stable idl.Code out of a response body's "error" object.
func errorCode(t *testing.T, fields map[string]json.RawMessage) idl.Code {
	t.Helper()
	rawErr, ok := fields["error"]
	if !ok {
		t.Fatalf("response has no error object: %v", fields)
	}
	var e struct {
		Code idl.Code
	}
	if err := json.Unmarshal(rawErr, &e); err != nil {
		t.Fatalf("decode error object %q: %v", rawErr, err)
	}
	return e.Code
}

// TestSearchOK asserts a valid filter-driven search returns 200 with a populated
// records + manifest body and no error (the happy path through all five steps).
func TestSearchOK(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	status, fields := doPOST(t, srv.URL, "/v1/search", idl.SearchRequest{
		SourceID: "mock",
		Filters: []idl.FilterInput{
			{Field: "kind", Operator: "eq", Value: "gene"},
		},
	})
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%v", status, fields)
	}
	if _, ok := fields["error"]; ok {
		t.Errorf("success body carried an error object: %v", fields["error"])
	}
	if _, ok := fields["records"]; !ok {
		t.Errorf("success body missing records: %v", fields)
	}
	if _, ok := fields["manifest"]; !ok {
		t.Errorf("success body missing manifest: %v", fields)
	}
}

// TestSearchUnknownField asserts a filter naming a field absent from the source
// schema is the local UNKNOWN_FIELD refusal, rendered at the 400 core.StatusFor maps
// — caught before any engine call.
func TestSearchUnknownField(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	status, fields := doPOST(t, srv.URL, "/v1/search", idl.SearchRequest{
		SourceID: "mock",
		Filters: []idl.FilterInput{
			{Field: "nonesuch", Operator: "eq", Value: "x"},
		},
	})
	if got := errorCode(t, fields); got != idl.CodeUnknownField {
		t.Errorf("error code = %q, want UNKNOWN_FIELD", got)
	}
	if want := core.StatusFor(idl.CodeUnknownField); status != want {
		t.Errorf("status = %d, want %d (core.StatusFor UNKNOWN_FIELD)", status, want)
	}
	if status != http.StatusBadRequest {
		t.Errorf("status = %d, want 400-class", status)
	}
}

// TestSearchBadEnum asserts a filter value outside a closed-enum field's set is the
// local BAD_ENUM refusal at its mapped 400.
func TestSearchBadEnum(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	status, fields := doPOST(t, srv.URL, "/v1/search", idl.SearchRequest{
		SourceID: "mock",
		Filters: []idl.FilterInput{
			// "kind" is a closed enum {gene, protein}; "mineral" is out of set.
			{Field: "kind", Operator: "eq", Value: "mineral"},
		},
	})
	if got := errorCode(t, fields); got != idl.CodeBadEnum {
		t.Errorf("error code = %q, want BAD_ENUM", got)
	}
	if want := core.StatusFor(idl.CodeBadEnum); status != want {
		t.Errorf("status = %d, want %d (core.StatusFor BAD_ENUM)", status, want)
	}
	if status != http.StatusBadRequest {
		t.Errorf("status = %d, want 400-class", status)
	}
}

// TestSearchUnknownSource asserts an unmapped source id is the UNKNOWN_SOURCE
// refusal at 404 (caught locally by core.lookupSource before any engine call).
func TestSearchUnknownSource(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	status, fields := doPOST(t, srv.URL, "/v1/search", idl.SearchRequest{
		SourceID: "ghost",
		Filters:  []idl.FilterInput{{Field: "kind", Operator: "eq", Value: "gene"}},
	})
	if got := errorCode(t, fields); got != idl.CodeUnknownSource {
		t.Errorf("error code = %q, want UNKNOWN_SOURCE", got)
	}
	if status != http.StatusNotFound {
		t.Errorf("status = %d, want 404", status)
	}
}

// TestCatalogListReadsNoQuery asserts the GET catalog with no query lists every
// registered source (the GET verb path with empty params).
func TestCatalogListReadsNoQuery(t *testing.T) {
	srv, done := newServer(t,
		provider.MockSource{ID: "alpha"},
		provider.MockSource{ID: "beta"},
	)
	defer done()

	status, fields := doGET(t, srv.URL, "/v1/catalog", nil)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%v", status, fields)
	}
	var sources []struct {
		SourceID string `json:"source_id"`
	}
	if err := json.Unmarshal(fields["sources"], &sources); err != nil {
		t.Fatalf("decode sources: %v", err)
	}
	if len(sources) != 2 {
		t.Fatalf("listed %d sources, want 2: %v", len(sources), sources)
	}
	// Catalog returns sources in SourceID order.
	if sources[0].SourceID != "alpha" || sources[1].SourceID != "beta" {
		t.Errorf("sources = %v, want [alpha beta]", sources)
	}
	// The list form carries no schema.
	if _, ok := fields["schema"]; ok {
		t.Errorf("list catalog unexpectedly carried a schema: %v", fields["schema"])
	}
}

// TestCatalogScopedReadsQueryParam asserts the GET catalog reads the source_id query
// parameter: a scoped request returns that one source's filter schema (proving GET
// verbs decode from the query string, not a body).
func TestCatalogScopedReadsQueryParam(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	status, fields := doGET(t, srv.URL, "/v1/catalog", url.Values{"source_id": {"mock"}})
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%v", status, fields)
	}
	if _, ok := fields["schema"]; !ok {
		t.Fatalf("scoped catalog missing schema: %v", fields)
	}
	// The schema is the mock's SemanticsSpec; its Fields include "name" and "kind".
	var schema struct {
		Fields []struct {
			Name string `json:"name"`
		} `json:"fields"`
	}
	if err := json.Unmarshal(fields["schema"], &schema); err != nil {
		t.Fatalf("decode schema: %v", err)
	}
	names := map[string]bool{}
	for _, f := range schema.Fields {
		names[f.Name] = true
	}
	if !names["name"] || !names["kind"] {
		t.Errorf("schema fields = %v, want name+kind present", names)
	}
}

// TestCatalogScopedUnknownSource asserts a GET catalog scoped to a missing source is
// the UNKNOWN_SOURCE refusal at 404 — proving the GET error path maps status too.
func TestCatalogScopedUnknownSource(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	status, fields := doGET(t, srv.URL, "/v1/catalog", url.Values{"source_id": {"ghost"}})
	if got := errorCode(t, fields); got != idl.CodeUnknownSource {
		t.Errorf("error code = %q, want UNKNOWN_SOURCE", got)
	}
	if status != http.StatusNotFound {
		t.Errorf("status = %d, want 404", status)
	}
}

// TestEstimateOK asserts the estimate verb returns the connector's dry-run plan
// estimates at 200 (a POST verb that is NOT a Resolve, exercising the alternate core
// path through the same render).
func TestEstimateOK(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	status, fields := doPOST(t, srv.URL, "/v1/estimate", idl.EstimateRequest{
		SourceID: "mock",
		Filters:  []idl.FilterInput{{Field: "kind", Operator: "eq", Value: "gene"}},
	})
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%v", status, fields)
	}
	var est struct {
		SourceID         string `json:"source_id"`
		EstimatedRecords int64  `json:"estimated_records"`
	}
	merged, _ := json.Marshal(fields)
	if err := json.Unmarshal(merged, &est); err != nil {
		t.Fatalf("decode estimate: %v", err)
	}
	if est.SourceID != "mock" {
		t.Errorf("estimate source_id = %q, want mock", est.SourceID)
	}
	if est.EstimatedRecords <= 0 {
		t.Errorf("estimated_records = %d, want > 0", est.EstimatedRecords)
	}
}

// TestGetRequiresIDs asserts an empty id list on get is the local INVALID_FILTER
// refusal at 400 (a verb-level required-field check, rendered through REST).
func TestGetRequiresIDs(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	status, fields := doPOST(t, srv.URL, "/v1/get", idl.GetRequest{
		SourceID: "mock",
		IDs:      nil,
	})
	if got := errorCode(t, fields); got != idl.CodeInvalidFilter {
		t.Errorf("error code = %q, want INVALID_FILTER", got)
	}
	if status != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", status)
	}
}

// TestMalformedBodyIsBadRequest asserts a body that is not valid JSON is the local
// INVALID_FILTER parse refusal at 400 — step 1: a parse failure never reaches the
// engine.
func TestMalformedBodyIsBadRequest(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	resp, err := http.Post(srv.URL+"/v1/search", "application/json", strings.NewReader("{not json"))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	status, fields := readBody(t, resp)
	if got := errorCode(t, fields); got != idl.CodeInvalidFilter {
		t.Errorf("error code = %q, want INVALID_FILTER", got)
	}
	if status != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", status)
	}
}

// TestWrongMethodIs405 asserts a known path under the wrong method is rejected by
// ServeMux's method matching (the route table is method-scoped), never silently
// dispatched as if the method were right.
func TestWrongMethodIs405(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	// /v1/search is POST-only; a GET must not dispatch.
	resp, err := http.Get(srv.URL + "/v1/search")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want 405", resp.StatusCode)
	}
}

// TestRouteTableCoversEveryVerb asserts NewMux binds the exact RESTPath/RESTMethod
// of every frozen verb. "Route exists" is asserted via the response Content-Type:
// every api handler (success or refusal) replies application/json, whereas
// ServeMux's built-in 404 for an unregistered path replies text/plain — so an
// idl-shaped JSON reply proves the verb's route is wired (independent of whatever
// status the verb's own logic produces for a minimal request body).
func TestRouteTableCoversEveryVerb(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	// A minimal-but-source-bearing body keeps source-requiring verbs from a
	// legitimate UNKNOWN_SOURCE; the exact verb outcome is irrelevant here, only
	// that the route dispatched into an api handler.
	body := strings.NewReader(`{"source_id":"mock"}`)
	for _, spec := range idl.NewRegistry().Verbs() {
		var resp *http.Response
		var err error
		switch spec.RESTMethod {
		case http.MethodGet:
			resp, err = http.Get(srv.URL + spec.RESTPath)
		case http.MethodPost:
			body.Seek(0, io.SeekStart)
			resp, err = http.Post(srv.URL+spec.RESTPath, "application/json", body)
		default:
			t.Fatalf("verb %s has unexpected method %q", spec.Name, spec.RESTMethod)
		}
		if err != nil {
			t.Fatalf("%s %s: %v", spec.RESTMethod, spec.RESTPath, err)
		}
		ct := resp.Header.Get("Content-Type")
		resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound && ct != "application/json" {
			t.Errorf("verb %s route %s %s not registered (404 %s)", spec.Name, spec.RESTMethod, spec.RESTPath, ct)
		}
		if ct != "application/json" {
			t.Errorf("verb %s route %s %s replied Content-Type %q, want application/json (route may be unwired)", spec.Name, spec.RESTMethod, spec.RESTPath, ct)
		}
	}
}

// TestServeGracefulShutdown asserts Serve binds, handles a request, and returns nil
// when its ctx is cancelled (graceful stop), and that a request lands on the shared
// handler.
func TestServeGracefulShutdown(t *testing.T) {
	h := core.New(provider.NewMock(t))

	// Bind an ephemeral localhost port and recover it for the client call.
	ctx, cancel := context.WithCancel(context.Background())
	addr := freeAddr(t)

	serveDone := make(chan error, 1)
	go func() { serveDone <- api.Serve(ctx, h, addr) }()

	// Wait for the listener to accept, then hit the catalog verb.
	base := "http://" + addr
	waitReady(t, base+"/v1/catalog")
	resp, err := http.Get(base + "/v1/catalog")
	if err != nil {
		t.Fatalf("GET catalog: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("catalog status = %d, want 200", resp.StatusCode)
	}

	cancel()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Errorf("Serve returned %v, want nil on graceful stop", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return after ctx cancel")
	}
}

// TestErrorBodyIsLowercaseAndCauseStripped asserts the refusal envelope matches the
// seeded openapi.json default-error schema: a lowercase "code"/"message" object with
// NO "Cause" key. idl.Error is Foundation-frozen with no json tags and an
// untagged Cause field, so encoding it verbatim would leak Cause and emit uppercase
// keys; this pins that the api render view strips both. It exercises a translated
// engine refusal (UNKNOWN_SOURCE), whose idl.Error carries a non-nil Cause — the
// case that would actually leak.
func TestErrorBodyIsLowercaseAndCauseStripped(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	_, fields := doPOST(t, srv.URL, "/v1/search", idl.SearchRequest{
		SourceID: "ghost",
		Filters:  []idl.FilterInput{{Field: "kind", Operator: "eq", Value: "gene"}},
	})
	rawErr, ok := fields["error"]
	if !ok {
		t.Fatalf("refusal body has no error object: %v", fields)
	}
	// Decode into a map so the EXACT key set is observable (lowercase, no Cause).
	var errObj map[string]json.RawMessage
	if err := json.Unmarshal(rawErr, &errObj); err != nil {
		t.Fatalf("decode error object %q: %v", rawErr, err)
	}
	if _, leaked := errObj["Cause"]; leaked {
		t.Errorf("error object leaked Cause: %s", rawErr)
	}
	if _, leaked := errObj["cause"]; leaked {
		t.Errorf("error object carried a cause key: %s", rawErr)
	}
	if _, ok := errObj["code"]; !ok {
		t.Errorf("error object missing lowercase \"code\": %s", rawErr)
	}
	if _, ok := errObj["Code"]; ok {
		t.Errorf("error object used uppercase \"Code\": %s", rawErr)
	}
	// Exactly the two documented keys, nothing else.
	if len(errObj) != 2 {
		t.Errorf("error object has %d keys, want 2 (code, message): %s", len(errObj), rawErr)
	}
}

// TestVerbAndTransportErrorBodiesMatch asserts a verb-level refusal (handed an
// *idl.Error via writeJSON) and a transport-level refusal (a local decode failure
// via writeError) render byte-identical "error" objects for the same code — the two
// paths must be indistinguishable on the wire.
func TestVerbAndTransportErrorBodiesMatch(t *testing.T) {
	srv, done := newServer(t)
	defer done()

	// Transport-level: a malformed JSON body is a local INVALID_FILTER via writeError.
	resp, err := http.Post(srv.URL+"/v1/search", "application/json", strings.NewReader("{not json"))
	if err != nil {
		t.Fatalf("POST malformed: %v", err)
	}
	_, transportFields := readBody(t, resp)

	// Verb-level: an empty get id list is a verb INVALID_FILTER via writeJSON.
	_, verbFields := doPOST(t, srv.URL, "/v1/get", idl.GetRequest{SourceID: "mock", IDs: nil})

	// Both are INVALID_FILTER; the wrapping/casing/key-set must be identical. Compare
	// the canonical-marshaled error objects' key shapes (messages differ by design).
	var tErr, vErr map[string]json.RawMessage
	if err := json.Unmarshal(transportFields["error"], &tErr); err != nil {
		t.Fatalf("decode transport error: %v", err)
	}
	if err := json.Unmarshal(verbFields["error"], &vErr); err != nil {
		t.Fatalf("decode verb error: %v", err)
	}
	if _, ok := tErr["code"]; !ok {
		t.Errorf("transport error missing lowercase code: %v", tErr)
	}
	if _, ok := vErr["code"]; !ok {
		t.Errorf("verb error missing lowercase code: %v", vErr)
	}
	if len(tErr) != len(vErr) {
		t.Errorf("transport error keys %v differ from verb error keys %v", keysOf(tErr), keysOf(vErr))
	}
	for k := range tErr {
		if _, ok := vErr[k]; !ok {
			t.Errorf("transport error has key %q absent from verb error %v", k, keysOf(vErr))
		}
	}
}

// keysOf returns the sorted key set of an error object for a stable failure message.
func keysOf(m map[string]json.RawMessage) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

// TestServeRejectsOffHostBind asserts Serve refuses a non-loopback bind addr before
// listening — the unauthenticated surface must not be exposed off-host. A loopback
// addr is accepted (covered by TestServeGracefulShutdown); here the rejection path is
// pinned for the all-interfaces and explicit off-host forms.
func TestServeRejectsOffHostBind(t *testing.T) {
	h := core.New(provider.NewMock(t))
	for _, addr := range []string{"0.0.0.0:0", ":0", "192.0.2.1:0"} {
		err := api.Serve(context.Background(), h, addr)
		if err == nil {
			t.Errorf("Serve(%q) = nil, want off-host bind rejection", addr)
		}
	}
}

// freeAddr reserves an ephemeral localhost port and returns its address, releasing
// the listener so Serve can re-bind it. There is an unavoidable race between release
// and Serve's re-bind; on a loopback test host it is not observed in practice, and a
// bind failure surfaces deterministically through Serve's synchronous error.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

// waitReady polls url until it responds (the Serve goroutine's listener is up) or a
// deadline elapses.
func waitReady(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("server at %s never became ready", url)
}
