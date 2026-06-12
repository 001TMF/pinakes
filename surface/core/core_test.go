package core_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
	"github.com/pinakes/pinakes/surface/provider"
)

// newHandler builds the shared handler over a network-free in-memory engine
// (provider.NewMock — a single "mock" L2/host-serve source backed by the
// deterministic MockConnector). Every test drives the real five-step core; nothing
// touches the network.
func newHandler(t *testing.T) *core.Handler {
	t.Helper()
	return core.New(provider.NewMock(t))
}

// TestCatalogList asserts the list form returns the mock source's metadata with no
// schema and no error (the control-plane happy path; zero engine calls).
func TestCatalogList(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Catalog(context.Background(), &idl.CatalogRequest{})
	if err != nil {
		t.Fatalf("Catalog returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Catalog set resp.Error: %+v", resp.Error)
	}
	if len(resp.Sources) != 1 || resp.Sources[0].SourceID != "mock" {
		t.Fatalf("Catalog sources = %+v, want one entry id=mock", resp.Sources)
	}
	if resp.Schema != nil {
		t.Fatalf("list-form Catalog must not set Schema, got %+v", resp.Schema)
	}
}

// TestCatalogSchema asserts the scoped form returns the source's filter schema
// (SemanticsSpec.Fields), so an agent can validate filters locally.
func TestCatalogSchema(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Catalog(context.Background(), &idl.CatalogRequest{SourceID: "mock"})
	if err != nil {
		t.Fatalf("Catalog returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Catalog set resp.Error: %+v", resp.Error)
	}
	if resp.Schema == nil || len(resp.Schema.Fields) == 0 {
		t.Fatalf("scoped Catalog must publish a non-empty schema, got %+v", resp.Schema)
	}
}

// TestCatalogUnknownSource asserts a missing source is the locally-raised
// UNKNOWN_SOURCE code (translate sets resp.Error; no engine call).
func TestCatalogUnknownSource(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Catalog(context.Background(), &idl.CatalogRequest{SourceID: "nope"})
	if err != nil {
		t.Fatalf("Catalog returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeUnknownSource {
		t.Fatalf("Catalog(nope) error = %+v, want code %s", resp.Error, idl.CodeUnknownSource)
	}
	if resp.Schema != nil {
		t.Fatalf("error response must leave Schema nil, got %+v", resp.Schema)
	}
}

// TestSearchHappy asserts a valid filter-driven search returns records + a manifest
// and no error — the full five steps end to end over the mock connector.
func TestSearchHappy(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Search(context.Background(), &idl.SearchRequest{
		SourceID: "mock",
		Filters: []idl.FilterInput{
			{Field: "name", Operator: "eq", Value: "alpha"},
			{Field: "kind", Operator: "eq", Value: "gene"},
		},
	})
	if err != nil {
		t.Fatalf("Search returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Search set resp.Error: %+v", resp.Error)
	}
	if resp.Records == nil || resp.Manifest == nil {
		t.Fatalf("Search happy path must populate Records and Manifest, got records=%v manifest=%v", resp.Records, resp.Manifest)
	}
	if got := len(resp.Records.Records); got != 2 {
		t.Fatalf("Search returned %d records, want 2 (the mock's fixed set)", got)
	}
}

// TestSearchUnknownField asserts a filter on an absent field is UNKNOWN_FIELD,
// raised locally before any engine call, with result fields left nil.
func TestSearchUnknownField(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Search(context.Background(), &idl.SearchRequest{
		SourceID: "mock",
		Filters:  []idl.FilterInput{{Field: "nonexistent", Operator: "eq", Value: "x"}},
	})
	if err != nil {
		t.Fatalf("Search returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeUnknownField {
		t.Fatalf("Search error = %+v, want code %s", resp.Error, idl.CodeUnknownField)
	}
	if resp.Records != nil || resp.Manifest != nil {
		t.Fatalf("error response must leave Records/Manifest nil, got records=%v manifest=%v", resp.Records, resp.Manifest)
	}
}

// TestSearchBadEnum asserts a value outside a closed Enum is BAD_ENUM (the mock's
// "kind" field is the closed {gene,protein} enum).
func TestSearchBadEnum(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Search(context.Background(), &idl.SearchRequest{
		SourceID: "mock",
		Filters:  []idl.FilterInput{{Field: "kind", Operator: "eq", Value: "mineral"}},
	})
	if err != nil {
		t.Fatalf("Search returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeBadEnum {
		t.Fatalf("Search error = %+v, want code %s", resp.Error, idl.CodeBadEnum)
	}
}

// TestSearchInvalidFilter asserts a disallowed operator is INVALID_FILTER ("kind"
// permits only "eq").
func TestSearchInvalidFilter(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Search(context.Background(), &idl.SearchRequest{
		SourceID: "mock",
		Filters:  []idl.FilterInput{{Field: "kind", Operator: "lte", Value: "gene"}},
	})
	if err != nil {
		t.Fatalf("Search returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeInvalidFilter {
		t.Fatalf("Search error = %+v, want code %s", resp.Error, idl.CodeInvalidFilter)
	}
}

// TestSearchUnknownSource asserts an unregistered source on a filter-bearing verb
// is UNKNOWN_SOURCE, caught locally.
func TestSearchUnknownSource(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Search(context.Background(), &idl.SearchRequest{SourceID: "nope"})
	if err != nil {
		t.Fatalf("Search returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeUnknownSource {
		t.Fatalf("Search error = %+v, want code %s", resp.Error, idl.CodeUnknownSource)
	}
}

// TestSearchNegativeLimit asserts a negative limit is refused locally as
// INVALID_FILTER (a caller mistake), before any engine call — shared core guard so
// all three surfaces inherit it.
func TestSearchNegativeLimit(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Search(context.Background(), &idl.SearchRequest{SourceID: "mock", Limit: -1})
	if err != nil {
		t.Fatalf("Search returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeInvalidFilter {
		t.Fatalf("Search(limit=-1) error = %+v, want code %s", resp.Error, idl.CodeInvalidFilter)
	}
}

// TestGetEmptyIDElement asserts a blank id element (distinct from an empty list) is
// refused locally as INVALID_FILTER, so a caller typo never becomes an opaque
// downstream miss.
func TestGetEmptyIDElement(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Get(context.Background(), &idl.GetRequest{SourceID: "mock", IDs: []string{"A1", "  "}})
	if err != nil {
		t.Fatalf("Get returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeInvalidFilter {
		t.Fatalf("Get(blank id) error = %+v, want code %s", resp.Error, idl.CodeInvalidFilter)
	}
}

// TestResolveEmptyIDElement asserts the same element-emptiness guard applies on the
// resolve verb (parity).
func TestResolveEmptyIDElement(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Resolve(context.Background(), &idl.ResolveRequest{
		SourceID: "mock", IDs: []string{""}, ResolveTo: "mock",
	})
	if err != nil {
		t.Fatalf("Resolve returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeInvalidFilter {
		t.Fatalf("Resolve(empty id) error = %+v, want code %s", resp.Error, idl.CodeInvalidFilter)
	}
}

// TestGetHappy asserts the id-driven get path returns records + a manifest.
func TestGetHappy(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Get(context.Background(), &idl.GetRequest{SourceID: "mock", IDs: []string{"A1"}})
	if err != nil {
		t.Fatalf("Get returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Get set resp.Error: %+v", resp.Error)
	}
	if resp.Records == nil || resp.Manifest == nil {
		t.Fatalf("Get happy path must populate Records and Manifest")
	}
}

// TestResolveHappy asserts the resolve path returns records + a manifest.
func TestResolveHappy(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Resolve(context.Background(), &idl.ResolveRequest{
		SourceID:  "mock",
		IDs:       []string{"A1"},
		ResolveTo: "hgnc",
	})
	if err != nil {
		t.Fatalf("Resolve returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Resolve set resp.Error: %+v", resp.Error)
	}
	if resp.Records == nil || resp.Manifest == nil {
		t.Fatalf("Resolve happy path must populate Records and Manifest")
	}
}

// TestEstimateHappy asserts the dry-run estimate path returns the mock connector's
// Plan estimates without retrieving (EstimatedRecords == 2, the mock's fixed set).
func TestEstimateHappy(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Estimate(context.Background(), &idl.EstimateRequest{
		SourceID: "mock",
		Filters:  []idl.FilterInput{{Field: "name", Operator: "eq", Value: "alpha"}},
	})
	if err != nil {
		t.Fatalf("Estimate returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Estimate set resp.Error: %+v", resp.Error)
	}
	if resp.SourceID != "mock" || resp.EstimatedRecords != 2 {
		t.Fatalf("Estimate = %+v, want source=mock records=2", resp)
	}
}

// TestEstimateBadEnum asserts estimate runs the SAME validate-vs-catalog step as
// search (a bad enum is caught before the engine, leaving estimates zero).
func TestEstimateBadEnum(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Estimate(context.Background(), &idl.EstimateRequest{
		SourceID: "mock",
		Filters:  []idl.FilterInput{{Field: "kind", Operator: "eq", Value: "mineral"}},
	})
	if err != nil {
		t.Fatalf("Estimate returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeBadEnum {
		t.Fatalf("Estimate error = %+v, want code %s", resp.Error, idl.CodeBadEnum)
	}
	if resp.EstimatedRecords != 0 {
		t.Fatalf("validation failure must leave estimates zero, got %d", resp.EstimatedRecords)
	}
}

// TestExportSynchronous asserts export is synchronous at Foundation time: it
// returns a manifest, an inline local Location, the echoed format, and NO JobID.
func TestExportSynchronous(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Export(context.Background(), &idl.ExportRequest{
		SourceID:     "mock",
		Filters:      []idl.FilterInput{{Field: "name", Operator: "eq", Value: "alpha"}},
		OutputFormat: "json",
	})
	if err != nil {
		t.Fatalf("Export returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Export set resp.Error: %+v", resp.Error)
	}
	if resp.Manifest == nil {
		t.Fatalf("Export must populate Manifest")
	}
	if resp.Location == "" {
		t.Fatalf("synchronous Export must set an inline Location")
	}
	if resp.JobID != "" {
		t.Fatalf("synchronous Export must leave JobID empty, got %q", resp.JobID)
	}
	if resp.OutputFormat != "json" {
		t.Fatalf("Export must echo OutputFormat, got %q", resp.OutputFormat)
	}
}

// TestJobsStub asserts jobs is a fixed, valid not-implemented stub: it echoes the
// JobID, reports State "not_implemented", and sets no error.
func TestJobsStub(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Jobs(context.Background(), &idl.JobsRequest{JobID: "job-123"})
	if err != nil {
		t.Fatalf("Jobs returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Jobs stub must set no error, got %+v", resp.Error)
	}
	if resp.JobID != "job-123" || resp.State != "not_implemented" {
		t.Fatalf("Jobs = %+v, want jobID=job-123 state=not_implemented", resp)
	}
}

// TestVerifyRoundTrip asserts a manifest produced by Search verifies: it Resolves to
// get a real reproducible manifest, marshals it, and feeds it back to Verify.
func TestVerifyRoundTrip(t *testing.T) {
	h := newHandler(t)
	search, err := h.Search(context.Background(), &idl.SearchRequest{SourceID: "mock"})
	if err != nil {
		t.Fatalf("Search returned a transport error: %v", err)
	}
	if search.Error != nil || search.Manifest == nil {
		t.Fatalf("Search must produce a manifest, got error=%+v manifest=%v", search.Error, search.Manifest)
	}
	raw, err := json.Marshal(search.Manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	resp, err := h.Verify(context.Background(), &idl.VerifyRequest{Manifest: raw})
	if err != nil {
		t.Fatalf("Verify returned a transport error: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("Verify of an authentic manifest set resp.Error: %+v", resp.Error)
	}
	if !resp.Verified {
		t.Fatalf("Verify of an authentic manifest must be Verified=true")
	}
}

// TestVerifyBadJSON asserts an unparseable manifest is local INVALID_FILTER-class
// validation (the unmarshal failure never reaches the engine).
func TestVerifyBadJSON(t *testing.T) {
	h := newHandler(t)
	resp, err := h.Verify(context.Background(), &idl.VerifyRequest{Manifest: []byte("{not json")})
	if err != nil {
		t.Fatalf("Verify returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeInvalidFilter {
		t.Fatalf("Verify error = %+v, want code %s", resp.Error, idl.CodeInvalidFilter)
	}
	if resp.Verified {
		t.Fatalf("a decode failure must leave Verified=false")
	}
}

// TestVerifyTranslatesRefusal asserts an engine refusal is TRANSLATED onto
// resp.Error with the right Code: a valid but non-reproducible manifest (no
// Reproducible flag) yields resolver.ErrNotReproducible -> CodeNotReproducible.
func TestVerifyTranslatesRefusal(t *testing.T) {
	h := newHandler(t)
	// A syntactically valid manifest that never claimed reproducibility.
	raw, err := json.Marshal(map[string]any{"reproducible": false})
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	resp, err := h.Verify(context.Background(), &idl.VerifyRequest{Manifest: raw})
	if err != nil {
		t.Fatalf("Verify returned a transport error: %v", err)
	}
	if resp.Error == nil || resp.Error.Code != idl.CodeNotReproducible {
		t.Fatalf("Verify error = %+v, want code %s", resp.Error, idl.CodeNotReproducible)
	}
}

// TestStatusFor asserts the REST status table maps each error band correctly and is
// total (an unmapped/zero code falls back to 500).
func TestStatusFor(t *testing.T) {
	cases := []struct {
		code idl.Code
		want int
	}{
		{idl.CodeBadEnum, http.StatusBadRequest},
		{idl.CodeUnknownField, http.StatusBadRequest},
		{idl.CodeInvalidFilter, http.StatusBadRequest},
		{idl.CodeUnsatisfiableQuery, http.StatusUnprocessableEntity},
		{idl.CodeUnknownSource, http.StatusNotFound},
		{idl.CodeSnapshotNotFound, http.StatusNotFound},
		{idl.CodeNotReproducible, http.StatusUnprocessableEntity},
		{idl.CodeHashMismatch, http.StatusUnprocessableEntity},
		{idl.CodeSpecDrift, http.StatusUnprocessableEntity},
		{idl.CodeInternal, http.StatusInternalServerError},
		{idl.Code("UNMAPPED"), http.StatusInternalServerError},
	}
	for _, c := range cases {
		if got := core.StatusFor(c.code); got != c.want {
			t.Errorf("StatusFor(%s) = %d, want %d", c.code, got, c.want)
		}
	}
}
