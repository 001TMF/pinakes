package provider

import (
	"bytes"
	"encoding/json"

	"github.com/pinakes/pinakes/engine/contract"
)

// MockConnector is an EXPORTED, deterministic contract.Connector for surface and
// parity tests. The engine's own mockConnector is unexported (it lives in
// engine/resolver/mock_test.go), so every surface test suite that needs a
// network-free connector with a real, validate-vs-catalog-exercisable
// FilterSemantics had no shared fixture — this fills that gap.
//
// It returns a fixed, complete RecordSet (so a Resolve over it materializes a
// reproducible snapshot), normalizes each raw payload with json.Number so the
// integer/float distinction survives into the canonical digest, and publishes a
// FilterSemantics with one field carrying Operators and one field carrying a
// closed Enum, so a surface's validate-vs-catalog step can be exercised for the
// UNKNOWN_FIELD / INVALID_FILTER / BAD_ENUM paths.
type MockConnector struct {
	// sourceID is the id the connector stamps on every RecordSet/Plan. It MUST
	// equal the registry key and resolver source-map key it is registered under.
	sourceID string
}

// compile-time proof MockConnector satisfies the frozen contract.
var _ contract.Connector = (*MockConnector)(nil)

// NewMockConnector returns a deterministic MockConnector stamping the given
// sourceID. The id must equal the source-map key the connector is registered
// under (the resolver refuses a RecordSet whose SourceID disagrees).
func NewMockConnector(sourceID string) *MockConnector {
	return &MockConnector{sourceID: sourceID}
}

// mockSemVersion / mockSemHash are the pinned, deterministic filter-semantics
// version and hash MockConnector publishes (a real connector computes the hash
// over its encoded semantics; the mock pins a stable value so the manifest is
// byte-reproducible across runs).
const (
	mockSemVersion = "1.0.0"
	mockSemHash    = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	mockSchema     = "mock/1.0.0"
)

// mockRecord is one fixed source-native record the mock emits. Declaration order
// is deliberately non-sorted (A2 before A1) so canonicalization's record-set
// ordering rule is actually exercised.
type mockRecord struct {
	acc string
	raw map[string]any
}

func (c *MockConnector) records() []mockRecord {
	return []mockRecord{
		{acc: "A2", raw: map[string]any{"name": "beta", "kind": "protein", "n": 2, "ratio": 0.5}},
		{acc: "A1", raw: map[string]any{"name": "alpha", "kind": "gene", "n": 1, "ratio": 0.25}},
	}
}

// Plan returns a single-shot plan echoing the query, with deterministic estimates
// so the `estimate` verb has something to surface.
func (c *MockConnector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	return contract.Plan{
		SourceID:             c.sourceID,
		Query:                q,
		Pagination:           contract.PaginationPolicy{Style: contract.PaginateNone, ReconcileCount: true},
		EstimatedRecords:     int64(len(c.records())),
		EstimatedBytes:       64,
		EstimatedSourceCalls: 1,
	}, nil
}

// Retrieve returns the fixed RecordSet as a reconciled, complete result. It honors
// the Governor seam (Acquire) the way a real connector must, so a non-nil-hook
// governor's permit path is exercised.
func (c *MockConnector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	if err := gov.Acquire(c.sourceID, 1); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}
	recs := c.records()
	raws := make([]contract.RawRecord, 0, len(recs))
	for _, m := range recs {
		raw, err := json.Marshal(m.raw)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		raws = append(raws, contract.RawRecord{SourceAccession: m.acc, Raw: raw})
	}
	n := int64(len(raws))
	rs := contract.RecordSet{
		SourceID:            c.sourceID,
		SourceVersion:       c.sourceID + "@1",
		Records:             raws,
		RetrievalStartCount: n,
		RetrievalEndCount:   n,
	}
	return rs, contract.NewComplete(n, n), nil
}

// Normalize decodes each raw payload into canonical fields using json.Number so
// the integer/float distinction survives into the canonical digest, and stamps a
// deterministic LogicalID.
func (c *MockConnector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		var fields map[string]any
		if err := dec.Decode(&fields); err != nil {
			return contract.NormalizedRecords{}, err
		}
		out = append(out, contract.NormalizedRecord{
			LogicalID:       c.sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
		})
	}
	return contract.NormalizedRecords{
		SourceID:      rs.SourceID,
		Records:       out,
		SchemaVersion: mockSchema,
	}, nil
}

// FilterSemantics publishes a real, exercisable filter schema: "name" is a free
// string with comparison operators, and "kind" is a closed enum (so a BAD_ENUM
// error is raisable locally) — exactly the shape a surface's validate-vs-catalog
// step needs to test the UNKNOWN_FIELD / INVALID_FILTER / BAD_ENUM paths.
func (c *MockConnector) FilterSemantics() contract.SemanticsSpec {
	return contract.SemanticsSpec{
		Version: mockSemVersion,
		Hash:    mockSemHash,
		Fields: []contract.SemanticField{
			{
				Name:      "name",
				Type:      "string",
				Operators: []string{"eq", "in"},
			},
			{
				Name:      "kind",
				Type:      "string",
				Operators: []string{"eq"},
				Enum:      []string{"gene", "protein"},
			},
		},
		BenchmarkVerified: true,
	}
}
