package resolver

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"sort"
	"sync"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/snapshot"
)

// mockRec is one source-native record the mock connector emits: a stable
// accession plus a JSON-object payload.
type mockRec struct {
	acc string
	raw map[string]any
}

// mockConnector is a deterministic contract.Connector for resolver tests. Its
// Retrieve returns a fixed RecordSet (Complete or BestEffort, controlled by
// complete), and Normalize decodes each raw payload into canonical fields using
// json.Number so the integer/float distinction survives into canon.
type mockConnector struct {
	sourceID      string
	semVersion    string
	semHash       string
	complete      bool
	schemaVersion string
	sourceVersion string
	recs          []mockRec
	// transforms, if non-nil, is stamped into the normalized set-level provenance.
	// An empty (non-nil) slice exercises the nil-vs-empty JSON round-trip path.
	transforms []contract.Transform

	// --- poison hooks (all zero/nil by default; a test sets one to exercise a
	// failure path) ---

	// planErr, if non-nil, is returned from Plan.
	planErr error
	// retrieveErr, if non-nil, is returned from Retrieve.
	retrieveErr error
	// normalizeFilter, if true, drops the first record in Normalize so the
	// normalized count is one fewer than the raw count (violating the
	// record-count-preserving invariant checkedNormalize enforces).
	normalizeFilter bool
	// injectNonFinite, if true, makes Normalize stamp a NaN into a field so
	// canon.Hash rejects it with ErrNonFiniteFloat.
	injectNonFinite bool
	// wrongSourceID, if non-empty, is stamped on the RecordSet instead of sourceID
	// (a connector that lies about its source — the resolver must refuse it).
	wrongSourceID string
	// forceCompleteness, if non-nil, is returned from Retrieve verbatim instead of
	// the NewComplete/NewBestEffort default. Used to inject a hand-built, invalid
	// Complete (count != authoritative) that bypasses NewComplete's panic guard.
	forceCompleteness *contract.Completeness

	// retrieveCalls counts Retrieve invocations so a test can prove a pinned read
	// did NOT hit upstream.
	mu            sync.Mutex
	retrieveCalls int
}

func (c *mockConnector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	if c.planErr != nil {
		return contract.Plan{}, c.planErr
	}
	return contract.Plan{
		SourceID:   c.sourceID,
		Query:      q,
		Pagination: contract.PaginationPolicy{Style: contract.PaginateNone, ReconcileCount: c.complete},
	}, nil
}

func (c *mockConnector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	c.mu.Lock()
	c.retrieveCalls++
	c.mu.Unlock()

	if c.retrieveErr != nil {
		return contract.RecordSet{}, contract.Completeness{}, c.retrieveErr
	}

	// Exercise the Governor seam the way a real connector must.
	if err := gov.Acquire(c.sourceID, 1); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	recs := make([]contract.RawRecord, 0, len(c.recs))
	for _, m := range c.recs {
		raw, err := json.Marshal(m.raw)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		recs = append(recs, contract.RawRecord{SourceAccession: m.acc, Raw: raw})
	}
	n := int64(len(recs))
	stampedID := c.sourceID
	if c.wrongSourceID != "" {
		stampedID = c.wrongSourceID
	}
	rs := contract.RecordSet{
		SourceID:            stampedID,
		SourceVersion:       c.sourceVersion,
		Records:             recs,
		RetrievalStartCount: n,
		RetrievalEndCount:   n,
	}
	if c.forceCompleteness != nil {
		return rs, *c.forceCompleteness, nil
	}
	if c.complete {
		return rs, contract.NewComplete(n, n), nil
	}
	return rs, contract.NewBestEffort(n, "mock: source exposes no authoritative total"), nil
}

func (c *mockConnector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for i, rr := range rs.Records {
		// normalizeFilter drops the first record so the normalized count differs
		// from the raw count (a record-count-preserving-invariant violation).
		if c.normalizeFilter && i == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		var fields map[string]any
		if err := dec.Decode(&fields); err != nil {
			return contract.NormalizedRecords{}, err
		}
		// injectNonFinite stamps a NaN into a field so canon.Hash rejects it with
		// ErrNonFiniteFloat at the materialize/hash step.
		if c.injectNonFinite {
			fields["nonfinite"] = math.NaN()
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
		SchemaVersion: c.schemaVersion,
		Provenance:    contract.NormalizationProvenance{Transforms: c.transforms},
	}, nil
}

func (c *mockConnector) FilterSemantics() contract.SemanticsSpec {
	return contract.SemanticsSpec{Version: c.semVersion, Hash: c.semHash, BenchmarkVerified: true}
}

func (c *mockConnector) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.retrieveCalls
}

// --- registry-entry builder ---

func newMockConnector(id string, complete bool) *mockConnector {
	return &mockConnector{
		sourceID:      id,
		semVersion:    "1.0.0",
		semHash:       "sha256:1111111111111111111111111111111111111111111111111111111111111111",
		complete:      complete,
		schemaVersion: "genomics/1.0.0",
		sourceVersion: id + "@1",
		recs: []mockRec{
			{acc: "A2", raw: map[string]any{"name": "beta", "n": 2, "ratio": 0.5}},
			{acc: "A1", raw: map[string]any{"name": "alpha", "n": 1, "ratio": 0.25}},
		},
	}
}

// mockSource builds a Source registry entry around a mock connector with a
// permissive (host-serve, snapshot-permitted) license by default.
func mockSource(id string, maturity contract.MaturityLevel, complete bool) Source {
	return Source{
		ID:        id,
		Connector: newMockConnector(id, complete),
		Maturity:  maturity,
		License: contract.License{
			SPDX:         "CC0-1.0",
			Posture:      contract.HostServe,
			Redistribute: true,
			Snapshot:     true,
		},
		ConnectorSpecVersion: "mock/1.0.0",
	}
}

// --- poisonable in-memory backend (for the tamper test) ---

// memBackend is a content-addressed snapshot.Backend backed by a map, with a
// poison() helper that corrupts stored bytes WITHOUT updating their key so a
// subsequent Get re-hash fails — exactly the bit-rot/tamper case a real backend
// must catch.
type memBackend struct {
	mu  sync.Mutex
	obj map[string][]byte
}

func newMemBackend() *memBackend { return &memBackend{obj: make(map[string][]byte)} }

func memKey(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func (m *memBackend) Put(key string, content []byte, st *snapshot.OpStats) (bool, error) {
	if memKey(content) != key {
		return false, snapshot.ErrCorrupt
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.obj[key]; ok {
		return true, nil
	}
	m.obj[key] = append([]byte(nil), content...)
	return false, nil
}

func (m *memBackend) Get(key string, st *snapshot.OpStats) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.obj[key]
	if !ok {
		return nil, snapshot.ErrNotFound
	}
	if memKey(b) != key {
		return nil, snapshot.ErrCorrupt
	}
	return append([]byte(nil), b...), nil
}

func (m *memBackend) Has(key string, st *snapshot.OpStats) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.obj[key]
	return ok, nil
}

func (m *memBackend) List(st *snapshot.OpStats) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]string, 0, len(m.obj))
	for k := range m.obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, nil
}

func (m *memBackend) Delete(key string, st *snapshot.OpStats) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.obj, key)
	return nil
}

// poison flips a byte in every stored object so each one's content no longer
// hashes to its key. Any subsequent Get returns snapshot.ErrCorrupt.
func (m *memBackend) poison() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, b := range m.obj {
		if len(b) == 0 {
			continue
		}
		c := append([]byte(nil), b...)
		c[len(c)-1] ^= 0xFF
		m.obj[k] = c
	}
}

// --- shared store/resolver helpers ---

func newMemStore(t *testing.T) (*snapshot.Store, *memBackend) {
	t.Helper()
	be := newMemBackend()
	st, err := snapshot.NewStoreWithBackend(t.TempDir(), be, snapshot.DefaultChunkerConfig())
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	return st, be
}

const testEngineVersion = "pinakes-engine/test-0.0.0"

func testGovernor() *contract.Governor { return contract.NewGovernor("test-tenant", nil) }
