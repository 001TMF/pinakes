package gnomad_test

// End-to-end byte-identical reproducibility gate for the gnomAD connector. This
// suite clones the resolver's Keystone / Determinism / Tamper / BestEffort harness
// (newMemStore, testGovernor, memBackend.poison, byte-identical-twice assertions)
// and drives the REAL gnomad.Connector over a fake httpDoer that serves recorded
// testdata keyed by the GraphQL QUERY BODY (single endpoint URL). Zero network;
// runnable in CI.
//
// It proves the load-bearing promise for the GraphQL archetype: a fresh L2
// Complete STR-collection query is materialized into a content-addressed
// snapshot, the manifest is reproducible, Resolve twice yields an identical
// LogicalRecordHash AND SnapshotVersion, a pinned read does not re-hit upstream,
// Verify passes, a poisoned store is refused with ErrCorrupt, and a best-effort
// (a detail not-found) result is never materialized.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/connectors/gnomad"
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
	"github.com/pinakes/pinakes/engine/snapshot"
)

// ---------------------------------------------------------------------------
// Fake httpDoer (external-package copy; serves recorded testdata, hermetic).
// Keyed by the GraphQL query string + the STR id discriminator from variables,
// because gnomAD has a SINGLE endpoint URL.
// ---------------------------------------------------------------------------

const gqlURL = "https://gnomad.broadinstitute.org/api"

type e2eDoer struct {
	mu     sync.Mutex
	routes map[string]e2eResp // key: query + "\x00" + id ("" for the list)
	calls  int
}

type e2eResp struct {
	status int
	body   []byte
}

func newE2EDoer() *e2eDoer { return &e2eDoer{routes: make(map[string]e2eResp)} }

func e2eKey(query, disc string) string { return query + "\x00" + disc }

// setByBody registers a response keyed by the (query, id-discriminator) parsed
// from a recorded request body. The list query carries no id (disc "").
func (d *e2eDoer) setByBody(query, disc string, status int, body []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.routes[e2eKey(query, disc)] = e2eResp{status: status, body: body}
}

func (d *e2eDoer) Do(req *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(req.Body)
	_ = req.Body.Close()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++

	var parsed struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	_ = json.Unmarshal(body, &parsed)
	disc := ""
	if id, ok := parsed.Variables["id"].(string); ok {
		disc = id
	}
	r, ok := d.routes[e2eKey(parsed.Query, disc)]
	if !ok {
		return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{},
			Body: io.NopCloser(noReader("unrouted"))}, nil
	}
	return &http.Response{StatusCode: r.status, Header: http.Header{}, Body: io.NopCloser(noReader(string(r.body)))}, nil
}

func (d *e2eDoer) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

type byteReader struct {
	b []byte
	i int
}

func noReader(s string) *byteReader { return &byteReader{b: []byte(s)} }

func (r *byteReader) Read(p []byte) (int, error) {
	if r.i >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.i:])
	r.i += n
	return n, nil
}

// ---------------------------------------------------------------------------
// Poisonable in-memory snapshot backend (cloned from resolver/mock_test.go).
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Shared wiring: build a resolver.Source over the real connector + fake doer.
// ---------------------------------------------------------------------------

func e2eSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "gnomad",
		Domain:   "variants",
		Maturity: "L2",
		Endpoints: map[string]string{
			"graphql": gqlURL,
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"gnomad_str", "ensembl_gene"},
		License:       connectors.LicenseSpec{SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false},
		Pagination:    connectors.PaginationSpec{Style: "none", ReconcileCount: true},
		Outputs:       []string{"json"},
		Manifest:      connectors.ManifestSpec{SourceVersionField: "dataset", Hash: "sha256"},
		Plugin:        "connectors/gnomad/gnomad.go",
	}
}

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("load fixture %q: %v", name, err)
	}
	return b
}

// gnomadSource builds the resolver.Source the wiring layer would build: the real
// gnomad.Connector over the fake doer, with the spec's maturity and license.
func gnomadSource(t *testing.T, doer *e2eDoer) resolver.Source {
	t.Helper()
	spec := e2eSpec()
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}
	maturity, ok := contract.ParseMaturityLevel(spec.Maturity)
	if !ok {
		t.Fatalf("parse maturity %q", spec.Maturity)
	}
	conn, err := gnomad.New(spec, doer)
	if err != nil {
		t.Fatalf("gnomad.New: %v", err)
	}
	return resolver.Source{
		ID:                   "gnomad",
		Connector:            conn,
		Maturity:             maturity,
		License:              spec.ContractLicense(),
		ConnectorSpecVersion: "gnomad/1.0.0",
	}
}

// completeDoer serves the 2-id STR list plus both detail bodies — the happy
// Complete path the determinism gate exercises. It registers the detail routes
// under the FROZEN detail query (gnomad.DetailQueryForTest) keyed by id, and the
// list route under the FROZEN list query (gnomad.ListQueryForTest).
func completeDoer(t *testing.T) *e2eDoer {
	d := newE2EDoer()
	d.setByBody(gnomad.ListQueryForTest, "", 200, loadFixture(t, "str_list_2ids.json"))
	d.setByBody(gnomad.DetailQueryForTest, "ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	d.setByBody(gnomad.DetailQueryForTest, "AFF2", 200, loadFixture(t, "str_detail_AFF2.json"))
	return d
}

// ---------------------------------------------------------------------------
// Keystone end-to-end: materialized, reproducible, Verify passes.
// ---------------------------------------------------------------------------

func TestGnomad_Keystone_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	src := gnomadSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"gnomad": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"}
	nr, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if nr == nil || m == nil {
		t.Fatal("Resolve returned nil records/manifest")
	}
	if !m.Reproducible {
		t.Fatalf("expected reproducible:true, got false (served=%s completeness=%s)", m.ServedFrom, m.Completeness.State)
	}
	if m.ServedFrom.Kind != contract.ServedSnapshot || !m.ServedFrom.DeterminismClaimable() {
		t.Fatalf("expected snapshot serve, got %s", m.ServedFrom)
	}
	if m.Completeness.State != contract.CompleteState || m.Completeness.ReconciledCount != m.Completeness.AuthoritativeCount {
		t.Fatalf("expected reconciled Complete, got %s (%d/%d)", m.Completeness.State, m.Completeness.ReconciledCount, m.Completeness.AuthoritativeCount)
	}
	if len(m.Sources) != 1 || m.Sources[0].SnapshotVersion == "" || m.Sources[0].SnapshotVersion == "latest" {
		t.Fatalf("expected a concrete pinned snapshot version, got %+v", m.Sources)
	}
	if m.LogicalRecordHash == "" {
		t.Fatal("empty logical record hash")
	}
	if m.Query.SnapshotVersion != m.Sources[0].SnapshotVersion {
		t.Fatalf("manifest query pin %q != source pin %q", m.Query.SnapshotVersion, m.Sources[0].SnapshotVersion)
	}
	if m.FilterLogicHash == "" {
		t.Fatal("manifest must carry the filter-semantics hash")
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify of a freshly materialized manifest must pass: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Determinism: byte-identical twice; pinned read does not re-hit upstream.
// Also pins the golden hash against testdata/expected_hash.txt.
// ---------------------------------------------------------------------------

func TestGnomad_Determinism_ByteIdentical(t *testing.T) {
	store, _ := newMemStore(t)
	doer := completeDoer(t)
	src := gnomadSource(t, doer)
	r := resolver.NewResolver(map[string]resolver.Source{"gnomad": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"}
	_, m1, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve #1: %v", err)
	}
	_, m2, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve #2: %v", err)
	}
	if m1.LogicalRecordHash != m2.LogicalRecordHash {
		t.Fatalf("hash not deterministic: %q vs %q", m1.LogicalRecordHash, m2.LogicalRecordHash)
	}
	if m1.Sources[0].SnapshotVersion != m2.Sources[0].SnapshotVersion {
		t.Fatalf("snapshot version not content-addressed-stable: %q vs %q",
			m1.Sources[0].SnapshotVersion, m2.Sources[0].SnapshotVersion)
	}

	// Golden hash: pinned in testdata/expected_hash.txt so an accidental change to
	// the connector, a frozen query, the serializer, or a fixture is caught loudly.
	// Set GNOMAD_UPDATE_GOLDEN=1 to regenerate after an intentional change.
	goldenPath := filepath.Join("testdata", "expected_hash.txt")
	if os.Getenv("GNOMAD_UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(goldenPath, []byte(m1.LogicalRecordHash+"\n"), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden hash (run with GNOMAD_UPDATE_GOLDEN=1 to create): %v", err)
	}
	want := trimSpace(string(golden))
	if want != m1.LogicalRecordHash {
		t.Fatalf("golden hash drift: manifest=%q golden=%q", m1.LogicalRecordHash, want)
	}

	// Pinned read of the materialized version: same hash, NO new upstream call.
	before := doer.callCount()
	pin := contract.NormalizedQuery{SourceID: "gnomad", Operation: "search", SnapshotVersion: m1.Sources[0].SnapshotVersion}
	_, m3, err := r.Resolve(context.Background(), pin)
	if err != nil {
		t.Fatalf("pinned Resolve: %v", err)
	}
	if doer.callCount() != before {
		t.Fatalf("pinned read must not call upstream (before=%d after=%d)", before, doer.callCount())
	}
	if m3.LogicalRecordHash != m1.LogicalRecordHash {
		t.Fatalf("pinned-read hash %q != materialized hash %q", m3.LogicalRecordHash, m1.LogicalRecordHash)
	}
	if !m3.Reproducible || m3.ServedFrom.Kind != contract.ServedSnapshot {
		t.Fatalf("pinned read must be reproducible snapshot serve, got reproducible=%v served=%s", m3.Reproducible, m3.ServedFrom)
	}
	if err := r.Verify(context.Background(), m3); err != nil {
		t.Fatalf("Verify pinned-read manifest: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Verify refuses a tampered (poisoned) store with ErrCorrupt.
// ---------------------------------------------------------------------------

func TestGnomad_VerifyRefusesTamper(t *testing.T) {
	store, be := newMemStore(t)
	src := gnomadSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"gnomad": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("pre-poison Verify must pass: %v", err)
	}

	be.poison() // corrupt the stored snapshot bytes without updating their key

	if err := r.Verify(context.Background(), m); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("Verify of a poisoned snapshot must surface ErrCorrupt, got %v", err)
	}
	pin := contract.NormalizedQuery{SourceID: "gnomad", Operation: "search", SnapshotVersion: m.Sources[0].SnapshotVersion}
	if _, _, err := r.Resolve(context.Background(), pin); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("pinned Resolve of a poisoned snapshot must surface ErrCorrupt, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Best-effort (a detail not-found) is never materialized / never reproducible.
// ---------------------------------------------------------------------------

func TestGnomad_BestEffortNotReproducible(t *testing.T) {
	store, be := newMemStore(t)
	// The list reports 2 ids but one detail is not-found (HTTP 200 + data:null +
	// errors) -> fetched 1 of 2 -> BestEffort.
	d := newE2EDoer()
	d.setByBody(gnomad.ListQueryForTest, "", 200, loadFixture(t, "str_list_2ids.json"))
	d.setByBody(gnomad.DetailQueryForTest, "ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	d.setByBody(gnomad.DetailQueryForTest, "AFF2", 200, loadFixture(t, "str_detail_notfound.json"))
	src := gnomadSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"gnomad": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Completeness.State != contract.BestEffortState {
		t.Fatalf("expected BestEffort, got %s", m.Completeness.State)
	}
	if m.Reproducible {
		t.Fatal("a best-effort result must be reproducible:false")
	}
	if m.ServedFrom.Kind != contract.ServedLive {
		t.Fatalf("expected live serve for non-materialized best-effort, got %s", m.ServedFrom)
	}
	if keys, _ := be.List(nil); len(keys) != 0 {
		t.Fatalf("best-effort result must NOT materialize a snapshot; store has %d objects", len(keys))
	}
	if err := r.Verify(context.Background(), m); !errors.Is(err, resolver.ErrNotReproducible) {
		t.Fatalf("Verify of a best-effort manifest must refuse with ErrNotReproducible, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// A get-by-id (no list) path materializes and reproduces too, proving the
// get/resolve branch is wired through the resolver end to end.
// ---------------------------------------------------------------------------

func TestGnomad_GetByID_Reproduces(t *testing.T) {
	store, _ := newMemStore(t)
	d := newE2EDoer()
	d.setByBody(gnomad.DetailQueryForTest, "ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	src := gnomadSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"gnomad": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "gnomad", Operation: "get", IDs: []string{"ABCD3"}}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve get: %v", err)
	}
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("get of a present id must be Complete(1,1), got %s", m.Completeness.State)
	}
	if !m.Reproducible {
		t.Fatal("get of a present id over an L2 CC0 source must be reproducible")
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify get manifest: %v", err)
	}
}

// trimSpace trims leading/trailing ASCII whitespace (avoids importing strings in
// this file just for one call).
func trimSpace(s string) string {
	start, end := 0, len(s)
	for start < end && isSpace(s[start]) {
		start++
	}
	for end > start && isSpace(s[end-1]) {
		end--
	}
	return s[start:end]
}

func isSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}
