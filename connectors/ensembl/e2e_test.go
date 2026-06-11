package ensembl_test

// End-to-end byte-identical reproducibility gate for the Ensembl connector. This
// suite clones the resolver's keystone/determinism harness (newMemStore,
// testGovernor, memBackend.poison, the byte-identical-twice assertions) and drives
// the REAL ensembl.Connector over a fake httpDoer that serves recorded testdata.
// Zero network; runnable in CI.
//
// It proves the load-bearing promise that is SPECIFIC to Ensembl: because the per-
// record raw body's key order randomizes per request, the connector canonicalizes
// it before hashing — so a fresh L2 Complete region-search materializes into a
// content-addressed snapshot, Resolve twice yields an IDENTICAL LogicalRecordHash
// AND SnapshotVersion (the test that would FAIL if we hashed the verbatim,
// key-order-churning bytes), a pinned read does not re-hit upstream, Verify passes,
// a poisoned store is refused with ErrCorrupt, and a downgraded (missing-lookup)
// result is never materialized.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/connectors/ensembl"
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
	"github.com/pinakes/pinakes/engine/snapshot"
)

// ---------------------------------------------------------------------------
// Fake httpDoer (external-package copy; serves recorded testdata, hermetic).
// ---------------------------------------------------------------------------

type e2eDoer struct {
	mu     sync.Mutex
	routes map[string]e2eResp
	calls  int
}

type e2eResp struct {
	status int
	body   []byte
}

func newE2EDoer() *e2eDoer { return &e2eDoer{routes: make(map[string]e2eResp)} }

func (d *e2eDoer) set(method, url string, status int, body []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.routes[method+" "+url] = e2eResp{status: status, body: body}
}

func (d *e2eDoer) Do(req *http.Request) (*http.Response, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	r, ok := d.routes[req.Method+" "+req.URL.String()]
	if !ok {
		return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{},
			Body: noBody("unrouted " + req.Method + " " + req.URL.String())}, nil
	}
	return &http.Response{StatusCode: r.status, Header: http.Header{}, Body: noBody(string(r.body))}, nil
}

func (d *e2eDoer) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

func noBody(s string) *readCloser { return &readCloser{r: strings.NewReader(s)} }

type readCloser struct{ r *strings.Reader }

func (rc *readCloser) Read(p []byte) (int, error) { return rc.r.Read(p) }
func (rc *readCloser) Close() error               { return nil }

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

const restBase = "https://rest.ensembl.org"

const infoDataURL = restBase + "/info/data/?content-type=application/json"

func lookupURL(id string) string {
	return restBase + "/lookup/id/" + id + "?content-type=application/json"
}

func overlapURL(species, region, feature string) string {
	return restBase + "/overlap/region/" + species + "/" + region +
		"?feature=" + feature + "&content-type=application/json"
}

func e2eSpec() connectors.Spec {
	return connectors.Spec{
		ID:            "ensembl",
		Domain:        "genomics",
		Maturity:      "L2",
		Endpoints:     map[string]string{"rest": "https://rest.ensembl.org"},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 15, Burst: 20, On429: "backoff"},
		Identifiers:   []string{"ensembl_gene", "ensembl_transcript", "hgnc", "refseq"},
		License:       connectors.LicenseSpec{SPDX: "Apache-2.0", Redistribute: true, Snapshot: true, Copyleft: false},
		Pagination:    connectors.PaginationSpec{Style: "page", ReconcileCount: true, PageSize: 1000},
		Outputs:       []string{"parquet", "json", "fasta"},
		Manifest:      connectors.ManifestSpec{SourceVersionField: "release", Hash: "sha256"},
		Plugin:        "connectors/ensembl/ensembl.go",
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

func ensemblSource(t *testing.T, doer *e2eDoer) resolver.Source {
	t.Helper()
	spec := e2eSpec()
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}
	maturity, ok := contract.ParseMaturityLevel(spec.Maturity)
	if !ok {
		t.Fatalf("parse maturity %q", spec.Maturity)
	}
	conn, err := ensembl.New(spec, doer)
	if err != nil {
		t.Fatalf("ensembl.New: %v", err)
	}
	return resolver.Source{
		ID:                   "ensembl",
		Connector:            conn,
		Maturity:             maturity,
		License:              spec.ContractLicense(),
		ConnectorSpecVersion: "ensembl/1.0.0",
	}
}

// completeDoer serves info/data, the 2-gene overlap region, and both gene lookup
// bodies — the happy Complete path the determinism gate exercises. The BRCA2
// lookup uses raw1 (one specific key order); the determinism test below also wires
// a separate doer with raw2 to prove the canonicalization makes the snapshot
// version IDENTICAL across key orders.
func completeDoer(t *testing.T, brca2Fixture string) *e2eDoer {
	d := newE2EDoer()
	d.set("GET", infoDataURL, 200, loadFixture(t, "info_data.json"))
	d.set("GET", overlapURL("human", "13:32300000-32420000", "gene"), 200, loadFixture(t, "overlap_2genes.json"))
	d.set("GET", lookupURL("ENSG00000139618"), 200, loadFixture(t, brca2Fixture))
	d.set("GET", lookupURL("ENSG00000157764"), 200, loadFixture(t, "lookup_ENSG00000157764.json"))
	return d
}

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "ensembl",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "species", Operator: "eq", Value: "human"},
			{Field: "region", Operator: "eq", Value: "13:32300000-32420000"},
		},
	}
}

// ---------------------------------------------------------------------------
// Keystone end-to-end: materialized, reproducible, Verify passes.
// ---------------------------------------------------------------------------

func TestEnsembl_Keystone_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	src := ensemblSource(t, completeDoer(t, "lookup_ENSG00000139618_raw1.json"))
	r := resolver.NewResolver(map[string]resolver.Source{"ensembl": src}, testGovernor(), store, nil, testEngineVersion)

	nr, m, err := r.Resolve(context.Background(), searchQuery())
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
	if m.Sources[0].SourceVersion != "ensembl-116" {
		t.Fatalf("expected SourceVersion ensembl-116, got %q", m.Sources[0].SourceVersion)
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
// Determinism: byte-identical twice; the canonicalization proof (a DIFFERENT
// key-ordered raw body for the same gene yields the SAME snapshot version and
// hash); pinned read does not re-hit upstream; golden hash pinned.
// ---------------------------------------------------------------------------

func TestEnsembl_Determinism_ByteIdentical(t *testing.T) {
	store, _ := newMemStore(t)
	doer := completeDoer(t, "lookup_ENSG00000139618_raw1.json")
	src := ensemblSource(t, doer)
	r := resolver.NewResolver(map[string]resolver.Source{"ensembl": src}, testGovernor(), store, nil, testEngineVersion)

	_, m1, err := r.Resolve(context.Background(), searchQuery())
	if err != nil {
		t.Fatalf("Resolve #1: %v", err)
	}
	_, m2, err := r.Resolve(context.Background(), searchQuery())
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

	// THE canonicalization proof: a separate resolver served the SAME gene with a
	// DIFFERENT JSON key order (raw2) must produce the IDENTICAL snapshot version
	// AND logical hash. This is the test that would FAIL if we hashed the verbatim,
	// key-order-churning bytes like PDB does.
	store2, _ := newMemStore(t)
	src2 := ensemblSource(t, completeDoer(t, "lookup_ENSG00000139618_raw2.json"))
	r2 := resolver.NewResolver(map[string]resolver.Source{"ensembl": src2}, testGovernor(), store2, nil, testEngineVersion)
	_, mAlt, err := r2.Resolve(context.Background(), searchQuery())
	if err != nil {
		t.Fatalf("Resolve (alt key order): %v", err)
	}
	if mAlt.Sources[0].SnapshotVersion != m1.Sources[0].SnapshotVersion {
		t.Fatalf("canonicalization failed: a differently-key-ordered raw produced a different snapshot version (%q vs %q)",
			mAlt.Sources[0].SnapshotVersion, m1.Sources[0].SnapshotVersion)
	}
	if mAlt.LogicalRecordHash != m1.LogicalRecordHash {
		t.Fatalf("canonicalization failed: a differently-key-ordered raw produced a different logical hash (%q vs %q)",
			mAlt.LogicalRecordHash, m1.LogicalRecordHash)
	}

	// Golden hash: pinned in testdata/expected_hash.txt. Set ENSEMBL_UPDATE_GOLDEN=1
	// to regenerate after an intentional change.
	goldenPath := filepath.Join("testdata", "expected_hash.txt")
	if os.Getenv("ENSEMBL_UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(goldenPath, []byte(m1.LogicalRecordHash+"\n"), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden hash (run with ENSEMBL_UPDATE_GOLDEN=1 to create): %v", err)
	}
	if want := strings.TrimSpace(string(golden)); want != m1.LogicalRecordHash {
		t.Fatalf("golden hash drift: manifest=%q golden=%q", m1.LogicalRecordHash, want)
	}

	// Pinned read of the materialized version: same hash, NO new upstream call.
	before := doer.callCount()
	pin := searchQuery()
	pin.SnapshotVersion = m1.Sources[0].SnapshotVersion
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

func TestEnsembl_VerifyRefusesTamper(t *testing.T) {
	store, be := newMemStore(t)
	src := ensemblSource(t, completeDoer(t, "lookup_ENSG00000139618_raw1.json"))
	r := resolver.NewResolver(map[string]resolver.Source{"ensembl": src}, testGovernor(), store, nil, testEngineVersion)

	_, m, err := r.Resolve(context.Background(), searchQuery())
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
	pin := searchQuery()
	pin.SnapshotVersion = m.Sources[0].SnapshotVersion
	if _, _, err := r.Resolve(context.Background(), pin); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("pinned Resolve of a poisoned snapshot must surface ErrCorrupt, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Best-effort (downgraded) result is never materialized / never reproducible.
// One gene 404s on /lookup -> fetched 1 of authoritative 2 -> BestEffort.
// ---------------------------------------------------------------------------

func TestEnsembl_BestEffortNotReproducible(t *testing.T) {
	store, be := newMemStore(t)
	d := newE2EDoer()
	d.set("GET", infoDataURL, 200, loadFixture(t, "info_data.json"))
	d.set("GET", overlapURL("human", "13:32300000-32420000", "gene"), 200, loadFixture(t, "overlap_2genes.json"))
	d.set("GET", lookupURL("ENSG00000139618"), 200, loadFixture(t, "lookup_ENSG00000139618_raw1.json"))
	d.set("GET", lookupURL("ENSG00000157764"), 404, nil)
	src := ensemblSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"ensembl": src}, testGovernor(), store, nil, testEngineVersion)

	_, m, err := r.Resolve(context.Background(), searchQuery())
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
// Release-drift mid-walk -> BestEffort, never materialized (the version-authority
// drift path, end to end through the resolver).
// ---------------------------------------------------------------------------

func TestEnsembl_ReleaseDriftBestEffort(t *testing.T) {
	store, be := newMemStore(t)
	d := newE2EDoer()
	// info/data is read twice (start + end of walk). The e2eDoer serves the SAME
	// route both times, so to exercise drift we use a doer that flips on the second
	// call via a tiny stateful wrapper.
	d.set("GET", overlapURL("human", "13:32300000-32420000", "gene"), 200, loadFixture(t, "overlap_2genes.json"))
	d.set("GET", lookupURL("ENSG00000139618"), 200, loadFixture(t, "lookup_ENSG00000139618_raw1.json"))
	d.set("GET", lookupURL("ENSG00000157764"), 200, loadFixture(t, "lookup_ENSG00000157764.json"))
	drift := &driftingInfoDoer{inner: d, first: loadFixture(t, "info_data.json"), second: loadFixture(t, "info_data_117.json")}
	spec := e2eSpec()
	maturity, _ := contract.ParseMaturityLevel(spec.Maturity)
	conn, err := ensembl.New(spec, drift)
	if err != nil {
		t.Fatalf("ensembl.New: %v", err)
	}
	src := resolver.Source{
		ID:                   "ensembl",
		Connector:            conn,
		Maturity:             maturity,
		License:              spec.ContractLicense(),
		ConnectorSpecVersion: "ensembl/1.0.0",
	}
	r := resolver.NewResolver(map[string]resolver.Source{"ensembl": src}, testGovernor(), store, nil, testEngineVersion)

	_, m, err := r.Resolve(context.Background(), searchQuery())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Completeness.State != contract.BestEffortState {
		t.Fatalf("a mid-walk release drift must downgrade to BestEffort, got %s", m.Completeness.State)
	}
	if m.Reproducible {
		t.Fatal("a release-drift result must be reproducible:false")
	}
	if keys, _ := be.List(nil); len(keys) != 0 {
		t.Fatalf("a release-drift result must NOT materialize; store has %d objects", len(keys))
	}
}

// driftingInfoDoer serves the first /info/data body on the first info/data call
// and the second body thereafter, so the start-of-walk and end-of-walk release
// reads disagree. All other routes pass through to the inner doer.
type driftingInfoDoer struct {
	mu     sync.Mutex
	inner  *e2eDoer
	first  []byte
	second []byte
	seen   int
}

func (d *driftingInfoDoer) Do(req *http.Request) (*http.Response, error) {
	if req.URL.String() == infoDataURL {
		d.mu.Lock()
		d.seen++
		body := d.first
		if d.seen > 1 {
			body = d.second
		}
		d.mu.Unlock()
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: noBody(string(body))}, nil
	}
	return d.inner.Do(req)
}
