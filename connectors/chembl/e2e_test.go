package chembl_test

// End-to-end LICENSE-FENCE gate for the ChEMBL connector. This suite clones the
// PDB resolver harness (newMemStore, testGovernor, the poisonable in-memory
// snapshot backend) and drives the REAL chembl.Connector over a fake httpDoer that
// serves recorded testdata. Zero network; runnable in CI.
//
// THE KEYSTONE IS THE NEGATIVE of every other connector. ChEMBL is CC-BY-SA-3.0 ->
// copyleft:true / redistribute:false -> Spec.Posture() == CopyleftIsolated ->
// resolver.materializable() returns FALSE. So even a fully reconciled COMPLETE
// search/get result is:
//
//   - served LIVE (ServedFrom.Kind == ServedLive), never from a snapshot;
//   - Reproducible:false;
//   - NEVER materialized — the content-addressed snapshot store stays EMPTY;
//   - refused by resolver.Verify with ErrNotReproducible.
//
// The manifest still carries the CopyleftIsolated license posture and the mandatory
// CC-BY-SA attribution string. Full determinism discipline (Resolve twice -> the
// SAME LogicalRecordHash) still holds — it simply never reaches the store, so there
// is no snapshot-version golden to pin (goldenHash = served-live, not materialized).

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
	"github.com/pinakes/pinakes/connectors/chembl"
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
	if r.status == http.StatusNoContent {
		return &http.Response{StatusCode: r.status, Header: http.Header{}, Body: noBody("")}, nil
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
// In-memory snapshot backend (cloned from resolver/mock_test.go).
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

const restBase = "https://www.ebi.ac.uk/chembl/api/data"

func listURL(offset, limit int64) string {
	// Mirror the connector's canonical match-all list query (order_by + only).
	return restBase + "/molecule.json?only=molecule_chembl_id&order_by=molecule_chembl_id" +
		"&limit=" + itoa(limit) + "&offset=" + itoa(offset)
}

func statusURL() string            { return restBase + "/status.json" }
func moleculeURL(id string) string { return restBase + "/molecule/" + id + ".json" }

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func e2eSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "chembl",
		Domain:   "drugs",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://www.ebi.ac.uk/chembl/api/data",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"chembl"},
		License: connectors.LicenseSpec{
			SPDX:         "CC-BY-SA-3.0",
			Redistribute: false,
			Snapshot:     false,
			Copyleft:     true,
			Attribution:  "Data from ChEMBL (https://www.ebi.ac.uk/chembl), EMBL-EBI, licensed CC BY-SA 3.0.",
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "chembl_db_version", Hash: "sha256"},
		Plugin:     "connectors/chembl/chembl.go",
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

// chemblSource builds the resolver.Source the wiring layer would build: the real
// chembl.Connector over the fake doer, with the spec's maturity and the
// CopyleftIsolated license. The license posture is what drives the served-live fence.
func chemblSource(t *testing.T, doer *e2eDoer) resolver.Source {
	t.Helper()
	spec := e2eSpec()
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}
	if got := spec.Posture(); got != contract.CopyleftIsolated {
		t.Fatalf("expected CopyleftIsolated posture from the spec, got %s", got)
	}
	maturity, ok := contract.ParseMaturityLevel(spec.Maturity)
	if !ok {
		t.Fatalf("parse maturity %q", spec.Maturity)
	}
	conn, err := chembl.New(spec, doer)
	if err != nil {
		t.Fatalf("chembl.New: %v", err)
	}
	return resolver.Source{
		ID:                   "chembl",
		Connector:            conn,
		Maturity:             maturity,
		License:              spec.ContractLicense(),
		ConnectorSpecVersion: "chembl/1.0.0",
	}
}

// completeDoer serves the 2-id list page, the status, and both molecule bodies —
// the happy Complete path. Even this Complete result is NOT materialized.
func completeDoer(t *testing.T) *e2eDoer {
	d := newE2EDoer()
	d.set("GET", listURL(0, 1000), 200, loadFixture(t, "list_2ids.json"))
	d.set("GET", statusURL(), 200, loadFixture(t, "status.json"))
	d.set("GET", moleculeURL("CHEMBL1"), 200, loadFixture(t, "molecule_CHEMBL1.json"))
	d.set("GET", moleculeURL("CHEMBL25"), 200, loadFixture(t, "molecule_CHEMBL25.json"))
	return d
}

// ---------------------------------------------------------------------------
// THE NEGATIVE KEYSTONE: a reconciled Complete result is served LIVE, never
// materialized, Reproducible:false, and Verify refuses with ErrNotReproducible.
// ---------------------------------------------------------------------------

func TestChEMBL_Keystone_CompleteIsServedLive_NotMaterialized(t *testing.T) {
	store, be := newMemStore(t)
	src := chemblSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"chembl": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "chembl", Operation: "search"}
	nr, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if nr == nil || m == nil {
		t.Fatal("Resolve returned nil records/manifest")
	}

	// The retrieval itself reconciled to COMPLETE...
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("expected the underlying retrieval to be Complete, got %s (%s)", m.Completeness.State, m.Completeness.Reason)
	}
	if m.Completeness.ReconciledCount != m.Completeness.AuthoritativeCount {
		t.Fatalf("Complete must reconcile, got %d/%d", m.Completeness.ReconciledCount, m.Completeness.AuthoritativeCount)
	}

	// ...yet the LICENSE FENCE forbids materialization: served LIVE, Reproducible:false.
	if m.Reproducible {
		t.Fatal("a CopyleftIsolated source must be Reproducible:false even when Complete")
	}
	if m.ServedFrom.Kind != contract.ServedLive {
		t.Fatalf("expected ServedLive (no snapshot), got %s", m.ServedFrom)
	}
	if m.ServedFrom.DeterminismClaimable() {
		t.Fatal("a live serve must not be determinism-claimable")
	}

	// The snapshot store stays EMPTY — nothing was materialized.
	if keys, _ := be.List(nil); len(keys) != 0 {
		t.Fatalf("a CopyleftIsolated result must NOT materialize a snapshot; store has %d objects", len(keys))
	}
	// The per-source pin is unpinned (no concrete snapshot version).
	if len(m.Sources) != 1 {
		t.Fatalf("expected exactly one source, got %d", len(m.Sources))
	}
	sp := m.Sources[0]
	if sp.SnapshotVersion != "" && sp.SnapshotVersion != "latest" {
		t.Fatalf("a non-materialized result must not carry a concrete snapshot pin, got %q", sp.SnapshotVersion)
	}

	// The manifest carries the CopyleftIsolated posture and the mandatory attribution.
	if sp.License.Posture != contract.CopyleftIsolated {
		t.Fatalf("manifest license posture must be CopyleftIsolated, got %s", sp.License.Posture)
	}
	if !sp.License.Copyleft || sp.License.Redistribute || sp.License.Snapshot {
		t.Fatalf("manifest license flags wrong for a copyleft source: %+v", sp.License)
	}
	if sp.License.Attribution == "" {
		t.Fatal("CC-BY-SA manifest must embed the attribution string")
	}
	// The source version (chembl_db_version) is still recorded on the live stamp.
	if m.ServedFrom.SourceVersion != "ChEMBL_37" {
		t.Fatalf("live stamp must record the status chembl_db_version, got %q", m.ServedFrom.SourceVersion)
	}

	// Verify REFUSES a non-reproducible manifest — the negative of the PDB keystone.
	if err := r.Verify(context.Background(), m); !errors.Is(err, resolver.ErrNotReproducible) {
		t.Fatalf("Verify of a served-live copyleft manifest must refuse with ErrNotReproducible, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Determinism still holds (latently): Resolve twice -> identical LogicalRecordHash,
// even though neither result is materialized.
// ---------------------------------------------------------------------------

func TestChEMBL_Determinism_HashStable_StillNeverMaterialized(t *testing.T) {
	store, be := newMemStore(t)
	doer := completeDoer(t)
	src := chemblSource(t, doer)
	r := resolver.NewResolver(map[string]resolver.Source{"chembl": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "chembl", Operation: "search"}
	_, m1, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve #1: %v", err)
	}
	_, m2, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve #2: %v", err)
	}
	if m1.LogicalRecordHash == "" {
		t.Fatal("empty logical record hash")
	}
	if m1.LogicalRecordHash != m2.LogicalRecordHash {
		t.Fatalf("hash not deterministic across live resolves: %q vs %q", m1.LogicalRecordHash, m2.LogicalRecordHash)
	}
	// Both resolves served live; the store is STILL empty after two passes.
	if keys, _ := be.List(nil); len(keys) != 0 {
		t.Fatalf("served-live resolves must never materialize; store has %d objects", len(keys))
	}
	if m1.FilterLogicHash == "" {
		t.Fatal("manifest must carry the filter-semantics hash")
	}
}

// ---------------------------------------------------------------------------
// A get-by-id Complete result is ALSO served live / not materialized.
// ---------------------------------------------------------------------------

func TestChEMBL_GetByID_ServedLive(t *testing.T) {
	store, be := newMemStore(t)
	d := newE2EDoer()
	d.set("GET", statusURL(), 200, loadFixture(t, "status.json"))
	d.set("GET", moleculeURL("CHEMBL25"), 200, loadFixture(t, "molecule_CHEMBL25.json"))
	src := chemblSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"chembl": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "chembl", Operation: "get", IDs: []string{"CHEMBL25"}}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve get: %v", err)
	}
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("get of a present id must be Complete(1,1), got %s", m.Completeness.State)
	}
	if m.Reproducible || m.ServedFrom.Kind != contract.ServedLive {
		t.Fatalf("a copyleft get must be served live / Reproducible:false, got reproducible=%v served=%s", m.Reproducible, m.ServedFrom)
	}
	if keys, _ := be.List(nil); len(keys) != 0 {
		t.Fatalf("get of a copyleft source must NOT materialize; store has %d objects", len(keys))
	}
	if err := r.Verify(context.Background(), m); !errors.Is(err, resolver.ErrNotReproducible) {
		t.Fatalf("Verify of a served-live get manifest must refuse with ErrNotReproducible, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// A best-effort (404-downgraded) result is also served live / not materialized
// (the same outcome as Complete here — the license fence dominates either way).
// ---------------------------------------------------------------------------

func TestChEMBL_BestEffort_ServedLive(t *testing.T) {
	store, be := newMemStore(t)
	// total_count says 2 but one molecule 404s -> fetched 1 of 2 -> BestEffort.
	d := newE2EDoer()
	d.set("GET", listURL(0, 1000), 200, loadFixture(t, "list_2ids.json"))
	d.set("GET", statusURL(), 200, loadFixture(t, "status.json"))
	d.set("GET", moleculeURL("CHEMBL1"), 200, loadFixture(t, "molecule_CHEMBL1.json"))
	d.set("GET", moleculeURL("CHEMBL25"), 404, nil)
	src := chemblSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"chembl": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "chembl", Operation: "search"}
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
		t.Fatalf("best-effort copyleft result must NOT materialize; store has %d objects", len(keys))
	}
	if err := r.Verify(context.Background(), m); !errors.Is(err, resolver.ErrNotReproducible) {
		t.Fatalf("Verify of a best-effort manifest must refuse with ErrNotReproducible, got %v", err)
	}
	_ = doerUnused(d) // keep the doer referenced if no further assertions are added
}

// doerUnused is a no-op that keeps a doer in scope; it documents that the call
// count is intentionally not asserted here (the fence outcome, not the call shape,
// is what this test pins).
func doerUnused(d *e2eDoer) int { return d.callCount() }
