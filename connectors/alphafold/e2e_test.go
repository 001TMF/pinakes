package alphafold_test

// End-to-end byte-identical reproducibility gate for the AlphaFold connector. This
// suite clones the UniProt e2e harness (newMemStore, testGovernor, memBackend.poison,
// the byte-identical-twice assertions, the golden-hash pin) and drives the REAL
// alphafold.Connector over a HEADER-AWARE fake httpDoer that serves recorded testdata
// across TWO hosts. Zero network; runnable in CI.
//
// The header-aware doer sets the EBI Search RESPONSE HEADERS
// (X-EBI-Search-Total-Results, X-EBI-Search-Version, X-EBI-Search-RetrievableHits)
// because AlphaFold's authoritative total, index version, and paging ceiling all
// live in headers, not the body.
//
// It proves the load-bearing promise: a fresh L2 Complete search is materialized
// into a content-addressed snapshot, the manifest is reproducible, Resolve twice
// yields an identical LogicalRecordHash AND SnapshotVersion (pinned against
// testdata/expected_hash.txt), a pinned read does not re-hit upstream, Verify passes
// (re-deriving the CC-BY attribution and the composite source version), a poisoned
// store is refused with ErrCorrupt, a multi-fragment array becomes one record with
// sorted fragments, a 404-no-model downgrades to a never-materialized BestEffort, and
// a total above the 1e6 retrievable ceiling forces BestEffort.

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
	"github.com/pinakes/pinakes/connectors/alphafold"
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
	"github.com/pinakes/pinakes/engine/snapshot"
)

// ---------------------------------------------------------------------------
// Header-aware fake httpDoer (external-package copy; serves recorded testdata).
// ---------------------------------------------------------------------------

type e2eDoer struct {
	mu     sync.Mutex
	routes map[string]e2eResp
	calls  int
}

type e2eResp struct {
	status  int
	body    []byte
	headers map[string]string
}

func newE2EDoer() *e2eDoer { return &e2eDoer{routes: make(map[string]e2eResp)} }

func (d *e2eDoer) set(method, url string, status int, body []byte, headers map[string]string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.routes[method+" "+url] = e2eResp{status: status, body: body, headers: headers}
}

func (d *e2eDoer) Do(req *http.Request) (*http.Response, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	r, ok := d.routes[req.Method+" "+req.URL.String()]
	if !ok {
		return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{},
			Body: noBody("{}")}, nil
	}
	hdr := http.Header{}
	for k, v := range r.headers {
		hdr.Set(k, v)
	}
	return &http.Response{StatusCode: r.status, Header: hdr, Body: noBody(string(r.body))}, nil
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

const (
	restBase   = "https://alphafold.ebi.ac.uk"
	searchBase = "https://www.ebi.ac.uk"
)

// searchFirstURL is the exact first-page EBI Search URL the connector forms from an
// empty (match-all) filter set at the default page size. url.Values.Encode sorts
// keys alphabetically: fields/format/query/size/start.
const searchFirstURL = searchBase + "/ebisearch/ws/rest/alphafold?fields=acc&format=json&query=%2A&size=1000&start=0"

func predURL(id string) string { return restBase + "/api/prediction/" + id }

func e2eSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "alphafold",
		Domain:   "structures",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest":   "https://alphafold.ebi.ac.uk",
			"search": "https://www.ebi.ac.uk",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 10, Burst: 20, On429: "backoff"},
		Identifiers:   []string{"uniprot", "alphafold"},
		License: connectors.LicenseSpec{
			SPDX: "CC-BY-4.0", Redistribute: true, Snapshot: true, Copyleft: false,
			Attribution: "AlphaFold DB (https://alphafold.ebi.ac.uk), EMBL-EBI/Google DeepMind, CC BY 4.0.",
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json", "mmcif"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "release", Hash: "sha256"},
		Plugin:     "connectors/alphafold/alphafold.go",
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

func alphafoldSource(t *testing.T, doer *e2eDoer) resolver.Source {
	t.Helper()
	spec := e2eSpec()
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}
	maturity, ok := contract.ParseMaturityLevel(spec.Maturity)
	if !ok {
		t.Fatalf("parse maturity %q", spec.Maturity)
	}
	conn, err := alphafold.New(spec, doer)
	if err != nil {
		t.Fatalf("alphafold.New: %v", err)
	}
	return resolver.Source{
		ID:                   "alphafold",
		Connector:            conn,
		Maturity:             maturity,
		License:              spec.ContractLicense(),
		ConnectorSpecVersion: "alphafold/1.0.0",
	}
}

func ebiHdr(total, indexVer, retrievable string) map[string]string {
	h := map[string]string{}
	if total != "" {
		h["X-EBI-Search-Total-Results"] = total
	}
	if indexVer != "" {
		h["X-EBI-Search-Version"] = indexVer
	}
	if retrievable != "" {
		h["X-EBI-Search-RetrievableHits"] = retrievable
	}
	return h
}

// completeDoer serves a single EBI Search page (the three accessions out-of-order,
// with the authoritative total + index version on the headers) plus all three
// prediction bodies — the happy Complete path the determinism gate exercises.
func completeDoer(t *testing.T) *e2eDoer {
	d := newE2EDoer()
	d.set("GET", searchFirstURL, 200, loadFixture(t, "ebi_3ids.json"), ebiHdr("3", "76.40", "1000000"))
	d.set("GET", predURL("A0A0C5B5G6"), 200, loadFixture(t, "pred_A0A0C5B5G6.json"), nil)
	d.set("GET", predURL("P00520"), 200, loadFixture(t, "pred_P00520.json"), nil)
	d.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	return d
}

// ---------------------------------------------------------------------------
// Keystone end-to-end: materialized, reproducible, Verify passes.
// ---------------------------------------------------------------------------

func TestAlphaFold_Keystone_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	src := alphafoldSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"alphafold": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"}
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
	// SourceVersion is the composite model-release + EBI-index version.
	if m.Sources[0].SourceVersion != "2025-08-01T00:00:00Z+ebi:76.40" {
		t.Fatalf("manifest source version must be the composite, got %q", m.Sources[0].SourceVersion)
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

func TestAlphaFold_Determinism_ByteIdentical(t *testing.T) {
	store, _ := newMemStore(t)
	doer := completeDoer(t)
	src := alphafoldSource(t, doer)
	r := resolver.NewResolver(map[string]resolver.Source{"alphafold": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"}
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

	goldenPath := filepath.Join("testdata", "expected_hash.txt")
	if os.Getenv("ALPHAFOLD_UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(goldenPath, []byte(m1.LogicalRecordHash+"\n"), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden hash (run with ALPHAFOLD_UPDATE_GOLDEN=1 to create): %v", err)
	}
	if want := strings.TrimSpace(string(golden)); want != m1.LogicalRecordHash {
		t.Fatalf("golden hash drift: manifest=%q golden=%q", m1.LogicalRecordHash, want)
	}

	// Pinned read of the materialized version: same hash, NO new upstream call.
	before := doer.callCount()
	pin := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search", SnapshotVersion: m1.Sources[0].SnapshotVersion}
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
// Multi-fragment array -> single record with sorted fragments, end to end.
// ---------------------------------------------------------------------------

func TestAlphaFold_MultiFragment_SingleRecord(t *testing.T) {
	store, _ := newMemStore(t)
	src := alphafoldSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"alphafold": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"}
	nr, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	// Three accessions -> three records even though P00520 is a 4-fragment array.
	if len(nr.Records) != 3 {
		t.Fatalf("expected 3 records (1:1 per accession), got %d", len(nr.Records))
	}
	var p00520 *contract.NormalizedRecord
	for i := range nr.Records {
		if nr.Records[i].SourceAccession == "P00520" {
			p00520 = &nr.Records[i]
		}
	}
	if p00520 == nil {
		t.Fatal("P00520 record missing")
	}
	frags, _ := p00520.Fields["fragments"].([]any)
	if len(frags) != 4 {
		t.Fatalf("P00520 must carry its 4 fragments in one record, got %d", len(frags))
	}
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s", m.Completeness.State)
	}
}

// ---------------------------------------------------------------------------
// Verify refuses a tampered (poisoned) store with ErrCorrupt.
// ---------------------------------------------------------------------------

func TestAlphaFold_VerifyRefusesTamper(t *testing.T) {
	store, be := newMemStore(t)
	src := alphafoldSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"alphafold": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("pre-poison Verify must pass: %v", err)
	}

	be.poison()

	if err := r.Verify(context.Background(), m); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("Verify of a poisoned snapshot must surface ErrCorrupt, got %v", err)
	}
	pin := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search", SnapshotVersion: m.Sources[0].SnapshotVersion}
	if _, _, err := r.Resolve(context.Background(), pin); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("pinned Resolve of a poisoned snapshot must surface ErrCorrupt, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Best-effort (404-no-model) result is never materialized / never reproducible.
// ---------------------------------------------------------------------------

func TestAlphaFold_BestEffortNotReproducible(t *testing.T) {
	store, be := newMemStore(t)
	// total says 3 but one accession 404s (no model) -> fetched 2 of 3 -> BestEffort.
	d := newE2EDoer()
	d.set("GET", searchFirstURL, 200, loadFixture(t, "ebi_3ids.json"), ebiHdr("3", "76.40", "1000000"))
	d.set("GET", predURL("A0A0C5B5G6"), 200, loadFixture(t, "pred_A0A0C5B5G6.json"), nil)
	d.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	d.set("GET", predURL("P00520"), 404, loadFixture(t, "nomodel_404.json"), nil)
	src := alphafoldSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"alphafold": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"}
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
// Total above the 1e6 retrievable-hits ceiling -> BestEffort (un-walkable).
// ---------------------------------------------------------------------------

func TestAlphaFold_CeilingExceeded_BestEffort(t *testing.T) {
	store, be := newMemStore(t)
	d := newE2EDoer()
	// hitCount/total far above the retrievable ceiling: index un-walkable to completion.
	d.set("GET", searchFirstURL, 200, loadFixture(t, "ebi_3ids.json"), ebiHdr("9000000", "76.40", "1000000"))
	src := alphafoldSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"alphafold": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Completeness.State != contract.BestEffortState {
		t.Fatalf("total above the retrievable ceiling must be BestEffort, got %s", m.Completeness.State)
	}
	if m.Reproducible {
		t.Fatal("a ceiling-exceeded result must be reproducible:false")
	}
	if keys, _ := be.List(nil); len(keys) != 0 {
		t.Fatalf("ceiling-exceeded result must NOT materialize; store has %d objects", len(keys))
	}
}

// ---------------------------------------------------------------------------
// GetByID: a get of present accessions (no search) materializes and reproduces.
// ---------------------------------------------------------------------------

func TestAlphaFold_GetByID_Reproduces(t *testing.T) {
	store, _ := newMemStore(t)
	d := newE2EDoer()
	d.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	src := alphafoldSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"alphafold": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "alphafold", Operation: "get", IDs: []string{"P69905"}}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve get: %v", err)
	}
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("get of a present id must be Complete(1,1), got %s", m.Completeness.State)
	}
	if !m.Reproducible {
		t.Fatal("get of a present id over an L2 CC-BY source must be reproducible")
	}
	// No EBI index on the get path; SourceVersion is the model release date alone.
	if m.Sources[0].SourceVersion != "2025-08-01T00:00:00Z" {
		t.Fatalf("get path SourceVersion must be the model release date, got %q", m.Sources[0].SourceVersion)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify get manifest: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Attribution: the materialized manifest carries the CC-BY attribution string and
// Verify re-derives it (license drift would be ErrLicenseDrift).
// ---------------------------------------------------------------------------

func TestAlphaFold_Attribution_EmbeddedAndAttested(t *testing.T) {
	store, _ := newMemStore(t)
	src := alphafoldSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"alphafold": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	const wantAttr = "AlphaFold DB (https://alphafold.ebi.ac.uk), EMBL-EBI/Google DeepMind, CC BY 4.0."
	if got := m.Sources[0].License.Attribution; got != wantAttr {
		t.Fatalf("manifest must carry the CC-BY attribution, got %q", got)
	}
	if m.Sources[0].License.SPDX != "CC-BY-4.0" {
		t.Fatalf("manifest license SPDX = %q, want CC-BY-4.0", m.Sources[0].License.SPDX)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify must re-derive and attest the attribution: %v", err)
	}
}
