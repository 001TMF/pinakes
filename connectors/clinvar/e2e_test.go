package clinvar_test

// End-to-end byte-identical reproducibility gate for the ClinVar connector.
// This suite clones the PDB/UniProt/ncbi-protein e2e harness (newMemStore,
// testGovernor, memBackend.poison, the byte-identical-twice assertions) and drives
// the REAL clinvar.Connector over a fake httpDoer that serves recorded testdata.
// Zero network; runnable in CI.
//
// Like ncbi-protein, ClinVar's authoritative total (esearch count) lives in a JSON
// BODY; unlike it, the source version (the ClinVar ReleaseDate) lives in a gzipped
// release-header BODY on a SECOND host. Both are body-driven, so the PDB/ncbi-protein
// body-only doer shape carries over (with the eutils + ftp routing).
//
// It proves the load-bearing promise: a fresh L2 Complete search is materialized
// into a content-addressed snapshot, the manifest is reproducible, Resolve twice
// yields an identical LogicalRecordHash AND SnapshotVersion, a pinned read does
// not re-hit upstream, Verify passes (re-deriving the ReleaseDate SourceVersion), a
// poisoned store is refused with ErrCorrupt, and a best-effort (downgraded,
// missing-id) result is never materialized. The golden hash is pinned in
// testdata/expected_hash.txt (env-gated regen via CLINVAR_UPDATE_GOLDEN=1).

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/connectors/clinvar"
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
	"github.com/pinakes/pinakes/engine/snapshot"
)

// ---------------------------------------------------------------------------
// Fake httpDoer (external-package copy; serves recorded testdata, body-driven).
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

const (
	eutilsBase  = "https://eutils.ncbi.nlm.nih.gov"
	ftpBase     = "https://ftp.ncbi.nlm.nih.gov"
	releaseFile = "/pub/clinvar/xml/ClinVarVCVRelease_00-latest.xml.gz"
	releaseDate = "2026-05-30"
)

// esearchURL/efetchURL/releaseURL mirror the connector's URL construction so a
// test registers fake routes under the precise key the connector requests.
// url.Values.Encode sorts keys alphabetically; is_variationid is appended raw.
func esearchURL(term string, retstart, retmax int64) string {
	v := url.Values{}
	v.Set("db", "clinvar")
	v.Set("term", term)
	v.Set("retmode", "json")
	v.Set("retstart", strconv.FormatInt(retstart, 10))
	v.Set("retmax", strconv.FormatInt(retmax, 10))
	return eutilsBase + "/entrez/eutils/esearch.fcgi?" + v.Encode()
}

func efetchURL(id string) string {
	v := url.Values{}
	v.Set("db", "clinvar")
	v.Set("id", id)
	v.Set("rettype", "vcv")
	v.Set("retmode", "xml")
	return eutilsBase + "/entrez/eutils/efetch.fcgi?" + v.Encode() + "&is_variationid"
}

func releaseURL() string { return ftpBase + releaseFile }

func e2eSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "clinvar",
		Domain:   "variants",
		Maturity: "L2",
		Endpoints: map[string]string{
			"eutils": "https://eutils.ncbi.nlm.nih.gov",
			"ftp":    "https://ftp.ncbi.nlm.nih.gov",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 3, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"clinvar_vcv", "clinvar_variationid"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 500},
		Outputs:    []string{"json", "xml"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "release", Hash: "sha256"},
		Plugin:     "connectors/clinvar/clinvar.go",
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

// clinvarSource builds the resolver.Source the wiring layer would build: the real
// clinvar.Connector over the fake doer, with the spec's maturity and license.
func clinvarSource(t *testing.T, doer *e2eDoer) resolver.Source {
	t.Helper()
	spec := e2eSpec()
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}
	maturity, ok := contract.ParseMaturityLevel(spec.Maturity)
	if !ok {
		t.Fatalf("parse maturity %q", spec.Maturity)
	}
	conn, err := clinvar.New(spec, doer)
	if err != nil {
		t.Fatalf("clinvar.New: %v", err)
	}
	return resolver.Source{
		ID:                   "clinvar",
		Connector:            conn,
		Maturity:             maturity,
		License:              spec.ContractLicense(),
		ConnectorSpecVersion: "clinvar/1.0.0",
	}
}

// completeDoer serves the happy Complete search path: the release header (served
// for both the start and end reads), a single esearch page listing both
// VariationIDs in DESCENDING server order (count=2), and both efetch VCV bodies.
func completeDoer(t *testing.T, term string) *e2eDoer {
	d := newE2EDoer()
	d.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"))
	d.set("GET", esearchURL(term, 0, 500), 200, loadFixture(t, "esearch_2ids.json"))
	d.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"))
	d.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"))
	return d
}

const hfeTerm = "HFE[gene]"

func hfeSearch() contract.NormalizedQuery {
	return contract.NormalizedQuery{SourceID: "clinvar", Operation: "search",
		Filters: []contract.Filter{{Field: "gene", Operator: "eq", Value: "HFE"}}}
}

// ---------------------------------------------------------------------------
// Keystone end-to-end: materialized, reproducible, Verify passes.
// ---------------------------------------------------------------------------

func TestClinVar_Keystone_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	src := clinvarSource(t, completeDoer(t, hfeTerm))
	r := resolver.NewResolver(map[string]resolver.Source{"clinvar": src}, testGovernor(), store, nil, testEngineVersion)

	nr, m, err := r.Resolve(context.Background(), hfeSearch())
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
	// SourceVersion is the ClinVar ReleaseDate, baked into the snapshot.
	if m.Sources[0].SourceVersion != releaseDate {
		t.Fatalf("manifest source version must be the ClinVar ReleaseDate %q, got %q", releaseDate, m.Sources[0].SourceVersion)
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

func TestClinVar_Determinism_ByteIdentical(t *testing.T) {
	store, _ := newMemStore(t)
	doer := completeDoer(t, hfeTerm)
	src := clinvarSource(t, doer)
	r := resolver.NewResolver(map[string]resolver.Source{"clinvar": src}, testGovernor(), store, nil, testEngineVersion)

	_, m1, err := r.Resolve(context.Background(), hfeSearch())
	if err != nil {
		t.Fatalf("Resolve #1: %v", err)
	}
	_, m2, err := r.Resolve(context.Background(), hfeSearch())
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
	// the connector, the serializer, or a fixture is caught loudly. Set
	// CLINVAR_UPDATE_GOLDEN=1 to regenerate after an intentional change.
	goldenPath := filepath.Join("testdata", "expected_hash.txt")
	if os.Getenv("CLINVAR_UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(goldenPath, []byte(m1.LogicalRecordHash+"\n"), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden hash (run with CLINVAR_UPDATE_GOLDEN=1 to create): %v", err)
	}
	want := strings.TrimSpace(string(golden))
	if want != m1.LogicalRecordHash {
		t.Fatalf("golden hash drift: manifest=%q golden=%q", m1.LogicalRecordHash, want)
	}

	// Pinned read of the materialized version: same hash, NO new upstream call.
	before := doer.callCount()
	pin := hfeSearch()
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
// Multi-page walk end-to-end: a 2-page esearch walk collects all records and
// materializes the SAME content (and hash) as the single-page form — the esearch
// pagination machinery never touches the RawRecord, so the hash is the golden.
// ---------------------------------------------------------------------------

func TestClinVar_MultiPageWalk_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	d := newE2EDoer()
	d.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"))
	// page size 1 forces a two-page esearch walk over the count=2 result set.
	d.set("GET", esearchURL(hfeTerm, 0, 1), 200, loadFixture(t, "esearch_page1.json"))
	d.set("GET", esearchURL(hfeTerm, 1, 1), 200, loadFixture(t, "esearch_page2.json"))
	d.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"))
	d.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"))

	spec := e2eSpec()
	spec.Pagination.PageSize = 1
	conn, err := clinvar.New(spec, d)
	if err != nil {
		t.Fatalf("clinvar.New: %v", err)
	}
	src := resolver.Source{ID: "clinvar", Connector: conn,
		Maturity: contract.L2Normalized, License: spec.ContractLicense(), ConnectorSpecVersion: "clinvar/1.0.0"}
	r := resolver.NewResolver(map[string]resolver.Source{"clinvar": src}, testGovernor(), store, nil, testEngineVersion)

	nr, m, err := r.Resolve(context.Background(), hfeSearch())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("a 2-page walk must reconcile Complete, got %s (%s)", m.Completeness.State, m.Completeness.Reason)
	}
	if len(nr.Records) != 2 {
		t.Fatalf("multi-page walk must collect both records, got %d", len(nr.Records))
	}
	golden, err := os.ReadFile(filepath.Join("testdata", "expected_hash.txt"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if want := strings.TrimSpace(string(golden)); want != m.LogicalRecordHash {
		t.Fatalf("multi-page-walk hash %q != golden %q (the esearch idlist/pagination must not affect the hash)", m.LogicalRecordHash, want)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify multi-page-walk manifest: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Verify refuses a tampered (poisoned) store with ErrCorrupt.
// ---------------------------------------------------------------------------

func TestClinVar_VerifyRefusesTamper(t *testing.T) {
	store, be := newMemStore(t)
	src := clinvarSource(t, completeDoer(t, hfeTerm))
	r := resolver.NewResolver(map[string]resolver.Source{"clinvar": src}, testGovernor(), store, nil, testEngineVersion)

	_, m, err := r.Resolve(context.Background(), hfeSearch())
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
	pin := hfeSearch()
	pin.SnapshotVersion = m.Sources[0].SnapshotVersion
	if _, _, err := r.Resolve(context.Background(), pin); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("pinned Resolve of a poisoned snapshot must surface ErrCorrupt, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Best-effort (missing-id) result is never materialized / never reproducible.
// A VariationID efetch returns 200 + empty <ClinVarResult-Set><set/> (no archive)
// -> skipped -> fetched 1 of 2 -> BestEffort -> served live, no snapshot, Verify
// -> ErrNotReproducible.
// ---------------------------------------------------------------------------

func TestClinVar_MissingID_BestEffortNotReproducible(t *testing.T) {
	store, be := newMemStore(t)
	d := newE2EDoer()
	d.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"))
	d.set("GET", esearchURL(hfeTerm, 0, 500), 200, loadFixture(t, "esearch_2ids.json"))
	d.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"))
	// 18180 -> 200 with empty <ClinVarResult-Set><set/> (no <VariationArchive>).
	d.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_missing.xml"))
	src := clinvarSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"clinvar": src}, testGovernor(), store, nil, testEngineVersion)

	_, m, err := r.Resolve(context.Background(), hfeSearch())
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
// GetByID: a get by VCV accession (no search) materializes and reproduces,
// proving the get/resolve branch + VCV->VariationID coercion is wired through the
// resolver end to end.
// ---------------------------------------------------------------------------

func TestClinVar_GetByVCV_Reproduces(t *testing.T) {
	store, _ := newMemStore(t)
	d := newE2EDoer()
	d.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"))
	d.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"))
	src := clinvarSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"clinvar": src}, testGovernor(), store, nil, testEngineVersion)

	// get by the VCV accession form — the connector coerces it to VariationID 14.
	q := contract.NormalizedQuery{SourceID: "clinvar", Operation: "get", IDs: []string{"VCV000000014"}}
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
	if m.Sources[0].SourceVersion != releaseDate {
		t.Fatalf("get path must capture the ClinVar ReleaseDate, got %q", m.Sources[0].SourceVersion)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify get manifest: %v", err)
	}
}
