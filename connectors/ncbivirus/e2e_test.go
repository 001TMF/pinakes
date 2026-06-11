package ncbivirus_test

// End-to-end byte-identical reproducibility gate for the NCBI Virus connector. This
// suite clones the UniProt/PDB e2e harness (newMemStore, testGovernor,
// memBackend.poison, the byte-identical-twice assertions) and drives the REAL
// ncbivirus.Connector over a HEADER-AWARE fake httpDoer that serves recorded testdata.
// Zero network; runnable in CI.
//
// The header-aware doer is REQUIRED: NCBI Virus's authoritative total
// (x-ncbi-total-count), source version (x-datasets-version), and pagination
// continuation token (x-ncbi-next-page-token) all live in RESPONSE HEADERS, not the
// body, so the e2e doer must set them.
//
// It proves the load-bearing promise: a fresh L2 Complete query (a refseq-style small
// taxon scoped to exactly the three captured accessions) is materialized into a
// content-addressed snapshot, the manifest is reproducible, Resolve twice yields an
// identical LogicalRecordHash AND SnapshotVersion, a pinned read does not re-hit
// upstream, Verify passes (re-deriving the CC0 license and the header-derived
// datasets version), a poisoned store is refused with ErrCorrupt, a best-effort
// (downgraded) result is never materialized, and a token-walk over two pages
// materializes the SAME content as the single-page form (the token never affects the
// hash).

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
	"github.com/pinakes/pinakes/connectors/ncbivirus"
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
	headers map[string]string // x-ncbi-total-count / x-ncbi-next-page-token / x-datasets-version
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
			Body: noBody("unrouted " + req.Method + " " + req.URL.String())}, nil
	}
	hdr := http.Header{}
	for k, v := range r.headers {
		hdr.Set(k, v)
	}
	if r.status == http.StatusNoContent {
		return &http.Response{StatusCode: r.status, Header: hdr, Body: noBody("")}, nil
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

const restBase = "https://api.ncbi.nlm.nih.gov"

func reportURL(id string) string {
	return restBase + "/datasets/v2/virus/accession/" + id + "/dataset_report"
}

// listURL is the exact first-page dataset_report list URL the connector forms from a
// single organism_taxon_id filter at the default page size. url.Values.Encode sorts
// keys alphabetically.
const listURL = restBase + "/datasets/v2/virus/taxon/2697049/dataset_report?page_size=1000"

func e2eSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "ncbi-virus",
		Domain:   "viruses",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://api.ncbi.nlm.nih.gov",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"ncbi_nucleotide", "taxon"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "token", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json", "fasta"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "datasets_version", Hash: "sha256"},
		Plugin:     "connectors/ncbivirus/ncbivirus.go",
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

// ncbiVirusSource builds the resolver.Source the wiring layer would build: the real
// ncbivirus.Connector over the fake doer, with the spec's maturity and license.
func ncbiVirusSource(t *testing.T, doer *e2eDoer) resolver.Source {
	t.Helper()
	spec := e2eSpec()
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}
	maturity, ok := contract.ParseMaturityLevel(spec.Maturity)
	if !ok {
		t.Fatalf("parse maturity %q", spec.Maturity)
	}
	conn, err := ncbivirus.New(spec, doer)
	if err != nil {
		t.Fatalf("ncbivirus.New: %v", err)
	}
	return resolver.Source{
		ID:                   "ncbi-virus",
		Connector:            conn,
		Maturity:             maturity,
		License:              spec.ContractLicense(),
		ConnectorSpecVersion: "ncbi-virus/1.0.0",
	}
}

// hdr builds the response-header map an NCBI Virus page carries.
func hdr(total, token, version string) map[string]string {
	h := map[string]string{}
	if total != "" {
		h["X-Ncbi-Total-Count"] = total
	}
	if token != "" {
		h["X-Ncbi-Next-Page-Token"] = token
	}
	if version != "" {
		h["X-Datasets-Version"] = version
	}
	return h
}

// completeDoer serves a single list page (all three accessions, with the
// authoritative total + version on the headers) plus all three report bodies — the
// happy Complete path the determinism gate exercises.
func completeDoer(t *testing.T) *e2eDoer {
	d := newE2EDoer()
	d.set("GET", listURL, 200, loadFixture(t, "list_3ids.ndjson"), hdr("3", "", "18.30.1"))
	d.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	d.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	d.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	return d
}

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "organism_taxon_id", Operator: "eq", Value: "2697049"}},
	}
}

// ---------------------------------------------------------------------------
// Keystone end-to-end: materialized, reproducible, Verify passes.
// ---------------------------------------------------------------------------

func TestNCBIVirus_Keystone_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	src := ncbiVirusSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"ncbi-virus": src}, testGovernor(), store, nil, testEngineVersion)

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
	// SourceVersion is the x-datasets-version header, baked into the snapshot.
	if m.Sources[0].SourceVersion != "18.30.1" {
		t.Fatalf("manifest source version must be the x-datasets-version header, got %q", m.Sources[0].SourceVersion)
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

func TestNCBIVirus_Determinism_ByteIdentical(t *testing.T) {
	store, _ := newMemStore(t)
	doer := completeDoer(t)
	src := ncbiVirusSource(t, doer)
	r := resolver.NewResolver(map[string]resolver.Source{"ncbi-virus": src}, testGovernor(), store, nil, testEngineVersion)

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

	// Golden hash: pinned in testdata/expected_hash.txt so an accidental change to the
	// connector, the serializer, or a fixture is caught loudly. Set
	// NCBIVIRUS_UPDATE_GOLDEN=1 to regenerate after an intentional change.
	goldenPath := filepath.Join("testdata", "expected_hash.txt")
	if os.Getenv("NCBIVIRUS_UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(goldenPath, []byte(m1.LogicalRecordHash+"\n"), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden hash (run with NCBIVIRUS_UPDATE_GOLDEN=1 to create): %v", err)
	}
	want := strings.TrimSpace(string(golden))
	if want != m1.LogicalRecordHash {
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
// Token walk end-to-end: a 2-page list (page1 has a next token, page2 does not)
// collects all records and materializes the SAME content as the single-page form.
// ---------------------------------------------------------------------------

func TestNCBIVirus_TokenWalk_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	d := newE2EDoer()
	// page1 carries a next-page token; the connector appends it as &page_token= and
	// follows it verbatim. The list/page order is the server's (release-date desc); the
	// connector re-sorts before hashing.
	page2URL := listURL + "&page_token=TOKEN2"
	d.set("GET", listURL, 200, loadFixture(t, "list_page1.ndjson"), hdr("3", "TOKEN2", "18.30.1"))
	d.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("3", "", "18.30.1"))
	d.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	d.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	d.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	src := ncbiVirusSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"ncbi-virus": src}, testGovernor(), store, nil, testEngineVersion)

	nr, m, err := r.Resolve(context.Background(), searchQuery())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("a 2-page token walk must reconcile Complete, got %s (%s)", m.Completeness.State, m.Completeness.Reason)
	}
	if len(nr.Records) != 3 {
		t.Fatalf("token walk must collect all records, got %d", len(nr.Records))
	}
	// The 2-page walk must materialize the SAME content as the single-page form (the
	// token is never part of the RawRecord), so the hash is identical to the golden.
	golden, err := os.ReadFile(filepath.Join("testdata", "expected_hash.txt"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if want := strings.TrimSpace(string(golden)); want != m.LogicalRecordHash {
		t.Fatalf("token-walk hash %q != golden %q (token must not affect the hash)", m.LogicalRecordHash, want)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify token-walk manifest: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Verify refuses a tampered (poisoned) store with ErrCorrupt.
// ---------------------------------------------------------------------------

func TestNCBIVirus_VerifyRefusesTamper(t *testing.T) {
	store, be := newMemStore(t)
	src := ncbiVirusSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"ncbi-virus": src}, testGovernor(), store, nil, testEngineVersion)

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
// ---------------------------------------------------------------------------

func TestNCBIVirus_BestEffortNotReproducible(t *testing.T) {
	store, be := newMemStore(t)
	// x-ncbi-total-count says 3 but one accession 404s -> fetched 2 of 3 -> BestEffort.
	d := newE2EDoer()
	d.set("GET", listURL, 200, loadFixture(t, "list_3ids.ndjson"), hdr("3", "", "18.30.1"))
	d.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	d.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	d.set("GET", reportURL("NC_001498.1"), 404, nil, nil)
	src := ncbiVirusSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"ncbi-virus": src}, testGovernor(), store, nil, testEngineVersion)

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
// GetByID: a get of present accessions (no list) materializes and reproduces,
// proving the get/resolve branch is wired through the resolver end to end.
// ---------------------------------------------------------------------------

func TestNCBIVirus_GetByID_Reproduces(t *testing.T) {
	store, _ := newMemStore(t)
	d := newE2EDoer()
	d.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	src := ncbiVirusSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"ncbi-virus": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "ncbi-virus", Operation: "get", IDs: []string{"NC_045512.2"}}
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
	if m.Sources[0].SourceVersion != "18.30.1" {
		t.Fatalf("get path must capture the x-datasets-version header, got %q", m.Sources[0].SourceVersion)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify get manifest: %v", err)
	}
}

// ---------------------------------------------------------------------------
// License: CC0 carries no attribution obligation; the materialized manifest still
// re-derives its license cleanly and Verify attests it (drift would be ErrLicenseDrift).
// ---------------------------------------------------------------------------

func TestNCBIVirus_License_CC0Attested(t *testing.T) {
	store, _ := newMemStore(t)
	src := ncbiVirusSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"ncbi-virus": src}, testGovernor(), store, nil, testEngineVersion)

	_, m, err := r.Resolve(context.Background(), searchQuery())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Sources[0].License.SPDX != "CC0-1.0" {
		t.Fatalf("manifest license SPDX = %q, want CC0-1.0", m.Sources[0].License.SPDX)
	}
	if m.Sources[0].License.Attribution != "" {
		t.Fatalf("CC0 must carry no attribution, got %q", m.Sources[0].License.Attribution)
	}
	if m.Sources[0].License.Posture != contract.HostServe {
		t.Fatalf("CC0 redistribute must yield HostServe posture, got %s", m.Sources[0].License.Posture)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify must re-derive and attest the CC0 license: %v", err)
	}
}
