package uniprot_test

// End-to-end byte-identical reproducibility gate for the UniProt connector. This
// suite clones the PDB e2e harness (newMemStore, testGovernor, memBackend.poison,
// the byte-identical-twice assertions) and drives the REAL uniprot.Connector over
// a HEADER-AWARE fake httpDoer that serves recorded testdata. Zero network;
// runnable in CI.
//
// The header-aware doer is a REQUIRED divergence from PDB's e2e doer: UniProt's
// authoritative total (X-Total-Results), source version (X-UniProt-Release), and
// pagination cursor (Link rel="next") all live in RESPONSE HEADERS, not the body,
// so the e2e doer must set them.
//
// It proves the load-bearing promise: a fresh L2 Complete query is materialized
// into a content-addressed snapshot, the manifest is reproducible, Resolve twice
// yields an identical LogicalRecordHash AND SnapshotVersion, a pinned read does
// not re-hit upstream, Verify passes (re-deriving the CC-BY attribution and the
// header-derived release), a poisoned store is refused with ErrCorrupt, and a
// best-effort (downgraded) result is never materialized.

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
	"github.com/pinakes/pinakes/connectors/uniprot"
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
	headers map[string]string // X-Total-Results / X-UniProt-Release / Link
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

const restBase = "https://rest.uniprot.org"

func entryURL(id string) string { return restBase + "/uniprotkb/" + id + ".json" }

// searchFirstURL is the exact first-page search URL the connector forms from an
// empty (match-all) filter set at the default page size. It mirrors
// Connector.buildSearchURL: url.Values.Encode sorts keys alphabetically, so the
// key order here is cursor(absent)/fields/format/query/size/sort.
const searchFirstURL = restBase + "/uniprotkb/search?fields=accession&format=json&query=%2A&size=500&sort=accession+asc"

func e2eSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "uniprot",
		Domain:   "proteins",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://rest.uniprot.org",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 10, Burst: 20, On429: "backoff"},
		Identifiers:   []string{"uniprot"},
		License: connectors.LicenseSpec{
			SPDX: "CC-BY-4.0", Redistribute: true, Snapshot: true, Copyleft: false,
			Attribution: "Data from UniProt (https://www.uniprot.org), licensed CC BY 4.0.",
		},
		Pagination: connectors.PaginationSpec{Style: "cursor", ReconcileCount: true, PageSize: 500},
		Outputs:    []string{"json", "fasta"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "release", Hash: "sha256"},
		Plugin:     "connectors/uniprot/uniprot.go",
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

// uniprotSource builds the resolver.Source the wiring layer would build: the real
// uniprot.Connector over the fake doer, with the spec's maturity and license.
func uniprotSource(t *testing.T, doer *e2eDoer) resolver.Source {
	t.Helper()
	spec := e2eSpec()
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}
	maturity, ok := contract.ParseMaturityLevel(spec.Maturity)
	if !ok {
		t.Fatalf("parse maturity %q", spec.Maturity)
	}
	conn, err := uniprot.New(spec, doer)
	if err != nil {
		t.Fatalf("uniprot.New: %v", err)
	}
	return resolver.Source{
		ID:                   "uniprot",
		Connector:            conn,
		Maturity:             maturity,
		License:              spec.ContractLicense(),
		ConnectorSpecVersion: "uniprot/1.0.0",
	}
}

// hdr builds the response-header map a UniProt page carries.
func hdr(total, release, link string) map[string]string {
	h := map[string]string{}
	if total != "" {
		h["X-Total-Results"] = total
	}
	if release != "" {
		h["X-UniProt-Release"] = release
	}
	if link != "" {
		h["Link"] = link
	}
	return h
}

// completeDoer serves a single search page (both accessions, with the
// authoritative total + release on the headers) plus both entry bodies — the
// happy Complete path the determinism gate exercises.
func completeDoer(t *testing.T) *e2eDoer {
	d := newE2EDoer()
	d.set("GET", searchFirstURL, 200, loadFixture(t, "search_2ids.json"), hdr("2", "2026_02", ""))
	d.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_02", ""))
	d.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	return d
}

// ---------------------------------------------------------------------------
// Keystone end-to-end: materialized, reproducible, Verify passes.
// ---------------------------------------------------------------------------

func TestUniProt_Keystone_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	src := uniprotSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"uniprot": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"}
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
	// SourceVersion is the X-UniProt-Release header, baked into the snapshot.
	if m.Sources[0].SourceVersion != "2026_02" {
		t.Fatalf("manifest source version must be the X-UniProt-Release header, got %q", m.Sources[0].SourceVersion)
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

func TestUniProt_Determinism_ByteIdentical(t *testing.T) {
	store, _ := newMemStore(t)
	doer := completeDoer(t)
	src := uniprotSource(t, doer)
	r := resolver.NewResolver(map[string]resolver.Source{"uniprot": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"}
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
	// the connector, the serializer, or a fixture is caught loudly. Set
	// UNIPROT_UPDATE_GOLDEN=1 to regenerate after an intentional change.
	goldenPath := filepath.Join("testdata", "expected_hash.txt")
	if os.Getenv("UNIPROT_UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(goldenPath, []byte(m1.LogicalRecordHash+"\n"), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden hash (run with UNIPROT_UPDATE_GOLDEN=1 to create): %v", err)
	}
	want := strings.TrimSpace(string(golden))
	if want != m1.LogicalRecordHash {
		t.Fatalf("golden hash drift: manifest=%q golden=%q", m1.LogicalRecordHash, want)
	}

	// Pinned read of the materialized version: same hash, NO new upstream call.
	before := doer.callCount()
	pin := contract.NormalizedQuery{SourceID: "uniprot", Operation: "search", SnapshotVersion: m1.Sources[0].SnapshotVersion}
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
// Cursor walk end-to-end: a 2-page search (page1 has Link rel=next, page2 does
// not) collects all records and materializes a reproducible snapshot.
// ---------------------------------------------------------------------------

func TestUniProt_CursorWalk_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	d := newE2EDoer()
	// The connector forms searchFirstURL for the first page; the Link header points
	// at page2's exact URL (with a cursor), which the connector follows verbatim.
	next := restBase + "/uniprotkb/search?cursor=PAGE2TOKEN&fields=accession&format=json&query=%2A&size=500&sort=accession+asc"
	d.set("GET", searchFirstURL, 200, loadFixture(t, "search_page1.json"), hdr("2", "2026_02", "<"+next+">; rel=\"next\""))
	d.set("GET", next, 200, loadFixture(t, "search_page2.json"), hdr("2", "2026_02", ""))
	d.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_02", ""))
	d.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	src := uniprotSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"uniprot": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"}
	nr, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("a 2-page cursor walk must reconcile Complete, got %s (%s)", m.Completeness.State, m.Completeness.Reason)
	}
	if len(nr.Records) != 2 {
		t.Fatalf("cursor walk must collect both records, got %d", len(nr.Records))
	}
	// The 2-page walk must materialize the SAME content as the single-page form
	// (the body cursor is never part of the RawRecord), so the hash is identical to
	// the golden.
	golden, err := os.ReadFile(filepath.Join("testdata", "expected_hash.txt"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if want := strings.TrimSpace(string(golden)); want != m.LogicalRecordHash {
		t.Fatalf("cursor-walk hash %q != golden %q (cursor token must not affect the hash)", m.LogicalRecordHash, want)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify cursor-walk manifest: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Verify refuses a tampered (poisoned) store with ErrCorrupt.
// ---------------------------------------------------------------------------

func TestUniProt_VerifyRefusesTamper(t *testing.T) {
	store, be := newMemStore(t)
	src := uniprotSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"uniprot": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"}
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
	pin := contract.NormalizedQuery{SourceID: "uniprot", Operation: "search", SnapshotVersion: m.Sources[0].SnapshotVersion}
	if _, _, err := r.Resolve(context.Background(), pin); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("pinned Resolve of a poisoned snapshot must surface ErrCorrupt, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Best-effort (downgraded) result is never materialized / never reproducible.
// ---------------------------------------------------------------------------

func TestUniProt_BestEffortNotReproducible(t *testing.T) {
	store, be := newMemStore(t)
	// X-Total-Results says 2 but one accession 404s -> fetched 1 of 2 -> BestEffort.
	d := newE2EDoer()
	d.set("GET", searchFirstURL, 200, loadFixture(t, "search_2ids.json"), hdr("2", "2026_02", ""))
	d.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	d.set("GET", entryURL("A0A0C5B5G6"), 404, nil, nil)
	src := uniprotSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"uniprot": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"}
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
// GetByID: a get of present accessions (no search) materializes and reproduces,
// proving the get/resolve branch is wired through the resolver end to end.
// ---------------------------------------------------------------------------

func TestUniProt_GetByID_Reproduces(t *testing.T) {
	store, _ := newMemStore(t)
	d := newE2EDoer()
	d.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	src := uniprotSource(t, d)
	r := resolver.NewResolver(map[string]resolver.Source{"uniprot": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "uniprot", Operation: "get", IDs: []string{"P0DPR3"}}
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
	if m.Sources[0].SourceVersion != "2026_02" {
		t.Fatalf("get path must capture the X-UniProt-Release header, got %q", m.Sources[0].SourceVersion)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify get manifest: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Attribution: the materialized manifest carries the CC-BY attribution string and
// Verify re-derives it (license drift would be ErrLicenseDrift).
// ---------------------------------------------------------------------------

func TestUniProt_Attribution_EmbeddedAndAttested(t *testing.T) {
	store, _ := newMemStore(t)
	src := uniprotSource(t, completeDoer(t))
	r := resolver.NewResolver(map[string]resolver.Source{"uniprot": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	const wantAttr = "Data from UniProt (https://www.uniprot.org), licensed CC BY 4.0."
	if got := m.Sources[0].License.Attribution; got != wantAttr {
		t.Fatalf("manifest must carry the CC-BY attribution, got %q", got)
	}
	if m.Sources[0].License.SPDX != "CC-BY-4.0" {
		t.Fatalf("manifest license SPDX = %q, want CC-BY-4.0", m.Sources[0].License.SPDX)
	}
	// Verify re-derives the license/attribution from the registered source; a drift
	// would be ErrLicenseDrift. A clean pass attests the attribution.
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify must re-derive and attest the attribution: %v", err)
	}
}
