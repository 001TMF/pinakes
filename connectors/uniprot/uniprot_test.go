package uniprot

import (
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// uniprotSpec returns the connectors.Spec equivalent to connectors/uniprot.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative
// YAML shape is exercised in CI without adding a YAML dependency to the engine.
func uniprotSpec() connectors.Spec {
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

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(uniprotSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := uniprotSpec()
	s.Pagination.PageSize = n
	return s
}

// recordingGovernor wraps a reporting Governor and records the outcomes the
// connector reports, so tests can prove the Governor saw OutcomeThrottled /
// OutcomeFailed for the right HTTP statuses.
type recordingGovernor struct {
	mu        sync.Mutex
	outcomes  []contract.Outcome
	acquires  int
	failAfter int // if >0, the Nth acquire (1-based) returns an error
}

func (g *recordingGovernor) governor() *contract.Governor {
	return contract.NewReportingGovernor("test", func(sourceID string, weight int) (contract.ReportFunc, error) {
		g.mu.Lock()
		g.acquires++
		n := g.acquires
		g.mu.Unlock()
		if g.failAfter > 0 && n >= g.failAfter {
			return nil, errors.New("governor: budget exhausted")
		}
		return func(o contract.Outcome, _ time.Duration) {
			g.mu.Lock()
			g.outcomes = append(g.outcomes, o)
			g.mu.Unlock()
		}, nil
	})
}

func (g *recordingGovernor) saw(o contract.Outcome) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, x := range g.outcomes {
		if x == o {
			return true
		}
	}
	return false
}

// noGov is the zero-value Governor used where outcome inspection is not needed.
func noGov() *contract.Governor { return contract.NewGovernor("test", nil) }

// hdr is a tiny helper to build the response-header map a search page carries.
func hdr(total, release, link string) map[string]string {
	h := map[string]string{}
	if total != "" {
		h[headerTotal] = total
	}
	if release != "" {
		h[headerRelease] = release
	}
	if link != "" {
		h[headerLink] = link
	}
	return h
}

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := uniprotSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("uniprot spec must pass Validate: %v", err)
	}
	// CC-BY-4.0, redistribute, non-copyleft -> HostServe -> materializable.
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
	// CC-BY carries an attribution obligation; the spec must declare it.
	if s.ContractLicense().Attribution == "" {
		t.Fatal("CC-BY-4.0 spec must declare a non-empty attribution string")
	}
}

func TestSpec_MissingAttributionRejected(t *testing.T) {
	s := uniprotSpec()
	s.License.Attribution = ""
	if err := s.Validate(); err == nil {
		t.Fatal("a CC-BY source with no attribution must be rejected by Validate")
	}
}

// --- Plan: forces sort=accession asc + fields=accession, never retrieves ----

func TestPlan_ForcesDeterministicSortAndFields(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "uniprot" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateCursor || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}

	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	u, err := url.Parse(st.SearchURL)
	if err != nil {
		t.Fatalf("parse search url %q: %v", st.SearchURL, err)
	}
	q := u.Query()
	if q.Get("sort") != "accession asc" {
		t.Fatalf("expected forced sort=accession asc, got %q (url=%s)", q.Get("sort"), st.SearchURL)
	}
	if q.Get("fields") != "accession" {
		t.Fatalf("expected forced fields=accession, got %q", q.Get("fields"))
	}
	if q.Get("format") != "json" {
		t.Fatalf("expected forced format=json, got %q", q.Get("format"))
	}
	if q.Get("size") != "500" {
		t.Fatalf("expected size=500, got %q", q.Get("size"))
	}
	if q.Get("query") != "*" {
		t.Fatalf("expected match-all query *, got %q", q.Get("query"))
	}
	// No cursor at plan time — the cursor only appears later, from the Link header.
	if q.Get("cursor") != "" {
		t.Fatalf("plan search url must not carry a cursor, got %q", q.Get("cursor"))
	}
}

func TestPlan_FilterTranslatesToQueryTerms(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID:  "uniprot",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "in", Value: "9606"},
			{Field: "reviewed", Operator: "eq", Value: "true"},
		},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	u, _ := url.Parse(st.SearchURL)
	got := u.Query().Get("query")
	if got != "organism_id:9606 AND reviewed:true" {
		t.Fatalf("filter not translated to UniProt query terms: %q", got)
	}
}

func TestPlan_GetUsesIDsNoSearchURL(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "uniprot", Operation: "get", IDs: []string{"A0A0C5B5G6", "P0DPR3"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.SearchURL != "" {
		t.Fatalf("get plan must carry IDs and no search url, got ids=%v url=%q", st.IDs, st.SearchURL)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "uniprot", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
}

func TestPlan_BadOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "uniprot", Operation: "search",
		// gene supports eq, not contains.
		Filters: []contract.Filter{{Field: "gene", Operator: "contains", Value: "INS"}},
	})
	if err == nil {
		t.Fatal("a disallowed operator must be a hard error, not silently dropped")
	}
}

// --- Retrieve: complete / 204 / 404 / cursor / mutation / 429 / 500 --------

// stdSearchDoer wires a fake serving a single search page (both accessions, with
// the authoritative total + release on the headers) and both entry bodies.
func stdSearchDoer(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.set("GET", searchURL(500), 200, loadFixture(t, "search_2ids.json"),
		hdr("2", "2026_02", "")) // no Link -> single page
	f.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	return f
}

func retrievePlan(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

func TestRetrieve_CompleteReconcilesFromHeaderTotal(t *testing.T) {
	f := stdSearchDoer(t)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected reconciled 2/2, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if rs.RetrievalStartCount != 2 || rs.RetrievalEndCount != 2 {
		t.Fatalf("expected start=end=2, got start=%d end=%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
	// SourceVersion is the X-UniProt-Release header, NOT derived from the body.
	if rs.SourceVersion != "2026_02" {
		t.Fatalf("SourceVersion must be the X-UniProt-Release header, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_CursorWalkCollectsAllPages(t *testing.T) {
	f := newFakeDoer()
	// page1: lists A0A0C5B5G6, total 2, AND a Link rel="next" to page2.
	next := restBase + "/uniprotkb/search?cursor=PAGE2TOKEN&fields=accession&format=json&query=%2A&size=500&sort=accession+asc"
	f.set("GET", searchURL(500), 200, loadFixture(t, "search_page1.json"),
		hdr("2", "2026_02", "<"+next+">; rel=\"next\""))
	// page2: lists P0DPR3, total 2, NO Link -> last page.
	f.set("GET", next, 200, loadFixture(t, "search_page2.json"), hdr("2", "2026_02", ""))
	f.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a 2-page cursor walk must reconcile Complete(2,2), got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("cursor walk must collect both records, got %d", len(rs.Records))
	}
	// Order is the search-returned (sorted) order: A0A0C5B5G6 then P0DPR3.
	if rs.Records[0].SourceAccession != "A0A0C5B5G6" || rs.Records[1].SourceAccession != "P0DPR3" {
		t.Fatalf("cursor walk order not preserved: %q, %q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

func TestRetrieve_204IsZeroNotError(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(500), 204, nil, hdr("0", "2026_02", ""))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("204 must not be an error: %v", err)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected zero records, got %d", len(rs.Records))
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 0 {
		t.Fatalf("expected Complete(0,0), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
}

func TestRetrieve_404Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(500), 200, loadFixture(t, "search_2ids.json"), hdr("2", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	f.set("GET", entryURL("A0A0C5B5G6"), 404, nil, nil) // one accession missing
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404-on-one-entry result must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
}

func TestRetrieve_MidWalkTotalMutationDowngrades(t *testing.T) {
	f := newFakeDoer()
	next := restBase + "/uniprotkb/search?cursor=PAGE2&fields=accession&format=json&query=%2A&size=2&sort=accession+asc"
	// page1: total 3, lists A0A0C5B5G6, Link -> page2.
	f.set("GET", searchURL(2), 200, loadFixture(t, "search_page1.json"),
		hdr("3", "2026_02", "<"+next+">; rel=\"next\""))
	// page2: total MUTATED to 2, lists P0DPR3, no Link.
	f.set("GET", next, 200, loadFixture(t, "search_page2.json"), hdr("2", "2026_02", ""))
	f.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("mid-walk total mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if rs.RetrievalStartCount == rs.RetrievalEndCount {
		t.Fatalf("expected start != end to flag the mutation, got start=%d end=%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_MidWalkReleaseDriftDowngrades(t *testing.T) {
	f := newFakeDoer()
	next := restBase + "/uniprotkb/search?cursor=PAGE2&fields=accession&format=json&query=%2A&size=2&sort=accession+asc"
	// page1: release 2026_02, Link -> page2.
	f.set("GET", searchURL(2), 200, loadFixture(t, "search_page1.json"),
		hdr("2", "2026_02", "<"+next+">; rel=\"next\""))
	// page2: release DRIFTED to 2026_03 (a release boundary mid-walk).
	f.set("GET", next, 200, loadFixture(t, "search_page2.json"), hdr("2", "2026_03", ""))
	f.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_03", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_03", ""))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("mid-walk release drift must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "release") {
		t.Fatalf("reason should name the release drift, got %q", comp.Reason)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := stdSearchDoer(t)
	// The first search GET returns 429 (Retry-After 0 to keep the test fast), then
	// the registered 200 page.
	f.throttleThen("GET", searchURL(500), "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	_, comp, err := c.Retrieve(p, rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after throttle: %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled for the 429")
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after successful retry, got %s", comp.State)
	}
}

func TestRetrieve_500Fails(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(500), 200, loadFixture(t, "search_2ids.json"), hdr("2", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	f.set("GET", entryURL("A0A0C5B5G6"), 500, nil, nil) // hard outage on one entry
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 5xx")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := stdSearchDoer(t)
	rg := &recordingGovernor{failAfter: 1} // fail the very first acquire
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

func TestRetrieve_GetByIDPath(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "get", IDs: []string{"P0DPR3"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve get: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("get of a present id must be Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	// The get/resolve path reads the release watermark from the entry response.
	if rs.SourceVersion != "2026_02" {
		t.Fatalf("get path must capture the X-UniProt-Release from the entry response, got %q", rs.SourceVersion)
	}
}

// --- Normalize: deterministic, UseNumber-integer, slice-stable, projection -

func TestNormalize_Deterministic_UseNumber(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"A0A0C5B5G6": "entry_A0A0C5B5G6.json"})

	nr1, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	nr2, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	h1, err := canon.Hash(nr1)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	h2, _ := canon.Hash(nr2)
	if h1 != h2 {
		t.Fatalf("Normalize not deterministic: %q vs %q", h1, h2)
	}

	// sequence_length (16) and taxon_id (9606) must canonicalize as integers (the
	// UseNumber path), not floats.
	canonBytes, err := canon.Marshal(nr1)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(canonBytes)
	if !strings.Contains(s, `"sequence_length":16`) {
		t.Fatalf("sequence_length must serialize as integer 16; canon = %s", s)
	}
	if strings.Contains(s, `"sequence_length":16e0`) || strings.Contains(s, `"sequence_length":16.0`) {
		t.Fatalf("sequence_length leaked a float encoding; canon = %s", s)
	}
	if !strings.Contains(s, `"organism_taxon_id":9606`) {
		t.Fatalf("organism_taxon_id must serialize as integer 9606; canon = %s", s)
	}
}

func TestNormalize_ProjectionAndUnits(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"A0A0C5B5G6": "entry_A0A0C5B5G6.json"})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "uniprot:A0A0C5B5G6" {
		t.Fatalf("LogicalID = %q, want uniprot:A0A0C5B5G6", r.LogicalID)
	}
	if r.Units["sequence_mol_weight"] != "Da" {
		t.Fatalf("measured-quantity unit missing: %+v", r.Units)
	}
	if r.Fields["uniprotkb_id"] != "MOTSC_HUMAN" {
		t.Fatalf("uniprotkb_id projection wrong: %v", r.Fields["uniprotkb_id"])
	}
	if r.Fields["organism_scientific_name"] != "Homo sapiens" {
		t.Fatalf("organism_scientific_name projection wrong: %v", r.Fields["organism_scientific_name"])
	}
	if r.Fields["recommended_protein_name"] != "Mitochondrial-derived peptide MOTS-c" {
		t.Fatalf("recommended_protein_name projection wrong: %v", r.Fields["recommended_protein_name"])
	}
	if r.Fields["sequence_crc64"] != "361DE748426DD505" {
		t.Fatalf("sequence_crc64 projection wrong: %v", r.Fields["sequence_crc64"])
	}
	genes, _ := r.Fields["gene_names"].([]any)
	if len(genes) != 1 || genes[0] != "MT-RNR1" {
		t.Fatalf("gene_names projection wrong: %v", r.Fields["gene_names"])
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim raw body")
	}
	if nr.SchemaVersion != "proteins/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_GeneNamesSorted(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// A synthetic body with out-of-order gene names must emit them sorted, so
	// source order can never leak into the hash.
	body := []byte(`{"primaryAccession":"X1","uniProtkbId":"X_TEST","entryType":"UniProtKB reviewed (Swiss-Prot)",` +
		`"organism":{"scientificName":"Homo sapiens","taxonId":9606},` +
		`"genes":[{"geneName":{"value":"ZED"}},{"geneName":{"value":"ABE"}},{"geneName":{"value":"MID"}}],` +
		`"sequence":{"length":3,"molWeight":300,"crc64":"AA","md5":"BB"},` +
		`"entryAudit":{"firstPublicDate":"2020-01-01","lastSequenceUpdateDate":"2020-01-01","entryVersion":1,"sequenceVersion":1}}`)
	rs := contract.RecordSet{SourceID: "uniprot", Records: []contract.RawRecord{{SourceAccession: "X1", Raw: body}}}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	genes, _ := nr.Records[0].Fields["gene_names"].([]any)
	if len(genes) != 3 || genes[0] != "ABE" || genes[1] != "MID" || genes[2] != "ZED" {
		t.Fatalf("gene_names must be sorted, got %v", genes)
	}
}

func TestNormalize_MalformedMolWeightRefusedLoudly(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// A poisoned molWeight that is not a valid JSON number reaches canon as a
	// json.Number and is rejected via ErrUnsupportedType — a loud refusal, never a
	// wrong-but-stable digest.
	body := []byte(`{"primaryAccession":"X1","uniProtkbId":"X_TEST","entryType":"t",` +
		`"organism":{"scientificName":"Homo sapiens","taxonId":9606},"genes":[],` +
		`"sequence":{"length":3,"molWeight":1e400,"crc64":"AA","md5":"BB"},` +
		`"entryAudit":{"firstPublicDate":"2020-01-01","lastSequenceUpdateDate":"2020-01-01","entryVersion":1,"sequenceVersion":1}}`)
	rs := contract.RecordSet{SourceID: "uniprot", Records: []contract.RawRecord{{SourceAccession: "X1", Raw: body}}}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize itself should not error (the bad numeric surfaces at hash time): %v", err)
	}
	if _, err := canon.Hash(nr); err == nil {
		t.Fatal("a 1e400 molWeight token must be refused at hash time, not silently digested")
	} else if !errors.Is(err, canon.ErrUnsupportedType) {
		t.Fatalf("expected canon.ErrUnsupportedType from a 1e400 molWeight, got %v", err)
	}
}

func TestNormalize_DuplicateIDRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	body := loadFixture(t, "entry_P0DPR3.json")
	rs := contract.RecordSet{
		SourceID: "uniprot",
		Records: []contract.RawRecord{
			{SourceAccession: "P0DPR3", Raw: body},
			{SourceAccession: "P0DPR3", Raw: body}, // duplicate (logical_id, accession)
		},
	}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if _, err := canon.Hash(nr); !errors.Is(err, canon.ErrDuplicateRecord) {
		t.Fatalf("expected canon.ErrDuplicateRecord, got %v", err)
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{
		"A0A0C5B5G6": "entry_A0A0C5B5G6.json",
		"P0DPR3":     "entry_P0DPR3.json",
	})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

// --- FilterSemantics: hash stable, ordered, unverified ---------------------

func TestFilterSemantics_HashStable(t *testing.T) {
	c1 := newConn(t, newFakeDoer())
	c2 := newConn(t, newFakeDoer())
	s1 := c1.FilterSemantics()
	s2 := c2.FilterSemantics()
	if s1.Hash != s2.Hash {
		t.Fatalf("semantics hash not stable across New: %q vs %q", s1.Hash, s2.Hash)
	}
	if s1.Hash == "" || s1.Version != "1.0.0" {
		t.Fatalf("unexpected semantics %+v", s1)
	}
	if s1.BenchmarkVerified {
		t.Fatal("BenchmarkVerified must be false until a live BioRetrievalBench run flips it")
	}
	// The hash MUST be canon.HashBytes over the json.Marshal of the ordered rule
	// slice — recompute it independently here.
	b, _ := json.Marshal(defaultRules())
	want := canon.HashBytes(b)
	if s1.Hash != want {
		t.Fatalf("semantics hash not over the ordered rule slice: got %q want %q", s1.Hash, want)
	}
	// A change to any rule must change the hash (drift detection).
	mutated := defaultRules()
	mutated[0].UniProtField = "taxonomy_id"
	mb, _ := json.Marshal(mutated)
	if canon.HashBytes(mb) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- header parsing helpers ------------------------------------------------

func TestNextFromLink(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{`<https://rest.uniprot.org/uniprotkb/search?cursor=abc&size=2>; rel="next"`, "https://rest.uniprot.org/uniprotkb/search?cursor=abc&size=2"},
		{`<https://x/p>; rel="prev", <https://x/n>; rel="next"`, "https://x/n"},
		{`<https://x/last>; rel="last"`, ""}, // no next on the last page
	}
	for _, tc := range cases {
		if got := nextFromLink(tc.in); got != tc.want {
			t.Fatalf("nextFromLink(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestCoerceValue(t *testing.T) {
	if got := coerceValue("boolean", "Yes"); got != "true" {
		t.Fatalf("coerceValue boolean Yes -> %q, want true", got)
	}
	if got := coerceValue("boolean", "0"); got != "false" {
		t.Fatalf("coerceValue boolean 0 -> %q, want false", got)
	}
	if got := coerceValue("string", "MT-RNR1"); got != "MT-RNR1" {
		t.Fatalf("coerceValue string passthrough -> %q", got)
	}
	if got := coerceValue("integer", "9606"); got != "9606" {
		t.Fatalf("coerceValue integer passthrough -> %q", got)
	}
}

// --- adversarial cursor walk: bounded + dedup (review fixes) ----------------

// TestRetrieve_CyclicCursorTerminatesBounded proves a self-referential Link
// rel="next" cannot hang Retrieve: the cursor-cycle guard bounds the walk and the
// result downgrades to BestEffort instead of looping forever.
func TestRetrieve_CyclicCursorTerminatesBounded(t *testing.T) {
	f := newFakeDoer()
	page2 := restBase + "/uniprotkb/search?cursor=LOOP&fields=accession&format=json&query=%2A&size=500&sort=accession+asc"
	// total=100 so the distinct-count bound never fires; page2 self-references, so
	// only the cycle guard can stop the walk.
	f.set("GET", searchURL(500), 200, loadFixture(t, "search_page1.json"),
		hdr("100", "2026_02", "<"+page2+">; rel=\"next\""))
	f.set("GET", page2, 200, loadFixture(t, "search_page2.json"),
		hdr("100", "2026_02", "<"+page2+">; rel=\"next\""))
	f.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov()) // must RETURN, not hang
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a non-terminating cursor must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "cursor") {
		t.Fatalf("reason should name the runaway/cyclic cursor, got %q", comp.Reason)
	}
	if f.callCount() > 8 {
		t.Fatalf("cyclic cursor walk was not bounded: %d upstream calls", f.callCount())
	}
}

// TestRetrieve_PageBudgetBoundsWalk proves the total-derived page budget bounds a
// walk that keeps emitting distinct ids and fresh (non-cyclic) next links without
// ever reaching the authoritative total — the cycle guard cannot catch that case,
// the budget must.
func TestRetrieve_PageBudgetBoundsWalk(t *testing.T) {
	f := newFakeDoer()
	// pageSize 1, total 2 => budget = 2/1 + 2 = 4 pages. Each page advances to a new
	// cursor URL and lists nothing (0 rows) with a next link, so neither the
	// distinct-count bound nor the empty-page-no-next break fires; only the budget can.
	for i := 0; i < 12; i++ {
		this := restBase + "/uniprotkb/search?cursor=P" + strconv.Itoa(i) + "&fields=accession&format=json&query=%2A&size=1&sort=accession+asc"
		nxt := restBase + "/uniprotkb/search?cursor=P" + strconv.Itoa(i+1) + "&fields=accession&format=json&query=%2A&size=1&sort=accession+asc"
		url := this
		if i == 0 {
			url = searchURL(1)
		}
		f.set("GET", url, 200, []byte(`{"results":[]}`), hdr("2", "2026_02", "<"+nxt+">; rel=\"next\""))
	}
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a budget-exceeding walk must downgrade to BestEffort, got %s", comp.State)
	}
	if f.callCount() > 6 { // 4-page budget + slack; never the 12 routed pages
		t.Fatalf("page budget did not bound the walk: %d upstream calls", f.callCount())
	}
}

// TestRetrieve_DuplicateAccessionDowngradesNoDoubleFetch proves an opaque cursor
// that re-lists an accession across pages neither produces a false Complete nor
// fetches the duplicate twice (which canon would later reject) — it dedupes and
// downgrades to BestEffort.
func TestRetrieve_DuplicateAccessionDowngradesNoDoubleFetch(t *testing.T) {
	f := newFakeDoer()
	page2 := restBase + "/uniprotkb/search?cursor=DUP&fields=accession&format=json&query=%2A&size=500&sort=accession+asc"
	// total=2, but BOTH pages list the SAME accession (a cursor re-list).
	f.set("GET", searchURL(500), 200, loadFixture(t, "search_page2.json"),
		hdr("2", "2026_02", "<"+page2+">; rel=\"next\""))
	f.set("GET", page2, 200, loadFixture(t, "search_page2.json"), hdr("2", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a re-listed accession must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the duplicate accession must be fetched once (deduped), got %d records", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason should name the re-list, got %q", comp.Reason)
	}
}

// TestRetrieve_SearchPageReleaseIsAuthority proves the stamped SourceVersion on the
// search path is the search-page X-UniProt-Release (the documented authority), NOT
// the (noisier) last-entry header — and that a search-vs-entry release mismatch
// downgrades to BestEffort.
func TestRetrieve_SearchPageReleaseIsAuthority(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(500), 200, loadFixture(t, "search_2ids.json"), hdr("2", "2026_02", ""))
	f.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_03", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_03", ""))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if rs.SourceVersion != "2026_02" {
		t.Fatalf("search-path SourceVersion must be the search-page release (authority), got %q", rs.SourceVersion)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a search-vs-entry release mismatch must downgrade to BestEffort, got %s", comp.State)
	}
}

// TestPlan_MultiValueInFilterExpandsToOR proves a multi-value `in` filter renders a
// valid UniProt OR group, while a single value stays a bare term.
func TestPlan_MultiValueInFilterExpandsToOR(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID: "uniprot", Operation: "search",
		Filters: []contract.Filter{{Field: "organism_taxon_id", Operator: "in", Value: "9606,10090"}},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	u, _ := url.Parse(st.SearchURL)
	if got := u.Query().Get("query"); got != "(organism_id:9606 OR organism_id:10090)" {
		t.Fatalf("multi-value in must expand to an OR group, got %q", got)
	}

	q.Filters[0].Value = "9606"
	p2, _ := c.Plan(q)
	var st2 planSteps
	_ = json.Unmarshal(p2.Steps, &st2)
	u2, _ := url.Parse(st2.SearchURL)
	if got := u2.Query().Get("query"); got != "organism_id:9606" {
		t.Fatalf("single-value in must be a bare term, got %q", got)
	}
}

// TestRetrieve_UnknownTotalIsNotFalseComplete proves an absent X-Total-Results
// header (an anomalous response with zero rows) is treated as an UNKNOWN total and
// downgraded to BestEffort — NOT reported as an authoritative Complete(0,0).
func TestRetrieve_UnknownTotalIsNotFalseComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(500), 200, []byte(`{"results":[]}`), hdr("", "2026_02", "")) // no X-Total-Results
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an absent X-Total-Results must downgrade to BestEffort, not Complete(0,0); got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "authoritative") {
		t.Fatalf("reason should explain the missing authoritative total, got %q", comp.Reason)
	}
}

// TestRetrieve_MidWalkTotalReturnsToStartStillDowngrades proves an A->B->A total
// mutation (a middle page disagrees, the final page returns to the start) is caught
// by the per-page comparison, not hidden by a first-vs-last-only check.
func TestRetrieve_MidWalkTotalReturnsToStartStillDowngrades(t *testing.T) {
	f := newFakeDoer()
	p2 := restBase + "/uniprotkb/search?cursor=P2&fields=accession&format=json&query=%2A&size=1&sort=accession+asc"
	p3 := restBase + "/uniprotkb/search?cursor=P3&fields=accession&format=json&query=%2A&size=1&sort=accession+asc"
	// total 2 -> 3 -> 2: the middle page mutates and the last returns to the original.
	f.set("GET", searchURL(1), 200, []byte(`{"results":[{"primaryAccession":"A0A0C5B5G6"}]}`), hdr("2", "2026_02", "<"+p2+">; rel=\"next\""))
	f.set("GET", p2, 200, []byte(`{"results":[{"primaryAccession":"P0DPR3"}]}`), hdr("3", "2026_02", "<"+p3+">; rel=\"next\""))
	f.set("GET", p3, 200, []byte(`{"results":[]}`), hdr("2", "2026_02", ""))
	f.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an A->B->A total mutation must downgrade even though it returns to the start, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

// TestRetrieve_GetByIDDuplicateStillComplete proves a caller-supplied duplicate
// accession on the get path is benign: it dedupes to one fetch and the result stays
// Complete (NOT wrongly downgraded like a search-path cursor re-list).
func TestRetrieve_GetByIDDuplicateStillComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_02", ""))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "get", IDs: []string{"P0DPR3", "P0DPR3"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a caller-supplied duplicate id must dedupe to Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the duplicate id must be fetched once, got %d records", len(rs.Records))
	}
}

// TestRetrieve_NoSearchReleaseEntryDriftDowngrades proves that when the search
// pages carry NO X-UniProt-Release header, incoherent entry releases (the entries
// disagree among themselves) are still caught and downgrade to BestEffort — the
// release authority falls back to the first entry release rather than going
// uncompared.
func TestRetrieve_NoSearchReleaseEntryDriftDowngrades(t *testing.T) {
	f := newFakeDoer()
	// Search page reports a total but NO release header.
	f.set("GET", searchURL(500), 200, loadFixture(t, "search_2ids.json"), hdr("2", "", ""))
	// The two entries disagree on release (a release boundary between entry fetches).
	f.set("GET", entryURL("A0A0C5B5G6"), 200, loadFixture(t, "entry_A0A0C5B5G6.json"), hdr("", "2026_02", ""))
	f.set("GET", entryURL("P0DPR3"), 200, loadFixture(t, "entry_P0DPR3.json"), hdr("", "2026_03", ""))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "uniprot", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("incoherent entry releases (with no search-page release) must downgrade to BestEffort, got %s", comp.State)
	}
	// SourceVersion falls back to the first entry release, never empty.
	if rs.SourceVersion != "2026_02" {
		t.Fatalf("SourceVersion should fall back to the first entry release, got %q", rs.SourceVersion)
	}
}

// --- helpers ---------------------------------------------------------------

func rawSetFromFixtures(t *testing.T, idToFile map[string]string) contract.RecordSet {
	t.Helper()
	recs := make([]contract.RawRecord, 0, len(idToFile))
	for id, file := range idToFile {
		recs = append(recs, contract.RawRecord{SourceAccession: id, Raw: loadFixture(t, file)})
	}
	return contract.RecordSet{SourceID: "uniprot", Records: recs}
}
