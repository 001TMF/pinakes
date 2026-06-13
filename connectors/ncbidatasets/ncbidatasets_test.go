package ncbidatasets

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// geneSpec returns the connectors.Spec equivalent to specs/ncbi-datasets.yaml. It
// is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the test.
func geneSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "ncbi-datasets",
		Domain:   "genes",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://api.ncbi.nlm.nih.gov/datasets/v2",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 3, Burst: 6, On429: "backoff"},
		Identifiers:   []string{"ncbi_gene"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "cursor", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/ncbidatasets/ncbidatasets.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(geneSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := geneSpec()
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

// humanTaxon is the taxon path segment for Homo sapiens used across the fixtures.
const humanTaxon = "9606"

// noParams is the empty filter.* query map for a bare taxon search.
var noParams = map[string]string{}

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "ncbi-datasets",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "organism_taxon_id", Operator: "eq", Value: humanTaxon}},
	}
}

func retrievePlan(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := geneSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("ncbi-datasets spec must pass Validate: %v", err)
	}
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
}

// --- Plan: resolves taxon + filters, never retrieves ------------------------

func TestPlan_MapsFilterToParams_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	q := contract.NormalizedQuery{
		SourceID: "ncbi-datasets", Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: humanTaxon},
			{Field: "gene_type", Operator: "eq", Value: "PROTEIN_CODING"},
		},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "ncbi-datasets" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateCursor || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.Taxon != humanTaxon {
		t.Fatalf("organism_taxon_id not resolved to the taxon path segment: %q", st.Taxon)
	}
	if st.Query["gene_type"] != "PROTEIN_CODING" {
		t.Fatalf("gene_type not translated to the gene_type param: %v", st.Query)
	}
	if st.PageSize != 1000 || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_FilterFieldMapping(t *testing.T) {
	c := newConn(t, newFakeDoer())
	cases := []struct {
		field, value, wantParam, wantVal string
	}{
		{"gene_type", "PROTEIN_CODING", "gene_type", "PROTEIN_CODING"},
		{"symbol", "GBA1", "symbols_for_taxon", "GBA1"},
		{"tax_exact_match", "true", "tax_exact_match", "true"},
	}
	for _, tc := range cases {
		p, err := c.Plan(contract.NormalizedQuery{
			SourceID: "ncbi-datasets", Operation: "search",
			Filters: []contract.Filter{
				{Field: "organism_taxon_id", Operator: "eq", Value: humanTaxon},
				{Field: tc.field, Operator: "eq", Value: tc.value},
			},
		})
		if err != nil {
			t.Fatalf("Plan %s: %v", tc.field, err)
		}
		var st planSteps
		_ = json.Unmarshal(p.Steps, &st)
		if st.Query[tc.wantParam] != tc.wantVal {
			t.Fatalf("field %q -> %v, want %s=%q", tc.field, st.Query, tc.wantParam, tc.wantVal)
		}
	}
}

func TestPlan_GetUsesIDsNoQuery(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "ncbi-datasets", Operation: "get", IDs: []string{"9", "11"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || len(st.Query) != 0 || st.Taxon != "" {
		t.Fatalf("get plan must carry IDs and no query/taxon, got ids=%v query=%v taxon=%q", st.IDs, st.Query, st.Taxon)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ncbi-datasets", Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: humanTaxon},
			{Field: "nonsense", Operator: "eq", Value: "x"},
		},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("rejected search filter must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_MissingTaxonSearchIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// A gene search with no organism_taxon_id has no taxon path segment to scope it.
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ncbi-datasets", Operation: "search",
		Filters: []contract.Filter{{Field: "gene_type", Operator: "eq", Value: "PROTEIN_CODING"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a taxon-less gene search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ncbi-datasets", Operation: "search",
		Filters: []contract.Filter{{Field: "organism_taxon_id", Operator: "contains", Value: humanTaxon}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ncbi-datasets", Operation: "search",
		Filters: []contract.Filter{{Field: "organism_taxon_id", Operator: "eq", Value: "  "}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve: cursor walk, reconcile, downgrade, sort, get, throttle -------

func TestRetrieve_SinglePageCompleteReconciles(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "page_total3.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 || comp.AuthoritativeCount != 3 {
		t.Fatalf("expected reconciled 3/3, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if rs.RetrievalStartCount != 3 || rs.RetrievalEndCount != 3 {
		t.Fatalf("expected start=end=3, got %d/%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	// Numeric GeneID order: 9 < 11 < 100 (NOT the lexical "100","11","9").
	assertOrder(t, rs, []string{"9", "11", "100"})
	if rs.SourceVersion == "" || !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_CursorWalkAcrossTwoPagesReconcilesComplete(t *testing.T) {
	// page1 (no token): total 3, records [100, 9], next_page_token=TOKEN_PAGE2.
	// page2 (page_token=TOKEN_PAGE2): total 3, record [11], no token -> walk ends.
	// fetched 3 == total 3 -> Complete; emitted in numeric GeneID order across the
	// page boundary by the imposed client-side sort.
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "walk_page1.json"))
	f.set("GET", searchURL(humanTaxon, noParams, "TOKEN_PAGE2", 1000), 200, loadFixture(t, "walk_page2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("two-page cursor walk to total must reconcile to Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 || comp.AuthoritativeCount != 3 {
		t.Fatalf("expected 3/3, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	assertOrder(t, rs, []string{"9", "11", "100"})
	// Prove the second page was actually fetched via the next_page_token cursor.
	if !f.sawRequest("page_token=TOKEN_PAGE2") {
		t.Fatal("expected the walk to follow next_page_token to page 2")
	}
}

func TestRetrieve_TotalReachedButCursorNotExhaustedDowngrades(t *testing.T) {
	// The crux of complete-or-fail for a cursor source: page0 reports total_count 2
	// and returns 2 records [9,100] BUT still carries a next_page_token, and page1
	// reveals a 3rd record [11] — i.e. the reported total UNDER-counts. Stopping the
	// walk the moment len(raws) >= total (the old behavior) would never fetch page1
	// and would falsely return Complete(2,2), silently dropping gene 11. Draining the
	// cursor to exhaustion instead surfaces the extra record: fetched 3 != total 2 ->
	// BestEffort. This test FAILS under the early-stop-on-count behavior.
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "over_page0.json"))
	f.set("GET", searchURL(humanTaxon, noParams, "TOKEN_OVER", 1000), 200, loadFixture(t, "over_page1.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	// The walk MUST have followed the token past the reported total.
	if !f.sawRequest("page_token=TOKEN_OVER") {
		t.Fatal("walk must drain the cursor past len>=total: page1 (TOKEN_OVER) was never fetched")
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a reported total that under-counts the drained cursor must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	// All three distinct genes were collected and emitted in numeric order (never a
	// false Complete that dropped gene 11).
	if len(rs.Records) != 3 {
		t.Fatalf("expected all 3 drained records, got %d", len(rs.Records))
	}
	assertOrder(t, rs, []string{"9", "11", "100"})
}

func TestRetrieve_OutOfOrderPageForcesAscendingNumericEmit(t *testing.T) {
	// The page lists records OUT of GeneID order ([100, 9, 11]). The imposed
	// client-side ascending NUMERIC GeneID sort MUST reorder them to 9, 11, 100
	// (NOT the lexical "100","11","9"), proving invariant #3 non-vacuously (deleting
	// the sort, OR using a lexical string sort, fails it).
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "page_unsorted.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete (3/3), got %s (%s)", comp.State, comp.Reason)
	}
	assertOrder(t, rs, []string{"9", "11", "100"})
	// Guard the assertion itself: prove the input really was unsorted.
	src := string(loadFixture(t, "page_unsorted.json"))
	if strings.Index(src, `"100"`) > strings.Index(src, `"9"`) {
		t.Fatal("fixture sanity: page_unsorted.json must list gene_id 100 before gene_id 9")
	}
}

func TestRetrieve_CountMismatchDowngrades(t *testing.T) {
	// total_count 2 but only 1 record returned and no next_page_token -> fetched 1 != 2
	// -> BestEffort (an honest shortfall).
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "page_mismatch.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("fetched < total with no cursor must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
}

func TestRetrieve_UnknownTotalDowngrades(t *testing.T) {
	// No total_count field at all -> total UNKNOWN (never 0) -> BestEffort, never a
	// false Complete(0,0) or Complete(2,2).
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "page_unknown_total.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unknown total_count must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason should name the unknown total, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
}

func TestRetrieve_TotalMutationDowngrades(t *testing.T) {
	// page1 reports total 3; page2 reports total 2 (mutated mid-walk) -> BestEffort.
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "walk_page1.json"))
	f.set("GET", searchURL(humanTaxon, noParams, "TOKEN_PAGE2", 1000), 200, loadFixture(t, "mutate_page2.json")) // total 2 (mutated), fresh gene_id, no token
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a mid-walk total mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_ABATotalMutationDowngrades(t *testing.T) {
	// A->B->A: the total mutates on an INTERIOR page and then reverts to page 0's
	// value on the final page (3 -> 4 -> 3). Comparing only page 0 to the final page
	// would see 3==3 and FALSELY Complete; whole-walk stability tracking must catch the
	// transient divergence and downgrade to BestEffort. pageSize=2 makes the total-
	// derived budget (3/2+2 = 3) wide enough to reach the reverting final page.
	//
	// page0: total 3, [100, 9], token ABA_TOKEN2.
	// page1: total 4 (mutated UP), [11], token ABA_TOKEN3.
	// page2: total 3 (reverted), [] empty, no token -> walk ends.
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 2), 200, loadFixture(t, "aba_page0.json"))
	f.set("GET", searchURL(humanTaxon, noParams, "ABA_TOKEN2", 2), 200, loadFixture(t, "aba_page1.json"))
	f.set("GET", searchURL(humanTaxon, noParams, "ABA_TOKEN3", 2), 200, loadFixture(t, "aba_page2.json"))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an A->B->A total mutation must downgrade to BestEffort (never a false Complete), got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mid-walk mutation, got %q", comp.Reason)
	}
	// The interior divergence (the value B=4) must be named, not the reverted A=3.
	if !strings.Contains(comp.Reason, "3->4") {
		t.Fatalf("reason should report the divergent total (3->4), got %q", comp.Reason)
	}
	// All three distinct records still surface, deduped and ascending.
	assertOrder(t, rs, []string{"9", "11", "100"})
}

func TestRetrieve_ZeroResultIsComplete(t *testing.T) {
	// A known-zero first page (total_count 0, reports []) is a true Complete(0,0) — NOT
	// an unknown-total downgrade and NOT a false BestEffort. SourceVersion is empty
	// because there are no records to digest.
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "page_zero.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a known-zero result must be Complete(0,0), got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 0 || comp.AuthoritativeCount != 0 {
		t.Fatalf("expected reconciled 0/0, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected 0 records, got %d", len(rs.Records))
	}
	if rs.SourceVersion != "" {
		t.Fatalf("an empty record set must yield an empty SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_RelistedGeneIDDedupesAndDowngrades(t *testing.T) {
	// page1 returns [100, 9] with a token; page2 re-lists 9 then adds 11. The re-listed
	// gene_id must be (a) emitted exactly once (dedup prevents a double-count) and
	// (b) downgrade to BestEffort naming the unstable enumeration.
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "relist_page1.json"))
	f.set("GET", searchURL(humanTaxon, noParams, "RELIST_TOKEN2", 1000), 200, loadFixture(t, "relist_page2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("re-listed gene_id must be emitted exactly once (expected 3 records), got %d", len(rs.Records))
	}
	assertOrder(t, rs, []string{"9", "11", "100"})
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unstable enumeration (re-listed gene_id) must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") && !strings.Contains(comp.Reason, "unstable") {
		t.Fatalf("reason should name the re-listed/unstable enumeration, got %q", comp.Reason)
	}
}

func TestRetrieve_SearchBadQueryIsUnsatisfiable(t *testing.T) {
	// A 400 from the search endpoint is a caller-fixable bad query -> UnsatisfiableQuery
	// (422), never a 500. (Plan accepts the field; the upstream rejects the value.)
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 400, []byte("bad query"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a 400 search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "page_total3.json"))
	f.throttleThen("GET", searchURL(humanTaxon, noParams, "", 1000))
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after 429 throttle: %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled for the 429")
	}
	if rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 429 throttle must NOT be reported as OutcomeFailed (not a breaker trip)")
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after successful retry, got %s", comp.State)
	}
}

func TestRetrieve_429WithRetryAfterHonoredThenSucceeds(t *testing.T) {
	// A 429 carrying a Retry-After header (0s to stay fast) must be parsed by readBody
	// and honored by backoff, then the retry recovers and the result reconciles to
	// Complete. This exercises the readBody Retry-After parse + the backoff "d :=
	// retryAfter" branch that the header-less 429 test cannot reach.
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "page_total3.json"))
	f.throttleThenRetryAfter("GET", searchURL(humanTaxon, noParams, "", 1000), "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after Retry-After 429: %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled for the 429")
	}
	if rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 429 with Retry-After must NOT be reported as OutcomeFailed")
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after the Retry-After retry, got %s (%s)", comp.State, comp.Reason)
	}
}

func TestRetrieve_429RetryCapExhaustionFails(t *testing.T) {
	// A 429 that NEVER recovers must, after maxThrottleRetries, return a non-nil hard
	// error (not a silent drop) — and it must NOT be wrapped as ErrUnsatisfiableQuery
	// (an over-rate upstream is an internal/transient fault, not a caller-fixable
	// query). Retry-After 0 keeps the capped backoff fast across all retries.
	f := newFakeDoer()
	f.alwaysThrottle429("GET", searchURL(humanTaxon, noParams, "", 1000), "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a 429 that never recovers must surface a hard error after the retry cap")
	}
	if errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatal("a retry-exhausted 429 is a transient fault, NOT a caller-fixable 422")
	}
	if !strings.Contains(err.Error(), "throttled") {
		t.Fatalf("the exhaustion error should name the throttle, got %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled across the retries")
	}
	// maxThrottleRetries+1 attempts before giving up — bounded, never unbounded.
	if f.callCount() > maxThrottleRetries+2 {
		t.Fatalf("retry cap did not bound the 429 loop: %d upstream calls", f.callCount())
	}
}

func TestRetrieve_500Fails(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 500, nil) // hard outage (not 429)
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a non-429 5xx must surface as an error, never a silent drop")
	}
	if errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatal("a 500 is an internal fault (500), not a caller-fixable 422")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 500")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "page_total3.json"))
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Retrieve: bounded-walk termination guards (cycle guard + page budget) --

// TestRetrieve_CyclicCursorTerminatesBounded proves the page_token cycle guard
// (seenTokens) cannot let a self-referential next_page_token hang Retrieve: when a
// page's next_page_token points back at an already-walked token, the walk breaks,
// downgrades to BestEffort with a "cyclic"/"revisited" reason, and is bounded to a
// few calls (never hardPageCap). total_count is high (100) so the distinct-count
// break never fires — only the cycle guard can stop the walk.
func TestRetrieve_CyclicCursorTerminatesBounded(t *testing.T) {
	f := newFakeDoer()
	// page0 (no token): total 100, gene 100, next_page_token=CYC_T2.
	// page1 (token=CYC_T2): total 100, gene 9, next_page_token=CYC_T2 (self-loop).
	// The next iteration sees CYC_T2 already in seenTokens -> cycle break.
	f.set("GET", searchURL(humanTaxon, noParams, "", 1000), 200, loadFixture(t, "cyclic_page0.json"))
	f.set("GET", searchURL(humanTaxon, noParams, "CYC_T2", 1000), 200, loadFixture(t, "cyclic_page1.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov()) // must RETURN, not hang
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a cyclic page_token must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "cyclic") && !strings.Contains(comp.Reason, "revisited") {
		t.Fatalf("reason should name the cyclic/revisited cursor, got %q", comp.Reason)
	}
	if f.callCount() > 6 { // a handful of calls, never the hardPageCap
		t.Fatalf("cyclic cursor walk was not bounded: %d upstream calls", f.callCount())
	}
	// The two distinct genes seen before the break still surface, deduped + ascending.
	assertOrder(t, rs, []string{"9", "100"})
}

// TestRetrieve_PageBudgetBoundsWalk proves the total-derived page budget bounds a
// walk that the cycle guard CANNOT catch: every page advances to a NEW, non-cyclic
// page_token and lists 0 rows, so neither the distinct-count break (distinct stays
// 0 < total) nor the empty-page-no-token break (each page has a fresh token) fires —
// only the budget can. pageSize=1, total_count=2 => budget = 2/1 + 2 = 4 pages.
func TestRetrieve_PageBudgetBoundsWalk(t *testing.T) {
	f := newFakeDoer()
	// Register far more pages than the 4-page budget, each with a fresh forward token
	// and an empty reports array. The walk must stop at the budget, not the 12th page.
	emptyPage := func(nextToken string) []byte {
		return []byte(`{"total_count": 2, "next_page_token": "` + nextToken + `", "reports": []}`)
	}
	for i := 0; i < 12; i++ {
		token := ""
		if i > 0 {
			token = "BUD_T" + strconv.Itoa(i)
		}
		f.set("GET", searchURL(humanTaxon, noParams, token, 1), 200, emptyPage("BUD_T"+strconv.Itoa(i+1)))
	}
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov()) // must RETURN, not hang
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a budget-exceeding walk must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "budget") {
		t.Fatalf("reason should name the page budget, got %q", comp.Reason)
	}
	if f.callCount() > 6 { // 4-page budget + slack; never the 12 routed pages
		t.Fatalf("page budget did not bound the walk: %d upstream calls", f.callCount())
	}
}

// --- Retrieve: get/resolve by id -------------------------------------------

func TestRetrieve_GetByIDReconcilesComplete(t *testing.T) {
	// get by two ids: fetch /gene/id/{gene_id}/dataset_report each; authoritative
	// total = len(ids) = 2.
	f := newFakeDoer()
	f.set("GET", geneURL("9"), 200, loadFixture(t, "gene_9.json"))
	f.set("GET", geneURL("11"), 200, loadFixture(t, "gene_11.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-datasets", Operation: "get", IDs: []string{"11", "9"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("get-by-id must reconcile to Complete(2,2), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	// Emitted in ascending numeric GeneID order regardless of request order.
	assertOrder(t, rs, []string{"9", "11"})
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	id := "9"
	f := newFakeDoer()
	f.set("GET", geneURL(id), 200, loadFixture(t, "gene_9.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-datasets", Operation: "get", IDs: []string{id, id}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("benign duplicate get must dedupe to Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 record after dedupe, got %d", len(rs.Records))
	}
}

func TestRetrieve_GetByIDMissingGeneDowngrades(t *testing.T) {
	// One id resolves, the other returns an empty reports array (missing gene) -> fetched
	// 1 < authoritative 2 -> BestEffort (never a false Complete).
	f := newFakeDoer()
	f.set("GET", geneURL("9"), 200, loadFixture(t, "gene_9.json"))
	f.set("GET", geneURL("99999999"), 200, loadFixture(t, "gene_missing.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-datasets", Operation: "get", IDs: []string{"9", "99999999"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("a missing gene must not be an error: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing gene must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "9" {
		t.Fatalf("expected the one surviving gene, got %+v", rs.Records)
	}
}

func TestRetrieve_GetByID404Downgrades(t *testing.T) {
	// A 404 single-gene fetch is a missing gene (skip + downgrade), never an error.
	f := newFakeDoer()
	f.set("GET", geneURL("9"), 200, loadFixture(t, "gene_9.json"))
	f.set("GET", geneURL("88888888"), 404, []byte("not found"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-datasets", Operation: "get", IDs: []string{"9", "88888888"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("a 404 single gene must not be an error: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404 missing gene must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "9" {
		t.Fatalf("expected the one surviving gene, got %+v", rs.Records)
	}
}

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-datasets", Operation: "get", IDs: []string{"  "}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_GetByMalformedIDIsUnsatisfiable(t *testing.T) {
	// A non-blank but malformed (non-numeric) GeneID the API rejects with 400 is
	// caller-fixable -> UnsatisfiableQuery (422), never a hard 500 (parity with the
	// search bad-query path).
	f := newFakeDoer()
	f.set("GET", geneURL("not-a-number"), 400, []byte(`{"message":"Invalid GeneID"}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-datasets", Operation: "get", IDs: []string{"not-a-number"}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a malformed get id (upstream 400) must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Normalize: deterministic, key-order-immune, units ----------------------

func TestNormalize_KeyOrderPermutationDeterministic(t *testing.T) {
	// The SAME gene in two different key orders (top-level AND nested) must
	// canonicalize to byte-identical Raw and therefore an identical logical hash and
	// SourceVersion.
	accA, rawA, foundA, err := canonicalizeGeneReport(loadFixture(t, "gene_order_a.json"))
	if err != nil || !foundA {
		t.Fatalf("canonicalize A: found=%v err=%v", foundA, err)
	}
	accB, rawB, foundB, err := canonicalizeGeneReport(loadFixture(t, "gene_order_b.json"))
	if err != nil || !foundB {
		t.Fatalf("canonicalize B: found=%v err=%v", foundB, err)
	}
	if accA != accB || accA != "9" {
		t.Fatalf("gene_id extraction differs: %q vs %q", accA, accB)
	}
	if string(rawA) != string(rawB) {
		t.Fatalf("key-order permutations did not canonicalize identically:\n A=%s\n B=%s", rawA, rawB)
	}

	c := newConn(t, newFakeDoer())
	rsA := contract.RecordSet{SourceID: "ncbi-datasets", Records: []contract.RawRecord{{SourceAccession: accA, Raw: rawA}}}
	rsB := contract.RecordSet{SourceID: "ncbi-datasets", Records: []contract.RawRecord{{SourceAccession: accB, Raw: rawB}}}
	hA, err := canon.Hash(mustNormalize(t, c, rsA))
	if err != nil {
		t.Fatalf("hash A: %v", err)
	}
	hB, _ := canon.Hash(mustNormalize(t, c, rsB))
	if hA != hB {
		t.Fatalf("normalized hash differs across key-order permutations: %q vs %q", hA, hB)
	}
	if deterministicSourceVersion(rsA.Records) != deterministicSourceVersion(rsB.Records) {
		t.Fatal("SourceVersion differs across key-order permutations")
	}
}

func TestNormalize_Deterministic(t *testing.T) {
	c := newConn(t, newFakeDoer())
	acc, raw := canonGene(t, "gene_9.json", "9")
	rs := contract.RecordSet{SourceID: "ncbi-datasets", Records: []contract.RawRecord{{SourceAccession: acc, Raw: raw}}}
	h1, err := canon.Hash(mustNormalize(t, c, rs))
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	h2, _ := canon.Hash(mustNormalize(t, c, rs))
	if h1 != h2 {
		t.Fatalf("Normalize not deterministic: %q vs %q", h1, h2)
	}
}

func TestNormalize_LogicalIDFieldsAndUnits(t *testing.T) {
	c := newConn(t, newFakeDoer())
	acc, raw := canonGene(t, "gene_9.json", "9")
	rs := contract.RecordSet{SourceID: "ncbi-datasets", Records: []contract.RawRecord{{SourceAccession: acc, Raw: raw}}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "ncbi-datasets:"+acc {
		t.Fatalf("LogicalID = %q, want ncbi-datasets:%s", r.LogicalID, acc)
	}
	if r.Fields["gene_id"] != acc {
		t.Fatalf("gene_id field = %v, want %q", r.Fields["gene_id"], acc)
	}
	if r.Fields["symbol"] != "NAT1" {
		t.Fatalf("symbol = %v", r.Fields["symbol"])
	}
	if r.Fields["gene_type"] != "PROTEIN_CODING" {
		t.Fatalf("gene_type = %v", r.Fields["gene_type"])
	}
	if r.Fields["nomenclature_authority"] != "HGNC" {
		t.Fatalf("nomenclature_authority = %v", r.Fields["nomenclature_authority"])
	}
	syn, ok := r.Fields["synonyms"].([]string)
	if !ok || len(syn) != 3 || syn[0] != "AAC1" {
		t.Fatalf("synonyms projection = %v", r.Fields["synonyms"])
	}
	// transcript_count / protein_count are cardinalities and MUST be unit-stamped "count".
	if u := r.Units["transcript_count"]; u != "count" {
		t.Fatalf("transcript_count must be unit-stamped \"count\", got %q", u)
	}
	if u := r.Units["protein_count"]; u != "count" {
		t.Fatalf("protein_count must be unit-stamped \"count\", got %q", u)
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "genes/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_EmitsInNumericGeneIDOrder(t *testing.T) {
	c := newConn(t, newFakeDoer())
	a9, r9 := canonGene(t, "gene_9.json", "9")
	a11, r11 := canonGene(t, "gene_11.json", "11")
	// Feed in DESCENDING order; Normalize must re-emit ascending by NUMERIC GeneID.
	rs := contract.RecordSet{SourceID: "ncbi-datasets", Records: []contract.RawRecord{
		{SourceAccession: a11, Raw: r11}, {SourceAccession: a9, Raw: r9},
	}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 2 || nr.Records[0].SourceAccession != "9" || nr.Records[1].SourceAccession != "11" {
		t.Fatalf("Normalize must emit in ascending numeric GeneID order, got %v", []string{nr.Records[0].SourceAccession, nr.Records[1].SourceAccession})
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	r1 := contract.RawRecord{SourceAccession: "9", Raw: []byte(`{"a":1}`)}
	r2 := contract.RawRecord{SourceAccession: "11", Raw: []byte(`{"b":2}`)}
	a := []contract.RawRecord{r1, r2}
	b := []contract.RawRecord{r2, r1}
	if deterministicSourceVersion(a) != deterministicSourceVersion(b) {
		t.Fatal("SourceVersion must be order-stable (sorted by numeric GeneID)")
	}
	if deterministicSourceVersion(nil) != "" {
		t.Fatal("empty record set must yield an empty SourceVersion")
	}
}

func TestLessGeneID_NumericNotLexical(t *testing.T) {
	// The decisive ordering property: "9" must sort BEFORE "100" (numeric), which a
	// naive lexical string compare would get wrong ("100" < "9").
	if !lessGeneID("9", "100") {
		t.Fatal("lessGeneID must order 9 before 100 (numeric, not lexical)")
	}
	if lessGeneID("100", "9") {
		t.Fatal("lessGeneID must NOT order 100 before 9")
	}
	if !lessGeneID("9", "11") || lessGeneID("11", "9") {
		t.Fatal("lessGeneID must order 9 before 11")
	}
}

// --- FilterSemantics: hash stable, ordered, unverified ----------------------

func TestFilterSemantics_HashStable(t *testing.T) {
	c1 := newConn(t, newFakeDoer())
	c2 := newConn(t, newFakeDoer())
	if c1.FilterSemantics().Hash != c2.FilterSemantics().Hash {
		t.Fatalf("semantics hash not stable across New")
	}
	s1 := c1.FilterSemantics()
	if s1.Hash == "" || s1.Version != "1.0.0" {
		t.Fatalf("unexpected semantics %+v", s1)
	}
	if s1.BenchmarkVerified {
		t.Fatal("BenchmarkVerified must be false until a live BioRetrievalBench run flips it")
	}
	want := canon.HashBytes(mustJSON(defaultRules()))
	if s1.Hash != want {
		t.Fatalf("semantics hash not over the ordered rule slice: got %q want %q", s1.Hash, want)
	}
	mutated := defaultRules()
	mutated[0].Field = "mutated_field"
	if canon.HashBytes(mustJSON(mutated)) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ----------------------------------------------------------------

// canonGene canonicalizes a single-gene dataset_report fixture (envelope with one
// report) and returns the accession + canonical Raw for the expected id.
func canonGene(t *testing.T, fixture, id string) (string, []byte) {
	t.Helper()
	acc, raw, found, err := geneFromReportBody(loadFixture(t, fixture), id)
	if err != nil || !found {
		t.Fatalf("geneFromReportBody %q: found=%v err=%v", fixture, found, err)
	}
	return acc, raw
}

func assertOrder(t *testing.T, rs contract.RecordSet, want []string) {
	t.Helper()
	if len(rs.Records) != len(want) {
		t.Fatalf("expected %d records, got %d", len(want), len(rs.Records))
	}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("emitted order at %d: got %q want %q (full: %v)", i, rs.Records[i].SourceAccession, want[i], accs(rs))
		}
	}
	for i := 1; i < len(rs.Records); i++ {
		if !lessGeneID(rs.Records[i-1].SourceAccession, rs.Records[i].SourceAccession) {
			t.Fatalf("emitted order not strictly ascending (numeric) at %d: %q !< %q", i, rs.Records[i-1].SourceAccession, rs.Records[i].SourceAccession)
		}
	}
}

func accs(rs contract.RecordSet) []string {
	out := make([]string, len(rs.Records))
	for i, r := range rs.Records {
		out[i] = r.SourceAccession
	}
	return out
}

func mustNormalize(t *testing.T, c *Connector, rs contract.RecordSet) contract.NormalizedRecords {
	t.Helper()
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	return nr
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
