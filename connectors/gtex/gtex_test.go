package gtex

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// gtexSpec returns the connectors.Spec equivalent to specs/gtex.yaml. It is asserted
// to pass Spec.Validate in TestSpec_Validates, so the declarative YAML shape is
// exercised in CI without adding a YAML dependency to the test.
func gtexSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "gtex",
		Domain:   "expression",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://gtexportal.org",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"gencode_id", "tissue_site_detail_id"},
		License: connectors.LicenseSpec{
			SPDX: "LicenseRef-GTEx-OpenAccess", Redistribute: false, Snapshot: false, Copyleft: false,
			Attribution: "The Genotype-Tissue Expression (GTEx) Project, GTEx Portal (gtexportal.org).",
		},
		Pagination: connectors.PaginationSpec{Style: "page", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/gtex/gtex.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(gtexSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := gtexSpec()
	s.Pagination.PageSize = n
	return s
}

// thePageSize is the spec page size used across single-page tests.
const thePageSize int64 = 1000

// wash7p is the single gene used across most search tests; tp53 is a SECOND gene used
// only to forge a substituted body (a gencodeId never requested).
const (
	wash7p = "ENSG00000227232.5"
	tp53   = "ENSG00000141510.18"
)

// recordingGovernor wraps a reporting Governor and records the outcomes the connector
// reports, so tests can prove the Governor saw OutcomeThrottled / OutcomeFailed for the
// right HTTP statuses.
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

// searchQuery is a single-gencodeId search (the minimal valid medianGeneExpression query).
func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "gtex",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "gencode_id", Operator: "eq", Value: wash7p}},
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

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// acc builds the composite SourceAccession for a record (datasetId|gencodeId|tissue).
func acc(dataset, gencode, tissue string) string {
	return dataset + accessionSep + gencode + accessionSep + tissue
}

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := gtexSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("gtex spec must pass Validate: %v", err)
	}
	// Conservative license: redistribution of the summary blob is uncertain, so
	// redistribute:false => IndexProxy (index-and-proxy, never host-and-serve).
	if got := s.Posture(); got != contract.IndexProxy {
		t.Fatalf("expected IndexProxy posture (redistribute:false), got %s", got)
	}
	if l := s.ContractLicense(); l.Redistribute {
		t.Fatalf("expected non-redistributable license, got %+v", l)
	}
}

// --- Plan: maps filter -> gencodeId, never retrieves ------------------------

func TestPlan_MapsFilterToGencode_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(searchQuery())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "gtex" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginatePage || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if len(st.GencodeIDs) != 1 || st.GencodeIDs[0] != wash7p {
		t.Fatalf("gencodeId not carried in plan: %v", st.GencodeIDs)
	}
	if st.ByID {
		t.Fatal("a search plan must not be marked ByID")
	}
	if st.DatasetID != defaultDatasetId {
		t.Fatalf("plan must pin datasetId, got %q", st.DatasetID)
	}
	if st.PageSize != thePageSize || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_TissueFilterCarried(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gtex", Operation: "search",
		Filters: []contract.Filter{
			{Field: "gencode_id", Operator: "eq", Value: wash7p},
			{Field: "tissue_site_detail_id", Operator: "eq", Value: "Liver"},
		},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if st.Tissue != "Liver" {
		t.Fatalf("tissue filter not carried: %q", st.Tissue)
	}
}

func TestPlan_GetUsesIDsByID(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p, tp53}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if !st.ByID || len(st.GencodeIDs) != 2 {
		t.Fatalf("get plan must be ByID with the id list, got %+v", st)
	}
}

func TestPlan_MissingGencodeRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// A search with only a tissue filter (no gencode_id) is unsatisfiable.
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gtex", Operation: "search",
		Filters: []contract.Filter{{Field: "tissue_site_detail_id", Operator: "eq", Value: "Liver"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a search with no gencode_id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gtex", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("unknown filter field must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gtex", Operation: "search",
		Filters: []contract.Filter{{Field: "gencode_id", Operator: "contains", Value: wash7p}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gtex", Operation: "search",
		Filters: []contract.Filter{{Field: "gencode_id", Operator: "eq", Value: ""}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve: Complete, forced client-side sort ----------------------------

func TestRetrieve_CompleteReconciles_ForcesSort(t *testing.T) {
	f := newFakeDoer()
	// One page carrying 3 records OUT OF ORDER [liver, adipose, blood]; total = 3.
	page := envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_liver.json"),
		loadFixture(t, "expr_wash7p_adipose.json"),
		loadFixture(t, "expr_wash7p_blood.json"),
	}, 3, 1)
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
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
		t.Fatalf("expected start=end=3 (body total), got %d/%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// Forced ascending composite-id sort: gtex_v10|...|Adipose_Subcutaneous,
	// |Liver, |Whole_Blood (tissue is the trailing, differentiating component).
	want := []string{
		acc("gtex_v10", wash7p, "Adipose_Subcutaneous"),
		acc("gtex_v10", wash7p, "Liver"),
		acc("gtex_v10", wash7p, "Whole_Blood"),
	}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("forced ascending composite-id sort failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
	if rs.SourceVersion == "" || !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_KnownZeroIsComplete(t *testing.T) {
	// total = 0 with an empty data array is an honest Complete(0,0).
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, envelope(t, nil, 0, 0))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 0 {
		t.Fatalf("expected Complete(0,0) on a known-zero search, got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected zero records, got %d", len(rs.Records))
	}
}

func TestRetrieve_UnknownTotalIsNotZero(t *testing.T) {
	// A 200 page with NO totalNumberOfItems: the total is UNKNOWN, never 0. Records are
	// still fetched, but the result must NOT be a false Complete.
	f := newFakeDoer()
	page := envelopeRawTotal(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, "", -1)
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("unknown total must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.State == contract.CompleteState && comp.AuthoritativeCount == 0 {
		t.Fatal("must never emit Complete(_,0) on an unknown total")
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 record still fetched, got %d", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason should name the unknown total, got %q", comp.Reason)
	}
}

func TestRetrieve_UnparseableTotalDowngrades(t *testing.T) {
	// A 200 page carrying a NON-NUMERIC or NEGATIVE totalNumberOfItems must map to
	// UNKNOWN (never 0), so the result downgrades to BestEffort and is NEVER Complete(_,0).
	for _, raw := range []string{`"not-a-number"`, `-1`} {
		f := newFakeDoer()
		page := envelopeRawTotal(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, raw, -1)
		f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
		c := newConn(t, f)
		p := retrievePlan(t, c, searchQuery())

		rs, comp, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("total %q: Retrieve: %v", raw, err)
		}
		if comp.State != contract.BestEffortState {
			t.Fatalf("total %q: an unparseable/negative total must downgrade to BestEffort, got %s", raw, comp.State)
		}
		if comp.State == contract.CompleteState && comp.AuthoritativeCount == 0 {
			t.Fatalf("total %q: must never emit Complete(_,0) on a garbage total", raw)
		}
		if !strings.Contains(comp.Reason, "UNKNOWN") {
			t.Fatalf("total %q: reason should name the unknown total, got %q", raw, comp.Reason)
		}
		if len(rs.Records) != 1 {
			t.Fatalf("total %q: expected 1 record still fetched, got %d", raw, len(rs.Records))
		}
	}
}

func TestRetrieve_ShortfallDowngrades(t *testing.T) {
	// total = 5 but only 3 records are ever returned (a short last page) -> fetched 3 !=
	// total 5 -> BestEffort (never a false Complete).
	f := newFakeDoer()
	// pageSize 2: page0 [adipose, blood] total 5, page1 [liver] total 5, page2 empty.
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), loadFixture(t, "expr_wash7p_blood.json"),
	}, 5, 3))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_liver.json"),
	}, 5, 3))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 2, 2), 200, envelope(t, nil, 5, 3))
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
		t.Fatalf("fetched < total must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 surviving records, got %d", len(rs.Records))
	}
}

func TestRetrieve_MutatedTotalDowngrades(t *testing.T) {
	// The first page reports total 3, but a later page reports total 4 (a release landed
	// mid-walk). The mutated total must downgrade to BestEffort.
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), loadFixture(t, "expr_wash7p_blood.json"),
	}, 3, 2))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_liver.json"),
	}, 4, 2)) // total mutated 3->4
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a mutated total mid-walk must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_RoundTripMutatedTotalDowngrades(t *testing.T) {
	// A->B->A round trip: page0 total=3 [adipose,blood], page1 total=9 [liver], page2
	// total=3 [tp53-as-wash forged 4th]. The authoritative total mutated to 9 mid-walk;
	// the LAST record-bearing page restores 3. A bookend-only (start==end) check would
	// falsely Complete; tracking every page must catch the interior deviation. Records
	// are all distinct composite ids so fetched=4 != start total 3 too, but the mutation
	// latch is the primary guard under test.
	forged := forgeAccessionGene(t, "expr_wash7p_adipose.json", "fake_tissue_Z")
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), loadFixture(t, "expr_wash7p_blood.json"),
	}, 3, 3))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_liver.json"),
	}, 9, 3)) // total 3->9
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 2, 2), 200, envelope(t, [][]byte{
		forged,
	}, 3, 3)) // total 9->3 (restored)
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an A->B->A round-trip total mutation must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_RelistedIDDowngrades(t *testing.T) {
	// total = 3, but a record (adipose) is re-listed across pages. The connector dedupes
	// (never double-counts) and downgrades to BestEffort because the enumeration is
	// unstable; fetched distinct = 2 != 3.
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), loadFixture(t, "expr_wash7p_blood.json"),
	}, 3, 3))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), // adipose re-listed
	}, 3, 3))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 2, 2), 200, envelope(t, nil, 3, 3))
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
		t.Fatalf("a re-listed id must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason should name the unstable enumeration, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("re-listed id must be deduped to 2 distinct records, got %d", len(rs.Records))
	}
}

func TestRetrieve_PagesNotDrained_NumberOfPagesDriven(t *testing.T) {
	// total = 3, numberOfPages = 2, pageSize 2: page0 [adipose,blood] (2 of 3), page1
	// [liver]. The walk DRAINS to numberOfPages (does NOT stop early at len>=total on a
	// short total), reaching 3 records and Complete(3,3). This proves the page walk is
	// driven to exhaustion via numberOfPages rather than a premature len-based stop.
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), loadFixture(t, "expr_wash7p_blood.json"),
	}, 3, 2))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_liver.json"),
	}, 3, 2))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 3 {
		t.Fatalf("expected Complete(3,3) draining to numberOfPages, got %s %d (%s)", comp.State, comp.ReconciledCount, comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// Prove the walk fetched BOTH pages (did not stop after page 0 at len>=total would
	// have, since total 3 > 2; it must go on to page 1).
	if got := len(f.requestURLs()); got != 2 {
		t.Fatalf("expected exactly 2 page GETs (drain to numberOfPages), got %d: %v", got, f.requestURLs())
	}
}

func TestRetrieve_UnderReportedNumberOfPagesDrains_Downgrades(t *testing.T) {
	// numberOfPages must NOT be trusted as a hard drain terminator: GTEx derives it from
	// the same total, so stopping on it is the forbidden len>=total early stop. Here the
	// server UNDER-reports: page0 is a FULL page (2 of pageSize 2) claiming total=2,
	// numberOfPages=1, but a real page1 carries a 3rd record. A connector that trusted
	// numberOfPages would do ONE GET and falsely Complete(2,2), silently dropping page1's
	// record. The walk must instead fetch page1 (full page0 provokes another GET) and,
	// since fetched 3 != total 2, downgrade to BestEffort.
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), loadFixture(t, "expr_wash7p_blood.json"),
	}, 2, 1)) // FULL page, total=2, numberOfPages=1 (under-reported)
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_liver.json"), // the real 3rd record numberOfPages hid
	}, 2, 1))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 2, 2), 200, envelope(t, nil, 2, 1))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State == contract.CompleteState {
		t.Fatalf("an under-reported numberOfPages must NOT yield a false Complete(%d,%d); the walk must drain past it", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("fetched 3 != reported total 2 must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("the walk must fetch page1's hidden record (3 total), got %d", len(rs.Records))
	}
	// Prove page1 was actually fetched (the walk did not stop after page0 on numberOfPages=1).
	urls := f.requestURLs()
	wantPage1 := routeKey("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2))
	got := false
	for _, u := range urls {
		if u == wantPage1 {
			got = true
			break
		}
	}
	if !got {
		t.Fatalf("page1 was never fetched (numberOfPages=1 was wrongly trusted as a terminator); requests=%v", urls)
	}
}

func TestRetrieve_HonorsPlanPageSizeNotLiveConfig(t *testing.T) {
	// Plan is built with page size 2; the connector is then rebuilt with the default page
	// size but executes the STORED plan (page size 2 -> two pages).
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), loadFixture(t, "expr_wash7p_blood.json"),
	}, 3, 2))
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_liver.json"),
	}, 3, 2))
	cPlan, _ := New(specWithPageSize(2), f)
	p := retrievePlan(t, cPlan, searchQuery())

	cRun := newConn(t, f) // default page size in live config
	_, comp, err := cRun.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete walking 2-at-a-time per the stored plan, got %s (%s)", comp.State, comp.Reason)
	}
}

// --- Retrieve: throttle / hard failure --------------------------------------

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	page := envelope(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, 1, 1)
	url0 := exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize)
	f.set("GET", url0, 200, page)
	f.throttleThen("GET", url0)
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

func TestRetrieve_500Fails(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 500, nil) // hard outage
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 500")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"),
	}, 1, 1))
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Retrieve: get/resolve by gencodeId -------------------------------------

func TestRetrieve_GetByIDComplete(t *testing.T) {
	// get two genes: the endpoint returns 2 records (wash7p adipose, tp53 blood), total 2.
	f := newFakeDoer()
	page := envelope(t, [][]byte{
		loadFixture(t, "expr_tp53_blood.json"), loadFixture(t, "expr_wash7p_adipose.json"),
	}, 2, 1)
	f.set("GET", exprURL([]string{wash7p, tp53}, "", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p, tp53}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected Complete(2,2) for get-by-id, got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	// Forced ascending composite-id sort: gtex_v10|ENSG00000141510.18|... (tp53) sorts
	// before gtex_v10|ENSG00000227232.5|... (wash7p) since the gencodeId component differs.
	if gencodeOfAccession(rs.Records[0].SourceAccession) != tp53 {
		t.Fatalf("get-by-id must emit ascending composite-id order, got %q first", rs.Records[0].SourceAccession)
	}
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	// A caller-supplied duplicate gencodeId on get is BENIGN: dedupe silently. The query
	// carries the single deduped id; total 1 -> Complete(1,1).
	f := newFakeDoer()
	page := envelope(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, 1, 1)
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p, wash7p}})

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

func TestRetrieve_GetByIDMissingDowngrades(t *testing.T) {
	// Two genes requested but the server returns only one record (the other gene has no
	// expression row) while reporting total 2 -> fetched 1 of 2 -> BestEffort. (A
	// genuinely missing gene yields no record; the total still counts what the server
	// believes exists, so the shortfall downgrades.)
	f := newFakeDoer()
	page := envelope(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, 2, 1)
	f.set("GET", exprURL([]string{wash7p, tp53}, "", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p, tp53}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a fetched<total get result must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
}

func TestRetrieve_GetSubstitutedBodyDowngrades(t *testing.T) {
	// get wash7p only, but the server returns a tp53 record (a substituted/merged body —
	// a gencodeId never requested) alongside the legit one, reporting total 2. The tp53
	// body must NOT backfill the count: it is dropped and the result downgrades.
	f := newFakeDoer()
	page := envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"),
		loadFixture(t, "expr_tp53_blood.json"), // substituted: tp53 never requested
	}, 2, 1)
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a substituted body must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "substituted") && !strings.Contains(comp.Reason, "outside the requested set") {
		t.Fatalf("reason should name the substituted body, got %q", comp.Reason)
	}
	// Only the legit wash7p record survives; the tp53 record was dropped.
	if len(rs.Records) != 1 || gencodeOfAccession(rs.Records[0].SourceAccession) != wash7p {
		t.Fatalf("substituted body must be dropped, leaving only the requested gene; got %v", rs.Records)
	}
}

func TestRetrieve_GetNon200Fails(t *testing.T) {
	// A non-200 page body is never canonicalized into a record; on get it surfaces as a
	// hard error rather than a false zero. (A 503 here drives the 5xx error path.)
	f := newFakeDoer()
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 503, []byte(`{"error":"unavailable"}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p}})

	_, _, err := c.Retrieve(p, noGov())
	if err == nil {
		t.Fatal("a non-200 page must surface as an error, never canonicalized into a record")
	}
}

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p, "   "}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_GetByMalformedIDIsUnsatisfiable(t *testing.T) {
	// A malformed gencodeId (unversioned, or non-ENSG) is caller-fixable (422), never a
	// 500 or a silent empty result.
	for _, bad := range []string{"ENSG00000227232", "WASH7P", "ENSGxxxx.5", "ENSG00000227232.x"} {
		c := newConn(t, newFakeDoer())
		p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{bad}})
		_, _, err := c.Retrieve(p, noGov())
		if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("malformed gencodeId %q must wrap ErrUnsatisfiableQuery (=> 422), got %v", bad, err)
		}
	}
}

// --- canonicalization: key-order determinism --------------------------------

func TestCanonicalize_KeyOrderImmune(t *testing.T) {
	// The same logical record with a PERMUTED key order must canonicalize to the SAME
	// bytes (and hence the same per-record hash) as the canonically-ordered fixture.
	idA, a, err := canonicalizeRecord(loadFixture(t, "expr_wash7p_adipose.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	idB, b, err := canonicalizeRecord(loadFixture(t, "expr_wash7p_adipose_permuted.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	want := acc("gtex_v10", wash7p, "Adipose_Subcutaneous")
	if idA != idB || idA != want {
		t.Fatalf("composite id mismatch: %q vs %q (want %q)", idA, idB, want)
	}
	if string(a) != string(b) {
		t.Fatalf("key-order permutation must canonicalize byte-identically:\n A=%s\n B=%s", a, b)
	}
	if canon.HashBytes(a) != canon.HashBytes(b) {
		t.Fatal("key-order permutation must yield the same per-record hash")
	}
}

func TestCanonicalize_MissingKeyFieldsRejected(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"no gencodeId", `{"tissueSiteDetailId":"Liver","datasetId":"gtex_v10"}`},
		{"no tissue", `{"gencodeId":"ENSG00000227232.5","datasetId":"gtex_v10"}`},
	} {
		if _, _, err := canonicalizeRecord([]byte(tc.body)); err == nil {
			t.Fatalf("%s: a record missing a key field must be a hard error (unkeyable record)", tc.name)
		}
	}
}

func TestCanonicalize_DatasetIDFallback(t *testing.T) {
	// A record omitting datasetId falls back to the pinned default in the composite id
	// (the request pinned the dataset, so the row belongs to it).
	id, _, err := canonicalizeRecord([]byte(`{"gencodeId":"ENSG00000227232.5","tissueSiteDetailId":"Liver","median":1,"unit":"TPM"}`))
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	if id != acc(defaultDatasetId, wash7p, "Liver") {
		t.Fatalf("datasetId fallback failed: got %q", id)
	}
}

// --- Normalize: deterministic, sorted, projected fields, units --------------

func TestNormalize_Deterministic_AndSorts(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// Build the record set OUT OF ORDER to prove Normalize re-sorts ascending.
	rs := contract.RecordSet{
		SourceID: "gtex",
		Records: []contract.RawRecord{
			canonRec(t, "expr_wash7p_blood.json"),
			canonRec(t, "expr_wash7p_liver.json"),
			canonRec(t, "expr_wash7p_adipose.json"),
		},
	}
	nr1 := mustNormalize(t, c, rs)
	nr2 := mustNormalize(t, c, rs)
	h1, err := canon.Hash(nr1)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	h2, _ := canon.Hash(nr2)
	if h1 != h2 {
		t.Fatalf("Normalize not deterministic: %q vs %q", h1, h2)
	}
	if len(nr1.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(nr1.Records))
	}
	wantOrder := []string{
		acc("gtex_v10", wash7p, "Adipose_Subcutaneous"),
		acc("gtex_v10", wash7p, "Liver"),
		acc("gtex_v10", wash7p, "Whole_Blood"),
	}
	for i, w := range wantOrder {
		if nr1.Records[i].SourceAccession != w {
			t.Fatalf("Normalize must emit ascending composite-id order: at %d got %q want %q", i, nr1.Records[i].SourceAccession, w)
		}
	}
}

func TestNormalize_ProjectedFieldsUnitsAndLogicalID(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "gtex", Records: []contract.RawRecord{canonRec(t, "expr_wash7p_adipose.json")}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	wantAcc := acc("gtex_v10", wash7p, "Adipose_Subcutaneous")
	if r.LogicalID != "gtex:"+wantAcc {
		t.Fatalf("LogicalID = %q, want gtex:%s", r.LogicalID, wantAcc)
	}
	if r.Fields["gencode_id"] != wash7p {
		t.Fatalf("gencode_id field = %v", r.Fields["gencode_id"])
	}
	if r.Fields["tissue_site_detail_id"] != "Adipose_Subcutaneous" {
		t.Fatalf("tissue_site_detail_id field = %v", r.Fields["tissue_site_detail_id"])
	}
	if r.Fields["gene_symbol"] != "WASH7P" {
		t.Fatalf("gene_symbol field = %v", r.Fields["gene_symbol"])
	}
	// The median is a measured quantity and MUST carry its unit (TPM).
	if r.Units["median"] != "TPM" {
		t.Fatalf("median must be unit-stamped TPM, got Units=%v", r.Units)
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "expression/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_IntegerStaysInteger(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "gtex", Records: []contract.RawRecord{canonRec(t, "expr_tp53_blood.json")}}
	nr := mustNormalize(t, c, rs)
	b, err := canon.Marshal(nr)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(b)
	// median is the integer 42 and must serialize as integer 42, not a float.
	if !strings.Contains(s, `"median":42`) || strings.Contains(s, `42e0`) || strings.Contains(s, `42.0`) {
		t.Fatalf("integer median must serialize as integer 42 (UseNumber path); canon = %s", s)
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{
		SourceID: "gtex",
		Records: []contract.RawRecord{
			canonRec(t, "expr_wash7p_adipose.json"),
			canonRec(t, "expr_wash7p_blood.json"),
		},
	}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	a := []contract.RawRecord{canonRec(t, "expr_wash7p_adipose.json"), canonRec(t, "expr_wash7p_blood.json")}
	b := []contract.RawRecord{canonRec(t, "expr_wash7p_blood.json"), canonRec(t, "expr_wash7p_adipose.json")}
	if deterministicSourceVersion(a) != deterministicSourceVersion(b) {
		t.Fatal("SourceVersion must be order-stable (sorted by composite id)")
	}
	if deterministicSourceVersion(nil) != "" {
		t.Fatal("empty record set must yield an empty SourceVersion")
	}
}

// --- FilterSemantics: hash stable, ordered, unverified ----------------------

func TestFilterSemantics_HashStable(t *testing.T) {
	c1 := newConn(t, newFakeDoer())
	c2 := newConn(t, newFakeDoer())
	if c1.FilterSemantics().Hash != c2.FilterSemantics().Hash {
		t.Fatal("semantics hash not stable across New")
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
	mutated[0].Param = "x"
	if canon.HashBytes(mustJSON(mutated)) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ----------------------------------------------------------------

func mustNormalize(t *testing.T, c *Connector, rs contract.RecordSet) contract.NormalizedRecords {
	t.Helper()
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	return nr
}

// canonRec loads a single-record fixture and canonicalizes it into a RawRecord, the
// same way Retrieve stores records (so Normalize tests see the stored byte form).
func canonRec(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	a, raw, err := canonicalizeRecord(loadFixture(t, file))
	if err != nil {
		t.Fatalf("canonicalize %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: a, Raw: raw}
}

// forgeAccessionGene derives a 1-record body from a fixture with its tissue rewritten
// (so it is a DISTINCT composite id but the SAME requested gencodeId), used by the
// A->B->A test to supply a distinct 4th record on the last record-bearing page without
// a new testdata file.
func forgeAccessionGene(t *testing.T, file, newTissue string) []byte {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(loadFixture(t, file), &obj); err != nil {
		t.Fatalf("forgeAccessionGene: unmarshal %q: %v", file, err)
	}
	obj["tissueSiteDetailId"] = newTissue
	return mustJSON(obj)
}
