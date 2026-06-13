package cbioportal

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// cbioportalSpec returns the connectors.Spec equivalent to specs/cbioportal.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative
// YAML shape is exercised in CI without adding a YAML dependency to the test.
func cbioportalSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "cbioportal",
		Domain:   "cancer_genomics",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://www.cbioportal.org/api",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"cbioportal_study", "cancer_type_id"},
		License: connectors.LicenseSpec{
			SPDX: "ODC-By-1.0", Redistribute: false, Snapshot: false, Copyleft: false,
			Attribution: "Data from cBioPortal for Cancer Genomics (cbioportal.org).",
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 10000},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/cbioportal/cbioportal.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(cbioportalSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := cbioportalSpec()
	s.Pagination.PageSize = n
	return s
}

// thePageSize is the spec page size used across single-page tests.
const thePageSize int64 = 10000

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

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "cbioportal",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "keyword", Operator: "eq", Value: "tcga"}},
	}
}

// listAllQuery is a search with no filters (list every study).
func listAllQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{SourceID: "cbioportal", Operation: "search"}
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

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := cbioportalSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("cbioportal spec must pass Validate: %v", err)
	}
	// redistribute:false => IndexProxy (index-and-proxy, never host-and-serve). The
	// aggregated study licenses are heterogeneous, so we never host-serve.
	if got := s.Posture(); got != contract.IndexProxy {
		t.Fatalf("expected IndexProxy posture (redistribute:false), got %s", got)
	}
	if l := s.ContractLicense(); l.Redistribute {
		t.Fatalf("expected non-redistributable license, got %+v", l)
	}
}

// --- Plan: maps filter -> keyword, never retrieves --------------------------

func TestPlan_MapsFilterToKeyword_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(searchQuery())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "cbioportal" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.Keyword != "tcga" {
		t.Fatalf("keyword=tcga not carried in plan: %q", st.Keyword)
	}
	if st.PageSize != thePageSize || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_FilterFieldMapping(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, tc := range []struct{ field, value, want string }{
		{"keyword", "breast", "breast"},
		{"name", "Adenoid", "Adenoid"},
		{"cancer_type", "glioma", "glioma"},
	} {
		p, err := c.Plan(contract.NormalizedQuery{
			SourceID: "cbioportal", Operation: "search",
			Filters: []contract.Filter{{Field: tc.field, Operator: "eq", Value: tc.value}},
		})
		if err != nil {
			t.Fatalf("Plan %s: %v", tc.field, err)
		}
		var st planSteps
		_ = json.Unmarshal(p.Steps, &st)
		if st.Keyword != tc.want {
			t.Fatalf("field %q -> keyword %q, want %q", tc.field, st.Keyword, tc.want)
		}
	}
}

func TestPlan_ZeroFilterSearchIsListAll(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(listAllQuery())
	if err != nil {
		t.Fatalf("zero-filter search must be a valid list-all, got: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if st.Keyword != "" {
		t.Fatalf("list-all search must carry an empty keyword, got %q", st.Keyword)
	}
}

func TestPlan_GetUsesIDsNoKeyword(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "cbioportal", Operation: "get", IDs: []string{"brca_tcga", "acc_tcga"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.Keyword != "" {
		t.Fatalf("get plan must carry IDs and no keyword, got ids=%v keyword=%q", st.IDs, st.Keyword)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "cbioportal", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("unknown filter field must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "cbioportal", Operation: "search",
		Filters: []contract.Filter{{Field: "keyword", Operator: "contains", Value: "asp"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "cbioportal", Operation: "search",
		Filters: []contract.Filter{{Field: "keyword", Operator: "eq", Value: ""}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_MultipleFiltersRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "cbioportal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "keyword", Operator: "eq", Value: "a"},
			{Field: "name", Operator: "eq", Value: "b"},
		},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("multiple filters must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve: Complete, forced sort, BestEffort downgrades -----------------

func TestRetrieve_CompleteReconciles_ForcesSort(t *testing.T) {
	f := newFakeDoer()
	// total-count header = 3 matches the 3 records in the page.
	f.setWithTotal("GET", studiesURL("tcga", 0, thePageSize), 200, loadFixture(t, "studies_page_unsorted.json"), 3)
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
		t.Fatalf("expected start=end=3 (header total), got %d/%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// The fixture lists studies UNSORTED [luad, acc, brca]; the forced ascending
	// studyId sort must produce acc_tcga, brca_tcga, luad_tcga in that order.
	want := []string{"acc_tcga", "brca_tcga", "luad_tcga"}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("forced ascending studyId sort failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
	if rs.SourceVersion == "" || !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_KnownZeroIsComplete(t *testing.T) {
	// total-count header = 0 with an empty page is an honest Complete(0,0).
	f := newFakeDoer()
	f.setWithTotal("GET", studiesURL("nomatch", 0, thePageSize), 200, loadFixture(t, "studies_page_empty.json"), 0)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "cbioportal", Operation: "search",
		Filters: []contract.Filter{{Field: "keyword", Operator: "eq", Value: "nomatch"}},
	})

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
	// A 200 page with NO total-count header: the total is UNKNOWN, never 0. Records
	// are still fetched, but the result must NOT be a false Complete.
	f := newFakeDoer()
	f.set("GET", studiesURL("tcga", 0, thePageSize), 200, loadFixture(t, "studies_page.json"))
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
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records still fetched, got %d", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason should name the unknown total, got %q", comp.Reason)
	}
}

func TestRetrieve_ShortfallDowngrades(t *testing.T) {
	// total-count header = 5 but the page returns only 3 records and the next page is
	// empty -> fetched 3 != total 5 -> BestEffort (never a false Complete).
	f := newFakeDoer()
	f.setWithTotal("GET", studiesURL("tcga", 0, 2), 200, twoStudies(t), 5)
	f.setWithTotal("GET", studiesURL("tcga", 1, 2), 200, oneStudy(t), 5)
	f.setWithTotal("GET", studiesURL("tcga", 2, 2), 200, loadFixture(t, "studies_page_empty.json"), 5)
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
	// The first page reports total-count 3, but a later page reports total-count 4 (a
	// release landed mid-walk). The mutated total must downgrade to BestEffort.
	f := newFakeDoer()
	f.setWithTotal("GET", studiesURL("tcga", 0, 2), 200, twoStudies(t), 3)
	f.setWithTotal("GET", studiesURL("tcga", 1, 2), 200, oneStudy(t), 4) // total mutated 3->4
	f.setWithTotal("GET", studiesURL("tcga", 2, 2), 200, loadFixture(t, "studies_page_empty.json"), 4)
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
	// A->B->A round trip: page0 total-count=4 [acc,brca], page1 total-count=9 [luad],
	// page2 total-count=4 [zzz] with pageSize=2. The authoritative total mutated to 9
	// mid-walk; the LAST record-bearing page restores 4, so a bookend-only (start==end)
	// check would falsely Complete(4,4). Tracking every record-bearing page's total must
	// catch the intermediate deviation and downgrade to BestEffort (contract point 2).
	f := newFakeDoer()
	f.setWithTotal("GET", studiesURL("tcga", 0, 2), 200, twoStudies(t), 4)   // acc, brca
	f.setWithTotal("GET", studiesURL("tcga", 1, 2), 200, oneStudy(t), 9)     // luad ; total 4->9
	f.setWithTotal("GET", studiesURL("tcga", 2, 2), 200, zzzStudyPage(t), 4) // zzz  ; total 9->4 (restored)
	f.setWithTotal("GET", studiesURL("tcga", 3, 2), 200, loadFixture(t, "studies_page_empty.json"), 4)
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	// fetched reaches 4 and start==end==4, but total was 9 on an intermediate page.
	if comp.State != contract.BestEffortState {
		t.Fatalf("an A->B->A round-trip total mutation must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.State == contract.CompleteState {
		t.Fatal("must never Complete when an intermediate page reported a different authoritative total")
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
	if len(rs.Records) != 4 {
		t.Fatalf("expected 4 distinct records fetched, got %d", len(rs.Records))
	}
}

func TestRetrieve_UnparseableTotalHeaderDowngrades(t *testing.T) {
	// A 200 page carrying a NON-NUMERIC total-count header ("not-a-number") must map to
	// UNKNOWN (never 0), so the result downgrades to BestEffort and is NEVER Complete(_,0)
	// on a garbage header — the central determinism guard of parseTotalCount.
	for _, header := range []string{"not-a-number", "-1"} {
		f := newFakeDoer()
		f.setWithRawTotal("GET", studiesURL("tcga", 0, thePageSize), 200, loadFixture(t, "studies_page.json"), header)
		c := newConn(t, f)
		p := retrievePlan(t, c, searchQuery())

		rs, comp, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("Retrieve (header %q): %v", header, err)
		}
		if comp.State != contract.BestEffortState {
			t.Fatalf("header %q: an unparseable/negative total must downgrade to BestEffort, got %s", header, comp.State)
		}
		if comp.State == contract.CompleteState && comp.AuthoritativeCount == 0 {
			t.Fatalf("header %q: must never emit Complete(_,0) on a garbage total-count header", header)
		}
		if !strings.Contains(comp.Reason, "UNKNOWN") {
			t.Fatalf("header %q: reason should name the unknown total, got %q", header, comp.Reason)
		}
		if len(rs.Records) != 3 {
			t.Fatalf("header %q: expected 3 records still fetched, got %d", header, len(rs.Records))
		}
	}
}

func TestParseTotalCount_Boundary(t *testing.T) {
	h := func(v string) http.Header {
		hd := http.Header{}
		hd.Set("total-count", v)
		return hd
	}
	for _, tc := range []struct {
		name      string
		header    http.Header
		wantN     int64
		wantKnown bool
	}{
		{"absent", http.Header{}, 0, false},
		{"empty", h(""), 0, false},
		{"zero", h("0"), 0, true},
		{"five", h("5"), 5, true},
		{"padded", h(" 5 "), 5, true},
		{"non-numeric", h("abc"), 0, false},
		{"negative", h("-1"), 0, false},
		{"large", h("9999999999"), 9999999999, true},
	} {
		gotN, gotKnown := parseTotalCount(tc.header)
		if gotN != tc.wantN || gotKnown != tc.wantKnown {
			t.Fatalf("%s: parseTotalCount = (%d,%v), want (%d,%v)", tc.name, gotN, gotKnown, tc.wantN, tc.wantKnown)
		}
	}
}

func TestRetrieve_RelistedIDDowngrades(t *testing.T) {
	// total-count header = 3, but a study (brca_tcga) is re-listed across pages. The
	// connector dedupes (never double-counts) and downgrades to BestEffort because
	// the enumeration is unstable; fetched distinct = 2 != 3.
	f := newFakeDoer()
	f.setWithTotal("GET", studiesURL("tcga", 0, 2), 200, twoStudies(t), 3) // acc, brca
	f.setWithTotal("GET", studiesURL("tcga", 1, 2), 200, relistPage(t), 3) // brca (relisted), luad? no -> brca only
	f.setWithTotal("GET", studiesURL("tcga", 2, 2), 200, loadFixture(t, "studies_page_empty.json"), 3)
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
		t.Fatalf("a re-listed studyId must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason should name the unstable enumeration, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("re-listed id must be deduped to 2 distinct records, got %d", len(rs.Records))
	}
}

func TestRetrieve_MultiPageComplete(t *testing.T) {
	// Page size 2: page0 returns 2, page1 returns 1, total-count = 3 throughout ->
	// Complete walking 2-at-a-time.
	f := newFakeDoer()
	f.setWithTotal("GET", studiesURL("tcga", 0, 2), 200, twoStudies(t), 3)
	f.setWithTotal("GET", studiesURL("tcga", 1, 2), 200, oneStudy(t), 3)
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete walking 2-at-a-time, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 {
		t.Fatalf("expected 3 reconciled across the paged walk, got %d", comp.ReconciledCount)
	}
}

func TestRetrieve_HonorsPlanPageSizeNotLiveConfig(t *testing.T) {
	// Plan is built with page size 2; the connector is then rebuilt with the default
	// page size but executes the STORED plan (page size 2 -> two pages).
	f := newFakeDoer()
	f.setWithTotal("GET", studiesURL("tcga", 0, 2), 200, twoStudies(t), 3)
	f.setWithTotal("GET", studiesURL("tcga", 1, 2), 200, oneStudy(t), 3)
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
	f.setWithTotal("GET", studiesURL("tcga", 0, thePageSize), 200, loadFixture(t, "studies_page.json"), 3)
	f.throttleThen("GET", studiesURL("tcga", 0, thePageSize))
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
	f.set("GET", studiesURL("tcga", 0, thePageSize), 500, nil) // hard outage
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
	f.setWithTotal("GET", studiesURL("tcga", 0, thePageSize), 200, loadFixture(t, "studies_page.json"), 3)
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Retrieve: get/resolve by id --------------------------------------------

func TestRetrieve_GetByIDComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studyURL("brca_tcga"), 200, loadFixture(t, "study_brca_tcga.json"))
	f.set("GET", studyURL("acc_tcga"), 200, loadFixture(t, "study_acc_tcga.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "cbioportal", Operation: "get", IDs: []string{"brca_tcga", "acc_tcga"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected Complete(2,2) for get-by-id, got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	// Forced ascending studyId sort: acc_tcga before brca_tcga even though requested brca first.
	if rs.Records[0].SourceAccession != "acc_tcga" || rs.Records[1].SourceAccession != "brca_tcga" {
		t.Fatalf("get-by-id must emit ascending studyId order, got %q,%q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	// A caller-supplied duplicate studyId on get is BENIGN: dedupe silently, stay Complete(1,1).
	f := newFakeDoer()
	f.set("GET", studyURL("brca_tcga"), 200, loadFixture(t, "study_brca_tcga.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "cbioportal", Operation: "get", IDs: []string{"brca_tcga", "brca_tcga"}})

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
	// One requested studyId 404s upstream -> fetched 1 of 2 -> BestEffort.
	f := newFakeDoer()
	f.set("GET", studyURL("brca_tcga"), 200, loadFixture(t, "study_brca_tcga.json"))
	f.set("GET", studyURL("does_not_exist"), 404, nil)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "cbioportal", Operation: "get", IDs: []string{"brca_tcga", "does_not_exist"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404-on-one-id result must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
}

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "cbioportal", Operation: "get", IDs: []string{"brca_tcga", "   "}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- canonicalization: key-order determinism --------------------------------

func TestCanonicalize_KeyOrderImmune(t *testing.T) {
	// The same logical study with a PERMUTED key order must canonicalize to the SAME
	// bytes (and hence the same per-record hash) as the canonically-ordered fixture.
	idA, a, err := canonicalizeStudy(loadFixture(t, "study_brca_tcga.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	idB, b, err := canonicalizeStudy(loadFixture(t, "study_brca_tcga_permuted.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if idA != idB || idA != "brca_tcga" {
		t.Fatalf("studyId mismatch: %q vs %q", idA, idB)
	}
	if string(a) != string(b) {
		t.Fatalf("key-order permutation must canonicalize byte-identically:\n A=%s\n B=%s", a, b)
	}
	if canon.HashBytes(a) != canon.HashBytes(b) {
		t.Fatal("key-order permutation must yield the same per-record hash")
	}
}

func TestCanonicalize_MissingStudyIDRejected(t *testing.T) {
	_, _, err := canonicalizeStudy([]byte(`{"name":"no id here"}`))
	if err == nil {
		t.Fatal("a study missing studyId must be a hard error (unkeyable record)")
	}
}

// --- Normalize: deterministic, sorted, projected fields, units --------------

func TestNormalize_Deterministic_AndSorts(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// Build the record set in DESCENDING order to prove Normalize re-sorts ascending.
	rs := contract.RecordSet{
		SourceID: "cbioportal",
		Records: []contract.RawRecord{
			canonRec(t, "study_luad_tcga.json"),
			canonRec(t, "study_brca_tcga.json"),
			canonRec(t, "study_acc_tcga.json"),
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
	wantOrder := []string{"acc_tcga", "brca_tcga", "luad_tcga"}
	for i, w := range wantOrder {
		if nr1.Records[i].SourceAccession != w {
			t.Fatalf("Normalize must emit ascending studyId order: at %d got %q want %q", i, nr1.Records[i].SourceAccession, w)
		}
	}
}

func TestNormalize_ProjectedFieldsAndLogicalID(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "cbioportal", Records: []contract.RawRecord{canonRec(t, "study_brca_tcga.json")}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "cbioportal:brca_tcga" {
		t.Fatalf("LogicalID = %q, want cbioportal:brca_tcga", r.LogicalID)
	}
	if r.Fields["study_id"] != "brca_tcga" {
		t.Fatalf("study_id field = %v", r.Fields["study_id"])
	}
	if r.Fields["cancer_type_id"] != "brca" {
		t.Fatalf("cancer_type_id field = %v", r.Fields["cancer_type_id"])
	}
	ct, ok := r.Fields["cancer_type"].(map[string]any)
	if !ok || ct["short_name"] != "BRCA" {
		t.Fatalf("cancer_type sub-block not projected: %v", r.Fields["cancer_type"])
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "cancer_genomics/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_IntegerStaysInteger(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "cbioportal", Records: []contract.RawRecord{canonRec(t, "study_brca_tcga.json")}}
	nr := mustNormalize(t, c, rs)
	b, err := canon.Marshal(nr)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(b)
	// allSampleCount is the integer 1108 and must serialize as integer, not a float.
	if !strings.Contains(s, `"all_sample_count":1108`) || strings.Contains(s, `1108e0`) {
		t.Fatalf("integer allSampleCount must serialize as integer 1108 (UseNumber path); canon = %s", s)
	}
	// status is the integer 0 and must serialize as integer 0.
	if !strings.Contains(s, `"status":0`) {
		t.Fatalf("integer status must serialize as integer 0; canon = %s", s)
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{
		SourceID: "cbioportal",
		Records: []contract.RawRecord{
			canonRec(t, "study_brca_tcga.json"),
			canonRec(t, "study_acc_tcga.json"),
		},
	}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	a := []contract.RawRecord{canonRec(t, "study_brca_tcga.json"), canonRec(t, "study_acc_tcga.json")}
	b := []contract.RawRecord{canonRec(t, "study_acc_tcga.json"), canonRec(t, "study_brca_tcga.json")}
	if deterministicSourceVersion(a) != deterministicSourceVersion(b) {
		t.Fatal("SourceVersion must be order-stable (sorted by studyId)")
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
	mutated[0].Param = "name"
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

// canonRec loads a single-study fixture and canonicalizes it into a RawRecord, the
// same way Retrieve stores records (so Normalize tests see the stored byte form).
func canonRec(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	acc, raw, err := canonicalizeStudy(loadFixture(t, file))
	if err != nil {
		t.Fatalf("canonicalize %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: acc, Raw: raw}
}

// twoStudies returns a JSON array body of [acc_tcga, brca_tcga] (a 2-study page).
func twoStudies(t *testing.T) []byte {
	t.Helper()
	return mustJSON([]json.RawMessage{loadFixture(t, "study_acc_tcga.json"), loadFixture(t, "study_brca_tcga.json")})
}

// oneStudy returns a JSON array body of [luad_tcga] (a 1-study page).
func oneStudy(t *testing.T) []byte {
	t.Helper()
	return mustJSON([]json.RawMessage{loadFixture(t, "study_luad_tcga.json")})
}

// relistPage returns a JSON array body that re-lists brca_tcga (already seen on the
// first page) to exercise the unstable-enumeration downgrade.
func relistPage(t *testing.T) []byte {
	t.Helper()
	return mustJSON([]json.RawMessage{loadFixture(t, "study_brca_tcga.json")})
}

// zzzStudyPage returns a 1-study page for a study sorting AFTER the others (studyId
// "zzz_tcga"), derived in-memory from the luad fixture by rewriting its studyId. Used
// by the A->B->A round-trip test as a distinct 4th record on the last record-bearing
// page (no new testdata file needed).
func zzzStudyPage(t *testing.T) []byte {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(loadFixture(t, "study_luad_tcga.json"), &obj); err != nil {
		t.Fatalf("zzzStudyPage: unmarshal luad fixture: %v", err)
	}
	obj["studyId"] = "zzz_tcga"
	return mustJSON([]json.RawMessage{mustJSON(obj)})
}
