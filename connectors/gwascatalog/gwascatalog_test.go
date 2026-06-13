package gwascatalog

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"pinakes.sh/pinakes/connectors"
	"pinakes.sh/pinakes/engine/canon"
	"pinakes.sh/pinakes/engine/contract"
)

// gwasSpec returns the connectors.Spec equivalent to specs/gwas-catalog.yaml. It is
// asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML shape is
// exercised in CI without adding a YAML dependency to the test.
func gwasSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "gwas-catalog",
		Domain:   "gwas",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://www.ebi.ac.uk/gwas/rest/api",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"gwas_study", "gwas_association", "dbsnp_rs", "pubmed_id", "efo"},
		License: connectors.LicenseSpec{
			SPDX: "LicenseRef-EMBL-EBI-Terms", Redistribute: false, Snapshot: false, Copyleft: false,
			Attribution: "Data from the NHGRI-EBI GWAS Catalog (https://www.ebi.ac.uk/gwas), an EMBL-EBI resource; aggregated published GWAS data is subject to the original authors' terms. Please cite the GWAS Catalog and the underlying studies.",
		},
		Pagination: connectors.PaginationSpec{Style: "page", ReconcileCount: true, PageSize: 200},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/gwascatalog/gwascatalog.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(gwasSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := gwasSpec()
	s.Pagination.PageSize = n
	return s
}

const thePageSize int64 = 200

// path constants mirroring the connector's collection registry.
const (
	studiesPath = "/studies"
	assocPath   = "/associations"
	snpsPath    = "/singleNucleotidePolymorphisms"
)

// --- governor helpers -------------------------------------------------------

type recordingGovernor struct {
	mu        sync.Mutex
	outcomes  []contract.Outcome
	acquires  int
	failAfter int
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

func noGov() *contract.Governor { return contract.NewGovernor("test", nil) }

// --- query/plan helpers -----------------------------------------------------

// studySearch is a studies search on disease_trait=Asthma.
func studySearch() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "gwas-catalog",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "disease_trait", Operator: "eq", Value: "Asthma"}},
	}
}

// snpSearch is a snps search on snp_rs_id=rs100 (a VERIFIABLE filter: BodyField=rsId).
func snpSearch(value string) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "gwas-catalog",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "snp_rs_id", Operator: "eq", Value: value}},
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

// studySearchURL/snpSearchURL/snpByIDURL/studyByIDURL build the exact request URLs.
func studySearchURL(page, size int64) string {
	return searchURL(studiesPath, "/search/findByDiseaseTrait", "diseaseTrait", "Asthma", "accessionId", page, size)
}
func snpSearchURL(value string, page, size int64) string {
	return searchURL(snpsPath, "/search/findByRsId", "rsId", value, "rsId", page, size)
}
func studyByIDURL(id string) string { return byIDURL(studiesPath, id) }
func snpByIDURL(id string) string   { return byIDURL(snpsPath, id) }

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := gwasSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("gwas spec must pass Validate: %v", err)
	}
	// redistribute:false => IndexProxy (index-and-proxy, never host-and-serve). The
	// aggregated upstream study data carries heterogeneous third-party terms.
	if got := s.Posture(); got != contract.IndexProxy {
		t.Fatalf("expected IndexProxy posture (redistribute:false), got %s", got)
	}
	if l := s.ContractLicense(); l.Redistribute {
		t.Fatalf("expected non-redistributable license, got %+v", l)
	}
	if s.License.Attribution == "" {
		t.Fatal("an aggregator must carry a non-empty attribution string")
	}
}

// --- Plan: maps filters -> search endpoint, never retrieves -----------------

func TestPlan_MapsFilterToSearch_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(studySearch())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "gwas-catalog" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginatePage || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.Collection != "studies" || st.SearchParam != "diseaseTrait" || st.SearchValue != "Asthma" {
		t.Fatalf("plan did not resolve the studies/diseaseTrait search: %+v", st)
	}
	if st.SearchPath != "/search/findByDiseaseTrait" {
		t.Fatalf("plan search path = %q", st.SearchPath)
	}
	if st.PageSize != thePageSize || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_FieldMappings(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, tc := range []struct {
		field, value, wantColl, wantParam string
	}{
		{"disease_trait", "Asthma", "studies", "diseaseTrait"},
		{"efo_trait", "EFO_0000270", "studies", "efoTrait"},
		{"pubmed_id", "20860503", "studies", "pubmedId"},
		{"rs_id", "rs100", "associations", "rsId"},
		{"study_accession", "GCST000001", "associations", "accessionId"},
		{"snp_rs_id", "rs100", "snps", "rsId"},
	} {
		p, err := c.Plan(contract.NormalizedQuery{
			SourceID: "gwas-catalog", Operation: "search",
			Filters: []contract.Filter{{Field: tc.field, Operator: "eq", Value: tc.value}},
		})
		if err != nil {
			t.Fatalf("Plan %s: %v", tc.field, err)
		}
		var st planSteps
		_ = json.Unmarshal(p.Steps, &st)
		if st.Collection != tc.wantColl || st.SearchParam != tc.wantParam || st.SearchValue != tc.value {
			t.Fatalf("field %q -> coll=%s param=%s value=%s, want %s/%s/%s", tc.field, st.Collection, st.SearchParam, st.SearchValue, tc.wantColl, tc.wantParam, tc.value)
		}
	}
}

func TestPlan_GetUsesIDsAndCollection(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "get",
		IDs:     []string{"GCST000001", "GCST000002"},
		Filters: []contract.Filter{{Field: "collection", Operator: "eq", Value: "studies"}},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.Collection != "studies" || st.SearchParam != "" {
		t.Fatalf("get plan must carry IDs + collection and no search param, got %+v", st)
	}
}

func TestPlan_NoFilterSearchRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "gwas-catalog", Operation: "search"})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a no-filter search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_MultiFilterSearchRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "search",
		Filters: []contract.Filter{
			{Field: "disease_trait", Operator: "eq", Value: "Asthma"},
			{Field: "efo_trait", Operator: "eq", Value: "EFO_0000270"},
		},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a multi-field search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_UnknownFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("unknown filter field must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "search",
		Filters: []contract.Filter{{Field: "disease_trait", Operator: "contains", Value: "Asthma"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "search",
		Filters: []contract.Filter{{Field: "disease_trait", Operator: "eq", Value: "   "}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_CollectionDisagreementRejected(t *testing.T) {
	// A `collection` selector that disagrees with the field's collection is caller-fixable.
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "search",
		Filters: []contract.Filter{
			{Field: "collection", Operator: "eq", Value: "snps"},
			{Field: "disease_trait", Operator: "eq", Value: "Asthma"}, // studies field
		},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a collection/field disagreement must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_GetMissingCollectionRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "get", IDs: []string{"GCST000001"},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a get without a collection must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// guard e: EMPTY get ids => 422 at PLAN.
func TestPlan_EmptyGetIDsRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, ids := range [][]string{nil, {}, {"   ", "\t"}} {
		_, err := c.Plan(contract.NormalizedQuery{
			SourceID: "gwas-catalog", Operation: "get", IDs: ids,
			Filters: []contract.Filter{{Field: "collection", Operator: "eq", Value: "studies"}},
		})
		if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("get with empty/blank ids %v must wrap ErrUnsatisfiableQuery (=> 422), got %v", ids, err)
		}
	}
}

// --- Retrieve: Complete, forced sort ----------------------------------------

func TestRetrieve_CompleteReconciles_ForcesSort(t *testing.T) {
	f := newFakeDoer()
	// total=3 with 3 studies listed in NON-sorted order [c,a,b]; the imposed ascending
	// SourceAccession sort must produce study:GCST000001, ...0002, ...0003.
	page := halPage("studies", 3, loadFixture(t, "study_c.json"), loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json"))
	f.set("GET", studySearchURL(0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch())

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
		t.Fatalf("expected start=end=3 (totalElements), got %d/%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	want := []string{"study:GCST000001", "study:GCST000002", "study:GCST000003"}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("imposed sort failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
	if !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_OutOfOrderPagesForcedSort(t *testing.T) {
	// pageSize 1, total 3, scrambled page order c,a,b -> emit a,b,c.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 1), 200, halPage("studies", 3, loadFixture(t, "study_c.json")))
	f.set("GET", studySearchURL(1, 1), 200, halPage("studies", 3, loadFixture(t, "study_a.json")))
	f.set("GET", studySearchURL(2, 1), 200, halPage("studies", 3, loadFixture(t, "study_b.json")))
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete across scrambled pages, got %s (%s)", comp.State, comp.Reason)
	}
	want := []string{"study:GCST000001", "study:GCST000002", "study:GCST000003"}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("scrambled-page forced sort failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
}

func TestRetrieve_KnownZeroIsComplete(t *testing.T) {
	// totalElements=0 with an empty page is an honest Complete(0,0).
	f := newFakeDoer()
	f.set("GET", searchURL(studiesPath, "/search/findByDiseaseTrait", "diseaseTrait", "NoSuchTrait", "accessionId", 0, thePageSize), 200, halPage("studies", 0))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "search",
		Filters: []contract.Filter{{Field: "disease_trait", Operator: "eq", Value: "NoSuchTrait"}},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 0 {
		t.Fatalf("expected Complete(0,0), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected zero records, got %d", len(rs.Records))
	}
}

func TestRetrieve_MultiPageComplete(t *testing.T) {
	// pageSize 2: page0 [a,b] total=3, page1 [c] total=3 -> Complete walking 2-at-a-time.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 3, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 200, halPage("studies", 3, loadFixture(t, "study_c.json")))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 3 {
		t.Fatalf("expected Complete(3) walking 2-at-a-time, got %s reconciled=%d (%s)", comp.State, comp.ReconciledCount, comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
}

func TestRetrieve_DrainsFullPageThenEmpty(t *testing.T) {
	// A full final page (== pageSize) does NOT terminate on its own; the walk must DRAIN to
	// the next (empty) page rather than stopping early at len>=total.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 2, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 200, halPage("studies", 2)) // empty drain
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after draining a full page to the empty page, got %s (%s)", comp.State, comp.Reason)
	}
	saw := false
	for _, u := range f.requestURLs() {
		if strings.Contains(u, "page=1") {
			saw = true
		}
	}
	if !saw {
		t.Fatal("connector must drain a full page to the next (empty) page rather than stopping early at len>=total")
	}
}

func TestRetrieve_UnknownTotalIsNotZero(t *testing.T) {
	// A 200 page with NO totalElements: UNKNOWN, never 0. Records still fetched; NOT Complete.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", -1, loadFixture(t, "study_a.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch())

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
	for _, rawTotal := range []string{`"not-a-number"`, `-1`} {
		f := newFakeDoer()
		f.set("GET", studySearchURL(0, thePageSize), 200, halPageRawTotal("studies", rawTotal, loadFixture(t, "study_a.json")))
		c := newConn(t, f)
		p := retrievePlan(t, c, studySearch())

		rs, comp, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("Retrieve (total %s): %v", rawTotal, err)
		}
		if comp.State != contract.BestEffortState {
			t.Fatalf("total %s: an unparseable/negative total must downgrade to BestEffort, got %s", rawTotal, comp.State)
		}
		if !strings.Contains(comp.Reason, "UNKNOWN") {
			t.Fatalf("total %s: reason should name the unknown total, got %q", rawTotal, comp.Reason)
		}
		if len(rs.Records) != 1 {
			t.Fatalf("total %s: expected 1 record still fetched, got %d", rawTotal, len(rs.Records))
		}
	}
}

func TestRetrieve_ShortfallDowngrades(t *testing.T) {
	// total=5 but a short page returns only 2 -> BestEffort.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", 5, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("fetched < total must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 surviving records, got %d", len(rs.Records))
	}
}

func TestRetrieve_MutatedTotalDowngrades(t *testing.T) {
	// page0 total=3, page1 total=4 (a release landed mid-walk) -> BestEffort.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 3, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 200, halPage("studies", 4, loadFixture(t, "study_c.json")))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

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
	// A->B->A with pageSize=1: total 3->9->3 across pages, fetched reaches the restored 3, so
	// a bookend-only (start==end) check would falsely Complete. The whole-walk latch must
	// catch the intermediate 9.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 1), 200, halPage("studies", 3, loadFixture(t, "study_a.json"))) // total 3
	f.set("GET", studySearchURL(1, 1), 200, halPage("studies", 9, loadFixture(t, "study_b.json"))) // total 3->9
	f.set("GET", studySearchURL(2, 1), 200, halPage("studies", 3, loadFixture(t, "study_c.json"))) // total 9->3 restored
	f.set("GET", studySearchURL(3, 1), 200, halPage("studies", 3))                                 // empty drain
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an A->B->A round-trip total mutation must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 distinct records fetched, got %d", len(rs.Records))
	}
}

func TestRetrieve_TrailingEmptyPageTotalMutationDowngrades(t *testing.T) {
	// guard a: page0 total=2 with [a,b] (a FULL page at pageSize=2, so the walk drains). The
	// drain page reports a MUTATED total=3 with NO rows. The mutation reported ONLY on the
	// trailing empty page must still downgrade.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 2, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 200, halPage("studies", 3)) // mutated total ONLY on the empty drain page
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a total that mutates ONLY on the trailing empty page must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 fetched records still present, got %d", len(rs.Records))
	}
}

func TestRetrieve_TrailingEmpty404PageStillCompletes(t *testing.T) {
	// guard a over-fire guard: a 404 terminal page carries no authoritative total and must
	// NOT trip the mutation latch. page0 total=2 [a,b] (full), drain page 404s -> Complete(2,2).
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 2, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 404, []byte(`{"error":"not found"}`))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a 404 terminal page (unknown total) must not trip the mutation latch; expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
}

// TestRetrieve_TerminalUnknown200PageDowngrades is the TERMINAL-UNKNOWN-TOTAL regression
// (finding 2). The walk drains a full page0 (total=2 [a,b]) into a 200 HAL envelope whose
// own page.totalElements is ABSENT (an authoritative listing page of UNKNOWN count) — NOT a
// 404 clean terminator. Because the terminal authoritative count is UNKNOWN, the walk cannot
// prove it drained and MUST downgrade. Before the fix this falsely Complete(2,2): the 200
// empty page looked identical to a 404 terminator, endTotal kept the prior row-bearing total,
// stableTotal stayed true, and NewComplete was emitted on an unverifiable terminal count.
func TestRetrieve_TerminalUnknown200PageDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 2, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	// page1: a 200 HAL envelope with empty _embedded and NO totalElements (total<0 omits the key).
	f.set("GET", studySearchURL(1, 2), 200, halPage("studies", -1))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 200 terminal page whose totalElements is absent (terminal count UNKNOWN) must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "terminal authoritative count UNKNOWN") {
		t.Fatalf("reason should name the unknown terminal count, got %q", comp.Reason)
	}
	// The rows fetched so far are still surfaced (the downgrade is about certifiability, not loss).
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 fetched rows still present, got %d", len(rs.Records))
	}
}

// TestRetrieve_TerminalUnparseable200PageDowngrades covers the unparseable-total variant of
// the same terminator: a 200 HAL envelope whose totalElements is non-numeric. It is equally
// UNKNOWN and must downgrade (not Complete).
func TestRetrieve_TerminalUnparseable200PageDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 2, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 200, halPageRawTotal("studies", `"not-a-number"`)) // empty rows, garbage total
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 200 terminal page whose totalElements is unparseable must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "terminal authoritative count UNKNOWN") {
		t.Fatalf("reason should name the unknown terminal count, got %q", comp.Reason)
	}
}

// TestRetrieve_TerminalKnown200PageStillCompletes is the OVER-REJECTION guard for finding 2:
// a 200 terminal page that DOES echo a KNOWN totalElements equal to the start total is a clean
// drain (the authoritative count is known and stable), so the walk must STILL Complete. The new
// terminal-unknown downgrade must not fire on a 200 page whose total is present and consistent.
func TestRetrieve_TerminalKnown200PageStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 2, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 200, halPage("studies", 2)) // empty drain, total KNOWN=2 (== start)
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("a 200 terminal page echoing a KNOWN, consistent total must still Complete(2,2), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 drained rows present, got %d", len(rs.Records))
	}
}

func TestRetrieve_RelistedIDDowngrades(t *testing.T) {
	// total=3 but study_a is re-listed across pages. Dedupe (never double-count) + downgrade.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 3, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 200, halPage("studies", 3, loadFixture(t, "study_a.json"))) // a re-listed
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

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

func TestRetrieve_PagesNotDrainedUnstable(t *testing.T) {
	// A full page that re-lists a+b again: dedupe -> unstable; the walk must terminate (not loop).
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, 2), 200, halPage("studies", 3, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(1, 2), 200, halPage("studies", 3, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json")))
	f.set("GET", studySearchURL(2, 2), 200, halPage("studies", 3)) // empty terminator
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a not-fully-drained/unstable walk must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 distinct records after dedupe, got %d", len(rs.Records))
	}
}

// --- Retrieve: SEARCH-FILTER verification (guard b) --------------------------

func TestRetrieve_ExtraneousSearchRowDowngrades(t *testing.T) {
	// guard b: snp search asks rsId=rs100, body total=1 but the single row's rsId is rs999.
	// The extraneous row must be skipped (not stored/counted) -> BestEffort.
	f := newFakeDoer()
	f.set("GET", snpSearchURL("rs100", 0, thePageSize), 200, halPage("singleNucleotidePolymorphisms", 1, loadFixture(t, "snp_wrong.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, snpSearch("rs100"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an extraneous row not matching the planned filter must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("the extraneous row must be skipped (not stored), got %d records", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "not matching the planned filter") {
		t.Fatalf("reason should name the extraneous/filter mismatch, got %q", comp.Reason)
	}
}

func TestRetrieve_MatchingSearchRowStillCompletes(t *testing.T) {
	// guard b over-rejection guard: a matching row (rsId=rs100) Completes(1,1).
	f := newFakeDoer()
	f.set("GET", snpSearchURL("rs100", 0, thePageSize), 200, halPage("singleNucleotidePolymorphisms", 1, loadFixture(t, "snp_a.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, snpSearch("rs100"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a matching row must Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "snp:rs100" {
		t.Fatalf("expected the matching snp:rs100 stored, got %+v", rs.Records)
	}
}

// --- Retrieve: guard b for nested + unverifiable search filters -------------
//
// Regression coverage for the prior false-Complete: only snp_rs_id (BodyField=rsId) was
// re-verified; the other 5 filters trusted the server. disease_trait and pubmed_id ARE on
// the study body at NESTED paths (diseaseTrait.trait, publicationInfo.pubmedId) and are now
// re-verified there; efo_trait and the two associations traversal filters are genuinely not
// on the body and must DOWNGRADE rather than trust the server into a Complete.

// efoSearch / pubmedSearch / assocRsSearch / assocAccSearch build the planned queries for
// the previously-untested filters.
func pubmedSearch(value string) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "gwas-catalog",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "pubmed_id", Operator: "eq", Value: value}},
	}
}
func efoSearch(value string) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "gwas-catalog",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "efo_trait", Operator: "eq", Value: value}},
	}
}
func assocRsSearch(value string) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "gwas-catalog",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "rs_id", Operator: "eq", Value: value}},
	}
}
func assocAccSearch(value string) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "gwas-catalog",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "study_accession", Operator: "eq", Value: value}},
	}
}

// TestRetrieve_NestedDiseaseTraitMismatchDowngrades is the core regression: a studies
// disease_trait=Asthma search served ONE row whose nested diseaseTrait.trait is "Diabetes"
// (page total=1) must NOT certify a Complete by trusting the server. The wrong-trait row is
// extraneous -> skipped (absent from rs.Records) and the walk downgrades to BestEffort.
// Before the fix (BodyField:"" for disease_trait + a top-level-only filterMatches) this
// returned Complete(1,1) with the wrong-trait study stored.
func TestRetrieve_NestedDiseaseTraitMismatchDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", 1, loadFixture(t, "study_wrong_trait.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch()) // disease_trait=Asthma

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a study whose nested diseaseTrait.trait != planned value must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("the wrong-trait (Diabetes) row must be skipped, not stored; got %d records: %+v", len(rs.Records), rs.Records)
	}
	for _, r := range rs.Records {
		if strings.Contains(r.SourceAccession, "GCST000099") {
			t.Fatalf("the extraneous study GCST000099 must never be stored")
		}
	}
	if !strings.Contains(comp.Reason, "not matching the planned filter") {
		t.Fatalf("reason should name the extraneous/filter mismatch, got %q", comp.Reason)
	}
}

// TestRetrieve_NestedDiseaseTraitMatchStillCompletes is the over-rejection guard: a genuinely
// matching nested diseaseTrait.trait="Asthma" row still Completes(1,1) (the nested-path verifier
// must not reject correct rows).
func TestRetrieve_NestedDiseaseTraitMatchStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", 1, loadFixture(t, "study_a.json"))) // trait=Asthma
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a correctly-matching nested-trait row must Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "study:GCST000001" {
		t.Fatalf("expected the matching study:GCST000001 stored, got %+v", rs.Records)
	}
}

// TestRetrieve_NestedPubmedIdMismatchDowngrades: pubmed_id maps to publicationInfo.pubmedId
// (nested). A row whose pubmedId differs from the planned value is extraneous -> downgrade.
func TestRetrieve_NestedPubmedIdMismatchDowngrades(t *testing.T) {
	f := newFakeDoer()
	u := searchURL(studiesPath, "/search/findByPublicationIdPubmedId", "pubmedId", "20860503", "accessionId", 0, thePageSize)
	// study_wrong_pubmed.json has publicationInfo.pubmedId = "99999999" != planned "20860503".
	f.set("GET", u, 200, halPage("studies", 1, loadFixture(t, "study_wrong_pubmed.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, pubmedSearch("20860503"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a study whose nested publicationInfo.pubmedId != planned value must downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("the wrong-pubmed row must be skipped, got %d records", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "not matching the planned filter") {
		t.Fatalf("reason should name the filter mismatch, got %q", comp.Reason)
	}
}

// TestRetrieve_NestedPubmedIdMatchStillCompletes: over-rejection guard for the pubmed_id path.
func TestRetrieve_NestedPubmedIdMatchStillCompletes(t *testing.T) {
	f := newFakeDoer()
	u := searchURL(studiesPath, "/search/findByPublicationIdPubmedId", "pubmedId", "20860503", "accessionId", 0, thePageSize)
	// study_a.json has publicationInfo.pubmedId = "20860503" (the planned value).
	f.set("GET", u, 200, halPage("studies", 1, loadFixture(t, "study_a.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, pubmedSearch("20860503"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a matching pubmed_id row must Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "study:GCST000001" {
		t.Fatalf("expected study:GCST000001 stored, got %+v", rs.Records)
	}
}

// TestRetrieve_UnverifiableFilterNeverCompletes: efo_trait (studies) and the two associations
// traversal filters (rs_id, study_accession) match a value that is NOT present on the returned
// body. Even when the server returns a row and fetched==totalElements, the connector must NOT
// trust the server's filtering into a verbatim Complete (guard b). Each must downgrade to
// BestEffort, while still STORING the row (it is not provably extraneous) and naming the
// unverifiable-filter reason. Before the fix these returned Complete(1,1) on blind trust.
func TestRetrieve_UnverifiableFilterNeverCompletes(t *testing.T) {
	type tc struct {
		name         string
		query        contract.NormalizedQuery
		url          string
		embeddedKey  string
		row          []byte
		wantStoredID string
	}
	cases := []tc{
		{
			name:         "efo_trait studies",
			query:        efoSearch("EFO_0000270"),
			url:          searchURL(studiesPath, "/search/findByEfoTrait", "efoTrait", "EFO_0000270", "accessionId", 0, thePageSize),
			embeddedKey:  "studies",
			row:          loadFixture(t, "study_a.json"),
			wantStoredID: "study:GCST000001",
		},
		{
			name:         "rs_id associations",
			query:        assocRsSearch("rs100"),
			url:          searchURL(assocPath, "/search/findByRsId", "rsId", "rs100", "associationId", 0, thePageSize),
			embeddedKey:  "associations",
			row:          loadFixture(t, "assoc_a.json"),
			wantStoredID: "association:1001",
		},
		{
			name:         "study_accession associations",
			query:        assocAccSearch("GCST000001"),
			url:          searchURL(assocPath, "/search/findByStudyAccessionId", "accessionId", "GCST000001", "associationId", 0, thePageSize),
			embeddedKey:  "associations",
			row:          loadFixture(t, "assoc_a.json"),
			wantStoredID: "association:1001",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFakeDoer()
			f.set("GET", c.url, 200, halPage(c.embeddedKey, 1, c.row))
			conn := newConn(t, f)
			p := retrievePlan(t, conn, c.query)

			// Sanity: the plan must have snapshotted the unverifiable flag (guard f replay safety).
			var st planSteps
			if err := json.Unmarshal(p.Steps, &st); err != nil {
				t.Fatalf("decode steps: %v", err)
			}
			if !st.SearchUnverifiable {
				t.Fatalf("plan for an unverifiable filter must snapshot SearchUnverifiable=true, got %+v", st)
			}
			if st.SearchBodyField != "" {
				t.Fatalf("an unverifiable filter must not carry a body field, got %q", st.SearchBodyField)
			}

			rs, comp, err := conn.Retrieve(p, noGov())
			if err != nil {
				t.Fatalf("Retrieve: %v", err)
			}
			if comp.State != contract.BestEffortState {
				t.Fatalf("an unverifiable filter must NEVER Complete on blind server trust; got %s (%s)", comp.State, comp.Reason)
			}
			if !strings.Contains(comp.Reason, "not re-verifiable") {
				t.Fatalf("reason should name the unverifiable filter, got %q", comp.Reason)
			}
			// The row is NOT provably extraneous, so it is still stored (just not certified Complete).
			if len(rs.Records) != 1 || rs.Records[0].SourceAccession != c.wantStoredID {
				t.Fatalf("expected the un-certified row %q stored, got %+v", c.wantStoredID, rs.Records)
			}
		})
	}
}

// TestFilterMatches_DottedPath unit-tests the nested-path verifier directly, including the
// negative cases (missing segment, non-object intermediate) that must NOT match.
func TestFilterMatches_DottedPath(t *testing.T) {
	// Canonicalize a study body the same way the connector stores it.
	_, canonical, err := canonicalizeRow(loadFixture(t, "study_a.json"), "accessionId")
	if err != nil {
		t.Fatalf("canonicalizeRow: %v", err)
	}
	for _, tc := range []struct {
		path, want string
		match      bool
	}{
		{"diseaseTrait.trait", "Asthma", true},
		{"diseaseTrait.trait", "Diabetes", false},
		{"publicationInfo.pubmedId", "20860503", true},
		{"publicationInfo.pubmedId", "00000000", false},
		{"publicationInfo.author.fullname", "Smith J", true}, // 3-deep path
		{"diseaseTrait.missing", "x", false},                 // missing terminal segment
		{"missing.trait", "x", false},                        // missing intermediate
		{"diseaseTrait.trait.deeper", "x", false},            // descend past a scalar (non-object intermediate)
	} {
		got, err := filterMatches(canonical, tc.path, tc.want)
		if err != nil {
			t.Fatalf("filterMatches(%q,%q): %v", tc.path, tc.want, err)
		}
		if got != tc.match {
			t.Fatalf("filterMatches(%q,%q) = %v, want %v", tc.path, tc.want, got, tc.match)
		}
	}
}

// --- Retrieve: throttle / hard failure --------------------------------------

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	page := halPage("studies", 3, loadFixture(t, "study_a.json"), loadFixture(t, "study_b.json"), loadFixture(t, "study_c.json"))
	f.set("GET", studySearchURL(0, thePageSize), 200, page)
	f.throttleThen("GET", studySearchURL(0, thePageSize))
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch())

	_, comp, err := c.Retrieve(p, rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after 429 throttle: %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled for the 429")
	}
	if rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 429 throttle must NOT be reported as OutcomeFailed")
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after successful retry, got %s", comp.State)
	}
}

func TestRetrieve_500Fails(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 500, nil)
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a 5xx must surface as an error, never a silent drop")
	}
	if errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatal("a 5xx outage must NOT be reclassified as UnsatisfiableQuery")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 500")
	}
}

func TestRetrieve_400IsUnsatisfiable(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 400, []byte(`{"error":"bad request"}`))
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a 400 must surface UnsatisfiableQuery (=> 422), got %v", err)
	}
	if rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 400 is caller-fixable; the Governor must NOT see OutcomeFailed")
	}
	if !rg.saw(contract.OutcomeSuccess) {
		t.Fatal("a 400 must report the Governor outcome as OutcomeSuccess")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", 0))
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	p := retrievePlan(t, c, studySearch())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Retrieve: get/resolve by id --------------------------------------------

func getStudiesPlan(t *testing.T, c *Connector, ids ...string) contract.Plan {
	t.Helper()
	return retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "get", IDs: ids,
		Filters: []contract.Filter{{Field: "collection", Operator: "eq", Value: "studies"}},
	})
}

func TestRetrieve_GetByIDComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studyByIDURL("GCST000001"), 200, loadFixture(t, "study_a.json"))
	f.set("GET", studyByIDURL("GCST000002"), 200, loadFixture(t, "study_b.json"))
	c := newConn(t, f)
	p := getStudiesPlan(t, c, "GCST000002", "GCST000001") // request in descending order

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected Complete(2,2) for get-by-id, got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	// Imposed ascending sort.
	if rs.Records[0].SourceAccession != "study:GCST000001" || rs.Records[1].SourceAccession != "study:GCST000002" {
		t.Fatalf("get-by-id must emit ascending id order, got %q,%q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", studyByIDURL("GCST000001"), 200, loadFixture(t, "study_a.json"))
	c := newConn(t, f)
	p := getStudiesPlan(t, c, "GCST000001", "GCST000001")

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
	// guard d: one id 404s -> fetched 1 of 2 -> BestEffort; the 404 body is never canonicalized.
	f := newFakeDoer()
	f.set("GET", studyByIDURL("GCST000001"), 200, loadFixture(t, "study_a.json"))
	f.set("GET", studyByIDURL("GCST999999"), 404, []byte(`{"error":"not found"}`))
	c := newConn(t, f)
	p := getStudiesPlan(t, c, "GCST000001", "GCST999999")

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404-on-one-id result must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "study:GCST000001" {
		t.Fatalf("the 404 body must never be canonicalized; surviving records = %+v", rs.Records)
	}
}

func TestRetrieve_GetByIDSubstitutedBodyDowngrades(t *testing.T) {
	// guard c: requesting rs050 returns a 200 body whose OWN rsId is rs100 (a merged redirect).
	// The get path must detect bodyID != requested and SKIP it -> fetched 1 of 2 -> BestEffort.
	f := newFakeDoer()
	f.set("GET", snpByIDURL("rs200"), 200, loadFixture(t, "snp_b.json"))           // id matches
	f.set("GET", snpByIDURL("rs050"), 200, loadFixture(t, "snp_substituted.json")) // body rsId is rs100 != rs050
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "gwas-catalog", Operation: "get", IDs: []string{"rs200", "rs050"},
		Filters: []contract.Filter{{Field: "collection", Operator: "eq", Value: "snps"}},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a substituted body (returned id != requested id) must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "snp:rs200" {
		t.Fatalf("only the id-matching record survives, got %+v", rs.Records)
	}
}

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	// A blank id reaching Retrieve (via a hand-built plan, since Plan rejects it earlier).
	c := newConn(t, newFakeDoer())
	p := storedPlan(t, planSteps{Collection: "studies", IDs: []string{"GCST000001", "   "}, PageSize: thePageSize, Reconcile: true})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_GetByMalformedIDIs422(t *testing.T) {
	// guard: a malformed-but-nonblank id elicits a 400 from upstream -> caller-fixable 422.
	f := newFakeDoer()
	f.set("GET", studyByIDURL("not a valid id"), 400, []byte(`{"error":"malformed"}`))
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := getStudiesPlan(t, c, "not a valid id")
	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a malformed-id 400 must surface UnsatisfiableQuery (=> 422), got %v", err)
	}
	if rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 400 on a caller-supplied id must NOT report OutcomeFailed")
	}
}

func TestRetrieve_GetNon200NeverStored(t *testing.T) {
	// guard d: a 500 on a by-id GET is a hard error (an outage, not a skip).
	f := newFakeDoer()
	f.set("GET", studyByIDURL("GCST000001"), 500, nil)
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := getStudiesPlan(t, c, "GCST000001")
	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a 5xx on by-id must surface as an error")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 5xx must report OutcomeFailed")
	}
}

// --- Replayed (stored) plans: guard e + guard f -----------------------------

// storedPlan hand-builds a contract.Plan carrying a connector-private planSteps payload,
// simulating a STORED/replayed plan that executes through Retrieve WITHOUT re-running Plan.
func storedPlan(t *testing.T, st planSteps) contract.Plan {
	t.Helper()
	steps, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("storedPlan: marshal steps: %v", err)
	}
	return contract.Plan{
		SourceID: "gwas-catalog",
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginatePage,
			ReconcileCount: true,
			PageSize:       thePageSize,
		},
		Steps: steps,
	}
}

func TestRetrieve_ReplayedEmptyIDsEmptyParamsIsUnsatisfiable(t *testing.T) {
	// guard e at the Retrieve layer: a replayed plan with empty IDs AND empty search params
	// must surface 422 and NEVER fall through to an unfiltered walk.
	f := newFakeDoer()
	// Register a page that, IF a buggy fall-through walked, could Complete(1,1).
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", 1, loadFixture(t, "study_a.json")))
	c := newConn(t, f)
	p := storedPlan(t, planSteps{Collection: "studies", IDs: []string{}, PageSize: thePageSize, Reconcile: true})

	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a replayed empty-ids/empty-params plan must surface UnsatisfiableQuery (=> 422), got %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Retrieve must not call upstream for a no-target plan; got %d calls", f.callCount())
	}
}

func TestRetrieve_ReplayedNilPlanIsUnsatisfiable(t *testing.T) {
	// {} decodes to a planSteps with nil IDs, empty collection, empty params -> 422.
	f := newFakeDoer()
	c := newConn(t, f)
	p := contract.Plan{SourceID: "gwas-catalog", Steps: []byte(`{}`)}
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a replayed {} plan must surface UnsatisfiableQuery (=> 422), got %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Retrieve must not call upstream for a {} plan; got %d calls", f.callCount())
	}
}

func TestRetrieve_ReplayedSearchOnlyPlanStillCompletes(t *testing.T) {
	// over-rejection guard: a search-only replayed plan that carries a verifiable body field must
	// STILL route to retrieveSearch AND Complete — the verifiability tightening (rule B) must not
	// reject a legitimate, fully re-verifiable replayed search. The plan snapshots SearchBodyField
	// (as a real Plan does), the served row's nested diseaseTrait.trait == "Asthma", so every row
	// is re-verified and the walk reconciles.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", 1, loadFixture(t, "study_a.json")))
	c := newConn(t, f)
	p := storedPlan(t, planSteps{
		Collection: "studies", SearchField: "disease_trait", SearchParam: "diseaseTrait",
		SearchPath: "/search/findByDiseaseTrait", SearchValue: "Asthma",
		SearchBodyField: "diseaseTrait.trait", // a real Plan snapshots this; the row is re-verifiable
		PageSize:        thePageSize, Reconcile: true,
	})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a verifiable search-only replayed plan must still Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected the matching record stored, got %d", len(rs.Records))
	}
}

func TestRetrieve_ReplayedSearchNoBodyFieldNeverCompletes(t *testing.T) {
	// REGRESSION (rule B / guard b at replay): a stale/old/malformed REPLAYED search plan can carry
	// an APPLIED filter (SearchParam/SearchValue set) but NO SearchBodyField and SearchUnverifiable
	// == false (the zero default). It routes to retrieveSearch; fetchPage SKIPS row verification
	// (bodyField==""); the served row matches fetched==totalElements. Before the fix the Complete
	// gate keyed only on the SearchUnverifiable FLAG, so it emitted Complete(1,1) on blind server
	// trust. The gate must instead require that the active filter was actually row-verified — an
	// applied filter with no body field is UNVERIFIABLE regardless of the flag -> BestEffort.
	f := newFakeDoer()
	// study_a.json's diseaseTrait.trait == "Asthma" matches the planned value, so this is NOT an
	// extraneous-row case: the only reason to downgrade is the missing body field (unverifiable).
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", 1, loadFixture(t, "study_a.json")))
	c := newConn(t, f)
	p := storedPlan(t, planSteps{
		Collection: "studies", SearchField: "disease_trait", SearchParam: "diseaseTrait",
		SearchPath: "/search/findByDiseaseTrait", SearchValue: "Asthma",
		// SearchBodyField intentionally "" and SearchUnverifiable intentionally false (the stale shape).
		PageSize: thePageSize, Reconcile: true,
	})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a replayed plan with an applied filter but NO body field must NEVER blind-trust a Complete; got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "not re-verifiable") {
		t.Fatalf("reason should name the unverifiable filter, got %q", comp.Reason)
	}
	// The row is not provably extraneous (the server may have filtered correctly), so it is still
	// stored — just not certified Complete.
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "study:GCST000001" {
		t.Fatalf("expected the un-certified row study:GCST000001 stored, got %+v", rs.Records)
	}
}

func TestRetrieve_SearchHonorsPlanReconcileNotLiveConfig(t *testing.T) {
	// guard f: live reconcile ON, but the PLAN disabled it -> honor the plan, downgrade.
	f := newFakeDoer()
	f.set("GET", studySearchURL(0, thePageSize), 200, halPage("studies", 1, loadFixture(t, "study_a.json")))
	c := newConn(t, f) // live reconcile ON
	p := storedPlan(t, planSteps{
		Collection: "studies", SearchField: "disease_trait", SearchParam: "diseaseTrait",
		SearchPath: "/search/findByDiseaseTrait", SearchValue: "Asthma",
		PageSize: thePageSize, Reconcile: false, // the PLAN disabled reconciliation
	})
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("search Retrieve must honor the plan's Reconcile:false (not live c.reconcile=true), got %s (%s)", comp.State, comp.Reason)
	}
}

func TestRetrieve_GetHonorsPlanReconcileNotLiveConfig(t *testing.T) {
	// guard f on the get/resolve path.
	f := newFakeDoer()
	f.set("GET", studyByIDURL("GCST000001"), 200, loadFixture(t, "study_a.json"))
	c := newConn(t, f) // live reconcile ON
	p := storedPlan(t, planSteps{Collection: "studies", IDs: []string{"GCST000001"}, PageSize: thePageSize, Reconcile: false})
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("get Retrieve must honor the plan's Reconcile:false (not live c.reconcile=true), got %s (%s)", comp.State, comp.Reason)
	}
}

func TestRetrieve_ReplayedIDsOnlyPlanStillCompletes(t *testing.T) {
	// over-rejection guard: an ids-only replayed plan must STILL route to retrieveByID.
	f := newFakeDoer()
	f.set("GET", studyByIDURL("GCST000001"), 200, loadFixture(t, "study_a.json"))
	c := newConn(t, f)
	p := storedPlan(t, planSteps{Collection: "studies", IDs: []string{"GCST000001"}, PageSize: thePageSize, Reconcile: true})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("an ids-only replayed plan must still Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected the study record stored, got %d", len(rs.Records))
	}
}

// --- canonicalization: key-order determinism + _links strip -----------------

func TestCanonicalize_KeyOrderImmune_StripsLinks(t *testing.T) {
	// The same logical study with a PERMUTED key order AND a DIFFERENT _links self href must
	// canonicalize to the SAME bytes (and same per-record hash): _links is stripped, keys sorted.
	idA, a, err := canonicalizeRow(loadFixture(t, "study_a.json"), "accessionId")
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	idB, b, err := canonicalizeRow(loadFixture(t, "study_a_permuted.json"), "accessionId")
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if idA != idB || idA != "GCST000001" {
		t.Fatalf("study id mismatch: %q vs %q", idA, idB)
	}
	if string(a) != string(b) {
		t.Fatalf("key-order permutation + _links strip must canonicalize byte-identically:\n A=%s\n B=%s", a, b)
	}
	if canon.HashBytes(a) != canon.HashBytes(b) {
		t.Fatal("key-order permutation must yield the same per-record hash")
	}
	if strings.Contains(string(a), "_links") {
		t.Fatalf("the transient _links block must be stripped from the canonical Raw, got %s", a)
	}
}

func TestCanonicalize_MissingIDRejected(t *testing.T) {
	if _, _, err := canonicalizeRow([]byte(`{"initialSampleSize":"x"}`), "accessionId"); err == nil {
		t.Fatal("a study missing accessionId must be a hard error (unkeyable record)")
	}
	if _, _, err := canonicalizeRow([]byte(`{"accessionId":"   "}`), "accessionId"); err == nil {
		t.Fatal("a blank/whitespace id must be a hard error")
	}
}

func TestCanonicalize_NumericIDStaysInteger(t *testing.T) {
	// associationId is a string in our fixtures, but pvalueMantissa=5 (an integer) must stay 5.
	_, raw, err := canonicalizeRow(loadFixture(t, "assoc_a.json"), "associationId")
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	s := string(raw)
	if !strings.Contains(s, `"pvalueMantissa":5`) || strings.Contains(s, `5e0`) || strings.Contains(s, `5.0`) {
		t.Fatalf("integer pvalueMantissa must canonicalize as integer 5 (UseNumber path); raw = %s", s)
	}
}

// --- Normalize: deterministic, sorted, projected fields ---------------------

func canonStudy(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	id, raw, err := canonicalizeRow(loadFixture(t, file), "accessionId")
	if err != nil {
		t.Fatalf("canonicalize study %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: "study:" + id, Raw: raw}
}

func canonSnp(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	id, raw, err := canonicalizeRow(loadFixture(t, file), "rsId")
	if err != nil {
		t.Fatalf("canonicalize snp %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: "snp:" + id, Raw: raw}
}

func canonAssoc(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	id, raw, err := canonicalizeRow(loadFixture(t, file), "associationId")
	if err != nil {
		t.Fatalf("canonicalize assoc %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: "association:" + id, Raw: raw}
}

func mustNormalize(t *testing.T, c *Connector, rs contract.RecordSet) contract.NormalizedRecords {
	t.Helper()
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	return nr
}

func TestNormalize_Deterministic_AndSorts(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// Build the set in DESCENDING order to prove Normalize re-sorts ascending.
	rs := contract.RecordSet{
		SourceID: "gwas-catalog",
		Records: []contract.RawRecord{
			canonStudy(t, "study_c.json"),
			canonStudy(t, "study_b.json"),
			canonStudy(t, "study_a.json"),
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
	want := []string{"study:GCST000001", "study:GCST000002", "study:GCST000003"}
	for i, w := range want {
		if nr1.Records[i].SourceAccession != w {
			t.Fatalf("Normalize must emit ascending id order: at %d got %q want %q", i, nr1.Records[i].SourceAccession, w)
		}
	}
}

func TestNormalize_StudyProjectedFields(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "gwas-catalog", Records: []contract.RawRecord{canonStudy(t, "study_a.json")}}
	nr := mustNormalize(t, c, rs)
	r := nr.Records[0]
	if r.LogicalID != "gwas-catalog:study:GCST000001" {
		t.Fatalf("LogicalID = %q", r.LogicalID)
	}
	if r.Fields["record_kind"] != "study" {
		t.Fatalf("record_kind = %v, want study", r.Fields["record_kind"])
	}
	if r.Fields["accession_id"] != "GCST000001" || r.Fields["disease_trait"] != "Asthma" {
		t.Fatalf("study fields not projected: id=%v trait=%v", r.Fields["accession_id"], r.Fields["disease_trait"])
	}
	if r.Fields["pubmed_id"] != "20860503" {
		t.Fatalf("pubmed_id not projected: %v", r.Fields["pubmed_id"])
	}
	if r.Fields["snp_count"] != int64(12) {
		t.Fatalf("snp_count not projected as int64(12): %v (%T)", r.Fields["snp_count"], r.Fields["snp_count"])
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "gwas/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_SnpAndAssocProjectedFields(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "gwas-catalog", Records: []contract.RawRecord{
		canonSnp(t, "snp_a.json"), canonAssoc(t, "assoc_a.json"),
	}}
	nr := mustNormalize(t, c, rs)
	// ascending sort: "association:1001" < "snp:rs100".
	assoc := nr.Records[0]
	if assoc.Fields["record_kind"] != "association" || assoc.Fields["association_id"] != "1001" {
		t.Fatalf("assoc fields not projected: %+v", assoc.Fields)
	}
	if assoc.Fields["or_per_copy_num"] != 1.23 {
		t.Fatalf("or_per_copy_num not projected as float: %v", assoc.Fields["or_per_copy_num"])
	}
	snp := nr.Records[1]
	if snp.Fields["record_kind"] != "snp" || snp.Fields["rs_id"] != "rs100" {
		t.Fatalf("snp fields not projected: %+v", snp.Fields)
	}
	if snp.Fields["functional_class"] != "intron_variant" {
		t.Fatalf("functional_class not projected: %v", snp.Fields["functional_class"])
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "gwas-catalog", Records: []contract.RawRecord{
		canonStudy(t, "study_a.json"), canonSnp(t, "snp_a.json"), canonAssoc(t, "assoc_a.json"),
	}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	a := []contract.RawRecord{canonStudy(t, "study_a.json"), canonStudy(t, "study_b.json")}
	b := []contract.RawRecord{canonStudy(t, "study_b.json"), canonStudy(t, "study_a.json")}
	if deterministicSourceVersion(a) != deterministicSourceVersion(b) {
		t.Fatal("SourceVersion must be order-stable (sorted by id)")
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
	mutated[0].Param = "changed"
	if canon.HashBytes(mustJSON(mutated)) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}
