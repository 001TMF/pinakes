package geneontology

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

// geneontologySpec returns the connectors.Spec equivalent to specs/gene-ontology.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative
// YAML shape is exercised in CI without adding a YAML dependency to the test.
func geneontologySpec() connectors.Spec {
	return connectors.Spec{
		ID:       "gene-ontology",
		Domain:   "ontology",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://www.ebi.ac.uk/QuickGO/services",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"go"},
		License: connectors.LicenseSpec{
			SPDX:         "CC-BY-4.0",
			Redistribute: true,
			Snapshot:     true,
			Copyleft:     false,
			Attribution:  "Gene Ontology Consortium (http://geneontology.org), via EBI QuickGO. Licensed under CC-BY 4.0.",
		},
		Pagination: connectors.PaginationSpec{Style: "page", ReconcileCount: true, PageSize: 25},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/geneontology/geneontology.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(geneontologySpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// specNoReconcile returns the spec with count reconciliation disabled.
func specNoReconcile() connectors.Spec {
	s := geneontologySpec()
	s.Pagination.ReconcileCount = false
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

func listQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{SourceID: "gene-ontology", Operation: "search"}
}

func getQuery(ids ...string) contract.NormalizedQuery {
	return contract.NormalizedQuery{SourceID: "gene-ontology", Operation: "get", IDs: ids}
}

func retrievePlan(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

func mustNormalize(t *testing.T, c *Connector, rs contract.RecordSet) contract.NormalizedRecords {
	t.Helper()
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	return nr
}

func accessions(rs contract.RecordSet) []string {
	out := make([]string, len(rs.Records))
	for i, rr := range rs.Records {
		out[i] = rr.SourceAccession
	}
	return out
}

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := geneontologySpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("gene-ontology spec must pass Validate: %v", err)
	}
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("CC-BY non-copyleft redistributable should be HostServe, got %s", got)
	}
	if l := s.ContractLicense(); l.Attribution == "" {
		t.Fatal("CC-BY license must carry an attribution string")
	}
}

func TestSpec_EmptyAttributionRejected(t *testing.T) {
	s := geneontologySpec()
	s.License.Attribution = ""
	if err := s.Validate(); err == nil {
		t.Fatal("CC-BY with empty attribution must be rejected by Validate")
	}
}

// --- Plan: never retrieves, classifies operations ---------------------------

func TestPlan_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(listQuery())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "gene-ontology" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginatePage || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if !st.List || len(st.IDs) != 0 {
		t.Fatalf("unfiltered search must plan a list walk, got %+v", st)
	}
	if st.PageSize != 25 || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_GetCarriesIDs(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, getQuery("GO:0008150", "GO:0003674"))
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.List {
		t.Fatalf("get plan must carry IDs and not be a list, got %+v", st)
	}
}

func TestPlan_SearchWithFilterIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gene-ontology", Operation: "search",
		Filters: []contract.Filter{{Field: "aspect", Operator: "eq", Value: "biological_process"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a search with a filter must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve list: Complete reconcile, drain, forced sort ------------------

func TestRetrieve_List_CompleteReconciles_DrainsPages(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_page1.json"))
	f.set("GET", listURL(2, 25), 200, loadFixture(t, "list_page2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, listQuery())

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
	// Forced ascending GO-id order across page boundaries.
	want := []string{"GO:0000001", "GO:0000002", "GO:0000003"}
	if got := accessions(rs); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("forced ascending id sort failed: got %v want %v", got, want)
	}
	if !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
	// Drained EXACTLY pages 1 and 2 (no over-walk past pageInfo.total=2).
	reqs := f.requestURLs()
	if len(reqs) != 2 {
		t.Fatalf("expected exactly 2 page requests, got %d: %v", len(reqs), reqs)
	}
}

func TestRetrieve_List_OutOfOrderPageForcedSort(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_outoforder.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, listQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	want := []string{"GO:0000001", "GO:0000002", "GO:0000003"}
	if got := accessions(rs); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("source returned reverse order; connector must force ascending id: got %v want %v", got, want)
	}
}

// --- Retrieve list: BestEffort downgrades -----------------------------------

func TestRetrieve_List_UnknownTotalDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_unknown_total.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, listQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("absent numberOfHits (UNKNOWN) must downgrade, got %s", comp.State)
	}
	if comp.AuthoritativeCount != 0 {
		t.Fatalf("UNKNOWN total must not be reported as an authoritative count, got %d", comp.AuthoritativeCount)
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason should explain the UNKNOWN total: %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 fetched records to survive, got %d", len(rs.Records))
	}
}

func TestRetrieve_List_MutatedTotal_ABA_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_aba_p1.json")) // total 3
	f.set("GET", listURL(2, 25), 200, loadFixture(t, "list_aba_p2.json")) // total 4
	f.set("GET", listURL(3, 25), 200, loadFixture(t, "list_aba_p3.json")) // total 3 again
	c := newConn(t, f)
	p := retrievePlan(t, c, listQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("A->B->A total mutation must downgrade even though start==end, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "A->B->A") {
		t.Fatalf("reason should flag the A->B->A mutation: %q", comp.Reason)
	}
	// start==end==3 (the flip is invisible to a naive start/end check), but the walk
	// drained all 3 pages so all 3 records were fetched.
	if rs.RetrievalStartCount != 3 || rs.RetrievalEndCount != 3 {
		t.Fatalf("expected start=end=3, got %d/%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 fetched records, got %d", len(rs.Records))
	}
}

func TestRetrieve_List_RelistedIDDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_relist_p1.json"))
	f.set("GET", listURL(2, 25), 200, loadFixture(t, "list_relist_p2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, listQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a re-listed id across pages must downgrade, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason should flag the re-listed id: %q", comp.Reason)
	}
	// The duplicate is collapsed: 3 unique ids survive (1,2,3), never double-counted.
	want := []string{"GO:0000001", "GO:0000002", "GO:0000003"}
	if got := accessions(rs); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("dedup failed: got %v want %v", got, want)
	}
}

func TestRetrieve_List_ShortfallDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_shortfall_p1.json"))
	f.set("GET", listURL(2, 25), 200, loadFixture(t, "list_shortfall_p2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, listQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("fetched 3 < numberOfHits 5 must downgrade, got %s", comp.State)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 fetched records, got %d", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "of 5") {
		t.Fatalf("reason should state the shortfall against the total: %q", comp.Reason)
	}
}

func TestRetrieve_List_NotDrainedDowngrades(t *testing.T) {
	// pageInfo is null: no page count to drain against, so completeness cannot be
	// proven even though a total is reported.
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_notdrained.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, listQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing pageInfo.total (undrainable) must downgrade, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "not drained") {
		t.Fatalf("reason should flag the undrained page set: %q", comp.Reason)
	}
}

func TestRetrieve_List_EmptyMidwalkPageDowngrades(t *testing.T) {
	// Page 1 reports numberOfHits=2 with 2 records but pageInfo.total=3 (the server
	// claims 3 pages). Page 2 returns an EMPTY results[] — the server delivered fewer
	// pages than its own pageInfo.total claims. fetched(2) coincidentally equals
	// numberOfHits(2), so a bare empty-page break would emit a FALSE Complete(2,2)
	// without ever walking page 3. The in-range empty page must mark the set undrained
	// and downgrade to BestEffort.
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_empty_midwalk_p1.json"))
	f.set("GET", listURL(2, 25), 200, loadFixture(t, "list_empty_midwalk_p2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, listQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an in-range empty page (page<pageInfo.total) must downgrade, not Complete; got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "not drained") {
		t.Fatalf("reason should flag the undrained page set: %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 fetched records to survive, got %d", len(rs.Records))
	}
}

func TestRetrieve_List_ReconcileDisabledDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_page1.json"))
	f.set("GET", listURL(2, 25), 200, loadFixture(t, "list_page2.json"))
	c, err := New(specNoReconcile(), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, listQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("reconcile disabled must never claim Complete, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "reconcile_count disabled") {
		t.Fatalf("reason should explain reconcile is disabled: %q", comp.Reason)
	}
}

// --- Retrieve get/resolve: dedup, missing, blank, malformed -----------------

func TestRetrieve_Get_CompleteReconciles(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", getURL("GO:0008150", "GO:0003674"), 200, loadFixture(t, "get_two.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, getQuery("GO:0008150", "GO:0003674"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected 2/2, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	// Forced ascending id order regardless of results[] order.
	want := []string{"GO:0003674", "GO:0008150"}
	if got := accessions(rs); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("get must emit forced ascending id order: got %v want %v", got, want)
	}
}

func TestRetrieve_Get_DedupRequestedIDs(t *testing.T) {
	// A caller repeating an id is collapsed to one fetch and one authoritative count.
	f := newFakeDoer()
	f.set("GET", getURL("GO:0008150", "GO:0003674"), 200, loadFixture(t, "get_two.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, getQuery("GO:0008150", "GO:0003674", "GO:0008150"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("deduped to 2 requested + 2 returned must reconcile Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.AuthoritativeCount != 2 {
		t.Fatalf("repeated id must be deduped to authoritative 2, got %d", comp.AuthoritativeCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
}

func TestRetrieve_Get_MissingIDDowngrades(t *testing.T) {
	// Request 3 ids; one is missing upstream, so results carries only 2.
	f := newFakeDoer()
	f.set("GET", getURL("GO:0008150", "GO:0003674", "GO:9999999"), 200, loadFixture(t, "get_missing.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, getQuery("GO:0008150", "GO:0003674", "GO:9999999"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("fetched 2 of 3 requested must downgrade, got %s", comp.State)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 surviving records, got %d", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "of 3") {
		t.Fatalf("reason should state the missing-id shortfall: %q", comp.Reason)
	}
}

func TestRetrieve_Get_RelistedResultDowngrades(t *testing.T) {
	// QuickGO echoes a requested id twice in results[]; we de-dup but cannot reconcile.
	f := newFakeDoer()
	f.set("GET", getURL("GO:0008150"), 200, loadFixture(t, "get_dup.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, getQuery("GO:0008150"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a re-listed result must downgrade, got %s", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the duplicate must be collapsed to 1 record, got %d", len(rs.Records))
	}
}

func TestRetrieve_Get_ExtraneousIDDowngrades(t *testing.T) {
	// Request 2 ids; QuickGO returns one requested id plus one UNREQUESTED id
	// (GO:9999999), so fetched(2) == authoritative(2) on cardinality alone — but a
	// requested id (GO:0003674) is silently absent and a spurious term took its slot.
	// Identity-blind reconciliation would emit a false Complete; the id-SET guard must
	// downgrade to BestEffort and name the unexpected id.
	f := newFakeDoer()
	f.set("GET", getURL("GO:0008150", "GO:0003674"), 200, loadFixture(t, "get_extraneous.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, getQuery("GO:0008150", "GO:0003674"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unrequested returned id must NOT reconcile to Complete (id-set, not count), got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "GO:9999999") || !strings.Contains(comp.Reason, "not requested") {
		t.Fatalf("reason should name the unrequested id: %q", comp.Reason)
	}
	// The spurious term still surfaces in the (BestEffort) set rather than vanishing.
	want := []string{"GO:0008150", "GO:9999999"}
	if got := accessions(rs); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("returned records: got %v want %v", got, want)
	}
}

func TestRetrieve_Get_SecondaryIDResolutionDowngrades(t *testing.T) {
	// QuickGO resolves a secondary/merged GO id (GO:0001071) to its PRIMARY term
	// (GO:0003700), returning one term keyed by the primary, not the requested id.
	// fetched(1) == authoritative(1) on cardinality, but the returned id is not the
	// requested id — a silent identity substitution. The id-SET guard must downgrade.
	f := newFakeDoer()
	f.set("GET", getURL("GO:0001071"), 200, loadFixture(t, "get_secondary.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, getQuery("GO:0001071"))

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a secondary->primary id substitution must NOT reconcile to Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "GO:0003700") {
		t.Fatalf("reason should name the substituted primary id: %q", comp.Reason)
	}
	if got := accessions(rs); len(got) != 1 || got[0] != "GO:0003700" {
		t.Fatalf("expected the returned primary term keyed by its own id, got %v", got)
	}
}

func TestRetrieve_Get_BlankIDIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, getQuery("GO:0008150", "   "))
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_Get_MalformedIDIs422(t *testing.T) {
	// QuickGO rejects a malformed GO id with HTTP 400 -> caller-fixable 422.
	f := newFakeDoer()
	f.set("GET", getURL("NOTAGO"), 400, loadFixture(t, "invalid_id_400.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, getQuery("NOTAGO"))

	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a 400-rejected id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- key-order determinism --------------------------------------------------

func TestRetrieve_KeyOrderDeterminism(t *testing.T) {
	// Two fixtures carry the SAME two logical terms with permuted JSON key order and
	// reversed results[] order; after canonicalization + forced sort the stored Raw
	// bytes and the SourceVersion MUST be byte-identical.
	f1 := newFakeDoer()
	f1.set("GET", getURL("GO:0008150", "GO:0003674"), 200, loadFixture(t, "get_two.json"))
	c1 := newConn(t, f1)
	rs1, _, err := c1.Retrieve(retrievePlan(t, c1, getQuery("GO:0008150", "GO:0003674")), noGov())
	if err != nil {
		t.Fatalf("Retrieve 1: %v", err)
	}

	f2 := newFakeDoer()
	f2.set("GET", getURL("GO:0008150", "GO:0003674"), 200, loadFixture(t, "get_two_keyorder.json"))
	c2 := newConn(t, f2)
	rs2, _, err := c2.Retrieve(retrievePlan(t, c2, getQuery("GO:0008150", "GO:0003674")), noGov())
	if err != nil {
		t.Fatalf("Retrieve 2: %v", err)
	}

	if len(rs1.Records) != len(rs2.Records) {
		t.Fatalf("record counts differ: %d vs %d", len(rs1.Records), len(rs2.Records))
	}
	for i := range rs1.Records {
		if rs1.Records[i].SourceAccession != rs2.Records[i].SourceAccession {
			t.Fatalf("order differs at %d: %q vs %q", i, rs1.Records[i].SourceAccession, rs2.Records[i].SourceAccession)
		}
		if string(rs1.Records[i].Raw) != string(rs2.Records[i].Raw) {
			t.Fatalf("canonical Raw differs for %q despite identical logical content:\n a=%s\n b=%s",
				rs1.Records[i].SourceAccession, rs1.Records[i].Raw, rs2.Records[i].Raw)
		}
	}
	if rs1.SourceVersion != rs2.SourceVersion {
		t.Fatalf("SourceVersion must be key-order invariant: %q vs %q", rs1.SourceVersion, rs2.SourceVersion)
	}

	// And the normalized digests must match too.
	h1, err := canon.Hash(mustNormalize(t, c1, rs1))
	if err != nil {
		t.Fatalf("hash 1: %v", err)
	}
	h2, err := canon.Hash(mustNormalize(t, c2, rs2))
	if err != nil {
		t.Fatalf("hash 2: %v", err)
	}
	if h1 != h2 {
		t.Fatalf("normalized digests must match for key-order permutations: %q vs %q", h1, h2)
	}
}

// --- Normalize --------------------------------------------------------------

func TestNormalize_ProjectsStableFields_StampsOntologyVersion(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", getURL("GO:0008150", "GO:0003674"), 200, loadFixture(t, "get_two.json"))
	c := newConn(t, f)
	rs, _, err := c.Retrieve(retrievePlan(t, c, getQuery("GO:0008150", "GO:0003674")), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	nr := mustNormalize(t, c, rs)
	if nr.SchemaVersion != schemaVersion {
		t.Fatalf("schema version = %q want %q", nr.SchemaVersion, schemaVersion)
	}
	if len(nr.Records) != 2 {
		t.Fatalf("expected 2 normalized records, got %d", len(nr.Records))
	}
	// Records are emitted in LogicalID order: GO:0003674 before GO:0008150.
	first := nr.Records[0]
	if first.LogicalID != "gene-ontology:GO:0003674" || first.SourceAccession != "GO:0003674" {
		t.Fatalf("unexpected first record: %+v", first)
	}
	if first.OntologyVersion == "" || first.OntologyVersion != rs.SourceVersion {
		t.Fatalf("OntologyVersion must be stamped with the source version, got %q (source %q)", first.OntologyVersion, rs.SourceVersion)
	}
	if first.Fields["aspect"] != "molecular_function" {
		t.Fatalf("aspect projection wrong: %v", first.Fields["aspect"])
	}
	// The bp term carries sorted unique synonyms.
	bp := nr.Records[1]
	syns, ok := bp.Fields["synonyms"].([]any)
	if !ok || len(syns) != 2 {
		t.Fatalf("expected 2 sorted synonyms on bp term, got %v", bp.Fields["synonyms"])
	}
	if syns[0] != "biological process" || syns[1] != "physiological process" {
		t.Fatalf("synonyms must be sorted: %v", syns)
	}
	if bp.SourceNative == nil {
		t.Fatal("SourceNative must carry the verbatim canonical Raw")
	}
}

func TestNormalize_DeterministicAcrossRuns(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_page1.json"))
	f.set("GET", listURL(2, 25), 200, loadFixture(t, "list_page2.json"))
	c := newConn(t, f)
	rs, _, err := c.Retrieve(retrievePlan(t, c, listQuery()), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	h1, err := canon.Hash(mustNormalize(t, c, rs))
	if err != nil {
		t.Fatalf("hash 1: %v", err)
	}
	h2, err := canon.Hash(mustNormalize(t, c, rs))
	if err != nil {
		t.Fatalf("hash 2: %v", err)
	}
	if h1 != h2 {
		t.Fatalf("Normalize must be deterministic: %q vs %q", h1, h2)
	}
}

// --- Governor outcomes ------------------------------------------------------

func TestRetrieve_ThrottleReportsThrottled(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_page1.json"))
	f.set("GET", listURL(2, 25), 200, loadFixture(t, "list_page2.json"))
	f.throttleThen("GET", listURL(1, 25)) // one 429 before page 1 succeeds
	c := newConn(t, f)
	g := &recordingGovernor{}

	_, comp, err := c.Retrieve(retrievePlan(t, c, listQuery()), g.governor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a transient 429 then success must still reconcile Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if !g.saw(contract.OutcomeThrottled) {
		t.Fatal("the Governor must have seen OutcomeThrottled for the 429")
	}
}

func TestRetrieve_ServerErrorIsHardFailure(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 500, []byte(`{"messages":["boom"]}`))
	c := newConn(t, f)
	g := &recordingGovernor{}

	_, _, err := c.Retrieve(retrievePlan(t, c, listQuery()), g.governor())
	if err == nil {
		t.Fatal("a 500 must be a hard error, not a silent downgrade")
	}
	if !g.saw(contract.OutcomeFailed) {
		t.Fatal("the Governor must have seen OutcomeFailed for the 5xx")
	}
}

func TestRetrieve_GovernorBudgetError(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(1, 25), 200, loadFixture(t, "list_page1.json"))
	c := newConn(t, f)
	g := &recordingGovernor{failAfter: 1} // first acquire fails

	_, _, err := c.Retrieve(retrievePlan(t, c, listQuery()), g.governor())
	if err == nil {
		t.Fatal("a Governor acquire failure must propagate as an error")
	}
}

// --- FilterSemantics --------------------------------------------------------

func TestFilterSemantics_EmptyFieldsStableHash(t *testing.T) {
	c := newConn(t, newFakeDoer())
	s := c.FilterSemantics()
	if s.BenchmarkVerified {
		t.Fatal("BenchmarkVerified must be false until a live BioRetrievalBench run flips it")
	}
	if len(s.Fields) != 0 {
		t.Fatalf("gene-ontology exposes no filterable fields, got %d", len(s.Fields))
	}
	if !strings.HasPrefix(s.Hash, "sha256:") {
		t.Fatalf("semantics hash must be sha256-prefixed, got %q", s.Hash)
	}
	// Stable across connectors built from the same spec.
	c2 := newConn(t, newFakeDoer())
	if c2.FilterSemantics().Hash != s.Hash {
		t.Fatal("semantics hash must be stable for identical specs")
	}
}
