package interpro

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

// interproSpec returns the connectors.Spec equivalent to specs/interpro.yaml. It is
// asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the test.
func interproSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "interpro",
		Domain:   "protein_families",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://www.ebi.ac.uk/interpro/api",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"interpro"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "cursor", ReconcileCount: true, PageSize: 200},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "version", Hash: "sha256"},
		Plugin:     "connectors/interpro/interpro.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(interproSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := interproSpec()
	s.Pagination.PageSize = n
	return s
}

// recordingGovernor records the outcomes the connector reports, so tests can prove
// the Governor saw OutcomeThrottled / OutcomeFailed for the right HTTP statuses.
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
	return contract.NormalizedQuery{SourceID: "interpro", Operation: "search"}
}

func retrievePlan(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

// withRoot registers the API-root response so SourceVersion resolves to "109.0".
func withRoot(f *fakeDoer) {
	f.set("GET", rootURL(), 200, []byte(`{"databases":{"interpro":{"version":"109.0"}}}`))
}

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := interproSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("interpro spec must pass Validate: %v", err)
	}
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture (CC0 redistributable), got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
	if l := s.ContractLicense(); l.Attribution != "" {
		t.Fatalf("CC0 carries no attribution obligation, got %q", l.Attribution)
	}
}

// --- Plan: maps filter, never retrieves -------------------------------------

func TestPlan_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(searchQuery())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "interpro" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateCursor || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.ListURL != listURL(nil, 200) {
		t.Fatalf("match-all list URL = %q, want %q", st.ListURL, listURL(nil, 200))
	}
	if st.PageSize != 200 || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_TypeFilterMapsToServerSideParam(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{
		SourceID: "interpro", Operation: "search",
		Filters: []contract.Filter{{Field: "entry_type", Operator: "eq", Value: "Family"}},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	// "Family" is lowercased to InterPro's "family".
	if st.ListURL != listURL(map[string]string{"type": "family"}, 200) {
		t.Fatalf("entry_type=Family must map to type=family, got %q", st.ListURL)
	}
}

func TestPlan_GetUsesIDsNoListURL(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "interpro", Operation: "get", IDs: []string{"IPR000001", "IPR000003"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.ListURL != "" {
		t.Fatalf("get plan must carry IDs and no list URL, got ids=%v url=%q", st.IDs, st.ListURL)
	}
}

func TestPlan_UnknownFilterFieldUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "interpro", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("unknown filter field must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "interpro", Operation: "search",
		Filters: []contract.Filter{{Field: "entry_type", Operator: "contains", Value: "family"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankFilterValueUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "interpro", Operation: "search",
		Filters: []contract.Filter{{Field: "entry_type", Operator: "eq", Value: "  "}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve: cursor walk, reconcile, downgrade, sort ----------------------

func TestRetrieve_SinglePageCompleteReconciles(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "list_total3.json"))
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
	assertOrder(t, rs, []string{"IPR000001", "IPR000003", "IPR000006"})
	if rs.SourceVersion != "109.0" {
		t.Fatalf("SourceVersion should be the InterPro release 109.0, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_CursorWalkAcrossTwoPagesReconcilesComplete(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "walk_page1.json"))
	// walk_page1's next URL is followed VERBATIM.
	next := "https://www.ebi.ac.uk/interpro/api/entry/interpro/?cursor=CURSOR_PAGE2&page_size=2"
	f.set("GET", next, 200, loadFixture(t, "walk_page2.json"))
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
	assertOrder(t, rs, []string{"IPR000001", "IPR000003", "IPR000006"})
	if !f.sawRequest("cursor=CURSOR_PAGE2") {
		t.Fatal("expected the walk to follow the next cursor URL to page 2")
	}
}

func TestRetrieve_OutOfOrderPageForcesAscendingEmit(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "list_unsorted.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete (3/3), got %s (%s)", comp.State, comp.Reason)
	}
	assertOrder(t, rs, []string{"IPR000001", "IPR000003", "IPR000006"})
	// Guard the assertion itself: prove the input really was unsorted.
	src := string(loadFixture(t, "list_unsorted.json"))
	if strings.Index(src, "IPR000006") > strings.Index(src, "IPR000001") {
		t.Fatal("fixture sanity: list_unsorted.json must list IPR000006 before IPR000001")
	}
}

func TestRetrieve_ShortfallDowngrades(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "list_shortfall.json"))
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

func TestRetrieve_DrainShortfallDowngrades(t *testing.T) {
	// count 5 but the cursor is exhausted (next=null) after only 2 records => the
	// walk DRAINED but fell short -> BestEffort (the "pages not drained to the total"
	// honest shortfall).
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "list_drain_short.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a drained-but-short walk must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
}

func TestRetrieve_UnknownTotalDowngrades(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "list_unknown_total.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unknown count must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason should name the unknown total, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
}

func TestRetrieve_ZeroResultIsComplete(t *testing.T) {
	// A known-zero first page (count 0, results []) is a true Complete(0,0). With no
	// records, SourceVersion still resolves to the root release (109.0), proving the
	// version is provenance not data-derived when the root is available.
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "list_zero.json"))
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
}

func TestRetrieve_TotalMutationDowngrades(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "walk_page1.json"))
	next := "https://www.ebi.ac.uk/interpro/api/entry/interpro/?cursor=CURSOR_PAGE2&page_size=2"
	f.set("GET", next, 200, loadFixture(t, "mutate_page2.json")) // count 2 (mutated), no next
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a mid-walk count mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_ABATotalMutationDowngrades(t *testing.T) {
	// A->B->A: the count mutates on an INTERIOR page and then reverts to page 0's
	// value on the final page (3 -> 4 -> 3). Whole-walk stability tracking must catch
	// the transient divergence and downgrade. pageSize=2 makes the total-derived
	// budget (3/2+2 = 3) wide enough to reach the reverting final page.
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 2), 200, loadFixture(t, "aba_page0.json"))
	f.set("GET", "https://www.ebi.ac.uk/interpro/api/entry/interpro/?cursor=ABA_CURSOR2&page_size=2", 200, loadFixture(t, "aba_page1.json"))
	f.set("GET", "https://www.ebi.ac.uk/interpro/api/entry/interpro/?cursor=ABA_CURSOR3&page_size=2", 200, loadFixture(t, "aba_page2.json"))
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
		t.Fatalf("an A->B->A count mutation must downgrade to BestEffort (never a false Complete), got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") || !strings.Contains(comp.Reason, "3->4") {
		t.Fatalf("reason should report the divergent count (3->4), got %q", comp.Reason)
	}
	assertOrder(t, rs, []string{"IPR000001", "IPR000003", "IPR000006"})
}

func TestRetrieve_RelistedAccessionDedupesAndDowngrades(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "relist_page1.json"))
	f.set("GET", "https://www.ebi.ac.uk/interpro/api/entry/interpro/?cursor=RELIST_CURSOR2&page_size=2", 200, loadFixture(t, "relist_page2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("re-listed accession must be emitted exactly once (expected 3 records), got %d", len(rs.Records))
	}
	assertOrder(t, rs, []string{"IPR000001", "IPR000003", "IPR000006"})
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unstable enumeration (re-listed accession) must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") && !strings.Contains(comp.Reason, "unstable") {
		t.Fatalf("reason should name the re-listed/unstable enumeration, got %q", comp.Reason)
	}
}

func TestRetrieve_CyclicCursorTruncatesAndDowngrades(t *testing.T) {
	// page A -> page B -> back to the FIRST url (page A's route). The URL-cycle guard
	// must break the walk (pages not drained cleanly) and downgrade to BestEffort.
	f := newFakeDoer()
	withRoot(f)
	first := listURL(nil, 2)
	f.set("GET", first, 200, loadFixture(t, "cycle_pageA.json"))
	f.set("GET", "https://www.ebi.ac.uk/interpro/api/entry/interpro/?cursor=CYCLE_B&page_size=2", 200, loadFixture(t, "cycle_pageB.json"))
	// cycle_pageB's next points back to the first URL (?page_size=2), which is `first`.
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
		t.Fatalf("a cyclic cursor must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "cyclic") && !strings.Contains(comp.Reason, "revisited") {
		t.Fatalf("reason should name the cursor cycle, got %q", comp.Reason)
	}
}

func TestRetrieve_SearchBadQueryIsUnsatisfiable(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 400, []byte("bad query"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a 400 list search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "list_total3.json"))
	f.throttleThen("GET", listURL(nil, 200))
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
	f.set("GET", listURL(nil, 200), 500, nil) // hard outage (not 429)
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
	f.set("GET", listURL(nil, 200), 200, loadFixture(t, "list_total3.json"))
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Retrieve: get/resolve by id -------------------------------------------

func TestRetrieve_GetByIDReconcilesComplete(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", entryURL("IPR000001"), 200, loadFixture(t, "entry_IPR000001.json"))
	f.set("GET", entryURL("IPR000003"), 200, loadFixture(t, "entry_IPR000003.json"))
	c := newConn(t, f)
	// Request in DESCENDING order; emit must be ascending.
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "interpro", Operation: "get", IDs: []string{"IPR000003", "IPR000001"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("get-by-id must reconcile to Complete(2,2), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	assertOrder(t, rs, []string{"IPR000001", "IPR000003"})
	if rs.SourceVersion != "109.0" {
		t.Fatalf("SourceVersion should be 109.0, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	id := "IPR000001"
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", entryURL(id), 200, loadFixture(t, "entry_IPR000001.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "interpro", Operation: "get", IDs: []string{id, id}})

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

func TestRetrieve_GetByIDMissing204Downgrades(t *testing.T) {
	// InterPro returns 204 (NOT 404) for a non-existent accession, with a JSON detail
	// body. The 204 must be SKIPPED (its body never canonicalized) -> fetched 1 <
	// authoritative 2 -> BestEffort.
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", entryURL("IPR000001"), 200, loadFixture(t, "entry_IPR000001.json"))
	f.set("GET", entryURL("IPR999999"), 204, []byte(`{"detail":"There is no data associated with the requested URL."}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "interpro", Operation: "get", IDs: []string{"IPR000001", "IPR999999"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("a 204 missing entry must not be an error: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing (204) entry must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "IPR000001" {
		t.Fatalf("expected the one surviving entry, got %+v", rs.Records)
	}
	// The 204 detail body must NEVER have been canonicalized into a record.
	if string(rs.Records[0].Raw) == "" || strings.Contains(string(rs.Records[0].Raw), "no data associated") {
		t.Fatal("the 204 detail body must not be canonicalized into a RawRecord")
	}
}

func TestRetrieve_GetBySubstitutedBodyDowngrades(t *testing.T) {
	// The endpoint returns a 200 body whose own metadata.accession (IPR000999) differs
	// from the requested accession (IPR000001) — a merged/redirected/substituted
	// record. It must NOT backfill the count: dropped -> fetched 0 < 1 -> BestEffort.
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", entryURL("IPR000001"), 200, loadFixture(t, "entry_substituted.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "interpro", Operation: "get", IDs: []string{"IPR000001"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a substituted body must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "did not match") && !strings.Contains(comp.Reason, "substituted") {
		t.Fatalf("reason should name the substituted body, got %q", comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("a substituted record must not be emitted, got %d records", len(rs.Records))
	}
}

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "interpro", Operation: "get", IDs: []string{"  "}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_GetByMalformedIDIsUnsatisfiable(t *testing.T) {
	// A non-blank but malformed accession the API rejects with 400 is caller-fixable
	// -> UnsatisfiableQuery (422), never a hard 500, and the 400 body is never
	// canonicalized into a record.
	f := newFakeDoer()
	withRoot(f)
	f.set("GET", entryURL("not-an-ipr"), 400, []byte(`{"detail":"Invalid accession"}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "interpro", Operation: "get", IDs: []string{"not-an-ipr"}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a malformed get id (upstream 400) must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- SourceVersion: root release, data-derived fallback ---------------------

func TestSourceVersion_FallsBackToDataDigestWhenRootUnavailable(t *testing.T) {
	// No root route is registered -> the root GET 500s -> fetchRelease returns "" ->
	// SourceVersion falls back to the deterministic data digest (a sha256: prefix),
	// proving the fallback path. Completeness is unaffected by the missing root.
	f := newFakeDoer()
	f.set("GET", entryURL("IPR000001"), 200, loadFixture(t, "entry_IPR000001.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "interpro", Operation: "get", IDs: []string{"IPR000001"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a missing root must NOT affect completeness; expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion fallback, got %q", rs.SourceVersion)
	}
}

func TestSourceVersion_OrderStable(t *testing.T) {
	r1 := contract.RawRecord{SourceAccession: "IPR000001", Raw: []byte(`{"a":1}`)}
	r2 := contract.RawRecord{SourceAccession: "IPR000003", Raw: []byte(`{"b":2}`)}
	if deterministicSourceVersion([]contract.RawRecord{r1, r2}) != deterministicSourceVersion([]contract.RawRecord{r2, r1}) {
		t.Fatal("data-derived SourceVersion must be order-stable (sorted by accession)")
	}
	if deterministicSourceVersion(nil) != "" {
		t.Fatal("empty record set must yield an empty data-derived SourceVersion")
	}
}

// --- Normalize: deterministic, key-order-immune, units ----------------------

func TestNormalize_KeyOrderPermutationDeterministic(t *testing.T) {
	accA, rawA, err := canonicalizeEntry(loadFixture(t, "entry_order_a.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	accB, rawB, err := canonicalizeEntry(loadFixture(t, "entry_order_b.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if accA != accB || accA != "IPR000001" {
		t.Fatalf("accession extraction differs: %q vs %q", accA, accB)
	}
	if string(rawA) != string(rawB) {
		t.Fatalf("key-order permutations did not canonicalize identically:\n A=%s\n B=%s", rawA, rawB)
	}

	c := newConn(t, newFakeDoer())
	rsA := contract.RecordSet{SourceID: "interpro", Records: []contract.RawRecord{{SourceAccession: accA, Raw: rawA}}}
	rsB := contract.RecordSet{SourceID: "interpro", Records: []contract.RawRecord{{SourceAccession: accB, Raw: rawB}}}
	hA, err := canon.Hash(mustNormalize(t, c, rsA))
	if err != nil {
		t.Fatalf("hash A: %v", err)
	}
	hB, _ := canon.Hash(mustNormalize(t, c, rsB))
	if hA != hB {
		t.Fatalf("normalized hash differs across key-order permutations: %q vs %q", hA, hB)
	}
	if deterministicSourceVersion(rsA.Records) != deterministicSourceVersion(rsB.Records) {
		t.Fatal("data-derived SourceVersion differs across key-order permutations")
	}
}

func TestNormalize_Deterministic(t *testing.T) {
	c := newConn(t, newFakeDoer())
	acc, raw, err := canonicalizeEntry(loadFixture(t, "entry_IPR000003.json"))
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	rs := contract.RecordSet{SourceID: "interpro", Records: []contract.RawRecord{{SourceAccession: acc, Raw: raw}}}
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
	acc, raw, err := canonicalizeEntry(loadFixture(t, "entry_IPR000003.json"))
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	rs := contract.RecordSet{SourceID: "interpro", Records: []contract.RawRecord{{SourceAccession: acc, Raw: raw}}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "interpro:IPR000003" {
		t.Fatalf("LogicalID = %q, want interpro:IPR000003", r.LogicalID)
	}
	if r.Fields["accession"] != "IPR000003" {
		t.Fatalf("accession field = %v", r.Fields["accession"])
	}
	if r.Fields["name"] != "Retinoid X receptor/HNF4" {
		t.Fatalf("name (single-entry object shape) = %v", r.Fields["name"])
	}
	if r.Fields["entry_type"] != "family" {
		t.Fatalf("entry_type = %v", r.Fields["entry_type"])
	}
	gts, ok := r.Fields["go_terms"].([]string)
	if !ok || len(gts) != 2 || gts[0] != "GO:0003677" || gts[1] != "GO:0003700" {
		t.Fatalf("go_terms projection (sorted) = %v", r.Fields["go_terms"])
	}
	mdb, ok := r.Fields["member_databases"].([]string)
	if !ok || len(mdb) != 2 || mdb[0] != "pfam" || mdb[1] != "profile" {
		t.Fatalf("member_databases projection (sorted) = %v", r.Fields["member_databases"])
	}
	for _, k := range []string{"protein_count", "structure_count", "taxa_count"} {
		if r.Units[k] != "count" {
			t.Fatalf("%s must be unit-stamped \"count\", got %q", k, r.Units[k])
		}
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "protein_families/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_ListMetadataFlatNameShapeResolves(t *testing.T) {
	// The LIST-page metadata carries a FLAT `name` string (not the single-entry's
	// {name, short} object). nameValue must resolve both shapes; here we feed the
	// canonicalized list metadata and assert the flat name surfaces.
	page, perr := decodeListPage(loadFixture(t, "list_total3.json"))
	if perr != nil {
		t.Fatalf("decode list page: %v", perr)
	}
	if len(page.records) != 3 {
		t.Fatalf("expected 3 list records, got %d", len(page.records))
	}
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "interpro", Records: page.records}
	nr := mustNormalize(t, c, rs)
	byAcc := map[string]any{}
	for _, r := range nr.Records {
		byAcc[r.SourceAccession] = r.Fields["name"]
	}
	if byAcc["IPR000001"] != "Kringle" {
		t.Fatalf("flat list name for IPR000001 = %v, want \"Kringle\"", byAcc["IPR000001"])
	}
}

func TestNormalize_EmitsInAccessionOrder(t *testing.T) {
	c := newConn(t, newFakeDoer())
	a1, ra, _ := canonicalizeEntry(loadFixture(t, "entry_IPR000001.json"))
	a3, rc, _ := canonicalizeEntry(loadFixture(t, "entry_IPR000003.json"))
	// Feed in DESCENDING order; Normalize must re-emit ascending by accession.
	rs := contract.RecordSet{SourceID: "interpro", Records: []contract.RawRecord{
		{SourceAccession: a3, Raw: rc}, {SourceAccession: a1, Raw: ra},
	}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 2 || nr.Records[0].SourceAccession != "IPR000001" || nr.Records[1].SourceAccession != "IPR000003" {
		t.Fatalf("Normalize must emit in ascending accession order, got %v", []string{nr.Records[0].SourceAccession, nr.Records[1].SourceAccession})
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
	mutated[0].Param = "different"
	if canon.HashBytes(mustJSON(mutated)) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ----------------------------------------------------------------

func assertOrder(t *testing.T, rs contract.RecordSet, want []string) {
	t.Helper()
	if len(rs.Records) != len(want) {
		t.Fatalf("expected %d records, got %d (%v)", len(want), len(rs.Records), accs(rs))
	}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("emitted order at %d: got %q want %q (full: %v)", i, rs.Records[i].SourceAccession, want[i], accs(rs))
		}
	}
	for i := 1; i < len(rs.Records); i++ {
		if rs.Records[i-1].SourceAccession >= rs.Records[i].SourceAccession {
			t.Fatalf("emitted order not strictly ascending at %d: %q !< %q", i, rs.Records[i-1].SourceAccession, rs.Records[i].SourceAccession)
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
