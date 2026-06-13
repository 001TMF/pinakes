package clinicaltrials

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

// ctgovSpec returns the connectors.Spec equivalent to specs/clinicaltrials.yaml. It
// is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the test.
func ctgovSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "clinicaltrials",
		Domain:   "clinical_trials",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://clinicaltrials.gov/api/v2",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"nct"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "token", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/clinicaltrials/clinicaltrials.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(ctgovSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := ctgovSpec()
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

// condParams is the canonical query.* param map for the condition=cancer fixture.
var condParams = map[string]string{"query.cond": "cancer"}

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "clinicaltrials",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "condition", Operator: "contains", Value: "cancer"}},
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
	s := ctgovSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("clinicaltrials spec must pass Validate: %v", err)
	}
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
}

// --- Plan: maps filter -> params, never retrieves ---------------------------

func TestPlan_MapsFilterToParams_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(searchQuery())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "clinicaltrials" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateToken || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.Query["query.cond"] != "cancer" {
		t.Fatalf("condition=cancer not translated to query.cond: %v", st.Query)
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
		{"term", "aspirin", "query.term", "aspirin"},
		{"condition", "lung cancer", "query.cond", "lung cancer"},
		{"intervention", "pembrolizumab", "query.intr", "pembrolizumab"},
		{"sponsor", "Pfizer", "query.spons", "Pfizer"},
		{"location", "Boston", "query.locn", "Boston"},
		{"title", "phase 3", "query.titles", "phase 3"},
	}
	for _, tc := range cases {
		p, err := c.Plan(contract.NormalizedQuery{
			SourceID: "clinicaltrials", Operation: "search",
			Filters: []contract.Filter{{Field: tc.field, Operator: "contains", Value: tc.value}},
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
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "clinicaltrials", Operation: "get", IDs: []string{"NCT00000001", "NCT00000002"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || len(st.Query) != 0 {
		t.Fatalf("get plan must carry IDs and no query, got ids=%v query=%v", st.IDs, st.Query)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "clinicaltrials", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "contains", Value: "x"}},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("rejected search filter must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_ZeroFilterSearchIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "clinicaltrials", Operation: "search"})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("zero-filter search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "clinicaltrials", Operation: "search",
		Filters: []contract.Filter{{Field: "condition", Operator: "eq", Value: "cancer"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "clinicaltrials", Operation: "search",
		Filters: []contract.Filter{{Field: "condition", Operator: "contains", Value: "  "}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve: cursor walk, reconcile, downgrade, sort, get, throttle -------

func TestRetrieve_SinglePageCompleteReconciles_ForcesAscendingEmit(t *testing.T) {
	// One page, total 3, 3 records (listed OUT of nctId order in page_total3.json's
	// sibling page_unsorted.json). Here we use page_total3 which is already in order
	// but the dedicated out-of-order test below proves the client-side sort.
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "page_total3.json"))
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
	want := []string{"NCT00000001", "NCT00000002", "NCT00000003"}
	assertOrder(t, rs, want)
	if rs.SourceVersion == "" || !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_CursorWalkAcrossTwoPagesReconcilesComplete(t *testing.T) {
	// page1 (no token): total 3, records [NCT0003, NCT0001], nextPageToken=TOKEN_PAGE2.
	// page2 (pageToken=TOKEN_PAGE2): total 3, record [NCT0002], no token -> walk ends.
	// fetched 3 == total 3 -> Complete; emitted strictly ascending across the page
	// boundary by the imposed client-side nctId sort.
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "walk_page1.json"))
	f.set("GET", searchURL(condParams, "TOKEN_PAGE2", 1000), 200, loadFixture(t, "walk_page2.json"))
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
	assertOrder(t, rs, []string{"NCT00000001", "NCT00000002", "NCT00000003"})
	// Prove the second page was actually fetched via the nextPageToken cursor.
	if !f.sawRequest("pageToken=TOKEN_PAGE2") {
		t.Fatal("expected the walk to follow nextPageToken to page 2")
	}
}

func TestRetrieve_OutOfOrderPageForcesAscendingEmit(t *testing.T) {
	// The page lists records OUT of nctId order ([NCT0003, NCT0001, NCT0002]). The
	// imposed client-side ascending nctId sort MUST reorder them to strictly
	// ascending, proving invariant #3 non-vacuously (deleting the sort.Slice fails it).
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "page_unsorted.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete (3/3), got %s (%s)", comp.State, comp.Reason)
	}
	assertOrder(t, rs, []string{"NCT00000001", "NCT00000002", "NCT00000003"})
	// Guard the assertion itself: prove the input really was unsorted.
	src := string(loadFixture(t, "page_unsorted.json"))
	if strings.Index(src, "NCT00000003") > strings.Index(src, "NCT00000001") {
		t.Fatal("fixture sanity: page_unsorted.json must list NCT00000003 before NCT00000001")
	}
}

func TestRetrieve_CountMismatchDowngrades(t *testing.T) {
	// totalCount 2 but only 1 record returned and no nextPageToken -> fetched 1 != 2
	// -> BestEffort (an honest shortfall).
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "page_mismatch.json"))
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
	// No totalCount field at all -> total UNKNOWN (never 0) -> BestEffort, never a
	// false Complete(0,0) or Complete(2,2).
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "page_unknown_total.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unknown totalCount must downgrade to BestEffort, got %s", comp.State)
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
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "walk_page1.json"))
	f.set("GET", searchURL(condParams, "TOKEN_PAGE2", 1000), 200, loadFixture(t, "mutate_page2.json")) // total 2 (mutated), fresh nctId, no token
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
	// page0: total 3, [NCT0003, NCT0001], token ABA_TOKEN2.
	// page1: total 4 (mutated UP), [NCT0002], token ABA_TOKEN3.
	// page2: total 3 (reverted), [] empty, no token -> walk ends.
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 2), 200, loadFixture(t, "aba_page0.json"))
	f.set("GET", searchURL(condParams, "ABA_TOKEN2", 2), 200, loadFixture(t, "aba_page1.json"))
	f.set("GET", searchURL(condParams, "ABA_TOKEN3", 2), 200, loadFixture(t, "aba_page2.json"))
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
	assertOrder(t, rs, []string{"NCT00000001", "NCT00000002", "NCT00000003"})
}

func TestRetrieve_ZeroResultIsComplete(t *testing.T) {
	// A known-zero first page (totalCount 0, studies []) is a true Complete(0,0) — NOT
	// an unknown-total downgrade and NOT a false BestEffort. SourceVersion is empty
	// because there are no records to digest.
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "page_zero.json"))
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

func TestRetrieve_RelistedNCTIDDedupesAndDowngrades(t *testing.T) {
	// page1 returns [NCT0003, NCT0001] with a token; page2 re-lists NCT0001 then adds
	// NCT0002. The re-listed nctId must be (a) emitted exactly once (dedup prevents a
	// double-count) and (b) downgrade to BestEffort naming the unstable enumeration.
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "relist_page1.json"))
	f.set("GET", searchURL(condParams, "RELIST_TOKEN2", 1000), 200, loadFixture(t, "relist_page2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("re-listed nctId must be emitted exactly once (expected 3 records), got %d", len(rs.Records))
	}
	assertOrder(t, rs, []string{"NCT00000001", "NCT00000002", "NCT00000003"})
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unstable enumeration (re-listed nctId) must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") && !strings.Contains(comp.Reason, "unstable") {
		t.Fatalf("reason should name the re-listed/unstable enumeration, got %q", comp.Reason)
	}
}

func TestRetrieve_SearchBadQueryIsUnsatisfiable(t *testing.T) {
	// A 400 from the search endpoint is a caller-fixable bad query -> UnsatisfiableQuery
	// (422), never a 500. (Plan accepts the field; the upstream rejects the value.)
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 400, []byte("bad query"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a 400 search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "page_total3.json"))
	f.throttleThen("GET", searchURL(condParams, "", 1000))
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
	f.set("GET", searchURL(condParams, "", 1000), 500, nil) // hard outage (not 429)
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
	f.set("GET", searchURL(condParams, "", 1000), 200, loadFixture(t, "page_total3.json"))
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Retrieve: get/resolve by id -------------------------------------------

func TestRetrieve_GetByIDReconcilesComplete(t *testing.T) {
	// get by two ids: fetch /studies/{nctId} each; authoritative total = len(ids) = 2.
	f := newFakeDoer()
	f.set("GET", studyURL("NCT00000001"), 200, loadFixture(t, "study_NCT00000001.json"))
	f.set("GET", studyURL("NCT00000002"), 200, loadFixture(t, "study_NCT00000002.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "clinicaltrials", Operation: "get", IDs: []string{"NCT00000002", "NCT00000001"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("get-by-id must reconcile to Complete(2,2), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	// Emitted in ascending nctId order regardless of request order.
	assertOrder(t, rs, []string{"NCT00000001", "NCT00000002"})
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	id := "NCT00000001"
	f := newFakeDoer()
	f.set("GET", studyURL(id), 200, loadFixture(t, "study_NCT00000001.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "clinicaltrials", Operation: "get", IDs: []string{id, id}})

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

func TestRetrieve_GetByIDMissingStudyDowngrades(t *testing.T) {
	// One id resolves, the other 404s (missing study) -> fetched 1 < authoritative 2
	// -> BestEffort (never a false Complete).
	f := newFakeDoer()
	f.set("GET", studyURL("NCT00000001"), 200, loadFixture(t, "study_NCT00000001.json"))
	f.set("GET", studyURL("NCT09999999"), 404, []byte("NCT number NCT09999999 not found"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "clinicaltrials", Operation: "get", IDs: []string{"NCT00000001", "NCT09999999"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("a 404 single study must not be an error: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing study must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "NCT00000001" {
		t.Fatalf("expected the one surviving study, got %+v", rs.Records)
	}
}

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "clinicaltrials", Operation: "get", IDs: []string{"  "}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_GetByMalformedIDIsUnsatisfiable(t *testing.T) {
	// A non-blank but malformed nctId the API rejects with 400 is caller-fixable ->
	// UnsatisfiableQuery (422), never a hard 500 (parity with the search bad-query
	// path and audit #2; the prior pass canonicalized the 400 error body and 500'd).
	f := newFakeDoer()
	f.set("GET", studyURL("NCT-not-a-real-id"), 400, []byte(`{"message":"Invalid NCT number"}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "clinicaltrials", Operation: "get", IDs: []string{"NCT-not-a-real-id"}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a malformed get id (upstream 400) must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Normalize: deterministic, key-order-immune, units ----------------------

func TestNormalize_KeyOrderPermutationDeterministic(t *testing.T) {
	// The SAME study in two different key orders (top-level AND nested) must
	// canonicalize to byte-identical Raw and therefore an identical logical hash and
	// SourceVersion.
	accA, rawA, err := canonicalizeStudy(loadFixture(t, "study_order_a.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	accB, rawB, err := canonicalizeStudy(loadFixture(t, "study_order_b.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if accA != accB || accA != "NCT00000001" {
		t.Fatalf("nctId extraction differs: %q vs %q", accA, accB)
	}
	if string(rawA) != string(rawB) {
		t.Fatalf("key-order permutations did not canonicalize identically:\n A=%s\n B=%s", rawA, rawB)
	}

	c := newConn(t, newFakeDoer())
	rsA := contract.RecordSet{SourceID: "clinicaltrials", Records: []contract.RawRecord{{SourceAccession: accA, Raw: rawA}}}
	rsB := contract.RecordSet{SourceID: "clinicaltrials", Records: []contract.RawRecord{{SourceAccession: accB, Raw: rawB}}}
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
	acc, raw, err := canonicalizeStudy(loadFixture(t, "study_NCT00000001.json"))
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	rs := contract.RecordSet{SourceID: "clinicaltrials", Records: []contract.RawRecord{{SourceAccession: acc, Raw: raw}}}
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
	acc, raw, err := canonicalizeStudy(loadFixture(t, "study_NCT00000001.json"))
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	rs := contract.RecordSet{SourceID: "clinicaltrials", Records: []contract.RawRecord{{SourceAccession: acc, Raw: raw}}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "clinicaltrials:"+acc {
		t.Fatalf("LogicalID = %q, want clinicaltrials:%s", r.LogicalID, acc)
	}
	if r.Fields["nct_id"] != acc {
		t.Fatalf("nct_id field = %v, want %q", r.Fields["nct_id"], acc)
	}
	if r.Fields["overall_status"] != "COMPLETED" {
		t.Fatalf("overall_status = %v", r.Fields["overall_status"])
	}
	conds, ok := r.Fields["conditions"].([]string)
	if !ok || len(conds) != 1 || conds[0] != "Lung Cancer" {
		t.Fatalf("conditions projection = %v", r.Fields["conditions"])
	}
	// enrollment_count is a count and MUST be unit-stamped "count".
	if u := r.Units["enrollment_count"]; u != "count" {
		t.Fatalf("enrollment_count must be unit-stamped \"count\", got %q", u)
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "clinical_trials/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_EmitsInNCTIDOrder(t *testing.T) {
	c := newConn(t, newFakeDoer())
	a1, ra, _ := canonicalizeStudy(loadFixture(t, "study_NCT00000001.json"))
	a2, rb, _ := canonicalizeStudy(loadFixture(t, "study_NCT00000002.json"))
	// Feed in DESCENDING order; Normalize must re-emit ascending by nctId.
	rs := contract.RecordSet{SourceID: "clinicaltrials", Records: []contract.RawRecord{
		{SourceAccession: a2, Raw: rb}, {SourceAccession: a1, Raw: ra},
	}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 2 || nr.Records[0].SourceAccession != "NCT00000001" || nr.Records[1].SourceAccession != "NCT00000002" {
		t.Fatalf("Normalize must emit in ascending nctId order, got %v", []string{nr.Records[0].SourceAccession, nr.Records[1].SourceAccession})
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	r1 := contract.RawRecord{SourceAccession: "NCT00000001", Raw: []byte(`{"a":1}`)}
	r2 := contract.RawRecord{SourceAccession: "NCT00000002", Raw: []byte(`{"b":2}`)}
	a := []contract.RawRecord{r1, r2}
	b := []contract.RawRecord{r2, r1}
	if deterministicSourceVersion(a) != deterministicSourceVersion(b) {
		t.Fatal("SourceVersion must be order-stable (sorted by nctId)")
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
	mutated[0].Param = "query.spons"
	if canon.HashBytes(mustJSON(mutated)) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ----------------------------------------------------------------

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
