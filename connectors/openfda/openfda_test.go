package openfda

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// openfdaSpec returns the connectors.Spec equivalent to specs/openfda.yaml. It is
// asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the test.
func openfdaSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "openfda",
		Domain:   "drug_labels",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://api.fda.gov",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 4, Burst: 4, On429: "backoff"},
		Identifiers:   []string{"spl_id", "spl_set_id", "rxcui", "unii"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/openfda/openfda.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(openfdaSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := openfdaSpec()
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

// The canonical search expression for the brand_name=aspirin fixture.
const brandExpr = `openfda.brand_name:"aspirin"`

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "openfda",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "brand_name", Operator: "eq", Value: "aspirin"}},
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
	s := openfdaSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("openfda spec must pass Validate: %v", err)
	}
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
}

// --- Plan: maps filter -> expr, never retrieves -----------------------------

func TestPlan_MapsFilterToExpr_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(searchQuery())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "openfda" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.SearchExpr != brandExpr {
		t.Fatalf("brand_name=aspirin not translated to %q: %q", brandExpr, st.SearchExpr)
	}
	if st.PageSize != 1000 || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_FilterFieldMapping(t *testing.T) {
	c := newConn(t, newFakeDoer())
	cases := []struct {
		field, value, wantExpr string
	}{
		{"brand_name", "aspirin", `openfda.brand_name:"aspirin"`},
		{"generic_name", "ASPIRIN", `openfda.generic_name:"ASPIRIN"`},
		{"manufacturer_name", "Acme Pharma", `openfda.manufacturer_name:"Acme Pharma"`},
		{"substance_name", "ASPIRIN", `openfda.substance_name:"ASPIRIN"`},
		{"rxcui", "1191", `openfda.rxcui:"1191"`},
		{"unii", "R16CO5Y76E", `openfda.unii:"R16CO5Y76E"`},
		{"set_id", "set-aspirin-0001", `set_id:"set-aspirin-0001"`},
	}
	for _, tc := range cases {
		p, err := c.Plan(contract.NormalizedQuery{
			SourceID: "openfda", Operation: "search",
			Filters: []contract.Filter{{Field: tc.field, Operator: "eq", Value: tc.value}},
		})
		if err != nil {
			t.Fatalf("Plan %s: %v", tc.field, err)
		}
		var st planSteps
		_ = json.Unmarshal(p.Steps, &st)
		if st.SearchExpr != tc.wantExpr {
			t.Fatalf("field %q -> %q, want %q", tc.field, st.SearchExpr, tc.wantExpr)
		}
	}
}

func TestPlan_GetUsesIDsNoSearchExpr(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "openfda", Operation: "get", IDs: []string{"id-1", "id-2"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.SearchExpr != "" {
		t.Fatalf("get plan must carry IDs and no search expr, got ids=%v expr=%q", st.IDs, st.SearchExpr)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "openfda", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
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
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "openfda", Operation: "search"})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("zero-filter search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "openfda", Operation: "search",
		Filters: []contract.Filter{{Field: "brand_name", Operator: "contains", Value: "asp"}},
	})
	if err == nil {
		t.Fatal("wrong operator must be a hard error")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "openfda", Operation: "search",
		Filters: []contract.Filter{{Field: "brand_name", Operator: "eq", Value: ""}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve: Complete, sort, BestEffort, 404, 429, search_after, get ------

func TestRetrieve_CompleteReconciles_ForcesSort(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1000), 200, loadFixture(t, "search_page.json"))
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
		t.Fatalf("expected start=end=3 (total), got %d/%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// Forced ascending-id order: a < b < c regardless of source order.
	want := []string{
		"aaaa1111-0000-0000-0000-000000000001",
		"bbbb2222-0000-0000-0000-000000000002",
		"cccc3333-0000-0000-0000-000000000003",
	}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("forced ascending id sort failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
	if rs.SourceVersion == "" || !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_CountMismatchDowngrades(t *testing.T) {
	// meta.results.total = 2 but the page returns only 2 records that we then walk
	// to an empty page... actually total 2 + 2 records would reconcile. To force a
	// mismatch we serve a total of 2 with only ONE returned record and an empty
	// next page (collected 1 != total 2 -> BestEffort).
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1000), 200, loadFixture(t, "sa_first.json")) // total 2, 1 record, no Link
	f.set("GET", searchURL(brandExpr, 1000, 1000), 200, loadFixture(t, "search_page_empty.json"))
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

func TestRetrieve_HugeTotalNotEnumerableDowngrades(t *testing.T) {
	// total far exceeds the offset window (26000) and no search_after cursor is
	// offered -> NEVER a false Complete; honest BestEffort naming the window.
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1000), 200, loadFixture(t, "search_page_huge_total.json"))
	f.set("GET", searchURL(brandExpr, 1000, 1000), 200, loadFixture(t, "search_page_empty.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a result set larger than the offset window must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "offset window") {
		t.Fatalf("reason should name the offset window, got %q", comp.Reason)
	}
}

func TestRetrieve_SearchAfterWalksToComplete(t *testing.T) {
	// The offset walk (page size 1) returns record 1 of a total of 2 with a Link
	// rel="next" cursor; the next offset page is empty; the connector then follows
	// search_after to fetch record 2, reaching total -> Complete. Page size 1 makes
	// the walk deterministic and tiny.
	cursor := `0=1068076800000;1=aaaa1111`
	link := `<https://api.fda.gov/drug/label.json?search=` + "openfda.brand_name%3A%22aspirin%22" +
		`&sort=id%3Aasc&limit=1&search_after=` + "0%3D1068076800000%3B1%3Daaaa1111" + `>; rel="next"`

	f := newFakeDoer()
	// First offset page: 1 record, total 2, carries the Link cursor.
	f.setWithLink("GET", searchURL(brandExpr, 0, 1), 200, loadFixture(t, "sa_first.json"), link)
	// Second offset page (skip=1): empty, so the offset loop terminates and the
	// connector switches to search_after with the cursor from page 1.
	f.set("GET", searchURL(brandExpr, 1, 1), 200, loadFixture(t, "search_page_empty.json"))
	// search_after page: record 2, total 2.
	f.set("GET", searchAfterURL(brandExpr, cursor, 1), 200, loadFixture(t, "sa_second.json"))
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("search_after walk to total must reconcile to Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected 2/2, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records after search_after, got %d", len(rs.Records))
	}
	want := []string{
		"aaaa1111-0000-0000-0000-000000000001",
		"bbbb2222-0000-0000-0000-000000000002",
	}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("id sort across search_after failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
}

func TestRetrieve_SearchNotFoundIsZeroComplete(t *testing.T) {
	// A 404 NOT_FOUND on the search is an honest known-zero result, not an error.
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1000), 404, loadFixture(t, "fault_notfound.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("search 404 must not be an error: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 0 {
		t.Fatalf("expected Complete(0,0) on a known-zero search, got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected zero records, got %d", len(rs.Records))
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1000), 200, loadFixture(t, "search_page.json"))
	// The search GET returns one 429 (no Retry-After) before the 200 body.
	f.throttleThen("GET", searchURL(brandExpr, 0, 1000))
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
	f.set("GET", searchURL(brandExpr, 0, 1000), 500, nil) // hard outage (not 429)
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a non-429 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 500")
	}
}

func TestRetrieve_TotalMutationDowngrades(t *testing.T) {
	// page0 reports total 3 (search_page.json) but a paged walk at size 2 sees the
	// total change to 2 on the second page -> mutation -> BestEffort.
	f := newFakeDoer()
	// Page 0 (skip 0, limit 2): total 3, 2 records.
	f.set("GET", searchURL(brandExpr, 0, 2), 200, mustJSON(map[string]any{
		"meta": map[string]any{"results": map[string]any{"total": 3}},
		"results": []any{
			map[string]any{"id": "aaaa1111-0000-0000-0000-000000000001", "openfda": map[string]any{"brand_name": []any{"A"}}},
			map[string]any{"id": "bbbb2222-0000-0000-0000-000000000002", "openfda": map[string]any{"brand_name": []any{"B"}}},
		},
	}))
	// Page 1 (skip 2, limit 2): total MUTATED to 2, 1 record.
	f.set("GET", searchURL(brandExpr, 2, 2), 200, mustJSON(map[string]any{
		"meta": map[string]any{"results": map[string]any{"total": 2}},
		"results": []any{
			map[string]any{"id": "cccc3333-0000-0000-0000-000000000003", "openfda": map[string]any{"brand_name": []any{"C"}}},
		},
	}))
	f.set("GET", searchURL(brandExpr, 4, 2), 200, loadFixture(t, "search_page_empty.json"))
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
		t.Fatalf("a mid-walk total mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_TotalMutationABARevertDowngrades(t *testing.T) {
	// A->B->A: page 0 reports total 3, an INTERIOR page reports 4, then a later page
	// REVERTS to 3. fetched (3) == page-0 total (3) and the LAST record-bearing page's
	// total (3) == page-0 total, so the old BOOKEND-ONLY stability check
	// (startTotal == endTotal) would see "stable" and FALSELY emit Complete(3,3). The
	// whole-walk totalMutated latch catches the interior divergence -> BestEffort.
	const (
		id1 = "aaaa1111-0000-0000-0000-000000000001"
		id2 = "bbbb2222-0000-0000-0000-000000000002"
		id3 = "cccc3333-0000-0000-0000-000000000003"
	)
	body := func(total int64, id string) []byte {
		return mustJSON(map[string]any{
			"meta":    map[string]any{"results": map[string]any{"total": total}},
			"results": []any{map[string]any{"id": id, "openfda": map[string]any{"brand_name": []any{"Aspirin"}}}},
		})
	}
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1), 200, body(3, id1)) // page 0: total 3 (A)
	f.set("GET", searchURL(brandExpr, 1, 1), 200, body(4, id2)) // page 1: total 4 (B) — DIVERGES
	f.set("GET", searchURL(brandExpr, 2, 1), 200, body(3, id3)) // page 2: total 3 (A) — REVERTS
	f.set("GET", searchURL(brandExpr, 3, 1), 200, loadFixture(t, "search_page_empty.json"))
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	// The non-vacuous proof: fetched == page-0 total AND first==last total, so the OLD
	// bookend logic would Complete here. The whole-walk latch must downgrade instead.
	if comp.State != contract.BestEffortState {
		t.Fatalf("an A->B->A total mutation must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
	// All three distinct records were fetched (the walk DRAINED past the reported total
	// rather than stopping early at len>=total), and the interior page WAS visited.
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records (walk drained to the empty page), got %d", len(rs.Records))
	}
	if !f.sawRequest(searchURL(brandExpr, 1, 1)) {
		t.Fatal("expected the interior (diverging) page skip=1 to be fetched")
	}
}

func TestRetrieve_UnderReportedTotalWithMoreRecordsDowngrades(t *testing.T) {
	// An under-reported total: page 0 says total 1 but the walk (draining, not stopping
	// at len>=total) keeps going and a LATER in-window page reveals a second record. The
	// old "stop early at len(raws) >= total" logic would halt after page 0, fetch 1, and
	// FALSELY Complete(1,1). Draining surfaces fetched(2) != total(1) -> BestEffort, and
	// the extra record's page is proven fetched.
	const (
		id1 = "aaaa1111-0000-0000-0000-000000000001"
		id2 = "bbbb2222-0000-0000-0000-000000000002"
	)
	body := func(total int64, id string) []byte {
		return mustJSON(map[string]any{
			"meta":    map[string]any{"results": map[string]any{"total": total}},
			"results": []any{map[string]any{"id": id, "openfda": map[string]any{"brand_name": []any{"Aspirin"}}}},
		})
	}
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1), 200, body(1, id1)) // total UNDER-reported as 1
	f.set("GET", searchURL(brandExpr, 1, 1), 200, body(1, id2)) // a real second record still in-window
	f.set("GET", searchURL(brandExpr, 2, 1), 200, loadFixture(t, "search_page_empty.json"))
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an under-reported total uncovered by draining must be BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records (the drain found the extra), got %d", len(rs.Records))
	}
	if !f.sawRequest(searchURL(brandExpr, 1, 1)) {
		t.Fatal("expected the walk to drain past the reported total to skip=1 (the extra record)")
	}
}

func TestRetrieve_GetByIDReconcilesComplete(t *testing.T) {
	// get by a single id: id:("..."), authoritative total = len(ids) = 1.
	id := "aaaa1111-0000-0000-0000-000000000001"
	expr := `id:"` + id + `"`
	f := newFakeDoer()
	f.set("GET", searchURL(expr, 0, 1000), 200, loadFixture(t, "get_page.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "openfda", Operation: "get", IDs: []string{id}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("get-by-id must reconcile to Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != id {
		t.Fatalf("expected 1 record %q, got %+v", id, rs.Records)
	}
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	// A caller-supplied duplicate id is BENIGN: dedupe to a single-id query and stay
	// Complete(1,1).
	id := "aaaa1111-0000-0000-0000-000000000001"
	expr := `id:"` + id + `"`
	f := newFakeDoer()
	f.set("GET", searchURL(expr, 0, 1000), 200, loadFixture(t, "get_page.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "openfda", Operation: "get", IDs: []string{id, id}})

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

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "openfda", Operation: "get", IDs: []string{"  "}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1000), 200, loadFixture(t, "search_page.json"))
	rg := &recordingGovernor{failAfter: 1} // fail the very first acquire
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

func TestRetrieve_OutOfOrderPageForcesAscendingEmit(t *testing.T) {
	// The fixture lists records OUT of id order (cccc, aaaa, bbbb) within a single
	// page. The connector's defensive client-side re-impose (sort.Slice over the
	// Raw-derived SourceAccession) MUST reorder them to strictly ascending id, so
	// this proves invariant #3 non-vacuously (deleting the sort.Slice makes it fail).
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 1000), 200, loadFixture(t, "search_page_unsorted.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete (3/3), got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// Source order was cccc, aaaa, bbbb; the imposed sort MUST emit a < b < c.
	want := []string{
		"aaaa1111-0000-0000-0000-000000000001",
		"bbbb2222-0000-0000-0000-000000000002",
		"cccc3333-0000-0000-0000-000000000003",
	}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("client-side sort did not re-impose ascending id at %d: got %q want %q",
				i, rs.Records[i].SourceAccession, want[i])
		}
	}
	// Guard the assertion itself: prove the input really was unsorted, so a future
	// fixture edit that pre-sorts it can't silently make this vacuous again.
	if !strings.Contains(string(loadFixture(t, "search_page_unsorted.json")), "cccc3333") {
		t.Fatal("fixture sanity: search_page_unsorted.json must contain cccc id")
	}
}

func TestRetrieve_RelistedIDDedupesAndDowngrades(t *testing.T) {
	// Page 0 returns [aaaa, bbbb]; page 1 re-lists bbbb then adds cccc. An
	// Elasticsearch source re-listing a record across page boundaries is exactly the
	// unstable enumeration invariant #2 catches: the connector must (a) emit each id
	// exactly once (dedup prevents a double-count that could fake a reconciled total)
	// and (b) downgrade to BestEffort naming the re-listed/unstable enumeration.
	f := newFakeDoer()
	f.set("GET", searchURL(brandExpr, 0, 2), 200, loadFixture(t, "relist_page0.json"))
	f.set("GET", searchURL(brandExpr, 2, 2), 200, loadFixture(t, "relist_page1.json"))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	// De-duped to 3 distinct ids, NOT 4 (the re-listed bbbb counted once).
	if len(rs.Records) != 3 {
		t.Fatalf("re-listed id must be emitted exactly once (expected 3 records), got %d", len(rs.Records))
	}
	want := []string{
		"aaaa1111-0000-0000-0000-000000000001",
		"bbbb2222-0000-0000-0000-000000000002",
		"cccc3333-0000-0000-0000-000000000003",
	}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("deduped record order at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unstable enumeration (re-listed id) must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") && !strings.Contains(comp.Reason, "unstable") {
		t.Fatalf("reason should name the re-listed/unstable enumeration, got %q", comp.Reason)
	}
}

// pageBody builds one offset/search_after search response body with the given
// authoritative total and a single record bearing id. Used by the skip-cap
// boundary tests where dozens of near-identical pages would be wasteful as files.
func pageBody(total int64, id string) []byte {
	return mustJSON(map[string]any{
		"meta":    map[string]any{"results": map[string]any{"total": total}},
		"results": []any{map[string]any{"id": id, "openfda": map[string]any{"brand_name": []any{"Aspirin"}}}},
	})
}

// seqID renders a zero-padded, lexically-ascending id so the forced id:asc order is
// a clean total order across the whole skip-cap walk.
func seqID(n int) string { return "id-" + fmt.Sprintf("%05d", n) }

func TestRetrieve_SkipCapStopsWalkAndDowngrades(t *testing.T) {
	// A record-bearing offset walk that crosses skip=25000 with NO search_after
	// cursor. The skip-cap guard (skip > maxSkip) MUST stop the walk at skip=25000
	// (last enumerable offset page) and never request skip=26000, and because the
	// total (99999) exceeds the offset window with no cursor offered, the result is
	// BestEffort naming the offset window. This is the boundary that was dead under
	// test: disabling the cap or an off-by-one would now be caught.
	const total int64 = 99999
	f := newFakeDoer()
	// Register every enumerable offset page skip=0,1000,...,25000 (26 pages), each
	// a single distinct record and NO Link cursor.
	for skip := int64(0); skip <= maxSkip; skip += maxLimit {
		f.set("GET", searchURL(brandExpr, skip, maxLimit), 200, pageBody(total, seqID(int(skip/maxLimit))))
	}
	c := newConn(t, f) // page size 1000
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a >offset-window set with no cursor must be BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "offset window") {
		t.Fatalf("reason should name the offset window, got %q", comp.Reason)
	}
	// The walk must have collected exactly the 26 enumerable pages (skip 0..25000).
	if len(rs.Records) != 26 {
		t.Fatalf("expected 26 records (skip 0..25000 at page size 1000), got %d", len(rs.Records))
	}
	// The cap must stop the walk: the last requested page is skip=25000 and skip=26000
	// is NEVER requested.
	if !f.sawRequest(searchURL(brandExpr, maxSkip, maxLimit)) {
		t.Fatalf("expected the walk to reach the skip=%d page", maxSkip)
	}
	if f.sawRequest(searchURL(brandExpr, maxSkip+maxLimit, maxLimit)) {
		t.Fatalf("skip-cap guard failed: the walk requested skip=%d past the cap", maxSkip+maxLimit)
	}
	// Exactly 26 GETs (one per enumerable offset page), no more.
	if got := len(f.requestURLs()); got != 26 {
		t.Fatalf("expected exactly 26 offset GETs (skip 0..%d), got %d", maxSkip, got)
	}
}

func TestRetrieve_SearchAfterEnumeratesBeyondOffsetWindowToComplete(t *testing.T) {
	// The happy-path boundary: the offset walk crosses skip=25000 (26 record-bearing
	// pages), the last offset page hands off a search_after cursor, and search_after
	// then enumerates the >26000-window remainder to exhaustion, reconciling fetched
	// == total -> Complete. Proves the cap boundary doesn't strand an enumerable set.
	const total int64 = 28 // 26 offset records + 2 search_after records
	f := newFakeDoer()
	for skip := int64(0); skip <= maxSkip; skip += maxLimit {
		id := seqID(int(skip / maxLimit))
		if skip == maxSkip {
			// The last enumerable offset page hands off the search_after cursor.
			link := `<https://api.fda.gov/drug/label.json?search=` + "openfda.brand_name%3A%22aspirin%22" +
				`&sort=id%3Aasc&limit=1000&search_after=cur-A>; rel="next"`
			f.setWithLink("GET", searchURL(brandExpr, skip, maxLimit), 200, pageBody(total, id), link)
			continue
		}
		f.set("GET", searchURL(brandExpr, skip, maxLimit), 200, pageBody(total, id))
	}
	// search_after page A: record id-00026, hands off a further cursor.
	linkB := `<https://api.fda.gov/drug/label.json?search=` + "openfda.brand_name%3A%22aspirin%22" +
		`&sort=id%3Aasc&limit=1000&search_after=cur-B>; rel="next"`
	f.setWithLink("GET", searchAfterURL(brandExpr, "cur-A", maxLimit), 200, pageBody(total, seqID(26)), linkB)
	// search_after page B: record id-00027, no further cursor; reaching total ends it.
	f.set("GET", searchAfterURL(brandExpr, "cur-B", maxLimit), 200, pageBody(total, seqID(27)))

	c := newConn(t, f) // page size 1000
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("search_after past the offset window to total must reconcile to Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != total || comp.AuthoritativeCount != total {
		t.Fatalf("expected %d/%d, got %d/%d", total, total, comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if int64(len(rs.Records)) != total {
		t.Fatalf("expected %d records (26 offset + 2 search_after), got %d", total, len(rs.Records))
	}
	// Emitted strictly ascending across the offset/search_after boundary.
	for i := 1; i < len(rs.Records); i++ {
		if rs.Records[i-1].SourceAccession >= rs.Records[i].SourceAccession {
			t.Fatalf("emitted order not strictly ascending at %d: %q !< %q",
				i, rs.Records[i-1].SourceAccession, rs.Records[i].SourceAccession)
		}
	}
	// The skip cap still bounded the offset phase: skip=26000 was never requested.
	if f.sawRequest(searchURL(brandExpr, maxSkip+maxLimit, maxLimit)) {
		t.Fatalf("skip-cap guard failed: offset walk requested skip=%d past the cap", maxSkip+maxLimit)
	}
	// And search_after actually drove the deep walk.
	if !f.sawRequest("search_after=cur-A") || !f.sawRequest("search_after=cur-B") {
		t.Fatal("expected the search_after cursors to drive the deep-pagination walk")
	}
}

// --- Normalize: deterministic, key-order-immune, units ----------------------

func TestNormalize_KeyOrderPermutationDeterministic(t *testing.T) {
	// The SAME logical record in two different key orders (top-level AND nested
	// openfda.*) must canonicalize to byte-identical RawRecord.Raw and therefore an
	// identical logical hash and SourceVersion.
	rawA, err := canonicalizeJSON(loadFixture(t, "record_order_a.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	rawB, err := canonicalizeJSON(loadFixture(t, "record_order_b.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if string(rawA) != string(rawB) {
		t.Fatalf("key-order permutations did not canonicalize identically:\n A=%s\n B=%s", rawA, rawB)
	}

	c := newConn(t, newFakeDoer())
	id := "aaaa1111-0000-0000-0000-000000000001"
	rsA := contract.RecordSet{SourceID: "openfda", Records: []contract.RawRecord{{SourceAccession: id, Raw: rawA}}}
	rsB := contract.RecordSet{SourceID: "openfda", Records: []contract.RawRecord{{SourceAccession: id, Raw: rawB}}}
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
	raw, err := canonicalizeJSON(loadFixture(t, "record_order_a.json"))
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	rs := contract.RecordSet{SourceID: "openfda", Records: []contract.RawRecord{
		{SourceAccession: "aaaa1111-0000-0000-0000-000000000001", Raw: raw},
	}}
	h1, err := canon.Hash(mustNormalize(t, c, rs))
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	h2, _ := canon.Hash(mustNormalize(t, c, rs))
	if h1 != h2 {
		t.Fatalf("Normalize not deterministic: %q vs %q", h1, h2)
	}
}

func TestNormalize_LogicalIDAndFields(t *testing.T) {
	c := newConn(t, newFakeDoer())
	raw, err := canonicalizeJSON(loadFixture(t, "record_order_a.json"))
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	id := "aaaa1111-0000-0000-0000-000000000001"
	rs := contract.RecordSet{SourceID: "openfda", Records: []contract.RawRecord{{SourceAccession: id, Raw: raw}}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "openfda:"+id {
		t.Fatalf("LogicalID = %q, want openfda:%s", r.LogicalID, id)
	}
	if r.Fields["id"] != id {
		t.Fatalf("id field = %v, want %q", r.Fields["id"], id)
	}
	if r.Fields["set_id"] != "set-aspirin-0001" {
		t.Fatalf("set_id field = %v", r.Fields["set_id"])
	}
	bn, ok := r.Fields["brand_name"].([]string)
	if !ok || len(bn) != 1 || bn[0] != "Aspirin" {
		t.Fatalf("brand_name projection = %v", r.Fields["brand_name"])
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "drug_labels/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	a, _ := canonicalizeJSON(loadFixture(t, "record_order_a.json"))
	rs := contract.RecordSet{SourceID: "openfda", Records: []contract.RawRecord{
		{SourceAccession: "aaaa1111-0000-0000-0000-000000000001", Raw: a},
	}}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	r1 := contract.RawRecord{SourceAccession: "aaaa1111-0000-0000-0000-000000000001", Raw: []byte(`{"id":"a"}`)}
	r2 := contract.RawRecord{SourceAccession: "bbbb2222-0000-0000-0000-000000000002", Raw: []byte(`{"id":"b"}`)}
	a := []contract.RawRecord{r1, r2}
	b := []contract.RawRecord{r2, r1}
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
	mutated[0].Path = "openfda.substance_name"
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

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
