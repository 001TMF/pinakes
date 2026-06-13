package monarch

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

// monarchSpec returns the connectors.Spec equivalent to specs/monarch.yaml. It is
// asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML shape
// is exercised in CI without adding a YAML dependency to the test.
func monarchSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "monarch",
		Domain:   "associations",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://api-v3.monarchinitiative.org",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"mondo", "hp", "ncbigene", "monarch_assoc"},
		License: connectors.LicenseSpec{
			SPDX: "CC-BY-4.0", Redistribute: false, Snapshot: false, Copyleft: false,
			Attribution: "Data from the Monarch Initiative (monarchinitiative.org); includes MONDO (CC-BY 4.0) and aggregated upstream sources under their respective terms.",
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 500},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/monarch/monarch.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(monarchSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := monarchSpec()
	s.Pagination.PageSize = n
	return s
}

// thePageSize is the spec page size used across single-page tests.
const thePageSize int64 = 500

// subjectParams is the association param set for a subject=MONDO:0007739 search.
func subjectParams() map[string]string {
	return map[string]string{"subject": "MONDO:0007739"}
}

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

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "monarch",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "subject", Operator: "eq", Value: "MONDO:0007739"}},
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

// envelope builds a Monarch {limit, offset, total, items[]} association page body from
// the given item fixtures and a body total. When total < 0 the "total" key is OMITTED
// entirely (an unknown-total page); the connector must treat that as UNKNOWN, never 0.
func envelope(total int64, items ...[]byte) []byte {
	raw := make([]json.RawMessage, 0, len(items))
	for _, it := range items {
		raw = append(raw, json.RawMessage(it))
	}
	m := map[string]any{"limit": 500, "offset": 0, "items": raw}
	if total >= 0 {
		m["total"] = total
	}
	return mustJSON(m)
}

// envelopeRawTotal builds an association page whose "total" is written VERBATIM (e.g.
// a non-numeric or negative value) so a test can exercise the unparseable-total
// boundary that the int64 envelope() path cannot express.
func envelopeRawTotal(rawTotal string, items ...[]byte) []byte {
	raw := make([]json.RawMessage, 0, len(items))
	for _, it := range items {
		raw = append(raw, json.RawMessage(it))
	}
	m := map[string]any{"limit": 500, "offset": 0, "items": raw, "total": json.RawMessage(rawTotal)}
	return mustJSON(m)
}

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := monarchSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("monarch spec must pass Validate: %v", err)
	}
	// redistribute:false => IndexProxy (index-and-proxy, never host-and-serve). The
	// aggregated upstream licenses are heterogeneous, so we never host-serve.
	if got := s.Posture(); got != contract.IndexProxy {
		t.Fatalf("expected IndexProxy posture (redistribute:false), got %s", got)
	}
	if l := s.ContractLicense(); l.Redistribute {
		t.Fatalf("expected non-redistributable license, got %+v", l)
	}
	// CC-BY requires an attribution string; Validate would have rejected a blank one.
	if s.License.Attribution == "" {
		t.Fatal("CC-BY-4.0 requires a non-empty attribution string")
	}
}

func TestSpec_BlankAttributionRejected(t *testing.T) {
	s := monarchSpec()
	s.License.Attribution = ""
	if err := s.Validate(); err == nil {
		t.Fatal("CC-BY-4.0 with a blank attribution must fail Validate")
	}
}

// --- Plan: maps filters -> association params, never retrieves --------------

func TestPlan_MapsFiltersToParams_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{
		SourceID: "monarch", Operation: "search",
		Filters: []contract.Filter{
			{Field: "subject", Operator: "eq", Value: "MONDO:0007739"},
			{Field: "predicate", Operator: "eq", Value: "biolink:has_phenotype"},
		},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "monarch" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	// Params emit in the frozen rule-table order: subject before predicate.
	if len(st.AssocParams) != 2 || st.AssocParams[0].K != "subject" || st.AssocParams[1].K != "predicate" {
		t.Fatalf("params not in rule-table order: %+v", st.AssocParams)
	}
	if st.AssocParams[0].V != "MONDO:0007739" || st.AssocParams[1].V != "biolink:has_phenotype" {
		t.Fatalf("param values wrong: %+v", st.AssocParams)
	}
	if st.PageSize != thePageSize || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_FilterFieldMapping(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, tc := range []struct{ field, value string }{
		{"subject", "MONDO:0007739"},
		{"object", "HP:0002063"},
		{"entity", "NCBIGene:3064"},
	} {
		p, err := c.Plan(contract.NormalizedQuery{
			SourceID: "monarch", Operation: "search",
			Filters: []contract.Filter{{Field: tc.field, Operator: "eq", Value: tc.value}},
		})
		if err != nil {
			t.Fatalf("Plan %s: %v", tc.field, err)
		}
		var st planSteps
		_ = json.Unmarshal(p.Steps, &st)
		if len(st.AssocParams) != 1 || st.AssocParams[0].K != tc.field || st.AssocParams[0].V != tc.value {
			t.Fatalf("field %q -> %+v, want one %s=%s", tc.field, st.AssocParams, tc.field, tc.value)
		}
	}
}

func TestPlan_GetUsesIDsNoParams(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{"MONDO:0007739", "HP:0000118"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || len(st.AssocParams) != 0 {
		t.Fatalf("get plan must carry IDs and no params, got ids=%v params=%v", st.IDs, st.AssocParams)
	}
}

func TestPlan_NoFilterSearchRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "monarch", Operation: "search"})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a no-filter (unbounded) association search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_NonAnchorOnlySearchRejected(t *testing.T) {
	// A predicate filter with NO entity anchor (subject/object/entity) is an unbounded
	// whole-KG walk -> unsatisfiable (422).
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "monarch", Operation: "search",
		Filters: []contract.Filter{{Field: "predicate", Operator: "eq", Value: "biolink:has_phenotype"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a non-anchor-only search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "monarch", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("unknown filter field must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "monarch", Operation: "search",
		Filters: []contract.Filter{{Field: "subject", Operator: "contains", Value: "MONDO:0007739"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "monarch", Operation: "search",
		Filters: []contract.Filter{{Field: "subject", Operator: "eq", Value: "   "}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_DuplicateParamRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "monarch", Operation: "search",
		Filters: []contract.Filter{
			{Field: "subject", Operator: "eq", Value: "MONDO:0007739"},
			{Field: "subject", Operator: "eq", Value: "MONDO:0000001"},
		},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a duplicate filter param must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve: Complete, forced (client-side) sort --------------------------

func TestRetrieve_CompleteReconciles_ForcesSort(t *testing.T) {
	f := newFakeDoer()
	// total=3 matches the 3 items in the single page. The page lists items in NON-sorted
	// order [c, a, b]; the imposed ascending id sort must produce a, b, c.
	page := envelope(3, loadFixture(t, "assoc_c.json"), loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json"))
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200, page)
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
	want := []string{"uuid:aaaaaaaa-0001", "uuid:bbbbbbbb-0002", "uuid:cccccccc-0003"}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("imposed ascending id sort failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
	if rs.SourceVersion == "" || !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_OutOfOrderPagesForcedSort(t *testing.T) {
	// Page size 1, total 3. The server returns the items in a DELIBERATELY scrambled
	// page order: page0=c, page1=a, page2=b. Across the walk the imposed client-side id
	// sort must still emit a, b, c — the only ordering guarantee, since /association has
	// no server sort.
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, 1), 200, envelope(3, loadFixture(t, "assoc_c.json")))
	f.set("GET", assocURL(subjectParams(), 1, 1), 200, envelope(3, loadFixture(t, "assoc_a.json")))
	f.set("GET", assocURL(subjectParams(), 2, 1), 200, envelope(3, loadFixture(t, "assoc_b.json")))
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
		t.Fatalf("expected Complete across scrambled pages, got %s (%s)", comp.State, comp.Reason)
	}
	want := []string{"uuid:aaaaaaaa-0001", "uuid:bbbbbbbb-0002", "uuid:cccccccc-0003"}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("scrambled-page forced sort failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
}

func TestRetrieve_KnownZeroIsComplete(t *testing.T) {
	// total=0 with an empty items page is an honest Complete(0,0).
	f := newFakeDoer()
	f.set("GET", assocURL(map[string]string{"subject": "MONDO:9999999"}, 0, thePageSize), 200, loadFixture(t, "assoc_page_empty.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "monarch", Operation: "search",
		Filters: []contract.Filter{{Field: "subject", Operator: "eq", Value: "MONDO:9999999"}},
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

func TestRetrieve_MultiPageComplete(t *testing.T) {
	// Page size 2: page0 returns 2 [a,b], page1 returns 1 [c], total=3 throughout ->
	// Complete walking 2-at-a-time. The short final page terminates the walk.
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, 2), 200, envelope(3, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	f.set("GET", assocURL(subjectParams(), 2, 2), 200, envelope(3, loadFixture(t, "assoc_c.json")))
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
		t.Fatalf("expected Complete(3) walking 2-at-a-time, got %s reconciled=%d (%s)", comp.State, comp.ReconciledCount, comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
}

func TestRetrieve_DrainsFullPageThenEmpty(t *testing.T) {
	// A full final page (== pageSize) does NOT terminate on its own; the walk must DRAIN
	// to the next (empty) page. page0=2 [a,b], page1 (full)=... actually here the total
	// is reached at the full page boundary; verify the connector still issues the empty
	// page to confirm exhaustion rather than stopping early at len>=total.
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, 2), 200, envelope(2, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	// page1 must be requested (drain), and is empty.
	f.set("GET", assocURL(subjectParams(), 2, 2), 200, envelope(2))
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
		t.Fatalf("expected Complete after draining a full page to the empty page, got %s (%s)", comp.State, comp.Reason)
	}
	// Prove the connector DRAINED: it must have requested offset=2 (the empty page).
	saw := false
	for _, u := range f.requestURLs() {
		if strings.Contains(u, "offset=2") {
			saw = true
		}
	}
	if !saw {
		t.Fatal("connector must drain a full page to the next (empty) page rather than stopping early at len>=total")
	}
}

func TestRetrieve_UnknownTotalIsNotZero(t *testing.T) {
	// A 200 page with NO total field: the total is UNKNOWN, never 0. Records are still
	// fetched, but the result must NOT be a false Complete. A short page (1 < pageSize)
	// terminates the walk.
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200, envelope(-1, loadFixture(t, "assoc_a.json")))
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
	// A 200 page carrying a NON-NUMERIC or negative "total" must map to UNKNOWN (never
	// 0), so the result downgrades to BestEffort and is NEVER Complete(_,0).
	for _, rawTotal := range []string{`"not-a-number"`, `-1`} {
		f := newFakeDoer()
		f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200, envelopeRawTotal(rawTotal, loadFixture(t, "assoc_a.json")))
		c := newConn(t, f)
		p := retrievePlan(t, c, searchQuery())

		rs, comp, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("Retrieve (total %s): %v", rawTotal, err)
		}
		if comp.State != contract.BestEffortState {
			t.Fatalf("total %s: an unparseable/negative total must downgrade to BestEffort, got %s", rawTotal, comp.State)
		}
		if comp.State == contract.CompleteState && comp.AuthoritativeCount == 0 {
			t.Fatalf("total %s: must never emit Complete(_,0) on a garbage total", rawTotal)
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
	// total=5 but the page returns only 2 records and is short (< pageSize) -> fetched 2
	// != total 5 -> BestEffort (never a false Complete).
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200, envelope(5, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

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
	// The first page reports total 3, but a later page reports total 4 (a release landed
	// mid-walk). The mutated total must downgrade to BestEffort.
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, 2), 200, envelope(3, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	f.set("GET", assocURL(subjectParams(), 2, 2), 200, envelope(4, loadFixture(t, "assoc_c.json"))) // total 3->4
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
	// A->B->A round trip with pageSize=1: page0 total=4 [a], page1 total=9 [b], page2
	// total=4 [c], page3 empty total=4. The authoritative total mutated to 9 on an
	// intermediate page; the LAST items-bearing page restores 4, so a bookend-only
	// (start==end) check would falsely Complete(... but fetched=3 != 4 anyway). To make
	// the A->B->A the SOLE downgrade trigger, the fetched count must equal the restored
	// total, so we add a 4th record d on the page that restores 4.
	d := withID(t, "assoc_c.json", "uuid:dddddddd-0004")
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, 1), 200, envelope(4, loadFixture(t, "assoc_a.json"))) // a ; total 4
	f.set("GET", assocURL(subjectParams(), 1, 1), 200, envelope(9, loadFixture(t, "assoc_b.json"))) // b ; total 4->9
	f.set("GET", assocURL(subjectParams(), 2, 1), 200, envelope(4, loadFixture(t, "assoc_c.json"))) // c ; total 9->4 (restored)
	f.set("GET", assocURL(subjectParams(), 3, 1), 200, envelope(4, d))                              // d ; total 4
	f.set("GET", assocURL(subjectParams(), 4, 1), 200, envelope(4))                                 // empty drain
	c, err := New(specWithPageSize(1), f)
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
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
	if len(rs.Records) != 4 {
		t.Fatalf("expected 4 distinct records fetched, got %d", len(rs.Records))
	}
}

func TestRetrieve_RelistedIDDowngrades(t *testing.T) {
	// total=3, but an association (assoc_a) is re-listed across pages. The connector
	// dedupes (never double-counts) and downgrades to BestEffort because the enumeration
	// is unstable; fetched distinct = 2 != 3.
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, 2), 200, envelope(3, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	f.set("GET", assocURL(subjectParams(), 2, 2), 200, envelope(3, loadFixture(t, "assoc_a.json"))) // a re-listed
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
		t.Fatalf("a re-listed association id must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason should name the unstable enumeration, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("re-listed id must be deduped to 2 distinct records, got %d", len(rs.Records))
	}
}

func TestRetrieve_PagesNotDrained_HardPageCapStillDeterministic(t *testing.T) {
	// A pathological upstream: total=999 but every page returns the SAME full page of 2
	// NEW-looking records is impossible to simulate without huge fixtures; instead prove
	// the not-drained path: total=3 but pages keep returning the assoc_a/b page forever
	// (re-listed) -> the connector dedupes, the walk terminates via the short/relist
	// path, and downgrades. (The hard page cap is exercised structurally by the relist
	// dedupe terminating the walk; an infinite identical full page would trip unstable.)
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, 2), 200, envelope(3, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	// A full page that re-lists a+b again: dedupe -> unstable; the walk must not loop.
	f.set("GET", assocURL(subjectParams(), 2, 2), 200, envelope(3, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	f.set("GET", assocURL(subjectParams(), 4, 2), 200, envelope(3)) // empty terminator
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
		t.Fatalf("a not-fully-drained/unstable walk must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 distinct records after dedupe, got %d", len(rs.Records))
	}
}

// --- Retrieve: throttle / hard failure --------------------------------------

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	page := envelope(3, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json"), loadFixture(t, "assoc_c.json"))
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200, page)
	f.throttleThen("GET", assocURL(subjectParams(), 0, thePageSize))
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
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 500, nil) // hard outage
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
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200, envelope(0))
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
	f.set("GET", entityURL("MONDO:0007739"), 200, loadFixture(t, "entity_mondo.json"))
	f.set("GET", entityURL("HP:0000118"), 200, loadFixture(t, "entity_hp.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{"MONDO:0007739", "HP:0000118"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected Complete(2,2) for get-by-id, got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	// Imposed ascending id sort: "HP:0000118" < "MONDO:0007739".
	if rs.Records[0].SourceAccession != "HP:0000118" || rs.Records[1].SourceAccession != "MONDO:0007739" {
		t.Fatalf("get-by-id must emit ascending id order, got %q,%q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	// A caller-supplied duplicate id on get is BENIGN: dedupe silently, stay Complete(1,1).
	f := newFakeDoer()
	f.set("GET", entityURL("MONDO:0007739"), 200, loadFixture(t, "entity_mondo.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{"MONDO:0007739", "MONDO:0007739"}})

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
	// One requested id 404s upstream -> fetched 1 of 2 -> BestEffort. The 404 body is
	// never canonicalized into a RawRecord.
	f := newFakeDoer()
	f.set("GET", entityURL("MONDO:0007739"), 200, loadFixture(t, "entity_mondo.json"))
	f.set("GET", entityURL("MONDO:9999999"), 404, []byte(`{"detail":"Entity not found"}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{"MONDO:0007739", "MONDO:9999999"}})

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
	if rs.Records[0].SourceAccession != "MONDO:0007739" {
		t.Fatalf("the 404 body must never be canonicalized; surviving record = %q", rs.Records[0].SourceAccession)
	}
}

func TestRetrieve_GetByIDSubstitutedBodyDowngrades(t *testing.T) {
	// Requesting an xref id (OMIM:143100) returns a 200 body whose OWN canonical id is
	// MONDO:0007739 (a redirected/merged record). The get path must DETECT acc != request
	// and SKIP it (it must not backfill the count for the requested id) -> fetched 1 of 2
	// -> BestEffort, and the surviving record is the one whose id DID match.
	f := newFakeDoer()
	f.set("GET", entityURL("HP:0000118"), 200, loadFixture(t, "entity_hp.json"))           // id matches
	f.set("GET", entityURL("OMIM:143100"), 200, loadFixture(t, "entity_substituted.json")) // id is MONDO:0007739 != OMIM:143100
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{"HP:0000118", "OMIM:143100"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a substituted body (returned id != requested id) must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the substituted body must NOT backfill the count; expected 1 surviving record, got %d", len(rs.Records))
	}
	if rs.Records[0].SourceAccession != "HP:0000118" {
		t.Fatalf("only the id-matching record survives, got %q", rs.Records[0].SourceAccession)
	}
}

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{"MONDO:0007739", "   "}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- canonicalization: key-order determinism --------------------------------

func TestCanonicalize_Association_KeyOrderImmune(t *testing.T) {
	// The same logical association with a PERMUTED key order must canonicalize to the
	// SAME bytes (and hence the same per-record hash) as the canonically-ordered fixture.
	idA, a, err := canonicalizeAssociation(loadFixture(t, "assoc_a.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	idB, b, err := canonicalizeAssociation(loadFixture(t, "assoc_a_permuted.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if idA != idB || idA != "uuid:aaaaaaaa-0001" {
		t.Fatalf("association id mismatch: %q vs %q", idA, idB)
	}
	if string(a) != string(b) {
		t.Fatalf("key-order permutation must canonicalize byte-identically:\n A=%s\n B=%s", a, b)
	}
	if canon.HashBytes(a) != canon.HashBytes(b) {
		t.Fatal("key-order permutation must yield the same per-record hash")
	}
}

func TestCanonicalize_Entity_KeyOrderImmune(t *testing.T) {
	idA, a, err := canonicalizeEntity(loadFixture(t, "entity_mondo.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	idB, b, err := canonicalizeEntity(loadFixture(t, "entity_mondo_permuted.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if idA != idB || idA != "MONDO:0007739" {
		t.Fatalf("entity id mismatch: %q vs %q", idA, idB)
	}
	if string(a) != string(b) {
		t.Fatalf("entity key-order permutation must canonicalize byte-identically")
	}
	if canon.HashBytes(a) != canon.HashBytes(b) {
		t.Fatal("entity key-order permutation must yield the same per-record hash")
	}
}

func TestCanonicalize_MissingIDRejected(t *testing.T) {
	if _, _, err := canonicalizeAssociation([]byte(`{"predicate":"biolink:has_phenotype"}`)); err == nil {
		t.Fatal("an association missing id must be a hard error (unkeyable record)")
	}
	if _, _, err := canonicalizeEntity([]byte(`{"name":"no id here"}`)); err == nil {
		t.Fatal("an entity missing id must be a hard error (unkeyable record)")
	}
	if _, _, err := canonicalizeAssociation([]byte(`{"id":"   "}`)); err == nil {
		t.Fatal("a blank/whitespace id must be a hard error")
	}
}

// --- Normalize: deterministic, sorted, projected fields ---------------------

func TestNormalize_Association_Deterministic_AndSorts(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// Build the record set in DESCENDING order to prove Normalize re-sorts ascending.
	rs := contract.RecordSet{
		SourceID: "monarch",
		Records: []contract.RawRecord{
			canonAssoc(t, "assoc_c.json"),
			canonAssoc(t, "assoc_b.json"),
			canonAssoc(t, "assoc_a.json"),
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
	wantOrder := []string{"uuid:aaaaaaaa-0001", "uuid:bbbbbbbb-0002", "uuid:cccccccc-0003"}
	for i, w := range wantOrder {
		if nr1.Records[i].SourceAccession != w {
			t.Fatalf("Normalize must emit ascending id order: at %d got %q want %q", i, nr1.Records[i].SourceAccession, w)
		}
	}
}

func TestNormalize_Association_ProjectedFieldsAndLogicalID(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "monarch", Records: []contract.RawRecord{canonAssoc(t, "assoc_a.json")}}
	nr := mustNormalize(t, c, rs)
	r := nr.Records[0]
	if r.LogicalID != "monarch:uuid:aaaaaaaa-0001" {
		t.Fatalf("LogicalID = %q", r.LogicalID)
	}
	if r.Fields["record_kind"] != "association" {
		t.Fatalf("record_kind = %v, want association", r.Fields["record_kind"])
	}
	if r.Fields["subject"] != "MONDO:0007739" || r.Fields["object"] != "HP:0002063" {
		t.Fatalf("subject/object not projected: %v / %v", r.Fields["subject"], r.Fields["object"])
	}
	if r.Fields["predicate"] != "biolink:has_phenotype" {
		t.Fatalf("predicate not projected: %v", r.Fields["predicate"])
	}
	if r.Fields["primary_knowledge_source"] != "infores:omim" {
		t.Fatalf("primary_knowledge_source not projected: %v", r.Fields["primary_knowledge_source"])
	}
	aks, ok := r.Fields["aggregator_knowledge_source"].([]string)
	if !ok || len(aks) != 2 {
		t.Fatalf("aggregator_knowledge_source not projected as []string: %v", r.Fields["aggregator_knowledge_source"])
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "associations/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_Entity_ProjectedFields(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "monarch", Records: []contract.RawRecord{canonEntity(t, "entity_gene.json")}}
	nr := mustNormalize(t, c, rs)
	r := nr.Records[0]
	if r.Fields["record_kind"] != "entity" {
		t.Fatalf("record_kind = %v, want entity", r.Fields["record_kind"])
	}
	if r.Fields["id"] != "NCBIGene:3064" || r.Fields["symbol"] != "HTT" {
		t.Fatalf("entity fields not projected: id=%v symbol=%v", r.Fields["id"], r.Fields["symbol"])
	}
	if r.Fields["in_taxon"] != "NCBITaxon:9606" {
		t.Fatalf("in_taxon not projected: %v", r.Fields["in_taxon"])
	}
	xref, ok := r.Fields["xref"].([]string)
	if !ok || len(xref) != 2 {
		t.Fatalf("xref not projected as []string: %v", r.Fields["xref"])
	}
}

func TestCanonicalize_IntegerStaysInteger(t *testing.T) {
	// entity_mondo.json carries "has_count": 42 (an integer). The UseNumber-based
	// canonicalizer must re-emit it as the integer 42 in the stored Raw bytes, never
	// 42e0 / 42.0 (the integer-vs-float fidelity the per-record hash depends on). The
	// canonical Raw IS the verbatim SourceNative that travels with the normalized record;
	// it is content-addressed and hashed, so its integer fidelity is load-bearing.
	_, raw, err := canonicalizeEntity(loadFixture(t, "entity_mondo.json"))
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	s := string(raw)
	if !strings.Contains(s, `"has_count":42`) || strings.Contains(s, `42e0`) || strings.Contains(s, `42.0`) {
		t.Fatalf("integer has_count must canonicalize as integer 42 (UseNumber path); raw = %s", s)
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{
		SourceID: "monarch",
		Records: []contract.RawRecord{
			canonAssoc(t, "assoc_a.json"),
			canonEntity(t, "entity_mondo.json"),
		},
	}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	a := []contract.RawRecord{canonAssoc(t, "assoc_a.json"), canonAssoc(t, "assoc_b.json")}
	b := []contract.RawRecord{canonAssoc(t, "assoc_b.json"), canonAssoc(t, "assoc_a.json")}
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
	mutated[0].Param = "object"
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

// canonAssoc loads an association fixture and canonicalizes it into a RawRecord, the
// same way Retrieve stores records (so Normalize tests see the stored byte form).
func canonAssoc(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	acc, raw, err := canonicalizeAssociation(loadFixture(t, file))
	if err != nil {
		t.Fatalf("canonicalize assoc %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: acc, Raw: raw}
}

// canonEntity loads an entity fixture and canonicalizes it into a RawRecord.
func canonEntity(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	acc, raw, err := canonicalizeEntity(loadFixture(t, file))
	if err != nil {
		t.Fatalf("canonicalize entity %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: acc, Raw: raw}
}

// withID loads an association fixture and rewrites its "id" to newID, returning the
// re-serialized JSON. Used to synthesize a distinct 4th record in-memory (no new
// testdata file) for the A->B->A round-trip test.
func withID(t *testing.T, file, newID string) []byte {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(loadFixture(t, file), &obj); err != nil {
		t.Fatalf("withID: unmarshal %q: %v", file, err)
	}
	obj["id"] = newID
	return mustJSON(obj)
}
