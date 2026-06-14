package complexportal

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"pinakes.sh/pinakes/connectors"
	"pinakes.sh/pinakes/engine/canon"
	"pinakes.sh/pinakes/engine/contract"
)

// complexportalSpec returns the connectors.Spec equivalent to specs/complex-portal.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the test.
func complexportalSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "complex-portal",
		Domain:   "complexes",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://www.ebi.ac.uk/intact/complex-ws",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"complex_portal_ac"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 100},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/complexportal/complexportal.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(complexportalSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := complexportalSpec()
	s.Pagination.PageSize = n
	return s
}

func newConnPageSize(t *testing.T, doer httpDoer, n int) *Connector {
	t.Helper()
	c, err := New(specWithPageSize(n), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// thePageSize is the spec page size used across single-page tests.
const thePageSize int64 = 100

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
		SourceID:  "complex-portal",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "query", Operator: "eq", Value: "ribosome"}},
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

func el(t *testing.T, file string) json.RawMessage {
	t.Helper()
	return json.RawMessage(loadFixture(t, file))
}

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := complexportalSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("complex-portal spec must pass Validate: %v", err)
	}
	// CC0 is public-domain: fully redistributable as our own host-and-serve blob.
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture (CC0, redistribute:true), got %s", got)
	}
	l := s.ContractLicense()
	if !l.Redistribute || !l.Snapshot || l.Copyleft {
		t.Fatalf("expected redistributable, snapshottable, non-copyleft CC0 license, got %+v", l)
	}
	if l.Attribution != "" {
		t.Fatalf("CC0 must NOT carry a forced attribution string, got %q", l.Attribution)
	}
}

// --- Plan: maps filters, never retrieves ------------------------------------

func TestPlan_MapsQueryFilter_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(searchQuery())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "complex-portal" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.Query != "ribosome" {
		t.Fatalf("query=ribosome not carried in plan: %q", st.Query)
	}
	if st.PageSize != thePageSize || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_StructuredFiltersCarried(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "organism", Operator: "eq", Value: "9606"},
			{Field: "complex_type", Operator: "eq", Value: "protein-protein"},
			{Field: "predicted", Operator: "eq", Value: "false"},
		},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if st.Query != "eif" || st.Organism != "9606" || st.ComplexType != "protein-protein" {
		t.Fatalf("structured filters not carried: %+v", st)
	}
	if st.Predicted == nil || *st.Predicted != false {
		t.Fatalf("predicted=false filter not carried: %+v", st.Predicted)
	}
}

func TestPlan_ZeroFilterSearchRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "complex-portal", Operation: "search"})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a zero-filter search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_GetUsesIDsNoQuery(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-6036", "CPX-2716"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.Query != "" || !st.ByID {
		t.Fatalf("get plan must carry IDs, ByID, and no query, got %+v", st)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("unknown filter field must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "contains", Value: "asp"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("wrong operator must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BlankValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "   "}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank filter value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_BadPredictedValueRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{{Field: "predicted", Operator: "eq", Value: "maybe"}},
	})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a non-boolean predicted value must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// guard e: empty get ids => 422 at PLAN.
func TestPlan_EmptyGetIDsIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: nil})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("an empty get-ids list must 422 at Plan, got %v", err)
	}
}

func TestPlan_BlankGetIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-6036", "  "}})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id must 422 at Plan, got %v", err)
	}
}

// --- Retrieve: Complete-reconcile + forced sort -----------------------------

func TestRetrieve_CompleteReconciles_ForcesSort(t *testing.T) {
	f := newFakeDoer()
	// total=3 matches the 3 elements; supplied UNSORTED [6642, 2716, 6036] -> must emit sorted.
	f.set("GET", searchURL("ribosome", 0, thePageSize), 200,
		searchEnvelope(3, el(t, "element_CPX-6642.json"), el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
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
	want := []string{"CPX-2716", "CPX-6036", "CPX-6642"}
	for i := range want {
		if rs.Records[i].SourceAccession != want[i] {
			t.Fatalf("forced ascending complexAC sort failed at %d: got %q want %q", i, rs.Records[i].SourceAccession, want[i])
		}
	}
	if rs.SourceVersion == "" || !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_KnownZeroIsComplete(t *testing.T) {
	// total=0 with an empty page is an honest Complete(0,0).
	f := newFakeDoer()
	f.set("GET", searchURL("nomatch", 0, thePageSize), 200, emptyEnvelope(0))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "nomatch"}},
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

// --- round-4 cross-model finding: full-body EOF (no first-value-only truncation) -----------
//
// json.Decoder.Decode reads only the FIRST JSON value and silently ignores anything after it.
// Before the requireEOF guard, a 200 body carrying a SECOND value was truncated to the first
// and its trailing bytes dropped — a hash impurity, and (when the first value is an EMPTY page)
// a FALSE Complete(0,0) hiding a real page behind it. Both untrusted-body decode sites (the
// search envelope and the full /complex/{id} body) must REQUIRE EOF. These are the inverse of
// TestRetrieve_KnownZeroIsComplete / TestRetrieve_GetByIDComplete: the SAME valid first value,
// now followed by trailing bytes, must HARD-ERROR — never Complete.

func TestRetrieve_SearchTrailingBytesNeverCompletes(t *testing.T) {
	// An empty page (total=0) followed by a SECOND envelope hiding a real record. Without the
	// EOF guard the connector decodes only the empty first value and Completes(0,0), dropping
	// the hidden page. The guard must reject the body as trailing data.
	f := newFakeDoer()
	body := emptyEnvelope(0)
	body = append(body, '\n')
	body = append(body, searchEnvelope(1, el(t, "element_CPX-6036.json"))...)
	f.set("GET", searchURL("ribosome", 0, thePageSize), 200, body)
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err == nil {
		t.Fatalf("a search body with trailing data after the first JSON value must hard-error, got state=%s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if !strings.Contains(err.Error(), "trailing data") {
		t.Fatalf("expected a trailing-data decode error, got %v", err)
	}
}

func TestRetrieve_GetByIDTrailingBytesNeverCompletes(t *testing.T) {
	// A valid /complex/{id} body followed by a SECOND object. Without the EOF guard canonicalize
	// decodes only the first object and the truncated body is stored/counted (dropped trailing
	// bytes = hash impurity, potentially Completing on a truncated body). The guard hard-errors.
	f := newFakeDoer()
	body := loadFixture(t, "complex_CPX-6036.json")
	body = append(body, '\n')
	body = append(body, []byte(`{"complexAc":"CPX-0000"}`)...)
	f.set("GET", complexURL("CPX-6036"), 200, body)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-6036"}})

	_, comp, err := c.Retrieve(p, noGov())
	if err == nil {
		t.Fatalf("a /complex body with trailing data after the first JSON value must hard-error, got state=%s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if !strings.Contains(err.Error(), "trailing data") {
		t.Fatalf("expected a trailing-data decode error, got %v", err)
	}
}

func TestRetrieve_MultiPageComplete_DrivenByPageCount(t *testing.T) {
	// pageSize 2, total 3: page0 [acc,brca-equiv], page1 [one more]. The walk is driven by
	// ceil(3/2)=2 pages. (Because the WS clamps, we must NOT rely on an empty page.)
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(3, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(3, el(t, "element_CPX-6642.json")))
	c := newConnPageSize(t, f, 2)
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
	// Exactly two pages were requested (driven by the page count), no over-walk.
	if got := len(f.requestURLs()); got != 2 {
		t.Fatalf("expected exactly 2 page requests (ceil(3/2)), got %d: %v", got, f.requestURLs())
	}
}

// finding 1 (regression): page-0 total UNDER-REPORTS the set. page0 total=2 holds 2 rows and
// FILLS the page (pageSize 2 -> ceil(2/2)=1 page), so the page-0-derived walk stops after
// page0 and would Complete(2,2) — but a real 3rd distinct record lives on page1, never
// requested. Because the walk ended on a FULL boundary page, the drain probe fetches page1,
// finds CPX-6642 (a new, not-already-seen record), proving the total under-reported -> the
// walk MUST downgrade to BestEffort, not Complete. Pre-fix (no probe) this Completes(2,2).
func TestRetrieve_UnderReportedTotalDrainProbeDowngrades(t *testing.T) {
	f := newFakeDoer()
	// total=2 but a genuine 3rd record exists on page1 (the page0 total under-reported/mutated).
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(2, el(t, "element_CPX-6642.json"))) // a 3rd DISTINCT record past the derived end
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an under-reported total whose drain probe reveals a new record must downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "UNDER-REPORTED") && !strings.Contains(comp.Reason, "probe") {
		t.Fatalf("reason should name the under-reported total / drain probe, got %q", comp.Reason)
	}
	// All 3 distinct records (incl. the one only the probe found) are present and deduped.
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 distinct records (the probe drained the 3rd), got %d", len(rs.Records))
	}
}

// finding 2 (bug-codifying test CORRECTED): a PURE CLAMP RE-ECHO on the drain-probe page is
// the EXPECTED page-clamp signature (the WS re-emits an already-seen valid page past the
// end), NOT an instability signal. page0 total=2 fills the page (1 page derived); the probe
// page (page1) clamps and re-echoes a page0 row (CPX-2716) with the total STILL 2 (stable).
// This is a fully-reconciled set: distinct fetched == total == 2, no NEW record, no divergent
// total. The probe must NOT latch `unstable` for the re-echo -> Complete(2,2) is PRESERVED.
// Pre-fix the shared appendRecords latched `unstable` on the re-echoed id and wrongly
// returned BestEffort (the over-rejection this finding fixes).
func TestRetrieve_DrainProbePureClampReEchoStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"))) // clamp: re-echoes a page0 row, total stable
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("a pure clamp re-echo (already-seen id, stable total) on the probe page must CONFIRM exhaustion -> Complete(2,2), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("the re-echoed id must be deduped to 2 distinct records, got %d", len(rs.Records))
	}
}

// finding 1 over-rejection guard: a TRULY-EXHAUSTED 2-record set that fills a boundary page
// still Completes. page0 total=2 holds 2 rows and FILLS the page (pageSize 2), so the drain
// probe fires; page1 is genuinely empty (total still 2, no new record), confirming exhaustion
// -> Complete(2,2). The probe must NOT over-reject a legitimately drained boundary set.
func TestRetrieve_DrainProbeExhaustedBoundaryStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, emptyEnvelope(2)) // drained tail: empty, total unchanged
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("a truly-exhausted boundary-filling set must still Complete(2,2) after the drain probe, got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected exactly 2 records, got %d", len(rs.Records))
	}
	// The probe DID run (page0 filled the boundary): page0 + the probe page1 = 2 requests.
	if got := len(f.requestURLs()); got != 2 {
		t.Fatalf("expected page0 + 1 drain probe = 2 requests, got %d: %v", got, f.requestURLs())
	}
}

// finding 1 over-rejection guard (no extra request on a SHORT last page): a set whose last
// page is NOT full proves exhaustion without a probe — Complete with exactly the page-count
// pages and NO drain probe. (Guards the lastPageFull gate: a non-boundary walk makes no extra
// request.)
func TestRetrieve_ShortLastPageNoProbeStillCompletes(t *testing.T) {
	f := newFakeDoer()
	// pageSize 2, total 3: page0 [2,full], page1 [1, SHORT]. ceil(3/2)=2 pages; the short page1
	// proves exhaustion, so NO drain probe is issued.
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(3, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(3, el(t, "element_CPX-6642.json")))
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 3 {
		t.Fatalf("a short last page must Complete(3,3) with no probe, got %s rec=%d (%s)", comp.State, comp.ReconciledCount, comp.Reason)
	}
	if got := len(f.requestURLs()); got != 2 {
		t.Fatalf("a short last page must NOT trigger a drain probe (expected exactly 2 requests), got %d: %v", got, f.requestURLs())
	}
}

// finding 2 over-rejection guard (the headline scenario): an EXACT-BOUNDARY fully-reconciled
// set whose probe page is a PURE CLAMP RE-ECHO still Completes. total=200, pageSize=100:
// pages 0-1 fetch 200 DISTINCT records and page1 fills the boundary (==100), so the page-0-
// derived page count (ceil(200/100)=2) cannot prove there is no page2 -> the drain probe
// fires. The WS CLAMPS the out-of-range page2 by RE-ECHOING page1's 100 already-seen records
// (the documented clamp signature) with the total STILL 200. That is a legitimate,
// fully-reconciled result: distinct fetched == total == 200, no NEW record, stable total.
// It MUST Complete(200,200) -> the probe must NOT latch `unstable` for the expected re-echo.
// Pre-fix the shared appendRecords latched `unstable` on the re-echoed ids and wrongly
// returned BestEffort.
func TestRetrieve_ExactBoundaryClampReEchoStillCompletes(t *testing.T) {
	f := newFakeDoer()
	page0 := genElements(1, 100)   // CPX-0000001 .. CPX-0000100
	page1 := genElements(101, 100) // CPX-0000101 .. CPX-0000200 (fills the boundary)
	f.set("GET", searchURL("ribosome", 0, 100), 200, searchEnvelope(200, page0...))
	f.set("GET", searchURL("ribosome", 1, 100), 200, searchEnvelope(200, page1...))
	// Probe page2 CLAMPS: the WS re-echoes page1's already-seen records, total still 200.
	f.set("GET", searchURL("ribosome", 2, 100), 200, searchEnvelope(200, page1...))
	c := newConnPageSize(t, f, 100)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 200 || comp.ReconciledCount != 200 {
		t.Fatalf("an exact-boundary 200-distinct set whose probe page is a pure clamp re-echo must Complete(200,200), got %s rec=%d auth=%d (%s)", comp.State, comp.ReconciledCount, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 200 {
		t.Fatalf("expected exactly 200 distinct records (the re-echo deduped), got %d", len(rs.Records))
	}
	// The probe DID run (page1 filled the boundary): page0 + page1 + probe page2 = 3 requests.
	if got := len(f.requestURLs()); got != 3 {
		t.Fatalf("expected page0 + page1 + 1 drain probe = 3 requests, got %d", got)
	}
}

// finding 2 (regression, kept): the under-report signal still downgrades even at the
// exact-boundary scale. Same 200-distinct/pageSize-100 layout, but the probe page2 returns a
// 201st DISTINCT (not-already-seen) record instead of a re-echo: the page-0 total (200)
// UNDER-REPORTED, so the otherwise-Complete walk MUST downgrade to BestEffort. This keeps the
// finding-1-round-1 under-report detection working alongside the finding-2 re-echo fix.
func TestRetrieve_ExactBoundaryProbeNewRecordDowngrades(t *testing.T) {
	f := newFakeDoer()
	page0 := genElements(1, 100)
	page1 := genElements(101, 100)
	probeNew := genElements(201, 1) // a 201st DISTINCT record past the derived end
	f.set("GET", searchURL("ribosome", 0, 100), 200, searchEnvelope(200, page0...))
	f.set("GET", searchURL("ribosome", 1, 100), 200, searchEnvelope(200, page1...))
	f.set("GET", searchURL("ribosome", 2, 100), 200, searchEnvelope(200, probeNew...))
	c := newConnPageSize(t, f, 100)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a probe that reveals a new distinct record (under-report) must downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "UNDER-REPORTED") && !strings.Contains(comp.Reason, "probe") {
		t.Fatalf("reason should name the under-reported total / drain probe, got %q", comp.Reason)
	}
	if len(rs.Records) != 201 {
		t.Fatalf("expected 201 distinct records (the probe drained the 201st), got %d", len(rs.Records))
	}
}

// finding 1 (regression): a drain probe with an UNKNOWN total cannot CONFIRM exhaustion. The
// WS CLAMPS past-the-end by RE-ECHOING records (it does NOT 404 at the true end), so a probe
// that 404s carries an UNKNOWN total — it is NOT a clean exhaustion proof. page0 total=2 holds
// 2 rows and FILLS the page (pageSize 2 -> ceil(2/2)=1 page), so the drain probe fires on
// page1; the probe 404s (UNKNOWN total). The connector cannot prove the walk drained -> it MUST
// downgrade to BestEffort (terminal/probe total UNKNOWN), NOT Complete(2,2). Pre-fix the probe
// preserved Complete because probe.totalKnown==false latched nothing.
func TestRetrieve_DrainProbe404UnknownTotalDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 404, nil) // probe 404s: UNKNOWN total — NOT a clean exhaustion proof
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a drain probe that 404s (UNKNOWN total) cannot prove exhaustion -> must downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") && !strings.Contains(comp.Reason, "probe") {
		t.Fatalf("reason should name the UNKNOWN probe total, got %q", comp.Reason)
	}
	// The 2 page-0 records are still returned (best-effort), just not reconciled to Complete.
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 page-0 records still fetched, got %d", len(rs.Records))
	}
}

// finding 1 (regression): a drain probe that returns a 200 EMPTY body WITHOUT a parseable
// totalNumberOfResults also carries an UNKNOWN total and cannot CONFIRM exhaustion. Same
// page0 total=2 / boundary-filling layout, but the probe page1 is a 200 with an empty elements
// array and NO total -> UNKNOWN -> downgrade. (The KNOWN-empty-total case still Completes — see
// TestRetrieve_DrainProbeExhaustedBoundaryStillCompletes — so this is non-vacuous.)
func TestRetrieve_DrainProbe200EmptyNoTotalDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelopeUnknownTotal()) // 200, empty elements, NO total => UNKNOWN
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 200-empty drain probe WITHOUT a total (UNKNOWN) cannot prove exhaustion -> must downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") && !strings.Contains(comp.Reason, "probe") {
		t.Fatalf("reason should name the UNKNOWN probe total, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 page-0 records still fetched, got %d", len(rs.Records))
	}
}

// finding 2 (regression): a re-echoed (already-seen) row on the drain-probe page whose FILTERED
// field FLIPPED to non-matching must still be filter-validated — it latches `extraneous` and
// downgrades. Plan organism=9606 (Human). page0 total=2 holds 2 Human rows and fills the page,
// so the probe fires; the probe page1 re-echoes CPX-2716 BUT as a MOUSE row (the filtered
// organism flipped to non-matching). Pre-fix the already-seen skip ran BEFORE the filter check,
// so the flipped re-echo was silently ignored and the walk wrongly Completed(2,2). Now the
// re-echo is filter-validated, fails organism=9606, latches `extraneous` -> BestEffort.
func TestRetrieve_DrainProbeReEchoFilterFlippedDowngrades(t *testing.T) {
	f := newFakeDoer()
	// page0: 2 Human rows (CPX-2716, CPX-6036), total=2, fills the boundary (pageSize 2).
	f.set("GET", searchURL("eif", 0, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	// probe page1: RE-ECHOES the already-seen accession CPX-2716, but flipped to a MOUSE organism
	// (a non-matching filtered field). The reused accession proves it is the same row re-echoed;
	// the flipped organism makes it extraneous under organism=9606.
	reEchoFlipped := mustJSON(map[string]any{
		"complexAC":        "CPX-2716",
		"complexName":      "Re-echoed under a flipped organism",
		"organismName":     "Mus musculus; 10090",
		"predictedComplex": false,
		"complexType":      "protein-protein",
	})
	f.set("GET", searchURL("eif", 1, 2), 200, searchEnvelope(2, reEchoFlipped))
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "organism", Operator: "eq", Value: "9606"},
		},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a probe re-echo whose filtered field flipped to non-matching must be validated and downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "filter") && !strings.Contains(comp.Reason, "organism") && !strings.Contains(comp.Reason, "extraneous") {
		t.Fatalf("reason should name the extraneous/filter mismatch on the probe re-echo, got %q", comp.Reason)
	}
	// The 2 genuine Human page-0 records survive; the flipped re-echo is never double-stored.
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 page-0 Human records, got %d", len(rs.Records))
	}
}

// finding 2 over-rejection guard: a probe re-echo whose filtered field STILL matches is the
// benign clamp signature and still Completes. Same organism=9606 / boundary-filling layout, but
// the probe page1 re-echoes CPX-2716 as a HUMAN row (the filtered field UNCHANGED). That is the
// expected clamp, so it confirms exhaustion -> Complete(2,2) (the finding-2 fix must not reject
// a re-echo that still satisfies every filter).
func TestRetrieve_DrainProbeReEchoFilterUnchangedStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("eif", 0, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	// probe page1: pure clamp re-echo of CPX-2716, STILL Human (matches organism=9606), total stable.
	f.set("GET", searchURL("eif", 1, 2), 200, searchEnvelope(2, el(t, "element_CPX-2716.json")))
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "organism", Operator: "eq", Value: "9606"},
		},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("a probe re-echo that STILL satisfies the filter must Complete(2,2), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("the matching re-echo must be deduped to 2 distinct records, got %d", len(rs.Records))
	}
}

// finding 3 (regression): reaching hardPageCap exactly on a FULL boundary page — with the
// page-0-derived count implying there are still more pages — is a TRUNCATED walk. The drain
// probe that would prove the boundary drained cannot be issued (we are at the absolute page
// backstop), so exhaustion cannot be proven -> BestEffort, never Complete. Walking 100000 real
// pages is infeasible, so we temporarily lower the cap (hardPageCap is a package var for exactly
// this) to a SMALL value and build a boundary-filling walk whose ceil reaches it. Every page
// holds DISTINCT records (no re-list / no mutation / no extraneous), and distinct fetched == the
// page-0 total, so the ONLY reason Complete is withheld is the at-cap truncation. Pre-fix
// (`pages < hardPageCap` skipped the probe at the cap) this Completed without proving the next
// page absent.
func TestRetrieve_HardPageCapBoundaryTruncatesNeverCompletes(t *testing.T) {
	const cap = 3
	defer setHardPageCap(cap)() // lower the cap for this test, restore after

	f := newFakeDoer()
	// pageSize 2, total = cap*2 = 6: ceil(6/2)=3 pages == cap. Each page holds 2 DISTINCT records
	// and FILLS the boundary, so the last page (page2) is a full boundary AT the cap. distinct
	// fetched == 6 == total, so the only thing standing between this and a (false) Complete is the
	// truncation guard: the drain probe cannot run at the cap, so the boundary is unproven.
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(6, genElements(1, 2)...))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(6, genElements(3, 2)...))
	f.set("GET", searchURL("ribosome", 2, 2), 200, searchEnvelope(6, genElements(5, 2)...))
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a boundary walk that exhausts the page cap (TRUNCATED, probe could not run) must NOT Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "cap") && !strings.Contains(comp.Reason, "TRUNCATED") {
		t.Fatalf("reason should name the truncated/page-cap walk, got %q", comp.Reason)
	}
	// All 6 distinct records were still fetched (best-effort), and exactly the cap of pages walked.
	if len(rs.Records) != 6 {
		t.Fatalf("expected 6 distinct records still fetched, got %d", len(rs.Records))
	}
	if got := len(f.requestURLs()); got != cap {
		t.Fatalf("expected exactly cap=%d page requests (no probe past the cap), got %d", cap, got)
	}
}

// finding 3 over-rejection guard: the SAME boundary-filling walk that fits UNDER the cap (the
// drain probe CAN run and confirms exhaustion) still Completes — the truncation guard must only
// fire when the cap is actually hit, never on a walk that the cap comfortably contains.
func TestRetrieve_UnderCapBoundaryWalkStillCompletes(t *testing.T) {
	const cap = 5
	defer setHardPageCap(cap)() // a cap well above the 3-page walk below

	f := newFakeDoer()
	// pageSize 2, total=6: ceil(6/2)=3 pages < cap. page2 fills the boundary, so the drain probe
	// fires on page3; the WS clamps it as a pure re-echo with a stable known total -> exhaustion
	// CONFIRMED -> Complete(6,6).
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(6, genElements(1, 2)...))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(6, genElements(3, 2)...))
	f.set("GET", searchURL("ribosome", 2, 2), 200, searchEnvelope(6, genElements(5, 2)...))
	f.set("GET", searchURL("ribosome", 3, 2), 200, searchEnvelope(6, genElements(5, 2)...)) // probe: clamp re-echo, stable total
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 6 {
		t.Fatalf("a boundary walk UNDER the cap whose probe confirms exhaustion must Complete(6,6), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 6 {
		t.Fatalf("expected 6 distinct records, got %d", len(rs.Records))
	}
}

// --- Retrieve: out-of-order page forced sort --------------------------------

func TestRetrieve_OutOfOrderPagesForcedSort(t *testing.T) {
	// page0 returns a LATER-sorting id, page1 an EARLIER one; the emitted order must be the
	// forced ascending complexAC sort regardless of page-walk order.
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 1), 200, searchEnvelope(2, el(t, "element_CPX-6642.json")))
	f.set("GET", searchURL("ribosome", 1, 1), 200, searchEnvelope(2, el(t, "element_CPX-2716.json")))
	// page1 (the last record-bearing page) is full at pageSize 1, so the drain probe fires on
	// page2. The WS CLAMPS past-the-end by re-echoing a valid page WITH a stable KNOWN total
	// (it does NOT 404 at the true end), which CONFIRMS exhaustion -> Complete preserved.
	f.set("GET", searchURL("ribosome", 2, 1), 200, searchEnvelope(2, el(t, "element_CPX-2716.json")))
	c := newConnPageSize(t, f, 1)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if rs.Records[0].SourceAccession != "CPX-2716" || rs.Records[1].SourceAccession != "CPX-6642" {
		t.Fatalf("out-of-order pages must emit ascending complexAC order, got %q,%q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

// --- Retrieve: BestEffort downgrades ----------------------------------------

func TestRetrieve_UnknownTotalIsNotZero(t *testing.T) {
	// A 200 page with NO totalNumberOfResults: total UNKNOWN, never 0. Records still
	// fetched, but the result must NOT be a false Complete.
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, thePageSize), 200,
		searchEnvelopeUnknownTotal(el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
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
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records still fetched, got %d", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason should name the unknown total, got %q", comp.Reason)
	}
}

func TestRetrieve_ShortfallDowngrades(t *testing.T) {
	// total=5 but only 3 records exist across the pages -> fetched 3 != 5 -> BestEffort.
	// pageSize 2 -> ceil(5/2)=3 pages; page2 is empty (a short total terminating early).
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(5, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(5, el(t, "element_CPX-6642.json")))
	f.set("GET", searchURL("ribosome", 2, 2), 200, emptyEnvelope(5))
	c := newConnPageSize(t, f, 2)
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
	// page0 total=4, page1 total=5 (a release landed mid-walk). The mutated total downgrades.
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(4, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(5, el(t, "element_CPX-6642.json"))) // total 4->5
	c := newConnPageSize(t, f, 2)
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
	// A->B->A round trip: page0 total=3 [2716], page1 total=9 [6036], page2 total=3 [6642]
	// with pageSize=1. The authoritative total mutated to 9 mid-walk; the last page restores
	// 3, so a bookend-only (start==end) check would falsely Complete(3,3). Tracking every
	// page's total catches the intermediate deviation and downgrades.
	//
	// Page count is driven by page0's total (3) at pageSize 1 -> ceil(3/1)=3 pages.
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 1), 200, searchEnvelope(3, el(t, "element_CPX-2716.json")))
	f.set("GET", searchURL("ribosome", 1, 1), 200, searchEnvelope(9, el(t, "element_CPX-6036.json"))) // total 3->9
	f.set("GET", searchURL("ribosome", 2, 1), 200, searchEnvelope(3, el(t, "element_CPX-6642.json"))) // total 9->3 (restored)
	c := newConnPageSize(t, f, 1)
	p := retrievePlan(t, c, searchQuery())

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

// guard a: TRAILING-EMPTY-PAGE total mutation. The mutated total is reported ONLY on the
// terminal empty page; the record-bearing pages all agree. A latch that only watched
// record-bearing pages would falsely Complete.
func TestRetrieve_TrailingEmptyPageTotalMutationDowngrades(t *testing.T) {
	// pageSize 2, page0 total=2 [2716, 6036], page1 total=3 [] (empty, total mutated 2->3).
	// page count is driven by page0's total (2) -> ceil(2/2)=1, so page1 would NOT normally
	// be fetched. To force the trailing page to be observed, use a total whose page count
	// reaches it: page0 total=3 with only 2 rows -> ceil(3/2)=2 pages; page1 returns 0 rows
	// AND a DIFFERENT total (4). The trailing empty page's divergent total must latch.
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(3, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, emptyEnvelope(4)) // terminal empty page, total 3->4
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a total mutation reported only on the trailing empty page must downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_RelistedIDDowngrades(t *testing.T) {
	// total=3, but the same complexAC (CPX-2716) is re-listed on a later page (the
	// page-clamp signature). The connector dedupes (never double-counts) and downgrades
	// because the enumeration is unstable; distinct fetched = 2 != 3.
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, 2), 200, searchEnvelope(3, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	f.set("GET", searchURL("ribosome", 1, 2), 200, searchEnvelope(3, el(t, "element_CPX-2716.json"))) // re-list 2716
	c := newConnPageSize(t, f, 2)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a re-listed complexAC must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "unstable") {
		t.Fatalf("reason should name the unstable enumeration, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("re-listed id must be deduped to 2 distinct records, got %d", len(rs.Records))
	}
}

// guard b: SEARCH row violates a planned filter -> extraneous -> downgrade.
func TestRetrieve_ExtraneousSearchRowDowngrades_Organism(t *testing.T) {
	// Plan an organism=9606 (Human) filter. The page returns 2 Human rows + 1 Mouse row;
	// the WS does NOT field-filter, so the connector must DROP the Mouse row (extraneous)
	// and downgrade. total=3 but only 2 satisfy the filter.
	f := newFakeDoer()
	f.set("GET", searchURL("eif", 0, thePageSize), 200,
		searchEnvelope(3, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json"), el(t, "element_mouse.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "organism", Operator: "eq", Value: "9606"},
		},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an extraneous (wrong-organism) search row must downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "filter") && !strings.Contains(comp.Reason, "organism") && !strings.Contains(comp.Reason, "extraneous") {
		t.Fatalf("reason should name the extraneous/filter mismatch, got %q", comp.Reason)
	}
	for _, rr := range rs.Records {
		if rr.SourceAccession == "CPX-MOUSE1" {
			t.Fatal("the extraneous (mouse) row must NOT be stored")
		}
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 surviving (Human) records, got %d", len(rs.Records))
	}
}

func TestRetrieve_ExtraneousSearchRowDowngrades_Predicted(t *testing.T) {
	// Plan predicted=false. The page returns 2 non-predicted rows + 1 predicted row; the
	// predicted row is extraneous and dropped, downgrading.
	f := newFakeDoer()
	f.set("GET", searchURL("eif", 0, thePageSize), 200,
		searchEnvelope(3, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json"), el(t, "element_predicted.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "predicted", Operator: "eq", Value: "false"},
		},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an extraneous (predicted) search row must downgrade, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 surviving (non-predicted) records, got %d", len(rs.Records))
	}
}

// finding 2 (regression): an ABSENT predictedComplex field is NOT a verified match. A row
// MISSING the predictedComplex field must NOT be coerced to false: under a planned
// predicted=false filter it is UNVERIFIABLE, so it is extraneous (dropped + latched) and the
// walk downgrades. Pre-fix (absent->false coercion) the absent-field row falsely satisfied
// predicted=false, was stored, and Completed(1,1).
func TestRetrieve_AbsentPredictedFieldNotVerifiedMatch(t *testing.T) {
	f := newFakeDoer()
	// total=1; the single returned row has NO predictedComplex field. Under predicted=false it
	// must be treated as extraneous (unverifiable), not a match.
	f.set("GET", searchURL("eif", 0, thePageSize), 200,
		searchEnvelope(1, el(t, "element_no_predicted.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "predicted", Operator: "eq", Value: "false"},
		},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an absent predictedComplex field must NOT count as a verified predicted=false match (must downgrade), got %s (%s)", comp.State, comp.Reason)
	}
	// The absent-field row was UNVERIFIABLE -> extraneous -> dropped, never stored.
	for _, rr := range rs.Records {
		if rr.SourceAccession == "CPX-8001" {
			t.Fatal("the absent-predictedComplex row must NOT be stored (it is not a verified match)")
		}
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected the absent-field row dropped (0 stored), got %d", len(rs.Records))
	}
}

// finding 2 over-rejection guard: an EXPLICIT predictedComplex=false row is a genuine match
// and still Completes under predicted=false (the absent-field rejection must not reject a
// row that explicitly carries the matching value). A backfill-style total=1 isolates the
// match path: the explicit row is the sole authoritative record.
func TestRetrieve_ExplicitPredictedFalseStillMatches(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("eif", 0, thePageSize), 200,
		searchEnvelope(1, el(t, "element_CPX-6036.json"))) // predictedComplex: false (explicit)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "predicted", Operator: "eq", Value: "false"},
		},
	})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("an EXPLICIT predictedComplex=false row must still match predicted=false and Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
}

// guard b BACKFILL defense: the false-Complete the `!extraneous` clause of the Complete
// gate exists to stop. The PRIOR two extraneous tests use total=3 with 3 rows, so dropping
// the one extraneous row leaves fetched 2 != total 3 — they ALSO downgrade via the shortfall
// path, so removing `!extraneous` from the gate leaves them green (the clause is unexercised).
// Here the trigger is the genuine backfill: total=2 with a page of 2 matching (Human) rows
// PLUS 1 extraneous (Mouse) row; dropping Mouse leaves fetched 2 == total 2. The shortfall
// check is SATISFIED, so ONLY the `!extraneous` clause keeps this from a FALSE Complete(2,2).
// With the gate present this must be BestEffort; if a regression drops `!extraneous` this is
// the test that turns red.
func TestRetrieve_ExtraneousRowBackfillsCount_StillDowngrades(t *testing.T) {
	f := newFakeDoer()
	// total=2 (the authoritative count of MATCHING rows). The page returns the 2 Human rows
	// AND 1 Mouse row; the organism=9606 filter drops Mouse, so distinct fetched == 2 == total.
	f.set("GET", searchURL("eif", 0, thePageSize), 200,
		searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json"), el(t, "element_mouse.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "organism", Operator: "eq", Value: "9606"},
		},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	// The load-bearing assertion: even though fetched(2) == total(2) AFTER the drop (the
	// shortfall check passes), an extraneous row was seen, so the result must NOT Complete.
	if comp.State != contract.BestEffortState {
		t.Fatalf("an extraneous row that backfills fetched==total must STILL downgrade (the !extraneous gate clause), got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "filter") && !strings.Contains(comp.Reason, "organism") && !strings.Contains(comp.Reason, "extraneous") {
		t.Fatalf("reason should name the extraneous/filter mismatch, got %q", comp.Reason)
	}
	// The extraneous (mouse) row must not have been stored, and exactly the 2 matching rows survive.
	for _, rr := range rs.Records {
		if rr.SourceAccession == "CPX-MOUSE1" {
			t.Fatal("the extraneous (mouse) row must NOT be stored")
		}
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected exactly the 2 surviving (Human) records, got %d", len(rs.Records))
	}
}

// guard b over-rejection guard: a MATCHING row still Completes (the filter check only
// drops genuinely extraneous rows, never a valid one).
func TestRetrieve_MatchingFilteredSearchStillCompletes(t *testing.T) {
	// Plan organism=9606 + predicted=false. All 3 rows satisfy both filters; total=3 ->
	// Complete(3,3) (no over-rejection).
	f := newFakeDoer()
	f.set("GET", searchURL("eif", 0, thePageSize), 200,
		searchEnvelope(3, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json"), el(t, "element_CPX-6642.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "organism", Operator: "eq", Value: "Homo sapiens"},
			{Field: "predicted", Operator: "eq", Value: "false"},
		},
	})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 3 {
		t.Fatalf("all-matching filtered search must Complete(3,3) (no over-rejection), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
}

// complex_type filter: an exact-match row Completes; a wrong-type row would be extraneous.
func TestRetrieve_ComplexTypeFilterMatches(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("eif", 0, thePageSize), 200, searchEnvelope(1, el(t, "element_CPX-6036.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{
			{Field: "query", Operator: "eq", Value: "eif"},
			{Field: "complex_type", Operator: "eq", Value: "protein-protein"},
		},
	})
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a matching complex_type row must Complete, got %s (%s)", comp.State, comp.Reason)
	}
}

// --- Retrieve: structured-filter-only search (no free-text query) -----------

func TestRetrieve_StructuredFilterOnlySearch(t *testing.T) {
	// A search with only an organism filter (no free-text query). The connector lists "*"
	// and verifies organism client-side.
	f := newFakeDoer()
	f.set("GET", searchURL("*", 0, thePageSize), 200, searchEnvelope(2, el(t, "element_CPX-2716.json"), el(t, "element_CPX-6036.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "complex-portal", Operation: "search",
		Filters: []contract.Filter{{Field: "organism", Operator: "eq", Value: "9606"}},
	})
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("structured-filter-only search must Complete(2,2), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
}

// --- Retrieve: throttle / hard failure / governor ---------------------------

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, thePageSize), 200, searchEnvelope(1, el(t, "element_CPX-6036.json")))
	f.throttleThen("GET", searchURL("ribosome", 0, thePageSize))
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
	f.set("GET", searchURL("ribosome", 0, thePageSize), 500, nil) // hard outage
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
	f.set("GET", searchURL("ribosome", 0, thePageSize), 200, searchEnvelope(1, el(t, "element_CPX-6036.json")))
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// guard d: a 400 (rejected query) is caller-fixable -> 422, never stored.
func TestRetrieve_400SearchIsUnsatisfiable(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, thePageSize), 400, []byte(`{"error":"bad query"}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a 400 rejected query must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// --- Retrieve: get/resolve by id --------------------------------------------

func TestRetrieve_GetByIDComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", complexURL("CPX-6036"), 200, loadFixture(t, "complex_CPX-6036.json"))
	f.set("GET", complexURL("CPX-2716"), 200, loadFixture(t, "complex_CPX-2716.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-6036", "CPX-2716"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected Complete(2,2) for get-by-id, got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	// Forced ascending complexAC sort: CPX-2716 before CPX-6036 even though requested 6036 first.
	if rs.Records[0].SourceAccession != "CPX-2716" || rs.Records[1].SourceAccession != "CPX-6036" {
		t.Fatalf("get-by-id must emit ascending complexAC order, got %q,%q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	// A caller-supplied duplicate complexAC on get is BENIGN: dedupe silently, Complete(1,1).
	f := newFakeDoer()
	f.set("GET", complexURL("CPX-6036"), 200, loadFixture(t, "complex_CPX-6036.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-6036", "CPX-6036"}})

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
	// One WELL-FORMED but genuinely-missing complexAC 404s upstream -> fetched 1 of 2 ->
	// BestEffort. (The id is shape-valid CPX-<digits>; a MALFORMED id would 422 at Plan
	// instead — see TestPlan_MalformedGetIDIsUnsatisfiable.)
	f := newFakeDoer()
	f.set("GET", complexURL("CPX-6036"), 200, loadFixture(t, "complex_CPX-6036.json"))
	f.set("GET", complexURL("CPX-9999999"), 404, nil)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-6036", "CPX-9999999"}})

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

// guard c: a SUBSTITUTED body (its OWN complexAc != the requested id) must NOT backfill.
func TestRetrieve_GetByIDSubstitutedBodyDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", complexURL("CPX-6036"), 200, loadFixture(t, "complex_CPX-6036.json"))
	// Requested CPX-2716 but the body's complexAc is CPX-9999 (a merged/substituted body).
	f.set("GET", complexURL("CPX-2716"), 200, loadFixture(t, "complex_substituted.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-6036", "CPX-2716"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a substituted body must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "substituted") {
		t.Fatalf("reason should name the substituted body, got %q", comp.Reason)
	}
	for _, rr := range rs.Records {
		if rr.SourceAccession == "CPX-9999" {
			t.Fatal("the substituted body (CPX-9999) must NOT be stored")
		}
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving (verified) record, got %d", len(rs.Records))
	}
}

// guard d: a non-200 body on get is never canonicalized/stored (404 already covered; here a 400).
// The id is SHAPE-VALID (CPX-<digits>) so it passes the Plan dedup validation and reaches the
// WS, which rejects it with 400 -> caller-fixable 422 at the Retrieve layer (the body is never
// canonicalized or stored). A malformed-SHAPE id is rejected earlier — see
// TestPlan_MalformedGetIDIsUnsatisfiable.
func TestRetrieve_GetByIDWSRejectsWellFormed400(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", complexURL("CPX-7777777"), 400, []byte(`bad id`))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-7777777"}})
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a 400 on a well-formed id must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// finding 3 (regression): a MALFORMED (non-CPX-<digits>) get id is caller-fixable and must
// 422 at PLAN — never forwarded to the WS to be 404-masked into a known-missing BestEffort.
// Pre-fix dedupNonEmpty rejected only BLANK ids, so a malformed id passed Plan, hit the WS,
// 404'd, and degraded to BestEffort instead of 422.
func TestPlan_MalformedGetIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, bad := range []string{"not-a-cpx", "CPX-", "CPX-12a", "cpx-6036", "6036", "CPX_6036"} {
		_, err := c.Plan(contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{bad}})
		if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("a malformed get id %q must 422 at Plan, got %v", bad, err)
		}
	}
}

// finding 3 over-rejection guard: a WELL-FORMED CPX-<digits> id is accepted by Plan (the
// shape validation must not reject a legitimate accession).
func TestPlan_WellFormedGetIDAccepted(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "complex-portal", Operation: "get", IDs: []string{"CPX-6036", "CPX-2716", "CPX-9999999"}})
	if err != nil {
		t.Fatalf("a well-formed get id list must Plan cleanly, got %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 3 || !st.ByID {
		t.Fatalf("well-formed get plan must carry all 3 ids + ByID, got %+v", st)
	}
}

// finding 3 (regression at the Retrieve dedup layer): a STORED/replayed plan carrying a
// MALFORMED id (which never re-runs Plan) must ALSO 422 at Retrieve, never reach the WS to be
// 404-masked. The malformed-id validation lives in dedupNonEmpty (called by BOTH layers).
func TestRetrieve_ReplayedMalformedIDPlanIs422(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)
	p := contract.Plan{SourceID: sourceID, Steps: mustJSON(planSteps{ByID: true, IDs: []string{"CPX-6036", "not-a-cpx"}, PageSize: thePageSize, Reconcile: true})}
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a replayed malformed-id get plan must 422 at Retrieve, got %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("a malformed-id plan must NOT call upstream, got %d calls", f.callCount())
	}
}

func TestRetrieve_GetByBlankIDIsUnsatisfiable(t *testing.T) {
	// A blank id that slips into a stored plan (Plan would 422, but a replayed plan carrying
	// a blank id must also 422 at Retrieve).
	c := newConn(t, newFakeDoer())
	p := contract.Plan{SourceID: sourceID, Steps: mustJSON(planSteps{ByID: true, IDs: []string{"CPX-6036", "  "}, PageSize: thePageSize, Reconcile: true})}
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank get id at Retrieve must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// guard e: a STORED/replayed EMPTY-IDS get plan (which never re-runs Plan) must 422 at
// Retrieve, never fall through to a list-everything walk.
func TestRetrieve_ReplayedEmptyIDsPlanIs422(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)
	// Hand-craft a stored plan with ByID=true but an EMPTY IDs list (as if a buggy/old plan
	// was persisted). It must NOT walk; it must 422.
	p := contract.Plan{SourceID: sourceID, Steps: mustJSON(planSteps{ByID: true, IDs: nil, PageSize: thePageSize, Reconcile: true})}
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a replayed empty-ids get plan must 422 at Retrieve, got %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("a replayed empty-ids get plan must NOT call upstream, got %d calls", f.callCount())
	}
}

// guard e: a STORED plan with neither ids nor any search selector must 422 (3-way dispatch
// default), never list everything.
func TestRetrieve_EmptySelectorPlanIs422(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)
	p := contract.Plan{SourceID: sourceID, Steps: mustJSON(planSteps{PageSize: thePageSize, Reconcile: true})}
	_, _, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a plan with no ids and no search selector must 422 at Retrieve, got %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("an empty-selector plan must NOT call upstream, got %d calls", f.callCount())
	}
}

// guard f: plan-snapshot reconcile honored. A plan snapshotted with Reconcile=false must
// replay as BestEffort even if the connector's live config has reconcile=true.
func TestRetrieve_HonorsPlanReconcileNotLiveConfig(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, thePageSize), 200, searchEnvelope(1, el(t, "element_CPX-6036.json")))
	c := newConn(t, f) // live config has reconcile=true
	// Hand-craft a plan whose Reconcile snapshot is FALSE (planned under a no-reconcile policy).
	p := contract.Plan{SourceID: sourceID, Steps: mustJSON(planSteps{Query: "ribosome", PageSize: thePageSize, Reconcile: false})}

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a plan snapshotted with reconcile=false must replay as BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "reconcile_count disabled") {
		t.Fatalf("reason should name the disabled reconcile, got %q", comp.Reason)
	}
}

// The inverse plan-snapshot direction: a plan snapshotted with Reconcile=true replays and
// Completes even though we built it by hand (proves the snapshot is the gate, not live config).
func TestRetrieve_HonorsPlanReconcileTrue(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL("ribosome", 0, thePageSize), 200, searchEnvelope(1, el(t, "element_CPX-6036.json")))
	// Build a connector whose LIVE reconcile is FALSE, but a stored plan with Reconcile=true.
	c, err := New(func() connectors.Spec { s := complexportalSpec(); s.Pagination.ReconcileCount = false; return s }(), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := contract.Plan{SourceID: sourceID, Steps: mustJSON(planSteps{Query: "ribosome", PageSize: thePageSize, Reconcile: true})}
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a plan snapshotted with reconcile=true must replay as Complete even if live config is reconcile=false, got %s (%s)", comp.State, comp.Reason)
	}
}

// --- canonicalization: key-order determinism --------------------------------

func TestCanonicalize_KeyOrderImmune(t *testing.T) {
	// The same logical complex with a PERMUTED key order must canonicalize to the SAME bytes
	// (and hence the same per-record hash) as the canonically-ordered fixture.
	idA, a, err := canonicalizeComplex(loadFixture(t, "complex_CPX-6036.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	idB, b, err := canonicalizeComplex(loadFixture(t, "complex_CPX-6036_permuted.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if idA != idB || idA != "CPX-6036" {
		t.Fatalf("complexAc mismatch: %q vs %q", idA, idB)
	}
	if string(a) != string(b) {
		t.Fatalf("key-order permutation must canonicalize byte-identically:\n A=%s\n B=%s", a, b)
	}
	if canon.HashBytes(a) != canon.HashBytes(b) {
		t.Fatal("key-order permutation must yield the same per-record hash")
	}
}

func TestCanonicalize_ElementVsBody_SameID(t *testing.T) {
	// A search element (key complexAC) and a full body (key complexAc) for the same complex
	// both key on the same id, so the connector stores them under the same SourceAccession.
	idEl, _, err := canonicalizeElement(loadFixture(t, "element_CPX-6036.json"))
	if err != nil {
		t.Fatalf("canonicalize element: %v", err)
	}
	idBody, _, err := canonicalizeComplex(loadFixture(t, "complex_CPX-6036.json"))
	if err != nil {
		t.Fatalf("canonicalize body: %v", err)
	}
	if idEl != idBody || idEl != "CPX-6036" {
		t.Fatalf("element and body must key on the same id: %q vs %q", idEl, idBody)
	}
}

func TestCanonicalize_MissingIDRejected(t *testing.T) {
	if _, _, err := canonicalizeComplex([]byte(`{"name":"no id here"}`)); err == nil {
		t.Fatal("a complex missing complexAc must be a hard error (unkeyable record)")
	}
	if _, _, err := canonicalizeElement([]byte(`{"complexName":"no id"}`)); err == nil {
		t.Fatal("an element missing complexAC must be a hard error (unkeyable record)")
	}
}

// --- Normalize: deterministic, sorted, projected, count-preserving ----------

func TestNormalize_Deterministic_AndSorts(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// Build the record set in DESCENDING order to prove Normalize re-sorts ascending.
	rs := contract.RecordSet{
		SourceID: "complex-portal",
		Records: []contract.RawRecord{
			canonBodyRec(t, "complex_CPX-6036.json"),
			canonBodyRec(t, "complex_CPX-2716.json"),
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
	if len(nr1.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(nr1.Records))
	}
	want := []string{"CPX-2716", "CPX-6036"}
	for i, w := range want {
		if nr1.Records[i].SourceAccession != w {
			t.Fatalf("Normalize must emit ascending complexAC order: at %d got %q want %q", i, nr1.Records[i].SourceAccession, w)
		}
	}
}

func TestNormalize_ProjectedFieldsAndLogicalID_Body(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "complex-portal", Records: []contract.RawRecord{canonBodyRec(t, "complex_CPX-6036.json")}}
	nr := mustNormalize(t, c, rs)
	r := nr.Records[0]
	if r.LogicalID != "complex-portal:CPX-6036" {
		t.Fatalf("LogicalID = %q, want complex-portal:CPX-6036", r.LogicalID)
	}
	if r.Fields["complex_ac"] != "CPX-6036" {
		t.Fatalf("complex_ac field = %v", r.Fields["complex_ac"])
	}
	if r.Fields["name"] != "Eukaryotic translation initiation factor 3 complex" {
		t.Fatalf("name field = %v", r.Fields["name"])
	}
	if r.Fields["organism"] != "Homo sapiens; 9606" {
		t.Fatalf("organism field = %v (full body uses species)", r.Fields["organism"])
	}
	if r.Fields["predicted"] != false {
		t.Fatalf("predicted field = %v", r.Fields["predicted"])
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim canonical raw body")
	}
	if nr.SchemaVersion != "complexes/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_ProjectedFields_Element(t *testing.T) {
	// A record stored from a SEARCH element (keys complexAC/complexName/organismName) must
	// normalize with the same projected fields as a full body.
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "complex-portal", Records: []contract.RawRecord{canonElementRec(t, "element_CPX-6036.json")}}
	nr := mustNormalize(t, c, rs)
	r := nr.Records[0]
	if r.Fields["complex_ac"] != "CPX-6036" {
		t.Fatalf("element complex_ac field = %v", r.Fields["complex_ac"])
	}
	if r.Fields["name"] != "Eukaryotic translation initiation factor 3 complex" {
		t.Fatalf("element name field = %v (element uses complexName)", r.Fields["name"])
	}
	if r.Fields["organism"] != "Homo sapiens; 9606" {
		t.Fatalf("element organism field = %v (element uses organismName)", r.Fields["organism"])
	}
}

// finding 1 (regression): HASH PURITY for the emitted functions/synonyms slices. The same
// logical complex with its functions/synonyms arrays in a DIFFERENT element order (and a
// permuted KEY order) must normalize to a BYTE-IDENTICAL Fields hash — the emitted slice
// order must be a PURE function of content, not of upstream/page ordering. Pre-fix the
// slices were emitted in verbatim upstream order and the canon serializer preserves array
// order, so the two permutations hashed DIFFERENTLY (the Fields-hash churn this finding fixes).
func TestNormalize_FunctionsSynonymsOrderInvariantHash(t *testing.T) {
	c := newConn(t, newFakeDoer())

	// Two encodings of ONE logical complex: identical sets, but functions/synonyms element
	// order reversed AND object key order permuted between A and B.
	bodyA := []byte(`{
		"complexAc": "CPX-7000",
		"name": "Test complex",
		"species": "Homo sapiens; 9606",
		"functions": ["alpha function", "beta function", "gamma function"],
		"synonyms": ["syn-a", "syn-b", "syn-c"],
		"predictedComplex": false,
		"complexType": "protein-protein"
	}`)
	bodyB := []byte(`{
		"complexType": "protein-protein",
		"predictedComplex": false,
		"synonyms": ["syn-c", "syn-a", "syn-b"],
		"functions": ["gamma function", "alpha function", "beta function"],
		"species": "Homo sapiens; 9606",
		"name": "Test complex",
		"complexAc": "CPX-7000"
	}`)

	recA := canonBodyRecFromBytes(t, bodyA)
	recB := canonBodyRecFromBytes(t, bodyB)

	nrA := mustNormalize(t, c, contract.RecordSet{SourceID: "complex-portal", Records: []contract.RawRecord{recA}})
	nrB := mustNormalize(t, c, contract.RecordSet{SourceID: "complex-portal", Records: []contract.RawRecord{recB}})

	// The emitted functions/synonyms must be in CONTENT-sorted order (a pure function of the set).
	wantFns := []any{"alpha function", "beta function", "gamma function"}
	wantSyn := []any{"syn-a", "syn-b", "syn-c"}
	assertStringSliceField(t, nrA.Records[0].Fields["functions"], wantFns, "functions(A)")
	assertStringSliceField(t, nrB.Records[0].Fields["functions"], wantFns, "functions(B)")
	assertStringSliceField(t, nrA.Records[0].Fields["synonyms"], wantSyn, "synonyms(A)")
	assertStringSliceField(t, nrB.Records[0].Fields["synonyms"], wantSyn, "synonyms(B)")

	hA, err := canon.Hash(nrA)
	if err != nil {
		t.Fatalf("hash A: %v", err)
	}
	hB, err := canon.Hash(nrB)
	if err != nil {
		t.Fatalf("hash B: %v", err)
	}
	if hA != hB {
		t.Fatalf("two element-order permutations of the same complex must normalize to a byte-identical Fields hash, got %q vs %q", hA, hB)
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{
		SourceID: "complex-portal",
		Records: []contract.RawRecord{
			canonBodyRec(t, "complex_CPX-6036.json"),
			canonBodyRec(t, "complex_CPX-2716.json"),
		},
	}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	a := []contract.RawRecord{canonBodyRec(t, "complex_CPX-6036.json"), canonBodyRec(t, "complex_CPX-2716.json")}
	b := []contract.RawRecord{canonBodyRec(t, "complex_CPX-2716.json"), canonBodyRec(t, "complex_CPX-6036.json")}
	if deterministicSourceVersion(a) != deterministicSourceVersion(b) {
		t.Fatal("SourceVersion must be order-stable (sorted by complexAC)")
	}
	if deterministicSourceVersion(nil) != "" {
		t.Fatal("empty record set must yield an empty SourceVersion")
	}
}

// --- FilterSemantics --------------------------------------------------------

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

// --- helpers ----------------------------------------------------------------

func mustNormalize(t *testing.T, c *Connector, rs contract.RecordSet) contract.NormalizedRecords {
	t.Helper()
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	return nr
}

// canonBodyRec loads a full-body fixture and canonicalizes it into a RawRecord, the same
// way retrieveByID stores records.
func canonBodyRec(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	acc, raw, err := canonicalizeComplex(loadFixture(t, file))
	if err != nil {
		t.Fatalf("canonicalize body %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: acc, Raw: raw}
}

// canonBodyRecFromBytes canonicalizes an inline full-body JSON blob into a RawRecord (used
// by the hash-purity test, which needs two array-order permutations of the same body).
func canonBodyRecFromBytes(t *testing.T, body []byte) contract.RawRecord {
	t.Helper()
	acc, raw, err := canonicalizeComplex(body)
	if err != nil {
		t.Fatalf("canonicalize inline body: %v", err)
	}
	return contract.RawRecord{SourceAccession: acc, Raw: raw}
}

// assertStringSliceField asserts a Fields slice value (a []string or []any of strings)
// equals want in order, so the hash-purity test can prove the emitted functions/synonyms
// order is content-sorted (not the input order).
func assertStringSliceField(t *testing.T, got any, want []any, label string) {
	t.Helper()
	var gs []string
	switch v := got.(type) {
	case []string:
		gs = v
	case []any:
		for _, e := range v {
			s, ok := e.(string)
			if !ok {
				t.Fatalf("%s: element %v is not a string", label, e)
			}
			gs = append(gs, s)
		}
	default:
		t.Fatalf("%s: expected a string slice, got %T (%v)", label, got, got)
	}
	if len(gs) != len(want) {
		t.Fatalf("%s: length = %d, want %d (%v)", label, len(gs), len(want), gs)
	}
	for i := range want {
		if gs[i] != want[i] {
			t.Fatalf("%s: not content-sorted at %d: got %q want %q (full %v)", label, i, gs[i], want[i], gs)
		}
	}
}

// genElements builds n distinct search-element JSON blobs with ascending zero-padded
// complexAC ids CPX-<7 digits> starting at start. Each is a minimal, filter-passing row
// (Human, non-predicted, protein-protein) so the search-filter verification never drops it.
// setHardPageCap temporarily lowers the package hardPageCap and returns a restore func, so a
// test can exercise the TRUNCATION path without walking 100000 real pages. Usage:
// defer setHardPageCap(3)().
func setHardPageCap(n int) func() {
	prev := hardPageCap
	hardPageCap = n
	return func() { hardPageCap = prev }
}

func genElements(start, n int) []json.RawMessage {
	out := make([]json.RawMessage, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("CPX-%07d", start+i)
		out = append(out, mustJSON(map[string]any{
			"complexAC":        id,
			"complexName":      "Generated complex " + id,
			"organismName":     "Homo sapiens; 9606",
			"predictedComplex": false,
			"complexType":      "protein-protein",
		}))
	}
	return out
}

// canonElementRec loads a search-element fixture and canonicalizes it into a RawRecord,
// the same way retrieveSearch stores records.
func canonElementRec(t *testing.T, file string) contract.RawRecord {
	t.Helper()
	acc, raw, err := canonicalizeElement(loadFixture(t, file))
	if err != nil {
		t.Fatalf("canonicalize element %q: %v", file, err)
	}
	return contract.RawRecord{SourceAccession: acc, Raw: raw}
}
