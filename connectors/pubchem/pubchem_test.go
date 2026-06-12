package pubchem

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

// pubchemSpec returns the connectors.Spec equivalent to connectors/pubchem.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative
// YAML shape is exercised in CI without adding a YAML dependency to the engine.
func pubchemSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "pubchem",
		Domain:   "compounds",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://pubchem.ncbi.nlm.nih.gov/rest/pug",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"pubchem_cid"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 10000},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/pubchem/pubchem.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(pubchemSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := pubchemSpec()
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

// theListKey is the ListKey value baked into testdata/search_listkey.json.
const theListKey = "8675309000000000000"

// searchDoer wires a fake serving the listkey search + one full listkey page
// (CIDs in RELEVANCE order 2519,2244,962) + all three record bodies. This is the
// happy Complete path.
func searchDoer(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.set("GET", searchURL, 200, loadFixture(t, "search_listkey.json"))
	f.set("GET", listKeyURL(theListKey, 0, 10000), 200, loadFixture(t, "listkey_page.json"))
	f.set("GET", recordURL(2244), 200, loadFixture(t, "record_2244.json"))
	f.set("GET", recordURL(962), 200, loadFixture(t, "record_962.json"))
	f.set("GET", recordURL(2519), 200, loadFixture(t, "record_2519.json"))
	return f
}

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "pubchem",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "name", Operator: "eq", Value: "aspirin"}},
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
	s := pubchemSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("pubchem spec must pass Validate: %v", err)
	}
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
}

// --- Plan: maps filter -> verb, forces sort policy, never retrieves ---------

func TestPlan_MapsFilterToVerb_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(searchQuery())
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "pubchem" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if !strings.Contains(st.SearchPath, "/compound/name/aspirin/cids/JSON") {
		t.Fatalf("name=aspirin not translated to /name/ verb: %q", st.SearchPath)
	}
	if !strings.Contains(st.SearchPath, "list_return=listkey") {
		t.Fatalf("search path must request list_return=listkey: %q", st.SearchPath)
	}
	// The plan must snapshot the policy so a stored plan executes as planned.
	if st.PageSize != 10000 || !st.Reconcile {
		t.Fatalf("plan must snapshot page size + reconcile, got %+v", st)
	}
}

func TestPlan_FilterVerbMapping(t *testing.T) {
	c := newConn(t, newFakeDoer())
	cases := []struct {
		field, value, wantSeg string
	}{
		{"name", "aspirin", "/compound/name/aspirin/"},
		{"molecular_formula", "C9H8O4", "/compound/fastformula/C9H8O4/"},
		{"smiles", "CCO", "/compound/smiles/CCO/"},
		{"inchikey", "BSYNRYMUTXBXSQ-UHFFFAOYSA-N", "/compound/inchikey/BSYNRYMUTXBXSQ-UHFFFAOYSA-N/"},
	}
	for _, tc := range cases {
		p, err := c.Plan(contract.NormalizedQuery{
			SourceID: "pubchem", Operation: "search",
			Filters: []contract.Filter{{Field: tc.field, Operator: "eq", Value: tc.value}},
		})
		if err != nil {
			t.Fatalf("Plan %s: %v", tc.field, err)
		}
		var st planSteps
		_ = json.Unmarshal(p.Steps, &st)
		if !strings.Contains(st.SearchPath, tc.wantSeg) {
			t.Fatalf("field %q -> %q, want segment %q", tc.field, st.SearchPath, tc.wantSeg)
		}
	}
}

func TestPlan_GetUsesIDsNoSearchPath(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "pubchem", Operation: "get", IDs: []string{"2244", "962"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.SearchPath != "" {
		t.Fatalf("get plan must carry IDs and no search path, got ids=%v path=%q", st.IDs, st.SearchPath)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "pubchem", Operation: "search",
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
	// pubchem search requires exactly one filter; zero filters is caller-fixable.
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "pubchem", Operation: "search"})
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("zero-filter search must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "pubchem", Operation: "search",
		Filters: []contract.Filter{{Field: "name", Operator: "contains", Value: "asp"}},
	})
	if err == nil {
		t.Fatal("wrong operator must be a hard error")
	}
}

// --- Retrieve: forced sort, Complete, 404, 503, mutation, unknown total -----

func TestRetrieve_CompleteReconciles_ForcesSort(t *testing.T) {
	f := searchDoer(t)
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
		t.Fatalf("expected start=end=3 (Size), got %d/%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// The fixture lists CIDs in RELEVANCE order [2519,2244,962]; the forced
	// numeric-ascending sort must produce accessions 962,2244,2519 in that order.
	gotOrder := []string{rs.Records[0].SourceAccession, rs.Records[1].SourceAccession, rs.Records[2].SourceAccession}
	want := []string{"962", "2244", "2519"}
	for i := range want {
		if gotOrder[i] != want[i] {
			t.Fatalf("forced ascending CID sort failed: got %v want %v", gotOrder, want)
		}
	}
	if rs.SourceVersion == "" || !strings.HasPrefix(rs.SourceVersion, "sha256:") {
		t.Fatalf("expected a data-derived sha256 SourceVersion, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_404SkipsDowngrades(t *testing.T) {
	f := searchDoer(t)
	// One CID's record 404s -> fetched 2 of 3 -> BestEffort.
	f.set("GET", recordURL(2244), 404, nil)
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404-on-one-record result must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 surviving records, got %d", len(rs.Records))
	}
}

func TestRetrieve_503ThrottlesThenSucceeds(t *testing.T) {
	f := searchDoer(t)
	// The first record GET returns one 503 (no Retry-After), then the 200 body.
	f.throttleThen("GET", recordURL(962))
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after 503 throttle: %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled for the 503")
	}
	if rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 503 throttle must NOT be reported as OutcomeFailed (not a breaker trip)")
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after successful retry, got %s", comp.State)
	}
}

func TestRetrieve_500Fails(t *testing.T) {
	f := searchDoer(t)
	f.set("GET", recordURL(2519), 500, nil) // hard outage (not 503)
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a non-503 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 500")
	}
}

func TestRetrieve_SizeMutationDowngrades(t *testing.T) {
	// The listkey search Size is 3, but a second listkey page (after the first
	// returns 2 of a claimed 3) returns... actually, we model mutation via the
	// dedicated mid-walk path: page0 reports Size 3 then the page returns only 2
	// CIDs and a final empty page. fetched 2 != Size 3 -> BestEffort.
	f := newFakeDoer()
	f.set("GET", searchURL, 200, loadFixture(t, "search_listkey.json")) // Size 3
	// Page size 2 so the walk pages twice. First page: 2 CIDs; second page: empty.
	f.set("GET", listKeyURL(theListKey, 0, 2), 200, mustJSON(map[string]any{
		"IdentifierList": map[string]any{"CID": []any{2519, 2244}},
	}))
	f.set("GET", listKeyURL(theListKey, 2, 2), 200, loadFixture(t, "listkey_page_empty.json"))
	f.set("GET", recordURL(2244), 200, loadFixture(t, "record_2244.json"))
	f.set("GET", recordURL(2519), 200, loadFixture(t, "record_2519.json"))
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
		t.Fatalf("fetched < Size must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
}

func TestRetrieve_UnknownTotalIsNotZero(t *testing.T) {
	// A search response with NO Size field: the total is UNKNOWN, never 0. Even
	// though we fetch records, the result must NOT be a false Complete(0,0).
	f := newFakeDoer()
	f.set("GET", searchURL, 200, mustJSON(map[string]any{
		"IdentifierList": map[string]any{"ListKey": theListKey},
	}))
	f.set("GET", listKeyURL(theListKey, 0, 10000), 200, loadFixture(t, "listkey_page.json"))
	f.set("GET", recordURL(2244), 200, loadFixture(t, "record_2244.json"))
	f.set("GET", recordURL(962), 200, loadFixture(t, "record_962.json"))
	f.set("GET", recordURL(2519), 200, loadFixture(t, "record_2519.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("unknown total must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.AuthoritativeCount == 0 && comp.State == contract.CompleteState {
		t.Fatal("must never emit Complete(_,0) on an unknown total")
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records still fetched, got %d", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason should name the unknown total, got %q", comp.Reason)
	}
}

func TestRetrieve_SearchNotFoundIsZeroComplete(t *testing.T) {
	// A 404 + Fault on the search verb is an honest known-zero result, not an error.
	f := newFakeDoer()
	f.set("GET", searchURL, 404, loadFixture(t, "fault_notfound.json"))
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

func TestRetrieve_GetByIDDedupesStaysComplete(t *testing.T) {
	// A caller-supplied duplicate CID on get is BENIGN: dedupe silently and stay
	// Complete (the deduped set is the authoritative set).
	f := newFakeDoer()
	f.set("GET", recordURL(2244), 200, loadFixture(t, "record_2244.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "pubchem", Operation: "get", IDs: []string{"2244", "2244"}})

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

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := searchDoer(t)
	rg := &recordingGovernor{failAfter: 1} // fail the very first acquire
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

func TestRetrieve_HonorsPlanPageSizeNotLiveConfig(t *testing.T) {
	// Plan is built with page size 2; the connector is then rebuilt with page size
	// 10000 but executes the STORED plan (page size 2 -> listkey_count=2).
	f := newFakeDoer()
	f.set("GET", searchURL, 200, loadFixture(t, "search_listkey.json"))
	f.set("GET", listKeyURL(theListKey, 0, 2), 200, mustJSON(map[string]any{
		"IdentifierList": map[string]any{"CID": []any{2519, 2244}},
	}))
	f.set("GET", listKeyURL(theListKey, 2, 2), 200, mustJSON(map[string]any{
		"IdentifierList": map[string]any{"CID": []any{962}},
	}))
	f.set("GET", listKeyURL(theListKey, 3, 2), 200, loadFixture(t, "listkey_page_empty.json"))
	f.set("GET", recordURL(2244), 200, loadFixture(t, "record_2244.json"))
	f.set("GET", recordURL(962), 200, loadFixture(t, "record_962.json"))
	f.set("GET", recordURL(2519), 200, loadFixture(t, "record_2519.json"))
	cPlan, _ := New(specWithPageSize(2), f)
	p := retrievePlan(t, cPlan, searchQuery())

	cRun := newConn(t, f) // page size 10000 in live config
	_, comp, err := cRun.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete walking 2-at-a-time per the stored plan, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 {
		t.Fatalf("expected 3 reconciled across paged walk, got %d", comp.ReconciledCount)
	}
}

// --- Normalize: deterministic, UseNumber, string-MW preserved, units --------

func TestNormalize_Deterministic_StringMWPreserved(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"2244": "record_2244.json"})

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

	canonBytes, err := canon.Marshal(nr1)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(canonBytes)
	// charge is an integer (0) and must serialize as integer 0, not a float.
	if !strings.Contains(s, `"charge":0`) || strings.Contains(s, `"charge":0e0`) {
		t.Fatalf("charge must serialize as integer 0 (UseNumber path); canon = %s", s)
	}
	// Molecular Weight is the STRING "180.16" upstream and must stay a string
	// verbatim — never reparsed into a float (that would silently move bytes).
	if !strings.Contains(s, `"180.16"`) {
		t.Fatalf("string MolecularWeight must be preserved verbatim as \"180.16\"; canon = %s", s)
	}
}

func TestNormalize_LogicalIDAndUnits(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"2244": "record_2244.json"})
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "pubchem:2244" {
		t.Fatalf("LogicalID = %q, want pubchem:2244", r.LogicalID)
	}
	if r.Units["molecular_weight"] != "g/mol" || r.Units["topological_polar_surface_area"] != "Å²" {
		t.Fatalf("measured-quantity units missing: %+v", r.Units)
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim raw body")
	}
	if nr.SchemaVersion != "compounds/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{
		"2244": "record_2244.json",
		"962":  "record_962.json",
		"2519": "record_2519.json",
	})
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

func TestNormalize_DuplicateIDRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	body := loadFixture(t, "record_2244.json")
	rs := contract.RecordSet{
		SourceID: "pubchem",
		Records: []contract.RawRecord{
			{SourceAccession: "2244", Raw: body},
			{SourceAccession: "2244", Raw: body},
		},
	}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if _, err := canon.Hash(nr); !errors.Is(err, canon.ErrDuplicateRecord) {
		t.Fatalf("expected canon.ErrDuplicateRecord, got %v", err)
	}
}

// --- SourceVersion: data-derived, order-stable ------------------------------

func TestSourceVersion_OrderStable(t *testing.T) {
	a := []contract.RawRecord{
		{SourceAccession: "2244", Raw: loadFixture(t, "record_2244.json")},
		{SourceAccession: "962", Raw: loadFixture(t, "record_962.json")},
	}
	b := []contract.RawRecord{
		{SourceAccession: "962", Raw: loadFixture(t, "record_962.json")},
		{SourceAccession: "2244", Raw: loadFixture(t, "record_2244.json")},
	}
	if deterministicSourceVersion(a) != deterministicSourceVersion(b) {
		t.Fatal("SourceVersion must be order-stable (sorted by CID)")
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
	mutated[0].Verb = "xref"
	if canon.HashBytes(mustJSON(mutated)) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ----------------------------------------------------------------

func rawSetFromFixtures(t *testing.T, idToFile map[string]string) contract.RecordSet {
	t.Helper()
	recs := make([]contract.RawRecord, 0, len(idToFile))
	for id, file := range idToFile {
		recs = append(recs, contract.RawRecord{SourceAccession: id, Raw: loadFixture(t, file)})
	}
	return contract.RecordSet{SourceID: "pubchem", Records: recs}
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
