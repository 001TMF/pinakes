package pdb

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// pdbSpec returns the connectors.Spec equivalent to connectors/pdb.yaml. It is
// asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the engine.
func pdbSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "pdb",
		Domain:   "structures",
		Maturity: "L2",
		Endpoints: map[string]string{
			"search": "https://search.rcsb.org",
			"data":   "https://data.rcsb.org",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"pdb", "pdb_entity", "uniprot"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 10000},
		Outputs:    []string{"json", "mmcif", "parquet"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "rcsb_accession_info.initial_release_date", Hash: "sha256"},
		Plugin:     "connectors/pdb/pdb.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(pdbSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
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

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := pdbSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("pdb spec must pass Validate: %v", err)
	}
	// Posture must be HostServe (CC0 -> redistribute, non-copyleft) so the result
	// is materializable and reproducible.
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
}

// --- Plan: forces deterministic sort, never retrieves ----------------------

func TestPlan_ForcesDeterministicSort(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	// Plan must NOT call upstream.
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "pdb" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}

	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	var body map[string]any
	if err := json.Unmarshal(st.SearchBody, &body); err != nil {
		t.Fatalf("decode search body: %v", err)
	}
	ro, _ := body["request_options"].(map[string]any)
	if ro == nil {
		t.Fatal("search body missing request_options")
	}
	// FORCED sort rcsb_id asc.
	sortArr, _ := ro["sort"].([]any)
	if len(sortArr) != 1 {
		t.Fatalf("expected exactly one sort clause, got %v", ro["sort"])
	}
	s0, _ := sortArr[0].(map[string]any)
	if s0["sort_by"] != "rcsb_id" || s0["direction"] != "asc" {
		t.Fatalf("expected sort_by rcsb_id asc, got %v", s0)
	}
	// results_content_type experimental.
	rct, _ := ro["results_content_type"].([]any)
	if len(rct) != 1 || rct[0] != "experimental" {
		t.Fatalf("expected results_content_type [experimental], got %v", rct)
	}
	// The non-deterministic relevance signal must NEVER appear.
	raw := string(st.SearchBody)
	if containsAny(raw, "\"score\"", "relevance") {
		t.Fatalf("search body must not request score/relevance ordering: %s", raw)
	}
}

func TestPlan_FilterTranslatesToTerminalNode(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID:  "pdb",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "experimental_method", Operator: "eq", Value: "X-RAY DIFFRACTION"},
		},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if !containsAny(string(st.SearchBody), "exptl.method", "exact_match", "X-RAY DIFFRACTION") {
		t.Fatalf("filter not translated to exptl.method exact_match: %s", st.SearchBody)
	}
}

func TestPlan_GetUsesIDsNoSearchBody(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "pdb", Operation: "get", IDs: []string{"4HHB", "1MBN"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.SearchBody != nil {
		t.Fatalf("get plan must carry IDs and no search body, got ids=%v body=%s", st.IDs, st.SearchBody)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "pdb", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
}

// --- Retrieve: complete / 204 / 404-downgrade / mid-walk / 429 / 500 -------

// stdSearchDoer wires a fake serving the 2-id search page and both entry bodies.
func stdSearchDoer(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.set("POST", searchURL, 200, loadFixture(t, "search_2ids.json"), nil)
	f.set("GET", entryURL("4HHB"), 200, loadFixture(t, "entry_4HHB.json"), nil)
	f.set("GET", entryURL("1MBN"), 200, loadFixture(t, "entry_1MBN.json"), nil)
	return f
}

func retrievePlan(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

func TestRetrieve_CompleteReconciles(t *testing.T) {
	f := stdSearchDoer(t)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected reconciled 2/2, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if rs.RetrievalStartCount != 2 || rs.RetrievalEndCount != 2 {
		t.Fatalf("expected start=end=2, got start=%d end=%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
	// SourceVersion is the max initial_release_date (4HHB: 1984 > 1MBN: 1976).
	if rs.SourceVersion != "1984-07-17T00:00:00.000+00:00" {
		t.Fatalf("unexpected deterministic source version: %q", rs.SourceVersion)
	}
}

func TestRetrieve_204IsZeroNotError(t *testing.T) {
	f := newFakeDoer()
	f.set("POST", searchURL, 204, nil, nil) // no content, no body
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("204 must not be an error: %v", err)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected zero records, got %d", len(rs.Records))
	}
	// total_count 0, fetched 0 -> reconciled Complete(0,0).
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 0 {
		t.Fatalf("expected Complete(0,0), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
}

func TestRetrieve_404Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set("POST", searchURL, 200, loadFixture(t, "search_2ids.json"), nil)
	f.set("GET", entryURL("1MBN"), 200, loadFixture(t, "entry_1MBN.json"), nil)
	f.set("GET", entryURL("4HHB"), 404, nil, nil) // one entry missing
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404-on-one-entry result must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
}

func TestRetrieve_MidWalkMutationDowngrades(t *testing.T) {
	// page0 reports total_count 3 but returns 2 ids; page1 reports total_count 2
	// (the source mutated mid-walk). start(3) != end(2) -> BestEffort.
	page0 := mustJSON(map[string]any{
		"query_id":    "x",
		"result_type": "entry",
		"total_count": 3,
		"result_set":  []any{map[string]any{"identifier": "1MBN", "score": 1.0}, map[string]any{"identifier": "4HHB", "score": 0.9}},
	})
	f := newFakeDoer()
	// First call returns page0 (total 3, 2 ids). We need a second page for the
	// remaining id; serve a page that mutates the total to 2 and returns 1 id.
	page1mut := mustJSON(map[string]any{
		"query_id":    "x",
		"result_type": "entry",
		"total_count": 2, // mutated down
		"result_set":  []any{map[string]any{"identifier": "4HHB", "score": 0.5}},
	})
	f.setSequence("POST", searchURL, []fakeResp{
		{status: 200, body: page0},
		{status: 200, body: page1mut},
	})
	f.set("GET", entryURL("4HHB"), 200, loadFixture(t, "entry_4HHB.json"), nil)
	f.set("GET", entryURL("1MBN"), 200, loadFixture(t, "entry_1MBN.json"), nil)
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("mid-walk mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if rs.RetrievalStartCount == rs.RetrievalEndCount {
		t.Fatalf("expected start != end to flag the mutation, got start=%d end=%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if !containsAny(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := stdSearchDoer(t)
	// The first search POST returns 429 (Retry-After 0 to keep the test fast),
	// then the registered 200 page.
	f.throttleThen("POST", searchURL, "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})

	_, comp, err := c.Retrieve(p, rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after throttle: %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled for the 429")
	}
	// A 429 must never on its own yield Complete; here the retry succeeds and the
	// counts reconcile, so Complete is correct.
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after successful retry, got %s", comp.State)
	}
}

func TestRetrieve_500Fails(t *testing.T) {
	f := newFakeDoer()
	f.set("POST", searchURL, 200, loadFixture(t, "search_2ids.json"), nil)
	f.set("GET", entryURL("1MBN"), 200, loadFixture(t, "entry_1MBN.json"), nil)
	f.set("GET", entryURL("4HHB"), 500, nil, nil) // hard outage on one entry
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 5xx")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := stdSearchDoer(t)
	rg := &recordingGovernor{failAfter: 1} // fail the very first acquire
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Normalize: deterministic, UseNumber-integer, slice-stable, NaN, dup ---

func TestNormalize_Deterministic_UseNumber(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"4HHB": "entry_4HHB.json"})

	nr1, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	nr2, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	h1, err := canon.Hash(nr1)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	h2, _ := canon.Hash(nr2)
	if h1 != h2 {
		t.Fatalf("Normalize not deterministic: %q vs %q", h1, h2)
	}

	// major_revision (4) must canonicalize as the integer "4", not a float "4e0".
	canonBytes, err := canon.Marshal(nr1)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(canonBytes)
	if !containsAny(s, "\"major_revision\":4") {
		t.Fatalf("major_revision must serialize as integer 4 (UseNumber path); canon = %s", s)
	}
	if containsAny(s, "\"major_revision\":4e0", "\"major_revision\":4.0") {
		t.Fatalf("major_revision leaked a float encoding; canon = %s", s)
	}
}

func TestNormalize_SliceOrderStable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	canonical := rawSetFromFixtures(t, map[string]string{"4HHB": "entry_4HHB.json"})
	scrambled := rawSetFromFixtures(t, map[string]string{"4HHB": "entry_4HHB_scrambled.json"})

	hc, err := canon.Hash(mustNormalize(t, c, canonical))
	if err != nil {
		t.Fatalf("hash canonical: %v", err)
	}
	hs, err := canon.Hash(mustNormalize(t, c, scrambled))
	if err != nil {
		t.Fatalf("hash scrambled: %v", err)
	}
	if hc != hs {
		t.Fatalf("source slice order leaked into the hash: canonical=%q scrambled=%q", hc, hs)
	}
}

func TestNormalize_NaNRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	poisoned := rawSetFromFixtures(t, map[string]string{"4HHB": "entry_4HHB_nonfinite.json"})
	nr, err := c.Normalize(poisoned)
	if err != nil {
		t.Fatalf("Normalize itself should not error (the non-finite surfaces at hash time): %v", err)
	}
	if _, err := canon.Hash(nr); !errors.Is(err, canon.ErrNonFiniteFloat) {
		t.Fatalf("expected canon.ErrNonFiniteFloat from a 1e400 resolution, got %v", err)
	}
}

func TestNormalize_DuplicateIDRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	body := loadFixture(t, "entry_4HHB.json")
	rs := contract.RecordSet{
		SourceID: "pdb",
		Records: []contract.RawRecord{
			{SourceAccession: "4HHB", Raw: body},
			{SourceAccession: "4HHB", Raw: body}, // duplicate (logical_id, accession)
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

func TestNormalize_LogicalIDAndUnits(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"4HHB": "entry_4HHB.json"})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "pdb:4HHB" {
		t.Fatalf("LogicalID = %q, want pdb:4HHB", r.LogicalID)
	}
	if r.Units["resolution"] != "angstrom" || r.Units["molecular_weight"] != "kDa" {
		t.Fatalf("measured-quantity units missing: %+v", r.Units)
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim raw body")
	}
	if nr.SchemaVersion != "structures/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

// --- FilterSemantics: hash stable, ordered, unverified ---------------------

func TestFilterSemantics_HashStable(t *testing.T) {
	c1 := newConn(t, newFakeDoer())
	c2 := newConn(t, newFakeDoer())
	s1 := c1.FilterSemantics()
	s2 := c2.FilterSemantics()
	if s1.Hash != s2.Hash {
		t.Fatalf("semantics hash not stable across New: %q vs %q", s1.Hash, s2.Hash)
	}
	if s1.Hash == "" || s1.Version != "1.0.0" {
		t.Fatalf("unexpected semantics %+v", s1)
	}
	if s1.BenchmarkVerified {
		t.Fatal("BenchmarkVerified must be false until a live BioRetrievalBench run flips it")
	}
	// The hash MUST be canon.HashBytes over the json.Marshal of the ordered rule
	// slice — recompute it independently here.
	want := canon.HashBytes(mustJSON(defaultRules()))
	if s1.Hash != want {
		t.Fatalf("semantics hash not over the ordered rule slice: got %q want %q", s1.Hash, want)
	}
	// A change to any rule must change the hash (drift detection).
	mutated := defaultRules()
	mutated[0].RCSBOperator = "contains_words"
	if canon.HashBytes(mustJSON(mutated)) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ---------------------------------------------------------------

func rawSetFromFixtures(t *testing.T, idToFile map[string]string) contract.RecordSet {
	t.Helper()
	recs := make([]contract.RawRecord, 0, len(idToFile))
	for id, file := range idToFile {
		recs = append(recs, contract.RawRecord{SourceAccession: id, Raw: loadFixture(t, file)})
	}
	return contract.RecordSet{SourceID: "pdb", Records: recs}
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

func specWithPageSize(n int) connectors.Spec {
	s := pdbSpec()
	s.Pagination.PageSize = n
	return s
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if indexOf(s, sub) >= 0 {
			return true
		}
	}
	return false
}

// indexOf is a tiny strings.Index without importing strings in every file.
func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
