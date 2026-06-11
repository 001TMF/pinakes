package chembl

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

// chemblSpec returns the connectors.Spec equivalent to connectors/chembl.yaml. It
// is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the engine. The
// COPYLEFT combo (copyleft:true + redistribute:false) is the whole point — it is
// what drives CopyleftIsolated and the served-live fence.
func chemblSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "chembl",
		Domain:   "drugs",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://www.ebi.ac.uk/chembl/api/data",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"chembl"},
		License: connectors.LicenseSpec{
			SPDX:         "CC-BY-SA-3.0",
			Redistribute: false,
			Snapshot:     false,
			Copyleft:     true,
			Attribution:  "Data from ChEMBL (https://www.ebi.ac.uk/chembl), EMBL-EBI, licensed CC BY-SA 3.0.",
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "chembl_db_version", Hash: "sha256"},
		Plugin:     "connectors/chembl/chembl.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(chemblSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := chemblSpec()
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

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := chemblSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("chembl spec must pass Validate: %v", err)
	}
	// THE LICENSE FENCE: copyleft + non-redistribute => CopyleftIsolated, the posture
	// that makes materializable() return false (engine serves live, never snapshots).
	if got := s.Posture(); got != contract.CopyleftIsolated {
		t.Fatalf("expected CopyleftIsolated posture, got %s", got)
	}
	l := s.ContractLicense()
	if l.Redistribute || l.Snapshot {
		t.Fatalf("copyleft source must be non-redistributable/non-snapshot, got %+v", l)
	}
	if !l.Copyleft {
		t.Fatal("contract license must carry copyleft:true")
	}
	if l.Attribution == "" {
		t.Fatal("CC-BY-SA trips requiresAttribution: a non-empty attribution string is mandatory")
	}
}

func TestSpec_RejectsCopyleftRedistribute(t *testing.T) {
	// validateLicense REJECTS copyleft:true + redistribute:true; the exact combo the
	// connector must NOT use. Prove the fence is real.
	s := chemblSpec()
	s.License.Redistribute = true
	if err := s.Validate(); err == nil {
		t.Fatal("copyleft:true + redistribute:true must be rejected by Spec.Validate")
	}
}

func TestSpec_RejectsMissingAttribution(t *testing.T) {
	s := chemblSpec()
	s.License.Attribution = ""
	if err := s.Validate(); err == nil {
		t.Fatal("CC-BY-SA-3.0 with empty attribution must be rejected by Spec.Validate")
	}
}

// --- Plan: forces order_by + only, never retrieves -------------------------

func TestPlan_ForcesOrderByAndOnly(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "chembl" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}

	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if !strings.Contains(st.ListQuery, "order_by=molecule_chembl_id") {
		t.Fatalf("list query must FORCE order_by=molecule_chembl_id: %s", st.ListQuery)
	}
	if !strings.Contains(st.ListQuery, "only=molecule_chembl_id") {
		t.Fatalf("list query must request only=molecule_chembl_id: %s", st.ListQuery)
	}
	// page_meta.next is a request-echo, never a planned input.
	if strings.Contains(st.ListQuery, "next") {
		t.Fatalf("list query must not reference page_meta.next: %s", st.ListQuery)
	}
}

func TestPlan_FilterTranslatesToParam(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID:  "chembl",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "max_phase", Operator: "eq", Value: "4"},
			{Field: "molecular_weight", Operator: "lte", Value: "200"},
		},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if !strings.Contains(st.ListQuery, "max_phase=4") {
		t.Fatalf("max_phase filter not translated: %s", st.ListQuery)
	}
	if !strings.Contains(st.ListQuery, "molecule_properties__full_mwt__lte=200") {
		t.Fatalf("molecular_weight lte filter not translated to Tastypie lookup: %s", st.ListQuery)
	}
}

func TestPlan_GetUsesIDsNoListQuery(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "chembl", Operation: "get", IDs: []string{"CHEMBL1", "CHEMBL25"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.ListQuery != "" {
		t.Fatalf("get plan must carry IDs and no list query, got ids=%v query=%q", st.IDs, st.ListQuery)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "chembl", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
}

func TestPlan_BadOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "chembl", Operation: "search",
		Filters: []contract.Filter{{Field: "max_phase", Operator: "lte", Value: "4"}},
	})
	if err == nil {
		t.Fatal("a disallowed operator must be a hard error, not silently dropped")
	}
}

// --- Retrieve: complete / 204 / 404-downgrade / mid-walk / 429 / 500 -------

// stdSearchDoer wires a fake serving the single-page 2-id list, the status, and
// both molecule bodies — the happy Complete path.
func stdSearchDoer(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.set("GET", listURL(0, 1000), 200, loadFixture(t, "list_2ids.json"), nil)
	f.set("GET", statusURL(), 200, loadFixture(t, "status.json"), nil)
	f.set("GET", moleculeURL("CHEMBL1"), 200, loadFixture(t, "molecule_CHEMBL1.json"), nil)
	f.set("GET", moleculeURL("CHEMBL25"), 200, loadFixture(t, "molecule_CHEMBL25.json"), nil)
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
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})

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
	// SourceVersion is the /status.json chembl_db_version, NOT data-derived.
	if rs.SourceVersion != "ChEMBL_37" {
		t.Fatalf("SourceVersion must be the status chembl_db_version, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_MultiPageWalk(t *testing.T) {
	// page size 1 forces a 2-page offset walk over CHEMBL1 then CHEMBL25.
	f := newFakeDoer()
	f.set("GET", listURL(0, 1), 200, loadFixture(t, "list_page0.json"), nil)
	f.set("GET", listURL(1, 1), 200, loadFixture(t, "list_page1.json"), nil)
	f.set("GET", statusURL(), 200, loadFixture(t, "status.json"), nil)
	f.set("GET", moleculeURL("CHEMBL1"), 200, loadFixture(t, "molecule_CHEMBL1.json"), nil)
	f.set("GET", moleculeURL("CHEMBL25"), 200, loadFixture(t, "molecule_CHEMBL25.json"), nil)
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete over the 2-page walk, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records collected across pages, got %d", len(rs.Records))
	}
	if rs.Records[0].SourceAccession != "CHEMBL1" || rs.Records[1].SourceAccession != "CHEMBL25" {
		t.Fatalf("walk order not forced-ascending: %q, %q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

func TestRetrieve_204IsUnknownNotFalseComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(0, 1000), 204, nil, nil) // no content, no body, no total
	f.set("GET", statusURL(), 200, loadFixture(t, "status.json"), nil)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("204 must not be an error: %v", err)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected zero records, got %d", len(rs.Records))
	}
	// An absent total is UNKNOWN, not authoritative zero: cannot claim Complete.
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 204 with no total is unknown -> BestEffort, got %s", comp.State)
	}
}

func TestRetrieve_404Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(0, 1000), 200, loadFixture(t, "list_2ids.json"), nil)
	f.set("GET", statusURL(), 200, loadFixture(t, "status.json"), nil)
	f.set("GET", moleculeURL("CHEMBL1"), 200, loadFixture(t, "molecule_CHEMBL1.json"), nil)
	f.set("GET", moleculeURL("CHEMBL25"), 404, nil, nil) // one molecule missing
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404-on-one-molecule result must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
}

func TestRetrieve_MidWalkMutationDowngrades(t *testing.T) {
	// page0 reports total 2; page1 reports total 3 (the source mutated mid-walk).
	f := newFakeDoer()
	f.set("GET", listURL(0, 1), 200, loadFixture(t, "list_page0.json"), nil)
	f.set("GET", listURL(1, 1), 200, loadFixture(t, "list_page1_mutated.json"), nil)
	// The mutated total (3) > 2 distinct ids, so the walk reaches offset 2; an empty
	// page there terminates the loop and the mid-walk mutation downgrades.
	f.set("GET", listURL(2, 1), 200, loadFixture(t, "list_empty_offset2.json"), nil)
	f.set("GET", statusURL(), 200, loadFixture(t, "status.json"), nil)
	f.set("GET", moleculeURL("CHEMBL1"), 200, loadFixture(t, "molecule_CHEMBL1.json"), nil)
	f.set("GET", moleculeURL("CHEMBL25"), 200, loadFixture(t, "molecule_CHEMBL25.json"), nil)
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("mid-walk mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := stdSearchDoer(t)
	// The first list GET returns 429 (Retry-After 0 to keep the test fast), then the
	// registered 200 page.
	f.throttleThen("GET", listURL(0, 1000), "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})

	_, comp, err := c.Retrieve(p, rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after throttle: %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled for the 429")
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after successful retry, got %s", comp.State)
	}
}

func TestRetrieve_500Fails(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(0, 1000), 200, loadFixture(t, "list_2ids.json"), nil)
	f.set("GET", statusURL(), 200, loadFixture(t, "status.json"), nil)
	f.set("GET", moleculeURL("CHEMBL1"), 200, loadFixture(t, "molecule_CHEMBL1.json"), nil)
	f.set("GET", moleculeURL("CHEMBL25"), 500, nil, nil) // hard outage on one molecule
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})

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
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "search"})
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

func TestRetrieve_GetByID(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", statusURL(), 200, loadFixture(t, "status.json"), nil)
	f.set("GET", moleculeURL("CHEMBL25"), 200, loadFixture(t, "molecule_CHEMBL25.json"), nil)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "chembl", Operation: "get", IDs: []string{"CHEMBL25"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve get: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("get of a present id must be Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "CHEMBL25" {
		t.Fatalf("unexpected records: %+v", rs.Records)
	}
	// A get with no list page still gets its version from the status side-call.
	if rs.SourceVersion != "ChEMBL_37" {
		t.Fatalf("SourceVersion must come from /status.json even on get, got %q", rs.SourceVersion)
	}
}

// --- Normalize: deterministic, UseNumber-integer, slice-stable, molfile-drop -

func TestNormalize_Deterministic_UseNumber(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"CHEMBL25": "molecule_CHEMBL25.json"})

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

	// max_phase (4) must canonicalize as the integer "4", not a float "4e0".
	canonBytes, err := canon.Marshal(nr1)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(canonBytes)
	if !strings.Contains(s, "\"max_phase\":4") {
		t.Fatalf("max_phase must serialize as integer 4 (UseNumber path); canon = %s", s)
	}
	if strings.Contains(s, "\"max_phase\":4e0") || strings.Contains(s, "\"max_phase\":4.0") {
		t.Fatalf("max_phase leaked a float encoding; canon = %s", s)
	}
}

func TestNormalize_MolfileDroppedAndSliceStable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	canonical := rawSetFromFixtures(t, map[string]string{"CHEMBL25": "molecule_CHEMBL25.json"})
	scrambled := rawSetFromFixtures(t, map[string]string{"CHEMBL25": "molecule_CHEMBL25_scrambled.json"})

	hc, err := canon.Hash(mustNormalize(t, c, canonical))
	if err != nil {
		t.Fatalf("hash canonical: %v", err)
	}
	hs, err := canon.Hash(mustNormalize(t, c, scrambled))
	if err != nil {
		t.Fatalf("hash scrambled: %v", err)
	}
	// The scrambled fixture has a COMPLETELY different molfile blob AND reorders the
	// synonyms/atc slices. Identical hashes prove (a) molfile is dropped and (b)
	// slices are sorted by a Raw-derived key.
	if hc != hs {
		t.Fatalf("molfile churn or source slice order leaked into the hash: canonical=%q scrambled=%q", hc, hs)
	}

	// And prove the molfile bytes are genuinely absent from the canonical record.
	canonBytes, err := canon.Marshal(mustNormalize(t, c, canonical))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(canonBytes), "RDKit") || strings.Contains(string(canonBytes), "V2000") {
		t.Fatalf("molfile blob leaked into the normalized projection: %s", canonBytes)
	}
}

func TestNormalize_NonFiniteRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	poisoned := rawSetFromFixtures(t, map[string]string{"CHEMBL25": "molecule_CHEMBL25_nonfinite.json"})
	nr, err := c.Normalize(poisoned)
	if err != nil {
		t.Fatalf("Normalize itself should not error (the poison surfaces at hash time): %v", err)
	}
	// A 1e400 psa is a non-finite/malformed numeric: it MUST reach canon and be
	// refused LOUDLY (never a wrong-but-stable digest). canon rejects the overflowing
	// json.Number token either as ErrNonFiniteFloat or ErrUnsupportedType — both are
	// loud sentinels; assert it is one of them, not a silent success.
	_, herr := canon.Hash(nr)
	if herr == nil {
		t.Fatal("a 1e400 psa must be refused loudly at hash time, got nil error")
	}
	if !errors.Is(herr, canon.ErrNonFiniteFloat) && !errors.Is(herr, canon.ErrUnsupportedType) {
		t.Fatalf("expected a loud canon refusal (non-finite or unsupported) from a 1e400 psa, got %v", herr)
	}
}

func TestNormalize_DuplicateIDRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	body := loadFixture(t, "molecule_CHEMBL25.json")
	rs := contract.RecordSet{
		SourceID: "chembl",
		Records: []contract.RawRecord{
			{SourceAccession: "CHEMBL25", Raw: body},
			{SourceAccession: "CHEMBL25", Raw: body}, // duplicate (logical_id, accession)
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
	rs := rawSetFromFixtures(t, map[string]string{"CHEMBL25": "molecule_CHEMBL25.json"})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "chembl:CHEMBL25" {
		t.Fatalf("LogicalID = %q, want chembl:CHEMBL25", r.LogicalID)
	}
	if r.Units["full_mwt"] != "Da" || r.Units["psa"] != "angstrom^2" {
		t.Fatalf("measured-quantity units missing: %+v", r.Units)
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim raw body")
	}
	if nr.SchemaVersion != "drugs/1.0.0" {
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
	// The hash MUST be canon.HashBytes over json.Marshal of the ordered rule slice.
	want := canon.HashBytes(mustJSON(defaultRules()))
	if s1.Hash != want {
		t.Fatalf("semantics hash not over the ordered rule slice: got %q want %q", s1.Hash, want)
	}
	// A change to any rule must change the hash (drift detection).
	mutated := defaultRules()
	mutated[0].Param = "max_phase__gte"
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
	return contract.RecordSet{SourceID: "chembl", Records: recs}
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
