package opentargets

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// opentargetsSpec returns the connectors.Spec equivalent to
// surface/provider/specs/opentargets.yaml. It is asserted to pass Spec.Validate in
// TestSpec_Validates, so the declarative YAML shape is exercised in CI without
// adding a YAML dependency to the engine.
func opentargetsSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "opentargets",
		Domain:   "target-disease",
		Maturity: "L2",
		Endpoints: map[string]string{
			"graphql": "https://api.platform.opentargets.org/api/v4/graphql",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"ensembl_gene", "efo", "mondo"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 2},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_version", Hash: "sha256"},
		Plugin:     "connectors/opentargets/opentargets.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(opentargetsSpec(), doer)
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

func retrievePlan(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

const (
	brafID     = "ENSG00000157764"
	krasID     = "ENSG00000133703"
	melanomaID = "EFO_0000756"
)

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := opentargetsSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("opentargets spec must pass Validate: %v", err)
	}
	// CC0 => redistribute + non-copyleft => HostServe (materializable, reproducible).
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
}

// --- Plan: never retrieves, classifies ids, rejects bad filters -------------

func TestPlan_SearchTargetAnchorNoRetrieve(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)
	p, err := c.Plan(contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{{Field: "target_id", Operator: "eq", Value: brafID}},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v (want offset + reconcile)", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.EntityType != entityTarget || st.AnchorID != brafID {
		t.Fatalf("expected target anchor %q, got type=%q anchor=%q", brafID, st.EntityType, st.AnchorID)
	}
	if !st.Reconcile {
		t.Fatal("Plan must snapshot Reconcile=true so a stored plan executes as planned")
	}
}

func TestPlan_SearchDiseaseAnchor(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{{Field: "disease_id", Operator: "eq", Value: melanomaID}},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if st.EntityType != entityDisease || st.AnchorID != melanomaID {
		t.Fatalf("expected disease anchor %q, got type=%q anchor=%q", melanomaID, st.EntityType, st.AnchorID)
	}
}

func TestPlan_GetClassifiesTargetIDs(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID, krasID}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if st.EntityType != entityTarget || len(st.IDs) != 2 {
		t.Fatalf("get plan must classify target ids, got type=%q ids=%v", st.EntityType, st.IDs)
	}
}

func TestPlan_GetClassifiesDiseaseIDs(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{melanomaID}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if st.EntityType != entityDisease {
		t.Fatalf("get plan must classify a disease id, got %q", st.EntityType)
	}
}

func TestPlan_GetBlankIDIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{"  "}})
	if err == nil {
		t.Fatal("a blank get id must be rejected")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a blank id must be a 422 UnsatisfiableQuery, got %v", err)
	}
}

func TestPlan_GetMalformedIDIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{"not-an-id"}})
	if err == nil {
		t.Fatal("a malformed id must be rejected")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a malformed id must be a 422 UnsatisfiableQuery, got %v", err)
	}
}

func TestPlan_GetMixedKindsIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID, melanomaID}})
	if err == nil {
		t.Fatal("mixing target and disease ids in one get must be rejected")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a mixed-kind get must be a 422, got %v", err)
	}
}

func TestPlan_SearchUnknownFilterIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("an unknown filter field must be a 422, got %v", err)
	}
}

func TestPlan_SearchWrongOperatorIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{{Field: "target_id", Operator: "in", Value: brafID}},
	})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a wrong operator must be a 422, got %v", err)
	}
}

func TestPlan_SearchBothAnchorsIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{
			{Field: "target_id", Operator: "eq", Value: brafID},
			{Field: "disease_id", Operator: "eq", Value: melanomaID},
		},
	})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("two anchors must be a 422, got %v", err)
	}
}

func TestPlan_SearchNoAnchorIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "opentargets", Operation: "search"})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a search with no anchor must be a 422, got %v", err)
	}
}

func TestPlan_SearchMalformedTargetIDIs422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{{Field: "target_id", Operator: "eq", Value: "EFO_0000756"}},
	})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a non-ENSG target_id must be a 422, got %v", err)
	}
}

// --- FROZEN query strings: the determinism keystone ------------------------

func targetSearchPlan(t *testing.T, c *Connector) contract.Plan {
	return retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{{Field: "target_id", Operator: "eq", Value: brafID}},
	})
}

// stdTargetWalk wires a fake serving the 4-association target walk (2 pages of 2 +
// an empty drain page).
func stdTargetWalk(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_p0.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_p1.json"))
	f.setAssocPage(targetAssocQuery, brafID, 2, 200, loadFixture(t, "tassoc_BRAF_p2_empty.json"))
	return f
}

func TestFrozenQuery_AssocSentVerbatim(t *testing.T) {
	f := stdTargetWalk(t)
	c := newConn(t, f)
	if _, _, err := c.Retrieve(targetSearchPlan(t, c), noGov()); err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	bodies := f.sentBodies()
	if len(bodies) == 0 {
		t.Fatal("no requests sent")
	}
	for _, b := range bodies {
		var req struct {
			Query string `json:"query"`
		}
		if err := json.Unmarshal([]byte(b), &req); err != nil {
			t.Fatalf("request body is not valid JSON: %v", err)
		}
		if req.Query != targetAssocQuery {
			t.Fatalf("a request used a query string that is NOT the frozen const:\n%s", req.Query)
		}
	}
}

func TestFrozenQuery_RawIsInnerSynthOnly(t *testing.T) {
	// The association RawRecord.Raw must be the synthesized inner object, never the
	// {"data":…}/{"errors":…} envelope and never the count.
	f := stdTargetWalk(t)
	c := newConn(t, f)
	rs, _, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if len(rs.Records) == 0 {
		t.Fatal("no records")
	}
	for _, rr := range rs.Records {
		s := string(rr.Raw)
		if strings.Contains(s, "\"data\"") || strings.Contains(s, "\"errors\"") {
			t.Fatalf("Raw must be the inner object only, not the envelope: %s", s)
		}
		if strings.Contains(s, "\"count\"") {
			t.Fatalf("the transient count must NEVER enter Raw: %s", s)
		}
		if !strings.Contains(s, "\"association_id\"") {
			t.Fatalf("Raw does not look like the synthesized association object: %s", s)
		}
	}
}

// --- Retrieve: Complete reconcile (drain) ----------------------------------

func TestRetrieve_TargetWalkCompleteReconciles(t *testing.T) {
	f := stdTargetWalk(t)
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 4 || comp.AuthoritativeCount != 4 {
		t.Fatalf("expected reconciled 4/4, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 4 {
		t.Fatalf("expected 4 records, got %d", len(rs.Records))
	}
	if rs.RetrievalStartCount != 4 || rs.RetrievalEndCount != 4 {
		t.Fatalf("expected start=end=4, got start=%d end=%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	// SourceAccession is the unique target-disease pair.
	for _, rr := range rs.Records {
		if !strings.HasPrefix(rr.SourceAccession, brafID+"::") {
			t.Fatalf("association accession must be <target>::<disease>, got %q", rr.SourceAccession)
		}
	}
	if rs.SourceVersion == "" {
		t.Fatal("SourceVersion must be a deterministic content digest, not empty")
	}
}

func TestRetrieve_DiseaseWalkCompleteReconciles(t *testing.T) {
	f := newFakeDoer()
	f.setAssocPage(diseaseAssocQuery, melanomaID, 0, 200, loadFixture(t, "dassoc_melanoma_p0.json"))
	f.setAssocPage(diseaseAssocQuery, melanomaID, 1, 200, loadFixture(t, "dassoc_melanoma_p1_empty.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{{Field: "disease_id", Operator: "eq", Value: melanomaID}},
	})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected Complete(2,2), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
	// For a disease anchor the association id is <target>::<disease> built from the
	// row's target id and the anchor disease id.
	for _, rr := range rs.Records {
		if !strings.HasSuffix(rr.SourceAccession, "::"+melanomaID) {
			t.Fatalf("disease-anchored association accession must end ::<disease>, got %q", rr.SourceAccession)
		}
	}
}

// --- Retrieve: DRAIN — must not stop early at len>=count -------------------

func TestRetrieve_DrainsPastCountWhenRowsRemain(t *testing.T) {
	// count=4, but page 0 already returns 2 rows; a naive len>=count check would not
	// stop, yet the key property is that the walk DOES request page 1 and page 2
	// (drain) rather than stopping. Assert the empty drain page was actually fetched.
	f := stdTargetWalk(t)
	c := newConn(t, f)
	if _, _, err := c.Retrieve(targetSearchPlan(t, c), noGov()); err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	sawDrainPage := false
	for _, b := range f.sentBodies() {
		if strings.Contains(b, "\"index\":2") {
			sawDrainPage = true
		}
	}
	if !sawDrainPage {
		t.Fatal("the walk must drain to the empty page (index 2), never stop early at len>=count")
	}
}

// --- Retrieve: BestEffort downgrades ---------------------------------------

func TestRetrieve_UnknownCountDowngrades(t *testing.T) {
	f := newFakeDoer()
	// Page 0 has no count field -> UNKNOWN total. It is a short page (2 < pageSize? no,
	// pageSize=2 so it is a FULL page); page 1 must be empty to terminate.
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_p0_nocount.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_p2_empty.json"))
	c := newConn(t, f)
	_, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unknown count must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.AuthoritativeCount != 0 {
		t.Fatalf("an UNKNOWN total must never be a false authoritative count, got %d", comp.AuthoritativeCount)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
}

func TestRetrieve_MutatedCountABADowngrades(t *testing.T) {
	// A->B->A: p0 count=4, p1 count=9, p2 count=4 (restored), p3 empty. fetched=6,
	// and the end bookend (4) equals the start (4), so a bookend-only check would
	// falsely Complete; the per-page mutation flag must catch it.
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_p0.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_p1_countB.json"))
	f.setAssocPage(targetAssocQuery, brafID, 2, 200, loadFixture(t, "tassoc_BRAF_p2_countA.json"))
	f.setAssocPage(targetAssocQuery, brafID, 3, 200, loadFixture(t, "tassoc_BRAF_p3_empty.json"))
	c := newConn(t, f)
	_, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an A->B->A count mutation must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason must mention the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_RelistedIDDowngrades(t *testing.T) {
	// p1 repeats an id already seen on p0 -> unstable enumeration. The re-listed id
	// is never double-counted, so fetched (3) != count (4) too, but the specific
	// signal is the unstable flag.
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_p0.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_p1_relisted.json"))
	f.setAssocPage(targetAssocQuery, brafID, 2, 200, loadFixture(t, "tassoc_BRAF_p2_empty.json"))
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a re-listed id must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason must mention the re-list, got %q", comp.Reason)
	}
	// The re-listed id appears exactly once in the emitted set.
	count := 0
	for _, rr := range rs.Records {
		if strings.HasSuffix(rr.SourceAccession, "::MONDO_0015280") {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("a re-listed id must be stored exactly once, got %d", count)
	}
}

func TestRetrieve_ShortfallDowngrades(t *testing.T) {
	// count=10 but only 2 rows then an empty page; fetched 2 < 10.
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_p0_count10.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_p1_count10_empty.json"))
	c := newConn(t, f)
	_, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a shortfall must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "fetched 2 of 10") {
		t.Fatalf("reason must report the shortfall, got %q", comp.Reason)
	}
}

func TestRetrieve_BlankRowSkippedThenShortfall(t *testing.T) {
	// count=2 but one row has a blank disease id (unkeyable, skipped) -> fetched 1 of 2.
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_blankrow.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_blankrow_p1_empty.json"))
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the blank-id row must be skipped, got %d records", len(rs.Records))
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a skipped unkeyable row must downgrade to BestEffort, got %s", comp.State)
	}
}

func TestRetrieve_AnchorMissingDowngradesUnknown(t *testing.T) {
	// data.target == null on the search: the anchor entity itself does not exist. No
	// authoritative count -> UNKNOWN, BestEffort, never a false Complete(0,0).
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "target_notfound.json"))
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing anchor must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.AuthoritativeCount != 0 {
		t.Fatalf("a missing anchor must never assert an authoritative count, got %d", comp.AuthoritativeCount)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("a missing anchor must yield 0 records, got %d", len(rs.Records))
	}
}

func TestRetrieve_AssocErrors200DowngradesNotComplete(t *testing.T) {
	// A degraded associations resolver returns HTTP 200 with a non-null target,
	// count:2, two rows, AND a top-level `errors` array. fetched would equal the
	// reported count (2), so a body-trusting walk would falsely Complete(2,2). The
	// `errors` array must mark the count untrusted so the walk downgrades to BestEffort.
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_p0_errors.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_p2_empty.json"))
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an errors-200 association page must NOT Complete; got %s (%s)", comp.State, comp.Reason)
	}
	if comp.AuthoritativeCount != 0 {
		t.Fatalf("an errors-200 page's count must be UNTRUSTED (UNKNOWN total), got authoritative=%d", comp.AuthoritativeCount)
	}
	if !strings.Contains(comp.Reason, "graphql errors") {
		t.Fatalf("reason must surface the graphql errors, got %q", comp.Reason)
	}
	if !strings.Contains(comp.Reason, "degraded associations resolver") {
		t.Fatalf("reason must surface the resolver error message, got %q", comp.Reason)
	}
	// The rows still parse into records (they are not discarded), but the SET is not
	// reconcilable; the records present must still be the synthesized inner objects.
	for _, rr := range rs.Records {
		if strings.Contains(string(rr.Raw), "\"errors\"") {
			t.Fatalf("the errors envelope must never enter Raw: %s", rr.Raw)
		}
	}
}

func TestRetrieve_GetErrors200DowngradesNotComplete(t *testing.T) {
	// A get/resolve returns HTTP 200 with a partial target body AND a top-level
	// `errors` array (a degraded/partial resolver). The body's own id matches the
	// request, so a naive path would canonicalize the error-tainted body and, since
	// fetched(1)==authoritative(1), falsely Complete(1,1). The `errors` array must
	// cause the body to be skipped so the get downgrades to BestEffort with 0 records.
	f := newFakeDoer()
	f.setDetail(targetDetailQuery, brafID, 200, loadFixture(t, "target_BRAF_errors.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID}})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an errors-200 get body must NOT Complete; got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("an error-tainted body must not be canonicalized into a record, got %d", len(rs.Records))
	}
	if comp.ReconciledCount != 0 {
		t.Fatalf("an error-tainted body must not backfill the count, got reconciled=%d", comp.ReconciledCount)
	}
}

func TestRetrieve_HonorsPlanReconcileFlag(t *testing.T) {
	// A plan with Reconcile=false must downgrade even on a clean drained walk.
	f := stdTargetWalk(t)
	c := newConn(t, f)
	p := targetSearchPlan(t, c)
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	st.Reconcile = false
	steps, _ := json.Marshal(st)
	p.Steps = steps

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a plan with reconcile=false must downgrade to BestEffort, got %s", comp.State)
	}
}

// --- Retrieve: forced sort over out-of-order pages -------------------------

func TestRetrieve_ForcesSortByIDOverServerScoreOrder(t *testing.T) {
	// Single page of 3 rows in DESCENDING-score order whose disease ids are NOT
	// id-sorted; the connector must re-impose ascending-id emit order. pageSize=2 but
	// the page returns 3 rows (server may overshoot); it is still a non-empty page, so
	// page 1 (empty) terminates the drain.
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_outoforder.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_p2_empty.json"))
	c := newConn(t, f)
	rs, _, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	want := []string{
		brafID + "::EFO_0000756",
		brafID + "::MONDO_0004992",
		brafID + "::MONDO_0015280",
	}
	if len(rs.Records) != len(want) {
		t.Fatalf("expected %d records, got %d", len(want), len(rs.Records))
	}
	for i, w := range want {
		if rs.Records[i].SourceAccession != w {
			t.Fatalf("record %d: emit order not id-sorted: got %q want %q", i, rs.Records[i].SourceAccession, w)
		}
	}
}

// --- Retrieve: get/resolve by id -------------------------------------------

func TestRetrieve_GetTargetComplete(t *testing.T) {
	f := newFakeDoer()
	f.setDetail(targetDetailQuery, brafID, 200, loadFixture(t, "target_BRAF.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID}})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("get of a present target must be Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != brafID {
		t.Fatalf("expected 1 record keyed %q, got %+v", brafID, rs.Records)
	}
}

func TestRetrieve_GetDiseaseComplete(t *testing.T) {
	f := newFakeDoer()
	f.setDetail(diseaseDetailQuery, melanomaID, 200, loadFixture(t, "disease_melanoma.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{melanomaID}})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("get of a present disease must be Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != melanomaID {
		t.Fatalf("expected 1 disease record, got %+v", rs.Records)
	}
}

func TestRetrieve_GetDedupsCallerDuplicate(t *testing.T) {
	f := newFakeDoer()
	f.setDetail(targetDetailQuery, brafID, 200, loadFixture(t, "target_BRAF.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID, brafID}})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a caller duplicate must dedupe to Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 deduped record, got %d", len(rs.Records))
	}
}

func TestRetrieve_GetMissingDowngrades(t *testing.T) {
	// Two ids requested; one returns data.target:null (missing). fetched 1 of 2.
	f := newFakeDoer()
	f.setDetail(targetDetailQuery, brafID, 200, loadFixture(t, "target_BRAF.json"))
	f.setDetail(targetDetailQuery, krasID, 200, loadFixture(t, "target_notfound.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID, krasID}})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing entity must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != brafID {
		t.Fatalf("expected only the present record, got %+v", rs.Records)
	}
	// No error envelope leaked into Raw.
	if strings.Contains(string(rs.Records[0].Raw), "\"errors\"") {
		t.Fatal("an error envelope leaked into Raw")
	}
}

func TestRetrieve_GetSubstitutedBodyDowngrades(t *testing.T) {
	// The caller asks for an obsolete id; Open Targets folds it and returns a body
	// whose OWN id differs. The substituted body must NOT backfill the count: skip it
	// -> fetched 0 of 1 -> BestEffort. (The id is a well-formed ENSG so Plan accepts it.)
	obsolete := "ENSG00000999999"
	f := newFakeDoer()
	f.setDetail(targetDetailQuery, obsolete, 200, loadFixture(t, "target_substituted.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{obsolete}})
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a substituted/merged body must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "substituted") {
		t.Fatalf("reason must mention the substitution, got %q", comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("a substituted body must NOT be emitted, got %d records", len(rs.Records))
	}
}

func TestRetrieve_GetDefensiveSortByID(t *testing.T) {
	// Feed an UNSORTED id list; the emitted walk order must be re-sorted by id.
	f := newFakeDoer()
	f.setDetail(targetDetailQuery, brafID, 200, loadFixture(t, "target_BRAF.json"))
	f.setDetail(targetDetailQuery, krasID, 200, loadFixture(t, "target_KRAS.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID, krasID}})
	rs, _, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	// KRAS (ENSG00000133703) sorts before BRAF (ENSG00000157764).
	if len(rs.Records) != 2 || rs.Records[0].SourceAccession != krasID || rs.Records[1].SourceAccession != brafID {
		t.Fatalf("records must be walked in sorted-by-id order, got %q,%q",
			rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

// --- Retrieve: transport / governor ----------------------------------------

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := stdTargetWalk(t)
	f.throttleThen(targetAssocQuery, brafID+"#p0", "0") // 429 once on page 0
	rg := &recordingGovernor{}
	c := newConn(t, f)
	_, comp, err := c.Retrieve(targetSearchPlan(t, c), rg.governor())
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
	f.setAssocPage(targetAssocQuery, brafID, 0, 500, nil)
	rg := &recordingGovernor{}
	c := newConn(t, f)
	if _, _, err := c.Retrieve(targetSearchPlan(t, c), rg.governor()); err == nil {
		t.Fatal("a 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 5xx")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := stdTargetWalk(t)
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	if _, _, err := c.Retrieve(targetSearchPlan(t, c), rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Normalize: deterministic, key-order-stable, slice-stable, dup ----------

func TestNormalize_AssociationDeterministic(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := retrieveTargetWalk(t)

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
	if nr1.SchemaVersion != schemaVersion {
		t.Fatalf("SchemaVersion = %q", nr1.SchemaVersion)
	}
	if len(nr1.Records) == 0 || nr1.Records[0].LogicalID == "" {
		t.Fatal("normalized records must carry a logical id")
	}
}

func TestNormalize_EntityFields(t *testing.T) {
	c := newConn(t, newFakeDoer())
	f := newFakeDoer()
	f.setDetail(targetDetailQuery, brafID, 200, loadFixture(t, "target_BRAF.json"))
	cc := newConn(t, f)
	p := retrievePlan(t, cc, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID}})
	rs, _, err := cc.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "opentargets:"+brafID {
		t.Fatalf("LogicalID = %q", r.LogicalID)
	}
	if r.Fields["record_type"] != "entity" || r.Fields["approved_symbol"] != "BRAF" {
		t.Fatalf("entity fields wrong: %+v", r.Fields)
	}
}

func TestNormalize_KeyOrderChurnSameHash(t *testing.T) {
	// The SAME logical entity served with DIFFERENT key orderings must canonicalize
	// to byte-identical Raw and therefore one hash (the canonicalization keystone).
	canonical, scr := innerEntity(t, "target_BRAF.json"), innerEntity(t, "target_BRAF_reordered.json")
	if string(canonical) == string(scr) {
		t.Fatal("fixtures do not exhibit key-order churn")
	}
	_, ca, err := canonicalizeEntity(canonical)
	if err != nil {
		t.Fatalf("canonicalize a: %v", err)
	}
	_, cb, err := canonicalizeEntity(scr)
	if err != nil {
		t.Fatalf("canonicalize b: %v", err)
	}
	if string(ca) != string(cb) {
		t.Fatalf("canonicalization did not collapse key-order churn:\nca=%s\ncb=%s", ca, cb)
	}
	if canon.HashBytes(ca) != canon.HashBytes(cb) {
		t.Fatal("canonical hashes differ across the two key-order permutations")
	}
}

func TestRetrieve_KeyOrderChurnSameRawAndVersion(t *testing.T) {
	// End-to-end: the same entity served with two key orderings must yield identical
	// stored Raw AND SourceVersion. FAILS if canonicalization is removed.
	get := func(fixture string) contract.RecordSet {
		f := newFakeDoer()
		f.setDetail(targetDetailQuery, brafID, 200, loadFixture(t, fixture))
		c := newConn(t, f)
		p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{brafID}})
		rs, _, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("Retrieve(%s): %v", fixture, err)
		}
		if len(rs.Records) != 1 {
			t.Fatalf("Retrieve(%s): expected 1 record, got %d", fixture, len(rs.Records))
		}
		return rs
	}
	a := get("target_BRAF.json")
	b := get("target_BRAF_reordered.json")
	if string(a.Records[0].Raw) != string(b.Records[0].Raw) {
		t.Fatalf("Raw not key-order-invariant:\na=%s\nb=%s", a.Records[0].Raw, b.Records[0].Raw)
	}
	if a.SourceVersion != b.SourceVersion {
		t.Fatalf("SourceVersion drifted across key orderings: %q vs %q", a.SourceVersion, b.SourceVersion)
	}
}

func TestNormalize_DuplicateIDRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rr, built, err := buildAssociationRecord(entityTarget, brafID, assocRowJSON{
		Score:   numPtr("0.9"),
		Disease: &entityRef{ID: "MONDO_0015280", Name: "x"},
	})
	if err != nil || !built {
		t.Fatalf("build: built=%v err=%v", built, err)
	}
	rs := contract.RecordSet{
		SourceID: "opentargets",
		Records: []contract.RawRecord{
			{SourceAccession: rr.SourceAccession, Raw: rr.Raw},
			{SourceAccession: rr.SourceAccession, Raw: rr.Raw},
		},
	}
	nr := mustNormalize(t, c, rs)
	if _, err := canon.Hash(nr); !errors.Is(err, canon.ErrDuplicateRecord) {
		t.Fatalf("expected canon.ErrDuplicateRecord, got %v", err)
	}
}

func TestNormalize_TherapeuticAreasSliceStable(t *testing.T) {
	// The disease entity's therapeuticAreas are emitted id-sorted; two source orders
	// must hash identically.
	c := newConn(t, newFakeDoer())
	a := entityRawSet(t, "disease_melanoma.json", melanomaID)

	// Build a scrambled-order twin in memory by re-canonicalizing the same fixture
	// (Normalize sorts areas regardless of source order). To make this non-vacuous we
	// hash the normalized record twice and assert equality plus that areas are sorted.
	h1, err := canon.Hash(mustNormalize(t, c, a))
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	h2, _ := canon.Hash(mustNormalize(t, c, a))
	if h1 != h2 {
		t.Fatalf("therapeutic areas normalization not stable: %q vs %q", h1, h2)
	}
	nr := mustNormalize(t, c, a)
	areas, ok := nr.Records[0].Fields["therapeutic_areas"].([]any)
	if !ok || len(areas) < 2 {
		t.Fatalf("expected >=2 therapeutic areas, got %+v", nr.Records[0].Fields["therapeutic_areas"])
	}
	first := areas[0].(map[string]any)["id"].(string)
	second := areas[1].(map[string]any)["id"].(string)
	if first > second {
		t.Fatalf("therapeutic areas must be id-sorted, got %q before %q", first, second)
	}
}

func TestNormalize_ScoreIsNumberLosslessAndDeterministic(t *testing.T) {
	// The association score is a fractional json.Number; canon renders it via its
	// deterministic shortest-round-trip float encoding (scientific notation), NOT the
	// verbatim source decimal. The invariant under test is that the encoding (a) is
	// deterministic and (b) parses back to the SAME float64 — i.e. no precision churn.
	const score = "0.8764542776642054"
	c := newConn(t, newFakeDoer())
	rr, built, err := buildAssociationRecord(entityTarget, brafID, assocRowJSON{
		Score:   numPtr(score),
		Disease: &entityRef{ID: "MONDO_0015280"},
	})
	if err != nil || !built {
		t.Fatalf("build: built=%v err=%v", built, err)
	}
	rs := contract.RecordSet{SourceID: "opentargets", Records: []contract.RawRecord{
		{SourceAccession: rr.SourceAccession, Raw: rr.Raw},
	}}
	out1, err := canon.Marshal(mustNormalize(t, c, rs))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	out2, _ := canon.Marshal(mustNormalize(t, c, rs))
	if string(out1) != string(out2) {
		t.Fatalf("score encoding not deterministic:\n%s\n%s", out1, out2)
	}
	// Extract canon's "score":<encoded> and assert it round-trips to the same float64.
	enc := extractScoreToken(t, string(out1))
	want, _ := strconv.ParseFloat(score, 64)
	got, perr := strconv.ParseFloat(enc, 64)
	if perr != nil {
		t.Fatalf("canon score token %q does not parse as a float: %v", enc, perr)
	}
	if got != want {
		t.Fatalf("score precision churned: canon %q parses to %v, want %v", enc, got, want)
	}
}

// extractScoreToken pulls the numeric token after `"score":` out of a canonical
// NDJSON line (the value runs until the next , or }).
func extractScoreToken(t *testing.T, s string) string {
	t.Helper()
	const key = `"score":`
	i := strings.Index(s, key)
	if i < 0 {
		t.Fatalf("no score field in canon output: %s", s)
	}
	rest := s[i+len(key):]
	end := strings.IndexAny(rest, ",}")
	if end < 0 {
		t.Fatalf("malformed score token in: %s", s)
	}
	return rest[:end]
}

// --- FilterSemantics --------------------------------------------------------

func TestFilterSemantics_HashStableAndOrdered(t *testing.T) {
	c1 := newConn(t, newFakeDoer())
	c2 := newConn(t, newFakeDoer())
	s1, s2 := c1.FilterSemantics(), c2.FilterSemantics()
	if s1.Hash != s2.Hash {
		t.Fatalf("semantics hash not stable across New: %q vs %q", s1.Hash, s2.Hash)
	}
	if s1.Hash == "" || s1.Version != "1.0.0" {
		t.Fatalf("unexpected semantics %+v", s1)
	}
	if s1.BenchmarkVerified {
		t.Fatal("BenchmarkVerified must be false until a live BioRetrievalBench run flips it")
	}
	b, _ := json.Marshal(defaultRules())
	if s1.Hash != canon.HashBytes(b) {
		t.Fatalf("semantics hash not over the ordered rule slice")
	}
	mutated := defaultRules()
	mutated[0].Op = "neq"
	mb, _ := json.Marshal(mutated)
	if canon.HashBytes(mb) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ---------------------------------------------------------------

// innerEntity loads a full GraphQL response fixture and extracts the inner
// data.target/data.disease object bytes — exactly what Retrieve canonicalizes.
func innerEntity(t *testing.T, name string) []byte {
	t.Helper()
	var env struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(loadFixture(t, name), &env); err != nil {
		t.Fatalf("decode fixture %q: %v", name, err)
	}
	for _, k := range []string{"target", "disease"} {
		if inner := env.Data[k]; len(inner) > 0 && string(inner) != "null" {
			return inner
		}
	}
	t.Fatalf("fixture %q has no data.target/data.disease object", name)
	return nil
}

// entityRawSet builds a RecordSet of one canonicalized entity from a fixture.
func entityRawSet(t *testing.T, name, id string) contract.RecordSet {
	t.Helper()
	acc, canonical, err := canonicalizeEntity(innerEntity(t, name))
	if err != nil {
		t.Fatalf("canonicalize %q: %v", name, err)
	}
	if acc != id {
		t.Fatalf("fixture %q id = %q, want %q", name, acc, id)
	}
	return contract.RecordSet{SourceID: "opentargets", Records: []contract.RawRecord{{SourceAccession: acc, Raw: canonical}}}
}

// retrieveTargetWalk runs the standard target walk and returns the RecordSet.
func retrieveTargetWalk(t *testing.T) contract.RecordSet {
	t.Helper()
	f := stdTargetWalk(t)
	c := newConn(t, f)
	rs, _, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	return rs
}

func mustNormalize(t *testing.T, c *Connector, rs contract.RecordSet) contract.NormalizedRecords {
	t.Helper()
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	return nr
}

func numPtr(s string) *json.Number {
	n := json.Number(s)
	return &n
}
