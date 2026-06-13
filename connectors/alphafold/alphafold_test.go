package alphafold

import (
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// alphafoldSpec returns the connectors.Spec equivalent to connectors/alphafold.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates.
func alphafoldSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "alphafold",
		Domain:   "structures",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest":   "https://alphafold.ebi.ac.uk",
			"search": "https://www.ebi.ac.uk",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 10, Burst: 20, On429: "backoff"},
		Identifiers:   []string{"uniprot", "alphafold"},
		License: connectors.LicenseSpec{
			SPDX: "CC-BY-4.0", Redistribute: true, Snapshot: true, Copyleft: false,
			Attribution: "AlphaFold DB (https://alphafold.ebi.ac.uk), EMBL-EBI/Google DeepMind, CC BY 4.0.",
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json", "mmcif"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "release", Hash: "sha256"},
		Plugin:     "connectors/alphafold/alphafold.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(alphafoldSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := alphafoldSpec()
	s.Pagination.PageSize = n
	return s
}

// recordingGovernor records the outcomes the connector reports so tests can prove the
// Governor saw OutcomeThrottled / OutcomeFailed for the right HTTP statuses.
type recordingGovernor struct {
	mu        sync.Mutex
	outcomes  []contract.Outcome
	acquires  int
	failAfter int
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

func noGov() *contract.Governor { return contract.NewGovernor("test", nil) }

// ebiHdr builds the response-header map an EBI Search page carries.
func ebiHdr(total, indexVer, retrievable string) map[string]string {
	h := map[string]string{}
	if total != "" {
		h[headerTotal] = total
	}
	if indexVer != "" {
		h[headerIndexVer] = indexVer
	}
	if retrievable != "" {
		h[headerRetrievable] = retrievable
	}
	return h
}

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := alphafoldSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("alphafold spec must pass Validate: %v", err)
	}
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
	if s.ContractLicense().Attribution == "" {
		t.Fatal("CC-BY-4.0 spec must declare a non-empty attribution string")
	}
}

func TestSpec_MissingAttributionRejected(t *testing.T) {
	s := alphafoldSpec()
	s.License.Attribution = ""
	if err := s.Validate(); err == nil {
		t.Fatal("a CC-BY source with no attribution must be rejected by Validate")
	}
}

func TestNew_RequiresBothHosts(t *testing.T) {
	s := alphafoldSpec()
	delete(s.Endpoints, "search")
	if _, err := New(s, newFakeDoer()); err == nil {
		t.Fatal("New must reject a spec missing the search host")
	}
	s2 := alphafoldSpec()
	delete(s2.Endpoints, "rest")
	if _, err := New(s2, newFakeDoer()); err == nil {
		t.Fatal("New must reject a spec missing the rest host")
	}
}

// --- Plan: offset style, no server sort, never retrieves --------------------

func TestPlan_OffsetStyleNoServerSort(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.Pagination.Style != contract.PaginateOffset || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	u, err := url.Parse(st.SearchURL)
	if err != nil {
		t.Fatalf("parse search url %q: %v", st.SearchURL, err)
	}
	q := u.Query()
	if q.Get("format") != "json" || q.Get("fields") != "acc" {
		t.Fatalf("expected forced format=json&fields=acc, got format=%q fields=%q", q.Get("format"), q.Get("fields"))
	}
	if q.Get("size") != "1000" || q.Get("start") != "0" {
		t.Fatalf("expected size=1000 start=0, got size=%q start=%q", q.Get("size"), q.Get("start"))
	}
	if q.Get("query") != "*" {
		t.Fatalf("expected match-all query *, got %q", q.Get("query"))
	}
	// EBI Search rejects every sort=; the plan must NOT carry a server sort.
	if q.Get("sort") != "" {
		t.Fatalf("EBI Search exposes no server sort; plan must not set sort=, got %q", q.Get("sort"))
	}
}

func TestPlan_FilterTranslatesToQueryTerms(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID: "alphafold", Operation: "search",
		Filters: []contract.Filter{
			{Field: "gene", Operator: "eq", Value: "HBA1"},
			{Field: "organism_taxon_id", Operator: "in", Value: "9606"},
		},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	u, _ := url.Parse(st.SearchURL)
	if got := u.Query().Get("query"); got != "gene:HBA1 AND taxid:9606" {
		t.Fatalf("filter not translated to EBI query terms: %q", got)
	}
}

func TestPlan_MultiValueInFilterExpandsToOR(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID: "alphafold", Operation: "search",
		Filters: []contract.Filter{{Field: "organism_taxon_id", Operator: "in", Value: "9606,10090"}},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	u, _ := url.Parse(st.SearchURL)
	if got := u.Query().Get("query"); got != "(taxid:9606 OR taxid:10090)" {
		t.Fatalf("multi-value in must expand to an OR group, got %q", got)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "alphafold", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
}

func TestPlan_BadOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "alphafold", Operation: "search",
		Filters: []contract.Filter{{Field: "gene", Operator: "contains", Value: "HBA"}},
	})
	if err == nil {
		t.Fatal("a disallowed operator must be a hard error, not silently dropped")
	}
}

func TestPlan_GetUsesIDsNoSearchURL(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "alphafold", Operation: "get", IDs: []string{"P69905", "A0A0C5B5G6"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.SearchURL != "" {
		t.Fatalf("get plan must carry IDs and no search url, got ids=%v url=%q", st.IDs, st.SearchURL)
	}
}

// --- Retrieve: complete / client-sort / 404 / 400 / mutation / 429 / 500 ----

// stdSearchDoer serves a single EBI Search page listing the three accessions
// out-of-order (P69905, A0A0C5B5G6, P00520) plus all three prediction bodies, so the
// happy Complete path exercises the client-side lexicographic sort.
func stdSearchDoer(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.set("GET", searchURL(1000), 200, loadFixture(t, "ebi_3ids.json"), ebiHdr("3", "76.40", "1000000"))
	f.set("GET", predURL("A0A0C5B5G6"), 200, loadFixture(t, "pred_A0A0C5B5G6.json"), nil)
	f.set("GET", predURL("P00520"), 200, loadFixture(t, "pred_P00520.json"), nil)
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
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

func TestRetrieve_CompleteReconcilesFromHeaderTotal(t *testing.T) {
	f := stdSearchDoer(t)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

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
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// The determinism keystone: records must be in lexicographic accession order even
	// though the EBI page listed them P69905, A0A0C5B5G6, P00520.
	if rs.Records[0].SourceAccession != "A0A0C5B5G6" ||
		rs.Records[1].SourceAccession != "P00520" ||
		rs.Records[2].SourceAccession != "P69905" {
		t.Fatalf("client-side lex sort not applied: %q %q %q",
			rs.Records[0].SourceAccession, rs.Records[1].SourceAccession, rs.Records[2].SourceAccession)
	}
	// SourceVersion is composite: max(modelCreatedDate)+ebi:<indexVersion>.
	if rs.SourceVersion != "2025-08-01T00:00:00Z+ebi:76.40" {
		t.Fatalf("composite SourceVersion wrong, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_OffsetWalkCollectsAllPages(t *testing.T) {
	f := newFakeDoer()
	// pageSize 2: page1 (start=0) lists P69905,A0A0C5B5G6; page2 (start=2) lists P00520.
	f.set("GET", pageURL(2, 0), 200, loadFixture(t, "ebi_page1.json"), ebiHdr("3", "76.40", "1000000"))
	f.set("GET", pageURL(2, 2), 200, loadFixture(t, "ebi_page2.json"), ebiHdr("3", "76.40", "1000000"))
	f.set("GET", predURL("A0A0C5B5G6"), 200, loadFixture(t, "pred_A0A0C5B5G6.json"), nil)
	f.set("GET", predURL("P00520"), 200, loadFixture(t, "pred_P00520.json"), nil)
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a 2-page offset walk must reconcile Complete(3,3), got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("offset walk must collect all records, got %d", len(rs.Records))
	}
	if rs.Records[0].SourceAccession != "A0A0C5B5G6" {
		t.Fatalf("offset walk order must be lex-sorted, first = %q", rs.Records[0].SourceAccession)
	}
}

func TestRetrieve_404NoModelDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(1000), 200, loadFixture(t, "ebi_3ids.json"), ebiHdr("3", "76.40", "1000000"))
	f.set("GET", predURL("A0A0C5B5G6"), 200, loadFixture(t, "pred_A0A0C5B5G6.json"), nil)
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	f.set("GET", predURL("P00520"), 404, loadFixture(t, "nomodel_404.json"), nil) // no model
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404-no-model on one entry must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 surviving records, got %d", len(rs.Records))
	}
}

func TestRetrieve_400BadIDIsHardError(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)
	f.set("GET", predURL("BADID"), 400, loadFixture(t, "badid_400.json"), nil)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "get", IDs: []string{"BADID"}})

	_, _, err := c.Retrieve(p, noGov())
	if err == nil {
		t.Fatal("a 400 bad-format accession must be a hard error, never a silent skip")
	}
	if !strings.Contains(err.Error(), "bad identifier") {
		t.Fatalf("400 error should name the bad identifier, got %v", err)
	}
}

func TestRetrieve_MidWalkTotalMutationDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", pageURL(2, 0), 200, loadFixture(t, "ebi_page1.json"), ebiHdr("3", "76.40", "1000000"))
	// page2 mutates the total to 2.
	f.set("GET", pageURL(2, 2), 200, loadFixture(t, "ebi_page2.json"), ebiHdr("2", "76.40", "1000000"))
	f.set("GET", predURL("A0A0C5B5G6"), 200, loadFixture(t, "pred_A0A0C5B5G6.json"), nil)
	f.set("GET", predURL("P00520"), 200, loadFixture(t, "pred_P00520.json"), nil)
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("mid-walk total mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_MidWalkIndexVersionDriftDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", pageURL(2, 0), 200, loadFixture(t, "ebi_page1.json"), ebiHdr("3", "76.40", "1000000"))
	// page2 index version drifts (index rebuilt under the walk).
	f.set("GET", pageURL(2, 2), 200, loadFixture(t, "ebi_page2.json"), ebiHdr("3", "76.41", "1000000"))
	f.set("GET", predURL("A0A0C5B5G6"), 200, loadFixture(t, "pred_A0A0C5B5G6.json"), nil)
	f.set("GET", predURL("P00520"), 200, loadFixture(t, "pred_P00520.json"), nil)
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("mid-walk index-version drift must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "drifted") {
		t.Fatalf("reason should name the index drift, got %q", comp.Reason)
	}
}

func TestRetrieve_TotalExceedsCeilingDowngrades(t *testing.T) {
	f := newFakeDoer()
	// hitCount/total far above the retrievable-hits ceiling (here a small ceiling so
	// the test is cheap): the index is un-walkable to completion -> BestEffort.
	f.set("GET", searchURL(1000), 200, loadFixture(t, "ebi_3ids.json"), ebiHdr("5000000", "76.40", "1000000"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("total above the retrievable-hits ceiling must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "ceiling") {
		t.Fatalf("reason should name the retrievable-hits ceiling, got %q", comp.Reason)
	}
}

func TestRetrieve_UnknownTotalIsNotFalseComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", searchURL(1000), 200, []byte(`{"hitCount":0,"entries":[],"facets":[]}`), ebiHdr("", "76.40", "1000000")) // no total header
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an absent %s must downgrade to BestEffort, not Complete(0,0); got %s", headerTotal, comp.State)
	}
	if !strings.Contains(comp.Reason, "total unknown") {
		t.Fatalf("reason should explain the missing authoritative total, got %q", comp.Reason)
	}
}

func TestRetrieve_DuplicateAccessionDowngradesNoDoubleFetch(t *testing.T) {
	f := newFakeDoer()
	// total=2 but the first two pages re-list the same single accession (an offset
	// re-list); the third page is empty so the walk terminates after the dup is seen.
	f.set("GET", pageURL(1, 0), 200, []byte(`{"hitCount":2,"entries":[{"acc":"P69905"}],"facets":[]}`), ebiHdr("2", "76.40", "1000000"))
	f.set("GET", pageURL(1, 1), 200, []byte(`{"hitCount":2,"entries":[{"acc":"P69905"}],"facets":[]}`), ebiHdr("2", "76.40", "1000000"))
	f.set("GET", pageURL(1, 2), 200, []byte(`{"hitCount":2,"entries":[],"facets":[]}`), ebiHdr("2", "76.40", "1000000"))
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a re-listed accession must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the duplicate accession must be fetched once (deduped), got %d records", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason should name the re-list, got %q", comp.Reason)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := stdSearchDoer(t)
	f.throttleThen("GET", searchURL(1000), "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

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
	f.set("GET", searchURL(1000), 200, loadFixture(t, "ebi_3ids.json"), ebiHdr("3", "76.40", "1000000"))
	f.set("GET", predURL("A0A0C5B5G6"), 200, loadFixture(t, "pred_A0A0C5B5G6.json"), nil)
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	f.set("GET", predURL("P00520"), 500, nil, nil) // hard outage on one entry
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})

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
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "search"})
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

func TestRetrieve_GetByIDPath(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "get", IDs: []string{"P69905"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve get: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("get of a present id must be Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	// On the get path there is no EBI index version; SourceVersion is just the model
	// release date.
	if rs.SourceVersion != "2025-08-01T00:00:00Z" {
		t.Fatalf("get-path SourceVersion must be the model release date, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_GetByIDDuplicateStillComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", predURL("P69905"), 200, loadFixture(t, "pred_P69905.json"), nil)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "get", IDs: []string{"P69905", "P69905"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a caller-supplied duplicate id must dedupe to Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the duplicate id must be fetched once, got %d records", len(rs.Records))
	}
}

// --- canonicalization: the pin-stability deviation -------------------------

// TestCanonicalize_KeyOrderChurnCollapsesToOneHash is the keystone unit test: the SAME
// logical prediction body served with DIFFERENT JSON object-key orderings must
// canonicalize to byte-identical output and therefore ONE hash. Without
// canonicalization a re-ordered key set would churn the content-addressed
// SnapshotVersion even though the logical record is identical. It is non-vacuous: the
// two fixtures' verbatim bytes DIFFER (asserted below), so removing canonicalization at
// the Raw-build site would make the stored Raw — and thus the SnapshotVersion — differ
// across orderings and the TestRetrieve_KeyOrderChurnSameRawAndVersion gate fail.
func TestCanonicalize_KeyOrderChurnCollapsesToOneHash(t *testing.T) {
	a := loadFixture(t, "pred_P69905.json")
	b := loadFixture(t, "pred_P69905_reordered.json")

	if strings.TrimSpace(string(a)) == strings.TrimSpace(string(b)) {
		t.Fatal("fixtures do not exhibit key-order churn: the reordered fixture must permute object keys")
	}

	ca, err := canonicalizeJSON(a)
	if err != nil {
		t.Fatalf("canonicalize a: %v", err)
	}
	cb, err := canonicalizeJSON(b)
	if err != nil {
		t.Fatalf("canonicalize b: %v", err)
	}
	if string(ca) != string(cb) {
		t.Fatalf("canonicalization did not collapse key-order churn:\nca=%s\ncb=%s", ca, cb)
	}
	if canon.HashBytes(ca) != canon.HashBytes(cb) {
		t.Fatal("canonical hashes differ across the two key-order permutations")
	}
	// Array order is preserved (top-level value is still an array).
	if len(ca) == 0 || ca[0] != '[' {
		t.Fatalf("canonical form must remain a JSON array: %s", ca)
	}
	// Integer-vs-float fidelity (UseNumber): taxId 9606 stays an integer literal,
	// globalMetricValue 98.06 stays a float literal.
	if !strings.Contains(string(ca), `"taxId":9606`) {
		t.Fatalf("taxId must canonicalize as integer 9606; got %s", ca)
	}
	if !strings.Contains(string(ca), `"globalMetricValue":98.06`) {
		t.Fatalf("globalMetricValue must canonicalize as float 98.06; got %s", ca)
	}
}

// TestCanonicalize_NullIsMissing proves a top-level JSON null yields (nil, nil) so the
// accession is treated as missing (the 404-no-model skip invariant holds either way).
func TestCanonicalize_NullIsMissing(t *testing.T) {
	out, err := canonicalizeJSON([]byte("null"))
	if err != nil {
		t.Fatalf("canonicalize null: %v", err)
	}
	if out != nil {
		t.Fatalf("a null body must canonicalize to nil (missing), got %s", out)
	}
}

// TestRetrieve_KeyOrderChurnSameRawAndVersion is the end-to-end determinism gate: the
// SAME logical record served with two DIFFERENT object-key orderings must yield
// byte-identical RawRecord.Raw AND an identical RecordSet.SourceVersion across the two
// orderings — so a key-order permutation can never move the snapshot version. The
// SourceVersion is derived from the Raw bytes (max modelCreatedDate), so this gates
// both the stored bytes and the version watermark. It FAILS if canonicalization is
// removed at the Raw-build site.
func TestRetrieve_KeyOrderChurnSameRawAndVersion(t *testing.T) {
	retrieveWith := func(predFixture string) contract.RecordSet {
		f := newFakeDoer()
		f.set("GET", predURL("P69905"), 200, loadFixture(t, predFixture), nil)
		c := newConn(t, f)
		p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "alphafold", Operation: "get", IDs: []string{"P69905"}})
		rs, _, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("Retrieve(%s): %v", predFixture, err)
		}
		if len(rs.Records) != 1 {
			t.Fatalf("Retrieve(%s): expected 1 record, got %d", predFixture, len(rs.Records))
		}
		return rs
	}

	// Sanity: the two fixtures differ byte-for-byte before canon.
	if strings.TrimSpace(string(loadFixture(t, "pred_P69905.json"))) ==
		strings.TrimSpace(string(loadFixture(t, "pred_P69905_reordered.json"))) {
		t.Fatal("the two fixtures must differ in key order to make this test non-vacuous")
	}

	canonical := retrieveWith("pred_P69905.json")
	scrambled := retrieveWith("pred_P69905_reordered.json")

	if string(canonical.Records[0].Raw) != string(scrambled.Records[0].Raw) {
		t.Fatalf("Raw bytes are not key-order-invariant:\ncanonical=%s\nscrambled=%s",
			canonical.Records[0].Raw, scrambled.Records[0].Raw)
	}
	if canonical.SourceVersion != scrambled.SourceVersion {
		t.Fatalf("SourceVersion drifted across key orderings: %q vs %q",
			canonical.SourceVersion, scrambled.SourceVersion)
	}
}

// --- Normalize: 1:1, fragment-sorted, UseNumber, projection ----------------

func TestNormalize_Deterministic_UseNumber(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, [][2]string{{"P69905", "pred_P69905.json"}})

	nr1, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	nr2, _ := c.Normalize(rs)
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
	// taxon_id (9606) and sequence_length (142) must canonicalize as integers.
	if !strings.Contains(s, `"taxon_id":9606`) {
		t.Fatalf("taxon_id must serialize as integer 9606; canon = %s", s)
	}
	if !strings.Contains(s, `"sequence_length":142`) {
		t.Fatalf("sequence_length must be the integer 142 (uniprotEnd-uniprotStart+1); canon = %s", s)
	}
	// global_plddt (98.06) must survive as a FLOAT (canon renders it in scientific
	// form, 9.806e1), never collapsed to an integer like 98.
	if !strings.Contains(s, `"global_plddt":9.806e1`) {
		t.Fatalf("global_plddt float must survive into canon as a float; canon = %s", s)
	}
}

func TestNormalize_MultiFragmentSingleRecordSortedFragments(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, [][2]string{{"P00520", "pred_P00520.json"}})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	// 4-fragment array -> exactly ONE NormalizedRecord (1:1 record-count-preserving).
	if len(nr.Records) != 1 {
		t.Fatalf("a multi-fragment array must map to ONE record, got %d", len(nr.Records))
	}
	frags, _ := nr.Records[0].Fields["fragments"].([]any)
	if len(frags) != 4 {
		t.Fatalf("expected 4 fragments in the single record, got %d", len(frags))
	}
	// API order is F1, 4-F1, 3-F1, 2-F1 (all sequenceStart=1) — after the
	// Raw-derived sort (sequenceStart, then entryId) the entry ids must be ascending.
	var got []string
	for _, fr := range frags {
		m := fr.(map[string]any)
		got = append(got, m["entry_id"].(string))
	}
	want := []string{"AF-P00520-2-F1", "AF-P00520-3-F1", "AF-P00520-4-F1", "AF-P00520-F1"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("fragments not sorted by Raw-derived key: got %v want %v", got, want)
		}
	}
}

func TestNormalize_ProjectionAndUnits(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, [][2]string{{"A0A0C5B5G6", "pred_A0A0C5B5G6.json"}})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	r := nr.Records[0]
	if r.LogicalID != "alphafold:A0A0C5B5G6" {
		t.Fatalf("LogicalID = %q, want alphafold:A0A0C5B5G6", r.LogicalID)
	}
	if r.Units["global_plddt"] != "pLDDT" {
		t.Fatalf("measured-quantity unit missing: %+v", r.Units)
	}
	if r.Fields["uniprot_id"] != "MOTSC_HUMAN" {
		t.Fatalf("uniprot_id projection wrong: %v", r.Fields["uniprot_id"])
	}
	if r.Fields["gene"] != "MT-RNR1" {
		t.Fatalf("gene projection wrong: %v", r.Fields["gene"])
	}
	if r.Fields["organism_scientific_name"] != "Homo sapiens" {
		t.Fatalf("organism_scientific_name projection wrong: %v", r.Fields["organism_scientific_name"])
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim raw body")
	}
	if nr.SchemaVersion != "structures/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, [][2]string{
		{"A0A0C5B5G6", "pred_A0A0C5B5G6.json"},
		{"P00520", "pred_P00520.json"},
		{"P69905", "pred_P69905.json"},
	})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
	}
}

func TestNormalize_MalformedPlddtRefusedLoudly(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// A poisoned globalMetricValue (1e400) reaches canon as a json.Number and is
	// rejected via ErrUnsupportedType — a loud refusal, never a wrong-but-stable digest.
	body := []byte(`[{"entryId":"AF-X1-F1","modelEntityId":"AF-X1-F1","uniprotAccession":"X1",` +
		`"uniprotId":"X_TEST","gene":"G","organismScientificName":"Homo sapiens","taxId":9606,` +
		`"uniprotStart":1,"uniprotEnd":3,"sequenceStart":1,"sequenceEnd":3,"sequenceChecksum":"AA",` +
		`"globalMetricValue":1e400,"latestVersion":6,"modelCreatedDate":"2025-08-01T00:00:00Z"}]`)
	rs := contract.RecordSet{SourceID: "alphafold", Records: []contract.RawRecord{{SourceAccession: "X1", Raw: body}}}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize itself should not error (the bad numeric surfaces at hash time): %v", err)
	}
	if _, err := canon.Hash(nr); err == nil {
		t.Fatal("a 1e400 globalMetricValue must be refused at hash time, not silently digested")
	} else if !errors.Is(err, canon.ErrUnsupportedType) {
		t.Fatalf("expected canon.ErrUnsupportedType from a 1e400 plddt, got %v", err)
	}
}

func TestNormalize_DuplicateAccessionRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	body := loadFixture(t, "pred_P69905.json")
	rs := contract.RecordSet{
		SourceID: "alphafold",
		Records: []contract.RawRecord{
			{SourceAccession: "P69905", Raw: body},
			{SourceAccession: "P69905", Raw: body},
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

func TestNormalize_EmptyArrayRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "alphafold", Records: []contract.RawRecord{{SourceAccession: "X1", Raw: []byte(`[]`)}}}
	if _, err := c.Normalize(rs); err == nil {
		t.Fatal("an empty prediction array must be rejected loudly, not silently projected")
	}
}

// --- composite SourceVersion ------------------------------------------------

func TestCompositeSourceVersion(t *testing.T) {
	raws := []contract.RawRecord{
		{SourceAccession: "P69905", Raw: loadFixture(t, "pred_P69905.json")},
		{SourceAccession: "P00520", Raw: loadFixture(t, "pred_P00520.json")},
	}
	if got := compositeSourceVersion(raws, "76.40"); got != "2025-08-01T00:00:00Z+ebi:76.40" {
		t.Fatalf("composite version wrong, got %q", got)
	}
	if got := compositeSourceVersion(raws, ""); got != "2025-08-01T00:00:00Z" {
		t.Fatalf("model-only version wrong, got %q", got)
	}
	if got := compositeSourceVersion(nil, "76.40"); got != "ebi:76.40" {
		t.Fatalf("index-only version wrong, got %q", got)
	}
	if got := compositeSourceVersion(nil, ""); got != "" {
		t.Fatalf("empty version should be empty, got %q", got)
	}
}

// --- FilterSemantics: hash stable, ordered, unverified ---------------------

func TestFilterSemantics_HashStable(t *testing.T) {
	c1 := newConn(t, newFakeDoer())
	c2 := newConn(t, newFakeDoer())
	if c1.FilterSemantics().Hash != c2.FilterSemantics().Hash {
		t.Fatal("semantics hash not stable across New")
	}
	s := c1.FilterSemantics()
	if s.Hash == "" || s.Version != "1.0.0" {
		t.Fatalf("unexpected semantics %+v", s)
	}
	if s.BenchmarkVerified {
		t.Fatal("BenchmarkVerified must be false until a live BioRetrievalBench run flips it")
	}
	b, _ := json.Marshal(defaultRules())
	if want := canon.HashBytes(b); s.Hash != want {
		t.Fatalf("semantics hash not over the ordered rule slice: got %q want %q", s.Hash, want)
	}
	mutated := defaultRules()
	mutated[0].SearchField = "geneName"
	mb, _ := json.Marshal(mutated)
	if canon.HashBytes(mb) == s.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ---------------------------------------------------------------

func rawSetFromFixtures(t *testing.T, pairs [][2]string) contract.RecordSet {
	t.Helper()
	recs := make([]contract.RawRecord, 0, len(pairs))
	for _, p := range pairs {
		recs = append(recs, contract.RawRecord{SourceAccession: p[0], Raw: loadFixture(t, p[1])})
	}
	return contract.RecordSet{SourceID: "alphafold", Records: recs}
}
