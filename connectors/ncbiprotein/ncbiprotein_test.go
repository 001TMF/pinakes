package ncbiprotein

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

// ncbiSpec returns the connectors.Spec equivalent to connectors/ncbi-protein.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative
// YAML shape is exercised in CI without adding a YAML dependency to the package.
func ncbiSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "ncbi-protein",
		Domain:   "sequences",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://eutils.ncbi.nlm.nih.gov",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 3, Burst: 3, On429: "backoff"},
		Identifiers:   []string{"ncbi_gi", "ncbi_accession"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 200},
		Outputs:    []string{"json", "fasta"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "dbbuild", Hash: "sha256"},
		Plugin:     "connectors/ncbiprotein/ncbiprotein.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(ncbiSpec(), doer)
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

const dbBuild = "Build260610-1131m.1"

// completeDoer wires the happy Complete path: einfo (start+end, same dbbuild), a
// single esearch page listing both GIs (count=2), and both efetch bodies.
func completeDoer(t *testing.T, term string) *fakeDoer {
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	f.set("GET", esearchURL(term, 0, 200), 200, loadFixture(t, "esearch_2ids.json"), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	f.set("GET", efetchURL("223160"), 200, loadFixture(t, "efetch_223160.xml"), nil)
	return f
}

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := ncbiSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("ncbi-protein spec must pass Validate: %v", err)
	}
	// CC0 -> HostServe (redistribute, non-copyleft) so the result is materializable
	// and reproducible; CC0 carries no attribution obligation.
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
	if requiresAttr := s.ContractLicense().Attribution; requiresAttr != "" {
		t.Fatalf("CC0 must not carry an attribution string, got %q", requiresAttr)
	}
}

// --- Plan ------------------------------------------------------------------

func TestPlan_ForcesSort_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search"})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.Pagination.Style != contract.PaginateOffset {
		t.Fatalf("expected offset pagination, got %s", p.Pagination.Style)
	}
	if !p.Pagination.ReconcileCount {
		t.Fatal("expected reconcile_count true")
	}
	// The forced sort=accession is the determinism keystone. It is re-applied per
	// page by buildEsearchURL, so the URL the connector forms must carry it.
	u := c.buildEsearchURL("insulin[Protein Name]", 0, 200)
	if !strings.Contains(u, "sort=accession") {
		t.Fatalf("esearch URL must force sort=accession, got %q", u)
	}
	if !strings.Contains(u, "retmode=json") {
		t.Fatalf("esearch URL must request retmode=json, got %q", u)
	}
	// WebEnv/query_key must NEVER appear in the plan steps.
	if strings.Contains(string(p.Steps), "webenv") || strings.Contains(string(p.Steps), "query_key") || strings.Contains(string(p.Steps), "WebEnv") {
		t.Fatalf("plan steps must not carry transient WebEnv/query_key tokens: %s", p.Steps)
	}
}

func TestPlan_GetCarriesIDs(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "get", IDs: []string{"223126", "223160"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if len(st.IDs) != 2 || st.IDs[0] != "223126" || st.IDs[1] != "223160" {
		t.Fatalf("get plan must carry the id list, got %+v", st.IDs)
	}
	if st.Term != "" {
		t.Fatalf("get plan must not carry a search term, got %q", st.Term)
	}
}

// --- term translation ------------------------------------------------------

func TestFiltersToTerm(t *testing.T) {
	cases := []struct {
		name    string
		filters []contract.Filter
		want    string
		wantErr bool
	}{
		{name: "empty", filters: nil, want: ""},
		{
			name:    "protein_name contains",
			filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}},
			want:    "insulin[Protein Name]",
		},
		{
			name:    "accession eq",
			filters: []contract.Filter{{Field: "accession", Operator: "eq", Value: "0510475A"}},
			want:    "0510475A[ACCN]",
		},
		{
			name:    "taxon in single",
			filters: []contract.Filter{{Field: "organism_taxon_id", Operator: "in", Value: "9606"}},
			want:    "txid9606[Organism:exp]",
		},
		{
			name:    "taxon in multi -> OR group",
			filters: []contract.Filter{{Field: "organism_taxon_id", Operator: "in", Value: "9606,10090"}},
			want:    "(txid9606[Organism:exp] OR txid10090[Organism:exp])",
		},
		{
			name: "AND join in filter order",
			filters: []contract.Filter{
				{Field: "protein_name", Operator: "contains", Value: "insulin"},
				{Field: "organism_taxon_id", Operator: "in", Value: "9606"},
			},
			want: "insulin[Protein Name] AND txid9606[Organism:exp]",
		},
		{
			name:    "unknown field -> hard error",
			filters: []contract.Filter{{Field: "bogus", Operator: "eq", Value: "x"}},
			wantErr: true,
		},
		{
			name:    "wrong operator -> hard error",
			filters: []contract.Filter{{Field: "accession", Operator: "contains", Value: "x"}},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := filtersToTerm(tc.filters)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got term %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("term = %q, want %q", got, tc.want)
			}
		})
	}
}

// --- Retrieve: Complete ----------------------------------------------------

func TestRetrieve_SearchComplete(t *testing.T) {
	const term = "insulin[Protein Name]"
	c := newConn(t, completeDoer(t, term))
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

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
	if rs.SourceID != "ncbi-protein" {
		t.Fatalf("RecordSet must stamp the source id, got %q", rs.SourceID)
	}
	if rs.SourceVersion != dbBuild {
		t.Fatalf("SourceVersion must be the einfo dbbuild %q, got %q", dbBuild, rs.SourceVersion)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 raw records, got %d", len(rs.Records))
	}
	// Records carry the verbatim efetch body and the GI accession.
	if rs.Records[0].SourceAccession != "223126" || rs.Records[1].SourceAccession != "223160" {
		t.Fatalf("records must be in sorted GI order, got %q,%q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
	if !strings.Contains(string(rs.Records[0].Raw), "<GBSeq_primary-accession>0510475A</GBSeq_primary-accession>") {
		t.Fatalf("record 0 Raw must be the verbatim efetch GBSeq body")
	}
}

func TestRetrieve_GetComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "get", IDs: []string{"223126"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 1 {
		t.Fatalf("get of a present id must be Complete(1,1), got %s (%d)", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(rs.Records))
	}
	// get path must NOT call esearch.
	for _, req := range f.requestList() {
		if strings.Contains(req, "esearch.fcgi") {
			t.Fatalf("get path must not call esearch, saw %q", req)
		}
	}
}

// A caller-supplied duplicate id on the get path is benign: deduped silently,
// still Complete over the distinct set.
func TestRetrieve_GetDedupeBenign(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "get", IDs: []string{"223126", "223126"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 1 {
		t.Fatalf("a caller duplicate must dedupe to Complete(1,1), got %s (%d)", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 distinct record, got %d", len(rs.Records))
	}
}

// The get/resolve path downgrades to BestEffort when a requested id is missing
// upstream (efetches to an empty <GBSet>) — the same honest downgrade as the search
// path, over the caller's distinct id set.
func TestRetrieve_GetMissingID_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	// 223160 comes back 200 with an empty <GBSet> (no <GBSeq>) — missing record.
	f.set("GET", efetchURL("223160"), 200, loadFixture(t, "efetch_badid.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "get", IDs: []string{"223126", "223160"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing requested id on the get path must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.ReconciledCount != 1 || len(rs.Records) != 1 {
		t.Fatalf("expected 1 fetched / 1 record (missing id skipped), got reconciled=%d records=%d", comp.ReconciledCount, len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "missing") {
		t.Fatalf("reason should explain the missing record, got %q", comp.Reason)
	}
	for _, req := range f.requestList() {
		if strings.Contains(req, "esearch.fcgi") {
			t.Fatalf("get path must not call esearch, saw %q", req)
		}
	}
}

// An einfo response with no dbbuild means the source-version authority is UNKNOWN —
// like an unknown esearch count, it must downgrade to BestEffort and never stamp an
// empty SourceVersion onto a "Complete" result.
func TestRetrieve_UnknownDBBuild_NeverFalseComplete(t *testing.T) {
	const term = "insulin[Protein Name]"
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, []byte(`{"einforesult":{"dbinfo":[{"dbname":"protein","dbbuild":""}]}}`), nil)
	f.set("GET", esearchURL(term, 0, 200), 200, loadFixture(t, "esearch_2ids.json"), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	f.set("GET", efetchURL("223160"), 200, loadFixture(t, "efetch_223160.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unknown dbbuild must downgrade to BestEffort, got %s", comp.State)
	}
	if rs.SourceVersion != "" {
		t.Fatalf("expected empty SourceVersion when dbbuild unknown, got %q", rs.SourceVersion)
	}
	if !strings.Contains(comp.Reason, "version unknown") {
		t.Fatalf("reason should explain the unknown version, got %q", comp.Reason)
	}
}

// --- Retrieve: multi-page walk ---------------------------------------------

func TestRetrieve_MultiPageWalk(t *testing.T) {
	const term = "insulin[Protein Name]"
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	// page size 1 forces a two-page walk over the count=2 result set.
	f.set("GET", esearchURL(term, 0, 1), 200, loadFixture(t, "esearch_page1.json"), nil)
	f.set("GET", esearchURL(term, 1, 1), 200, loadFixture(t, "esearch_page2.json"), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	f.set("GET", efetchURL("223160"), 200, loadFixture(t, "efetch_223160.xml"), nil)

	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a 2-page walk must reconcile Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("multi-page walk must collect both records, got %d", len(rs.Records))
	}
}

// --- Retrieve: downgrades --------------------------------------------------

func TestRetrieve_MissingID_BestEffort(t *testing.T) {
	const term = "insulin[Protein Name]"
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	f.set("GET", esearchURL(term, 0, 200), 200, loadFixture(t, "esearch_2ids.json"), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	// 223160 comes back as a 200 with an EMPTY <GBSet> (no <GBSeq>) — the missing
	// record case. It must be skipped, dropping fetched to 1 of 2 -> BestEffort.
	f.set("GET", efetchURL("223160"), 200, loadFixture(t, "efetch_badid.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing record (empty <GBSet>) must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.ReconciledCount != 1 {
		t.Fatalf("expected 1 fetched, got %d", comp.ReconciledCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the empty-GBSet record must be skipped, got %d records", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "missing") {
		t.Fatalf("reason should explain the missing record, got %q", comp.Reason)
	}
}

func TestRetrieve_CountMutation_BestEffort(t *testing.T) {
	const term = "insulin[Protein Name]"
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	// page1 reports count=2; the second page reports count=3 (a mid-walk mutation)
	// but only 2 ids ever exist, so the third page is empty. The walk terminates on
	// the empty page and the result downgrades to BestEffort (count not reconciled).
	f.set("GET", esearchURL(term, 0, 1), 200, loadFixture(t, "esearch_page1.json"), nil)
	f.set("GET", esearchURL(term, 1, 1), 200, mutateCountTo3(t, "esearch_page2.json"), nil)
	f.set("GET", esearchURL(term, 2, 1), 200, []byte(`{"esearchresult":{"count":"3","idlist":[]}}`), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	f.set("GET", efetchURL("223160"), 200, loadFixture(t, "efetch_223160.xml"), nil)

	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a mid-walk count mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should explain the count mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_DBBuildDrift_BestEffort(t *testing.T) {
	const term = "insulin[Protein Name]"
	f := newFakeDoer()
	// einfo returns one dbbuild at walk start, a DIFFERENT dbbuild at walk end.
	f.setSequence("GET", einfoURL(), []fakeResp{
		{status: 200, body: loadFixture(t, "einfo_protein.json")},
		{status: 200, body: loadFixture(t, "einfo_protein_drift.json")},
	})
	f.set("GET", esearchURL(term, 0, 200), 200, loadFixture(t, "esearch_2ids.json"), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	f.set("GET", efetchURL("223160"), 200, loadFixture(t, "efetch_223160.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a mid-walk dbbuild drift must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "dbbuild") {
		t.Fatalf("reason should explain the dbbuild drift, got %q", comp.Reason)
	}
	// The stamped SourceVersion is the START dbbuild (the version records were
	// enumerated against).
	if rs.SourceVersion != dbBuild {
		t.Fatalf("SourceVersion must be the START dbbuild %q, got %q", dbBuild, rs.SourceVersion)
	}
}

// An absent/garbled esearch count is UNKNOWN, never a false Complete(0,0).
func TestRetrieve_UnknownTotal_NeverFalseComplete(t *testing.T) {
	const term = "insulin[Protein Name]"
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	// A count that is not a parseable integer -> UNKNOWN total. The (empty) idlist
	// means 0 records fetched, but the result must NOT be Complete(0,0).
	f.set("GET", esearchURL(term, 0, 200), 200, []byte(`{"esearchresult":{"count":"garbled","idlist":[]}}`), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unknown total must be BestEffort, not Complete(0,0); got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "unknown") {
		t.Fatalf("reason should explain the unknown total, got %q", comp.Reason)
	}
}

// A search-path duplicate uid in the idlist is an unstable-enumeration signal ->
// BestEffort (and never fetched/counted twice).
func TestRetrieve_SearchDuplicate_BestEffort(t *testing.T) {
	const term = "insulin[Protein Name]"
	f := newFakeDoer()
	f.set("GET", einfoURL(), 200, loadFixture(t, "einfo_protein.json"), nil)
	// count=2 but the idlist re-lists 223126 (only one distinct id present).
	f.set("GET", esearchURL(term, 0, 200), 200, []byte(`{"esearchresult":{"count":"2","idlist":["223126","223126"]}}`), nil)
	f.set("GET", efetchURL("223126"), 200, loadFixture(t, "efetch_223126.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a re-listed uid must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the duplicate uid must be fetched once, got %d records", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason should explain the re-list, got %q", comp.Reason)
	}
}

// --- Retrieve: Governor / throttle -----------------------------------------

func TestRetrieve_Throttle429_HonoredByGovernor(t *testing.T) {
	const term = "insulin[Protein Name]"
	f := completeDoer(t, term)
	// The first efetch returns one 429 (with Retry-After:2) before the real body.
	f.throttleThen("GET", efetchURL("223126"), "2")
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})

	rg := &recordingGovernor{}
	_, comp, err := c.Retrieve(p, rg.governor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a throttle-then-succeed must still reconcile Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("the Governor must observe OutcomeThrottled on a 429")
	}
	if !rg.saw(contract.OutcomeSuccess) {
		t.Fatal("the Governor must observe OutcomeSuccess on the eventual 200")
	}
}

func TestRetrieve_GovernorAcquireError_Propagates(t *testing.T) {
	const term = "insulin[Protein Name]"
	c := newConn(t, completeDoer(t, term))
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "ncbi-protein", Operation: "search",
		Filters: []contract.Filter{{Field: "protein_name", Operator: "contains", Value: "insulin"}}})
	// Fail the very first acquire (the walk-start einfo call).
	rg := &recordingGovernor{failAfter: 1}
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a Governor acquire error must propagate from Retrieve")
	}
}

// --- Normalize -------------------------------------------------------------

func TestNormalize_ProjectsStablePaths(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{
		SourceID:      "ncbi-protein",
		SourceVersion: dbBuild,
		Records: []contract.RawRecord{
			{SourceAccession: "223126", Raw: loadFixture(t, "efetch_223126.xml")},
		},
	}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != 1 {
		t.Fatalf("Normalize must be 1:1, got %d", len(nr.Records))
	}
	rec := nr.Records[0]
	if rec.LogicalID != "ncbi:protein:0510475A" {
		t.Fatalf("LogicalID = %q, want ncbi:protein:0510475A", rec.LogicalID)
	}
	if rec.SourceAccession != "223126" {
		t.Fatalf("SourceAccession = %q, want 223126", rec.SourceAccession)
	}
	if got := rec.Fields["definition"]; got != "insulin B,24/25-Leu" {
		t.Fatalf("definition = %v", got)
	}
	if got := rec.Fields["organism"]; got != "Homo sapiens" {
		t.Fatalf("organism = %v", got)
	}
	if got, ok := rec.Fields["length"].(json.Number); !ok || got.String() != "30" {
		t.Fatalf("length = %v (%T), want json.Number 30", rec.Fields["length"], rec.Fields["length"])
	}
	if got := rec.Units["length"]; got != "aa" {
		t.Fatalf("length unit = %q, want aa", got)
	}
	// create/update dates are record metadata (not wall-clock) and are kept.
	if got := rec.Fields["create_date"]; got != "29-APR-1996" {
		t.Fatalf("create_date = %v", got)
	}
	// other_seqids is a set-valued slice, sorted by a Raw-derived key.
	osids, ok := rec.Fields["other_seqids"].([]any)
	if !ok || len(osids) != 2 {
		t.Fatalf("other_seqids = %v", rec.Fields["other_seqids"])
	}
	if osids[0].(string) > osids[1].(string) {
		t.Fatalf("other_seqids must be sorted, got %v", osids)
	}
	// SourceNative carries the verbatim Raw.
	if string(rec.SourceNative) != string(rs.Records[0].Raw) {
		t.Fatal("SourceNative must be the verbatim Raw")
	}
	if nr.SchemaVersion != schemaVersion {
		t.Fatalf("schema version = %q, want %q", nr.SchemaVersion, schemaVersion)
	}
}

// The logical hash depends ONLY on the content-addressed RecordSet: two
// byte-identical efetch captures of the same uid normalize+hash identically; the
// esearch body / dbbuild / headers are off-path.
func TestNormalize_HashStable_AcrossByteIdenticalRaw(t *testing.T) {
	c := newConn(t, newFakeDoer())
	mk := func(raw []byte, sourceVersion string) string {
		rs := contract.RecordSet{SourceID: "ncbi-protein", SourceVersion: sourceVersion,
			Records: []contract.RawRecord{{SourceAccession: "223126", Raw: raw}}}
		nr, err := c.Normalize(rs)
		if err != nil {
			t.Fatalf("Normalize: %v", err)
		}
		h, err := canon.Hash(nr)
		if err != nil {
			t.Fatalf("Hash: %v", err)
		}
		return h
	}
	a := mk(loadFixture(t, "efetch_223126.xml"), dbBuild)
	// Same body captured on a second pull; a different SourceVersion must NOT move
	// the per-record logical hash (it is set-level provenance, not per-record).
	b := mk(loadFixture(t, "efetch_223126_again.xml"), "Build-DIFFERENT.9")
	if a != b {
		t.Fatalf("hash must depend only on the content-addressed RecordSet (Raw+accession): %q vs %q", a, b)
	}
}

func TestNormalize_GetPathFallsBackToGI(t *testing.T) {
	// A record whose accession-version is empty must derive LogicalID from the GI.
	raw := []byte(`<GBSet><GBSeq><GBSeq_length>5</GBSeq_length></GBSeq></GBSet>`)
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "ncbi-protein", Records: []contract.RawRecord{{SourceAccession: "999", Raw: raw}}}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if nr.Records[0].LogicalID != "ncbi:protein:999" {
		t.Fatalf("LogicalID must fall back to the GI, got %q", nr.Records[0].LogicalID)
	}
}

// --- FilterSemantics -------------------------------------------------------

func TestFilterSemantics_StableHash(t *testing.T) {
	c1 := newConn(t, newFakeDoer())
	c2 := newConn(t, newFakeDoer())
	s1 := c1.FilterSemantics()
	s2 := c2.FilterSemantics()
	if s1.Hash == "" {
		t.Fatal("semantics hash must be non-empty")
	}
	if s1.Hash != s2.Hash {
		t.Fatalf("semantics hash must be stable across instances: %q vs %q", s1.Hash, s2.Hash)
	}
	if !strings.HasPrefix(s1.Hash, "sha256:") {
		t.Fatalf("semantics hash must be sha256-prefixed, got %q", s1.Hash)
	}
	if s1.Version != "1.0.0" || s1.BenchmarkVerified {
		t.Fatalf("expected version 1.0.0 + BenchmarkVerified false, got %+v", s1)
	}
	// The hash must be canon.HashBytes over json.Marshal of the ordered rule slice.
	b, _ := json.Marshal(defaultRules())
	if want := canon.HashBytes(b); want != s1.Hash {
		t.Fatalf("semantics hash %q != canon.HashBytes(ordered rules) %q", s1.Hash, want)
	}
	if len(s1.Fields) != len(defaultRules()) {
		t.Fatalf("expected %d fields, got %d", len(defaultRules()), len(s1.Fields))
	}
}

// --- helpers ---------------------------------------------------------------

func planFor(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

func specWithPageSize(n int) connectors.Spec {
	s := ncbiSpec()
	s.Pagination.PageSize = n
	return s
}

// mutateCountTo3 loads an esearch fixture and rewrites its count to "3" so a test
// can drive a mid-walk count mutation without a dedicated fixture.
func mutateCountTo3(t *testing.T, name string) []byte {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(loadFixture(t, name), &doc); err != nil {
		t.Fatalf("unmarshal %q: %v", name, err)
	}
	res := doc["esearchresult"].(map[string]any)
	res["count"] = "3"
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}
