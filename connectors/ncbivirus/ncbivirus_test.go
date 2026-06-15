package ncbivirus

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"pinakes.sh/pinakes/connectors"
	"pinakes.sh/pinakes/engine/canon"
	"pinakes.sh/pinakes/engine/contract"
)

// ncbiVirusSpec returns the connectors.Spec equivalent to connectors/ncbi-virus.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the engine.
func ncbiVirusSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "ncbi-virus",
		Domain:   "viruses",
		Maturity: "L2",
		Endpoints: map[string]string{
			"rest": "https://api.ncbi.nlm.nih.gov",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"ncbi_nucleotide", "taxon"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "token", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"json", "fasta"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "datasets_version", Hash: "sha256"},
		Plugin:     "connectors/ncbivirus/ncbivirus.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(ncbiVirusSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func specWithPageSize(n int) connectors.Spec {
	s := ncbiVirusSpec()
	s.Pagination.PageSize = n
	return s
}

// recordingGovernor wraps a reporting Governor and records the outcomes the connector
// reports, so tests can prove the Governor saw OutcomeThrottled / OutcomeFailed for
// the right HTTP statuses.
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

// hdr is a tiny helper to build the response-header map a list page carries.
func hdr(total, token, version string) map[string]string {
	h := map[string]string{}
	if total != "" {
		h[headerTotal] = total
	}
	if token != "" {
		h[headerNextToken] = token
	}
	if version != "" {
		h[headerVersion] = version
	}
	return h
}

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := ncbiVirusSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("ncbi-virus spec must pass Validate: %v", err)
	}
	// CC0-1.0, redistribute, non-copyleft -> HostServe -> materializable.
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
	// CC0 carries NO attribution obligation: an empty attribution must still validate.
	if s.ContractLicense().Attribution != "" {
		t.Fatalf("CC0 must not require an attribution string, got %q", s.ContractLicense().Attribution)
	}
}

// --- Plan: builds the taxon list URL, never retrieves ----------------------

func TestPlan_BuildsTaxonListURLNoSortNoRetrieve(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	q := contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "organism_taxon_id", Operator: "eq", Value: "2697049"}},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "ncbi-virus" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginateToken || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}

	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	u, err := url.Parse(st.ListURL)
	if err != nil {
		t.Fatalf("parse list url %q: %v", st.ListURL, err)
	}
	if !strings.HasPrefix(u.Path, "/datasets/v2/virus/taxon/2697049/dataset_report") {
		t.Fatalf("taxon must select the /taxon/{id} path, got path %q", u.Path)
	}
	qv := u.Query()
	if qv.Get("page_size") != "1000" {
		t.Fatalf("expected page_size=1000, got %q", qv.Get("page_size"))
	}
	// There is NO sort to force on this endpoint — assert we did not invent one.
	if qv.Get("sort.field") != "" || qv.Get("sort") != "" || qv.Get("sort.direction") != "" {
		t.Fatalf("the virus dataset_report has no sort param; plan must not inject one (url=%s)", st.ListURL)
	}
	// No page_token at plan time — the token only appears later, from the header.
	if qv.Get("page_token") != "" {
		t.Fatalf("plan list url must not carry a page_token, got %q", qv.Get("page_token"))
	}
}

func TestPlan_FilterTranslatesToFilterParams(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "2697049"},
			{Field: "refseq_only", Operator: "eq", Value: "true"},
		},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	u, _ := url.Parse(st.ListURL)
	if u.Query().Get("filter.refseq_only") != "true" {
		t.Fatalf("refseq_only must render filter.refseq_only=true, got %q (url=%s)", u.Query().Get("filter.refseq_only"), st.ListURL)
	}
}

func TestPlan_SearchWithoutTaxonRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ncbi-virus", Operation: "search",
		Filters: []contract.Filter{{Field: "refseq_only", Operator: "eq", Value: "true"}},
	})
	if err == nil {
		t.Fatal("a search with no organism_taxon_id must be rejected (the taxon path is required)")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("missing-taxon search must wrap ErrUnsatisfiableQuery (=> 422 UNSATISFIABLE_QUERY), got %v", err)
	}
}

func TestPlan_GetUsesIDsNoListURL(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "ncbi-virus", Operation: "get", IDs: []string{"NC_045512.2", "NC_002549.1"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.ListURL != "" {
		t.Fatalf("get plan must carry IDs and no list url, got ids=%v url=%q", st.IDs, st.ListURL)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ncbi-virus", Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "2697049"},
			{Field: "nonsense", Operator: "eq", Value: "x"},
		},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
}

func TestPlan_BadOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ncbi-virus", Operation: "search",
		// host supports eq, not contains.
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "2697049"},
			{Field: "host", Operator: "contains", Value: "human"},
		},
	})
	if err == nil {
		t.Fatal("a disallowed operator must be a hard error, not silently dropped")
	}
}

// --- Retrieve: complete / 204 / 404 / token walk / mutation / 429 / 500 ----

// stdListDoer wires a fake serving a single list page (all three accessions, with the
// authoritative total + version on the headers) and all three report bodies.
func stdListDoer(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "2697049", 1000), 200, loadFixture(t, "list_3ids.ndjson"),
		hdr("3", "", "18.30.1")) // no next-page token -> single page
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	return f
}

func searchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters:   []contract.Filter{{Field: "organism_taxon_id", Operator: "eq", Value: "2697049"}},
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

func TestRetrieve_CompleteReconcilesFromHeaderTotal(t *testing.T) {
	f := stdListDoer(t)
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
		t.Fatalf("expected start=end=3, got start=%d end=%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// SourceVersion is the x-datasets-version header, NOT derived from the body.
	if rs.SourceVersion != "18.30.1" {
		t.Fatalf("SourceVersion must be the x-datasets-version header, got %q", rs.SourceVersion)
	}
	// Determinism: records are sorted by accession regardless of the server's
	// release-date-desc list order.
	if rs.Records[0].SourceAccession != "NC_001498.1" ||
		rs.Records[1].SourceAccession != "NC_002549.1" ||
		rs.Records[2].SourceAccession != "NC_045512.2" {
		t.Fatalf("records must be accession-sorted, got %q,%q,%q",
			rs.Records[0].SourceAccession, rs.Records[1].SourceAccession, rs.Records[2].SourceAccession)
	}
	// The Raw must be the verbatim per-accession ndjson line (byte-identical to fixture).
	wantRaw := strings.TrimSpace(string(loadFixture(t, "report_NC_045512.2.ndjson")))
	if string(rs.Records[2].Raw) != wantRaw {
		t.Fatalf("Raw for NC_045512.2 is not the verbatim ndjson report line")
	}
}

// TestRetrieve_LimitBoundsWalk: a Query.Limit below the authoritative total is honored
// as a walk ceiling. The result is BestEffort (NOT a false Complete) truncated to Limit
// records, but still reports the authoritative total so a caller asking only for a count
// gets the real number from a cheap limited fetch.
func TestRetrieve_LimitBoundsWalk(t *testing.T) {
	f := stdListDoer(t) // single page, 3 accessions, x-ncbi-total-count = 3
	c := newConn(t, f)
	q := searchQuery()
	q.Limit = 1
	p := retrievePlan(t, c, q)

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a Limit below the total must NOT Complete; want BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 1 {
		t.Fatalf("expected 1 record reconciled (the limit), got %d", comp.ReconciledCount)
	}
	if comp.AuthoritativeCount != 3 {
		t.Fatalf("the authoritative total (3) must be reported even on a limited fetch, got %d", comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records must be truncated to the limit (1), got %d", len(rs.Records))
	}
}

// TestRetrieve_LimitAtOrAboveTotalStillCompletes is the over-rejection guard: a Limit
// that does not constrain the result (>= the authoritative total) must NOT downgrade a
// legitimately complete walk.
func TestRetrieve_LimitAtOrAboveTotalStillCompletes(t *testing.T) {
	f := stdListDoer(t)
	c := newConn(t, f)
	q := searchQuery()
	q.Limit = 5 // > total of 3
	p := retrievePlan(t, c, q)

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 3 || comp.AuthoritativeCount != 3 {
		t.Fatalf("a non-constraining limit must still Complete(3,3), got %s %d/%d", comp.State, comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected all 3 records, got %d", len(rs.Records))
	}
}

// TestRetrieve_LimitStopsPaginationEarly proves the walk ceiling bounds the LIST walk
// itself: with a multi-page upstream and Limit=1, the connector stops after page 1 and
// never requests page 2 nor the skipped per-accession reports.
func TestRetrieve_LimitStopsPaginationEarly(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1000)
	// page1 lists NC_045512.2 + NC_002549.1 (server order), total 3, a next-page token.
	f.set("GET", listURL, 200, loadFixture(t, "list_page1.ndjson"), hdr("3", "TOKEN2", "18.30.1"))
	// page2 is registered but must NEVER be fetched once the limit is reached on page 1.
	page2URL := appendPageToken(listURL, "TOKEN2")
	f.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("3", "", "18.30.1"))
	// After sort+truncate to 1, the single fetched accession is NC_002549.1.
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	q := searchQuery()
	q.Limit = 1
	p := retrievePlan(t, c, q)

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState || comp.AuthoritativeCount != 3 || len(rs.Records) != 1 {
		t.Fatalf("want BestEffort with authoritative 3 and 1 record, got %s auth=%d n=%d", comp.State, comp.AuthoritativeCount, len(rs.Records))
	}
	// Only page 1 + the one truncated report were fetched (2 calls): page 2 and the other
	// reports were never requested — the walk ceiling stopped pagination early.
	if f.callCount() != 2 {
		t.Fatalf("walk ceiling must stop after page 1 (want 2 calls: list + 1 report), got %d", f.callCount())
	}
}

// TestRetrieve_LimitEqualUnderReportedTotalStillDowngrades is the cross-model gate's
// catch: the list page returns MORE distinct accessions (3) than the authoritative total
// claims (2). A Limit equal to that under-reported total must NOT let truncation drop the
// extra id and fake fetched == authority — the over-observation must still downgrade to
// BestEffort. (Truncation only applies when limit < authority, so this stays a full,
// honest fetch that exposes the inconsistency.)
func TestRetrieve_LimitEqualUnderReportedTotalStillDowngrades(t *testing.T) {
	f := newFakeDoer()
	// 3 distinct accessions on the page, but x-ncbi-total-count claims only 2.
	f.set("GET", listURLForTaxon(t, "2697049", 1000), 200, loadFixture(t, "list_3ids.ndjson"), hdr("2", "", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	q := searchQuery()
	q.Limit = 2 // == the under-reported total; truncation must NOT engage
	p := retrievePlan(t, c, q)

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a limit equal to an under-reported total must not let truncation fake a Complete; want BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("every observed accession must be kept (no truncation at limit==authority), got %d records", len(rs.Records))
	}
}

// TestRetrieve_OverListedWith404StillDowngrades is the round-2 gate's catch — a
// pre-existing complete-or-fail gap, independent of Limit. The list page enumerates 3
// distinct accessions but the authoritative total claims only 2, and one over-listed
// accession 404s on fetch, so the retrieved count (2) coincidentally equals the total.
// Enumerating more distinct accessions than the total claims is an inconsistency that
// must downgrade: the Complete gate also requires the observed distinct count to equal
// the authoritative total.
func TestRetrieve_OverListedWith404StillDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "2697049", 1000), 200, loadFixture(t, "list_3ids.ndjson"), hdr("2", "", "18.30.1")) // 3 ids, total claims 2
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 404, nil, hdr("", "", "18.30.1")) // one over-listed accession 404s
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery()) // no Limit — this guards the core complete-or-fail gate

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("observing 3 distinct accessions when the total claims 2 must downgrade even if a 404 makes fetched==total; got %s (%s)", comp.State, comp.Reason)
	}
}

// TestRetrieve_TotalCoveredButCursorNotExhaustedDowngrades is the round-3 gate's catch:
// page 1's accessions already "cover" the header total (2), but page 1 ALSO emits a
// next-page token and page 2 enumerates a 3rd matching accession (the total under-
// reported). The walk must drain the cursor to exhaustion rather than stopping at
// len(ids) >= total, observe 3 distinct accessions, and downgrade — never Complete(2,2).
func TestRetrieve_TotalCoveredButCursorNotExhaustedDowngrades(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1000)
	// page1: 2 accessions, total claims 2, BUT a next-page token is present.
	f.set("GET", listURL, 200, loadFixture(t, "list_page1.ndjson"), hdr("2", "TOKEN2", "18.30.1"))
	// page2: a 3rd accession, still total 2, last page.
	page2URL := appendPageToken(listURL, "TOKEN2")
	f.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("2", "", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery()) // no Limit

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a covered-but-not-exhausted cursor (under-reported total) must downgrade, not Complete; got %s (%s)", comp.State, comp.Reason)
	}
}

func TestRetrieve_TokenWalkCollectsAllPages(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1000)
	// page1: lists NC_045512.2 + NC_002549.1 (server order), total 3, next-page token.
	f.set("GET", listURL, 200, loadFixture(t, "list_page1.ndjson"), hdr("3", "TOKEN2", "18.30.1"))
	// page2: lists NC_001498.1, total 3, NO next token -> last page.
	page2URL := appendPageToken(listURL, "TOKEN2")
	f.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("3", "", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a 2-page token walk must reconcile Complete(3,3), got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("token walk must collect all records, got %d", len(rs.Records))
	}
	// Records are accession-sorted (imposed), NOT in the server's page/release order.
	if rs.Records[0].SourceAccession != "NC_001498.1" {
		t.Fatalf("token walk order must be accession-sorted, got first %q", rs.Records[0].SourceAccession)
	}
}

// TestRetrieve_TotalHeaderOnlyOnFirstPage reflects REAL NCBI Datasets behavior: the
// x-ncbi-total-count header is returned ONLY on the first page; continuation pages
// omit it (but keep x-datasets-version). The page-0 total is authoritative for the
// whole walk, so its absence on a later page must NOT be read as a mutation that
// downgrades an otherwise-complete multi-page walk. (The other multi-page fixtures
// set the total on every page, which masked this; real NCBI does not.)
func TestRetrieve_TotalHeaderOnlyOnFirstPage(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1000)
	f.set("GET", listURL, 200, loadFixture(t, "list_page1.ndjson"), hdr("3", "TOKEN2", "18.30.1"))
	page2URL := appendPageToken(listURL, "TOKEN2")
	// page2: total header ABSENT (as real NCBI returns it), version present, no token.
	f.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a multi-page walk whose continuation page omits the total header must still reconcile Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 || comp.AuthoritativeCount != 3 {
		t.Fatalf("the page-0 total (3) must stay authoritative across the walk, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected all 3 records collected, got %d", len(rs.Records))
	}
}

func TestRetrieve_204IsZeroNotError(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "2697049", 1000), 204, nil, hdr("0", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("204 must not be an error: %v", err)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("expected zero records, got %d", len(rs.Records))
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 0 {
		t.Fatalf("expected Complete(0,0), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
}

func TestRetrieve_404Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "2697049", 1000), 200, loadFixture(t, "list_3ids.ndjson"), hdr("3", "", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 404, nil, nil) // one accession missing
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 404-on-one-accession result must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 surviving records, got %d", len(rs.Records))
	}
}

func TestRetrieve_MidWalkTotalMutationDowngrades(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1000)
	// page1: total 3, lists 2 accessions, next token.
	f.set("GET", listURL, 200, loadFixture(t, "list_page1.ndjson"), hdr("3", "TOKEN2", "18.30.1"))
	// page2: total MUTATED to 4, lists 1 accession, no token.
	page2URL := appendPageToken(listURL, "TOKEN2")
	f.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("4", "", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("mid-walk total mutation must downgrade to BestEffort, got %s", comp.State)
	}
	if rs.RetrievalStartCount == rs.RetrievalEndCount {
		t.Fatalf("expected start != end to flag the mutation, got start=%d end=%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
}

func TestRetrieve_MidWalkVersionDriftDowngrades(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1000)
	// page1: version 18.30.1, next token.
	f.set("GET", listURL, 200, loadFixture(t, "list_page1.ndjson"), hdr("3", "TOKEN2", "18.30.1"))
	// page2: version DRIFTED to 18.31.0 (a release boundary mid-walk).
	page2URL := appendPageToken(listURL, "TOKEN2")
	f.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("3", "", "18.31.0"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.31.0"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.31.0"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.31.0"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("mid-walk version drift must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "version") {
		t.Fatalf("reason should name the version drift, got %q", comp.Reason)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := stdListDoer(t)
	// The first list GET returns 429 (Retry-After 0 to keep the test fast), then the
	// registered 200 page.
	f.throttleThen("GET", listURLForTaxon(t, "2697049", 1000), "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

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
	f.set("GET", listURLForTaxon(t, "2697049", 1000), 200, loadFixture(t, "list_3ids.ndjson"), hdr("3", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 500, nil, nil) // hard outage on one report
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 5xx")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := stdListDoer(t)
	rg := &recordingGovernor{failAfter: 1} // fail the very first acquire
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

func TestRetrieve_GetByIDPath(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-virus", Operation: "get", IDs: []string{"NC_045512.2"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve get: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("get of a present id must be Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	// The get/resolve path reads the version watermark from the report response.
	if rs.SourceVersion != "18.30.1" {
		t.Fatalf("get path must capture the x-datasets-version from the report response, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_GetByIDReSortsAccessions(t *testing.T) {
	// Even on get/resolve the server reorders multi-accession responses, so the
	// connector must impose accession order regardless of the caller's id order.
	f := newFakeDoer()
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	// Caller supplies them in NON-sorted order.
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-virus", Operation: "get", IDs: []string{"NC_045512.2", "NC_001498.1"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve get: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("get of present ids must be Complete, got %s", comp.State)
	}
	if rs.Records[0].SourceAccession != "NC_001498.1" || rs.Records[1].SourceAccession != "NC_045512.2" {
		t.Fatalf("get path must re-sort accessions, got %q,%q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

// --- Normalize: deterministic, UseNumber-integer, slice-stable, projection -

func TestNormalize_Deterministic_UseNumber(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"NC_045512.2": "report_NC_045512.2.ndjson"})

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

	// length (29903) and taxon_id (2697049) must canonicalize as integers (the
	// UseNumber path), not floats.
	canonBytes, err := canon.Marshal(nr1)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(canonBytes)
	if !strings.Contains(s, `"length":29903`) {
		t.Fatalf("length must serialize as integer 29903; canon = %s", s)
	}
	if strings.Contains(s, `"length":29903e0`) || strings.Contains(s, `"length":29903.0`) {
		t.Fatalf("length leaked a float encoding; canon = %s", s)
	}
	if !strings.Contains(s, `"organism_taxon_id":2697049`) {
		t.Fatalf("organism_taxon_id must serialize as integer 2697049; canon = %s", s)
	}
}

func TestNormalize_ProjectionAndUnits(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{"NC_045512.2": "report_NC_045512.2.ndjson"})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "ncbi-virus:NC_045512.2" {
		t.Fatalf("LogicalID = %q, want ncbi-virus:NC_045512.2", r.LogicalID)
	}
	if r.Units["length"] != "nt" {
		t.Fatalf("measured-quantity unit missing: %+v", r.Units)
	}
	if r.Fields["organism_name"] != "Severe acute respiratory syndrome coronavirus 2" {
		t.Fatalf("organism_name projection wrong: %v", r.Fields["organism_name"])
	}
	if r.Fields["source_database"] != "RefSeq" {
		t.Fatalf("source_database projection wrong: %v", r.Fields["source_database"])
	}
	if r.Fields["pangolin_classification"] != "B" {
		t.Fatalf("pangolin_classification projection wrong: %v", r.Fields["pangolin_classification"])
	}
	if r.Fields["sequence_hash"] != "A926D55E" {
		t.Fatalf("sequence_hash projection wrong: %v", r.Fields["sequence_hash"])
	}
	if r.Fields["geo_location"] != "China" {
		t.Fatalf("geo_location projection wrong: %v", r.Fields["geo_location"])
	}
	if r.Fields["is_annotated"] != true {
		t.Fatalf("is_annotated projection wrong: %v", r.Fields["is_annotated"])
	}
	bp, _ := r.Fields["bioprojects"].([]any)
	if len(bp) != 1 || bp[0] != "PRJNA485481" {
		t.Fatalf("bioprojects projection wrong: %v", r.Fields["bioprojects"])
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim raw body")
	}
	if nr.SchemaVersion != "sequences/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_SubmitterNamesSorted(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// A synthetic body with out-of-order submitter names must emit them sorted, so
	// source order can never leak into the hash.
	body := []byte(`{"accession":"X1","source_database":"GenBank","is_annotated":false,` +
		`"virus":{"tax_id":1,"organism_name":"Test virus"},` +
		`"submitter":{"names":["Zed,A.","Abe,B.","Mid,C."]},` +
		`"length":3,"protein_count":1,"nucleotide":{"sequence_hash":"AA"}}`)
	rs := contract.RecordSet{SourceID: "ncbi-virus", Records: []contract.RawRecord{{SourceAccession: "X1", Raw: body}}}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	names, _ := nr.Records[0].Fields["submitter_names"].([]any)
	if len(names) != 3 || names[0] != "Abe,B." || names[1] != "Mid,C." || names[2] != "Zed,A." {
		t.Fatalf("submitter_names must be sorted, got %v", names)
	}
}

func TestNormalize_DuplicateIDRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	body := loadFixture(t, "report_NC_045512.2.ndjson")
	rs := contract.RecordSet{
		SourceID: "ncbi-virus",
		Records: []contract.RawRecord{
			{SourceAccession: "NC_045512.2", Raw: body},
			{SourceAccession: "NC_045512.2", Raw: body}, // duplicate (logical_id, accession)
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

func TestNormalize_RecordCountPreserving(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromFixtures(t, map[string]string{
		"NC_045512.2": "report_NC_045512.2.ndjson",
		"NC_002549.1": "report_NC_002549.1.ndjson",
	})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != len(rs.Records) {
		t.Fatalf("Normalize must be 1:1 record-count-preserving: raw=%d normalized=%d", len(rs.Records), len(nr.Records))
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
	b, _ := json.Marshal(defaultRules())
	want := canon.HashBytes(b)
	if s1.Hash != want {
		t.Fatalf("semantics hash not over the ordered rule slice: got %q want %q", s1.Hash, want)
	}
	// A change to any rule must change the hash (drift detection).
	mutated := defaultRules()
	mutated[1].QueryParam = "filter.changed"
	mb, _ := json.Marshal(mutated)
	if canon.HashBytes(mb) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- header parsing + helpers ----------------------------------------------

func TestParseTotal(t *testing.T) {
	mk := func(v string) http.Header {
		h := http.Header{}
		if v != "" {
			h.Set(headerTotal, v)
		}
		return h
	}
	if n, ok := parseTotal(mk("3")); !ok || n != 3 {
		t.Fatalf("parseTotal(3) = %d,%v", n, ok)
	}
	if _, ok := parseTotal(mk("")); ok {
		t.Fatal("absent total must be UNKNOWN (ok=false), not 0")
	}
	if _, ok := parseTotal(mk("nope")); ok {
		t.Fatal("unparseable total must be UNKNOWN (ok=false)")
	}
	if n, ok := parseTotal(mk("0")); !ok || n != 0 {
		t.Fatalf("an authoritative 0 must be (0,true), got %d,%v", n, ok)
	}
}

func TestAppendPageToken(t *testing.T) {
	base := restBase + "/datasets/v2/virus/taxon/2697049/dataset_report?page_size=1000"
	got := appendPageToken(base, "ab cd")
	if !strings.Contains(got, "&page_token=ab+cd") && !strings.Contains(got, "&page_token=ab%20cd") {
		t.Fatalf("appendPageToken must URL-encode the token and join with &, got %q", got)
	}
}

func TestCoerceValue(t *testing.T) {
	if got := coerceValue("boolean", "Yes"); got != "true" {
		t.Fatalf("coerceValue boolean Yes -> %q, want true", got)
	}
	if got := coerceValue("boolean", "0"); got != "false" {
		t.Fatalf("coerceValue boolean 0 -> %q, want false", got)
	}
	if got := coerceValue("string", "human"); got != "human" {
		t.Fatalf("coerceValue string passthrough -> %q", got)
	}
}

// --- adversarial token walk: bounded + dedup (review fixes) -----------------

// TestRetrieve_CyclicTokenTerminatesBounded proves a self-referential next-page token
// cannot hang Retrieve: the cursor-cycle guard bounds the walk and the result
// downgrades to BestEffort instead of looping forever.
func TestRetrieve_CyclicTokenTerminatesBounded(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1000)
	page2URL := appendPageToken(listURL, "LOOP")
	// total=100 so the distinct-count bound never fires; page2 self-references its own
	// token, so only the cycle guard can stop the walk.
	f.set("GET", listURL, 200, loadFixture(t, "list_page1.ndjson"), hdr("100", "LOOP", "18.30.1"))
	f.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("100", "LOOP", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov()) // must RETURN, not hang
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a non-terminating token must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "cursor") {
		t.Fatalf("reason should name the runaway/cyclic cursor, got %q", comp.Reason)
	}
	if f.callCount() > 8 {
		t.Fatalf("cyclic token walk was not bounded: %d upstream calls", f.callCount())
	}
}

// TestRetrieve_PageBudgetBoundsWalk proves the total-derived page budget bounds a
// walk that keeps emitting distinct fresh (non-cyclic) tokens listing nothing without
// ever reaching the authoritative total — the cycle guard cannot catch that case, the
// budget must.
func TestRetrieve_PageBudgetBoundsWalk(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1)
	// pageSize 1, total 2 => budget = 2/1 + 2 = 4 pages. Each page lists nothing (0
	// rows) with a fresh next token, so neither the distinct-count bound nor the
	// no-token break fires; only the budget can.
	prev := listURL
	for i := 0; i < 12; i++ {
		nextTok := "P" + strconv.Itoa(i+1)
		f.set("GET", prev, 200, []byte("\n"), hdr("2", nextTok, "18.30.1"))
		prev = appendPageToken(listURL, nextTok)
	}
	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a budget-exceeding walk must downgrade to BestEffort, got %s", comp.State)
	}
	if f.callCount() > 6 { // 4-page budget + slack; never the 12 routed pages
		t.Fatalf("page budget did not bound the walk: %d upstream calls", f.callCount())
	}
}

// TestRetrieve_DuplicateAccessionDowngradesNoDoubleFetch proves an opaque token that
// re-lists an accession across pages neither produces a false Complete nor fetches the
// duplicate twice (which canon would later reject) — it dedupes and downgrades to
// BestEffort.
func TestRetrieve_DuplicateAccessionDowngradesNoDoubleFetch(t *testing.T) {
	f := newFakeDoer()
	listURL := listURLForTaxon(t, "2697049", 1000)
	page2URL := appendPageToken(listURL, "DUP")
	// total=2, but BOTH pages list the SAME accession (a token re-list).
	f.set("GET", listURL, 200, loadFixture(t, "list_page2.ndjson"), hdr("2", "DUP", "18.30.1"))
	f.set("GET", page2URL, 200, loadFixture(t, "list_page2.ndjson"), hdr("2", "", "18.30.1"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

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

// TestRetrieve_ListVersionIsAuthority proves the stamped SourceVersion on the search
// path is the list-page x-datasets-version (the documented authority), NOT the
// (noisier) per-accession header — and that a list-vs-report version mismatch
// downgrades to BestEffort.
func TestRetrieve_ListVersionIsAuthority(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "2697049", 1000), 200, loadFixture(t, "list_3ids.ndjson"), hdr("3", "", "18.30.1"))
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.31.0"))
	f.set("GET", reportURL("NC_002549.1"), 200, loadFixture(t, "report_NC_002549.1.ndjson"), hdr("", "", "18.31.0"))
	f.set("GET", reportURL("NC_001498.1"), 200, loadFixture(t, "report_NC_001498.1.ndjson"), hdr("", "", "18.31.0"))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if rs.SourceVersion != "18.30.1" {
		t.Fatalf("search-path SourceVersion must be the list-page version (authority), got %q", rs.SourceVersion)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a list-vs-report version mismatch must downgrade to BestEffort, got %s", comp.State)
	}
}

// TestRetrieve_UnknownTotalIsNotFalseComplete proves an absent x-ncbi-total-count
// header (an anomalous response with zero rows) is treated as an UNKNOWN total and
// downgraded to BestEffort — NOT reported as an authoritative Complete(0,0).
func TestRetrieve_UnknownTotalIsNotFalseComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "2697049", 1000), 200, []byte("\n"), hdr("", "", "18.30.1")) // no total header
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an absent x-ncbi-total-count must downgrade to BestEffort, not Complete(0,0); got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "total") {
		t.Fatalf("reason should explain the missing authoritative total, got %q", comp.Reason)
	}
}

// TestRetrieve_GetByIDDuplicateStillComplete proves a caller-supplied duplicate
// accession on the get path is benign: it dedupes to one fetch and the result stays
// Complete (NOT wrongly downgraded like a search-path token re-list).
func TestRetrieve_GetByIDDuplicateStillComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", reportURL("NC_045512.2"), 200, loadFixture(t, "report_NC_045512.2.ndjson"), hdr("", "", "18.30.1"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "ncbi-virus", Operation: "get", IDs: []string{"NC_045512.2", "NC_045512.2"}})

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

// --- helpers ---------------------------------------------------------------

func rawSetFromFixtures(t *testing.T, idToFile map[string]string) contract.RecordSet {
	t.Helper()
	recs := make([]contract.RawRecord, 0, len(idToFile))
	for id, file := range idToFile {
		recs = append(recs, contract.RawRecord{SourceAccession: id, Raw: trimFixture(loadFixture(t, file))})
	}
	return contract.RecordSet{SourceID: "ncbi-virus", Records: recs}
}

// trimFixture mirrors what Retrieve stores as Raw: the single ndjson report line with
// surrounding whitespace trimmed (the verbatim line bytes).
func trimFixture(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}
