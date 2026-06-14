package clinvar

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"pinakes.sh/pinakes/connectors"
	"pinakes.sh/pinakes/engine/canon"
	"pinakes.sh/pinakes/engine/contract"
)

// clinvarSpec returns the connectors.Spec equivalent to connectors/clinvar.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative
// YAML shape is exercised in CI without adding a YAML dependency to the package.
func clinvarSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "clinvar",
		Domain:   "variants",
		Maturity: "L2",
		Endpoints: map[string]string{
			"eutils": "https://eutils.ncbi.nlm.nih.gov",
			"ftp":    "https://ftp.ncbi.nlm.nih.gov",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 3, Burst: 5, On429: "backoff"},
		Identifiers:   []string{"clinvar_vcv", "clinvar_variationid"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "offset", ReconcileCount: true, PageSize: 500},
		Outputs:    []string{"json", "xml"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "release", Hash: "sha256"},
		Plugin:     "connectors/clinvar/clinvar.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(clinvarSpec(), doer)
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

const releaseDate = "2026-05-30"

// completeDoer wires the happy Complete path: the release header (start+end, same
// ReleaseDate), a single esearch page listing both VariationIDs in DESCENDING
// (newest-first) server order, and both efetch VCV bodies.
func completeDoer(t *testing.T, term string) *fakeDoer {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	f.set("GET", esearchURL(term, 0, 500), 200, loadFixture(t, "esearch_2ids.json"), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	f.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"), nil)
	return f
}

const hfeTerm = "HFE[gene]"

func hfeSearch() contract.NormalizedQuery {
	return contract.NormalizedQuery{SourceID: "clinvar", Operation: "search",
		Filters: []contract.Filter{{Field: "gene", Operator: "eq", Value: "HFE"}}}
}

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := clinvarSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("clinvar spec must pass Validate: %v", err)
	}
	// CC0 -> HostServe (redistribute, non-copyleft) so the result is materializable
	// and reproducible; CC0 carries no attribution obligation.
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
	if attr := s.ContractLicense().Attribution; attr != "" {
		t.Fatalf("CC0 must not carry an attribution string, got %q", attr)
	}
}

func TestNew_RequiresBothEndpoints(t *testing.T) {
	s := clinvarSpec()
	s.Endpoints = map[string]string{"eutils": "https://eutils.ncbi.nlm.nih.gov"}
	if _, err := New(s, newFakeDoer()); err == nil {
		t.Fatal("New must require the ftp endpoint for the release-header read")
	}
	s2 := clinvarSpec()
	s2.Endpoints = map[string]string{"ftp": "https://ftp.ncbi.nlm.nih.gov"}
	if _, err := New(s2, newFakeDoer()); err == nil {
		t.Fatal("New must require the eutils endpoint")
	}
	if _, err := New(clinvarSpec(), nil); err == nil {
		t.Fatal("New must reject a nil doer")
	}
}

// --- Plan ------------------------------------------------------------------

func TestPlan_NoServerSort_NeverRetrieves(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{SourceID: "clinvar", Operation: "search"})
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
	u := c.buildEsearchURL("HFE[gene]", 0, 500)
	// ClinVar rejects every sort schema, so the esearch URL must NOT carry a sort=.
	if strings.Contains(u, "sort=") {
		t.Fatalf("clinvar esearch URL must NOT send sort= (server rejects it), got %q", u)
	}
	if !strings.Contains(u, "db=clinvar") || !strings.Contains(u, "retmode=json") {
		t.Fatalf("esearch URL must force db=clinvar + retmode=json, got %q", u)
	}
	// WebEnv/query_key must NEVER appear in the plan steps.
	if strings.Contains(string(p.Steps), "webenv") || strings.Contains(string(p.Steps), "query_key") || strings.Contains(string(p.Steps), "WebEnv") {
		t.Fatalf("plan steps must not carry transient WebEnv/query_key tokens: %s", p.Steps)
	}
}

func TestPlan_GetCoercesVCVToVariationID(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// A mix of bare VariationID and zero-padded VCV accession (case-insensitive).
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "clinvar", Operation: "get",
		IDs: []string{"18180", "VCV000000014", "vcv004851990"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	want := []string{"18180", "14", "4851990"}
	if len(st.IDs) != len(want) {
		t.Fatalf("get plan must carry the coerced id list, got %+v", st.IDs)
	}
	for i := range want {
		if st.IDs[i] != want[i] {
			t.Fatalf("coerced id[%d] = %q, want %q", i, st.IDs[i], want[i])
		}
	}
	if st.Term != "" {
		t.Fatalf("get plan must not carry a search term, got %q", st.Term)
	}
}

func TestPlan_GetRejectsGarbageID(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: "clinvar", Operation: "get", IDs: []string{"not-an-id"}})
	if err == nil {
		t.Fatal("a non-VCV, non-integer id must be a hard plan error")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("malformed VariationID must wrap ErrUnsatisfiableQuery (=> 422 UNSATISFIABLE_QUERY), got %v", err)
	}
}

// --- VariationID / VCV coercion --------------------------------------------

func TestCoerceVariationID(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "4851990", want: "4851990"},
		{in: "VCV004851990", want: "4851990"},
		{in: "vcv004851990", want: "4851990"},
		{in: "VCV000000014", want: "14"},
		{in: "  18180  ", want: "18180"},
		{in: "", wantErr: true},
		{in: "VCV", wantErr: true},
		{in: "abc", wantErr: true},
		{in: "VCV00abc", wantErr: true},
	}
	for _, tc := range cases {
		got, err := coerceVariationID(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("coerceVariationID(%q) = %q, want error", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("coerceVariationID(%q): unexpected error %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("coerceVariationID(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// The determinism keystone: a descending (newest-first) idlist must be re-ordered
// ASCENDING NUMERICALLY (not lexically — "14" before "18180", not after).
func TestSortVariationIDsAsc_NumericNotLexical(t *testing.T) {
	ids := []string{"18180", "14", "4851990", "235"}
	sortVariationIDsAsc(ids)
	// Numeric (not lexical): 14 < 235 < 18180 < 4851990. A lexical sort would put
	// "18180" before "235" and "4851990" before "18180" — the bug this guards.
	want := []string{"14", "235", "18180", "4851990"}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("ascending numeric sort = %v, want %v", ids, want)
		}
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
			name:    "gene eq",
			filters: []contract.Filter{{Field: "gene", Operator: "eq", Value: "HFE"}},
			want:    "HFE[gene]",
		},
		{
			name:    "variation_type eq (multi-word value is quoted)",
			filters: []contract.Filter{{Field: "variation_type", Operator: "eq", Value: "single nucleotide variant"}},
			want:    "\"single nucleotide variant\"[type of variation]",
		},
		{
			name:    "clinical_significance in single",
			filters: []contract.Filter{{Field: "clinical_significance", Operator: "in", Value: "pathogenic"}},
			want:    "pathogenic[clinical significance]",
		},
		{
			name:    "clinical_significance in multi-word value is quoted",
			filters: []contract.Filter{{Field: "clinical_significance", Operator: "in", Value: "Uncertain significance"}},
			want:    "\"Uncertain significance\"[clinical significance]",
		},
		{
			name:    "clinical_significance in multi -> OR group",
			filters: []contract.Filter{{Field: "clinical_significance", Operator: "in", Value: "pathogenic,benign"}},
			want:    "(pathogenic[clinical significance] OR benign[clinical significance])",
		},
		{
			name:    "clinical_significance in OR group quotes multi-word members",
			filters: []contract.Filter{{Field: "clinical_significance", Operator: "in", Value: "Pathogenic,Likely pathogenic"}},
			want:    "(Pathogenic[clinical significance] OR \"Likely pathogenic\"[clinical significance])",
		},
		{
			name: "AND join in filter order",
			filters: []contract.Filter{
				{Field: "gene", Operator: "eq", Value: "BRCA1"},
				{Field: "clinical_significance", Operator: "in", Value: "pathogenic"},
			},
			want: "BRCA1[gene] AND pathogenic[clinical significance]",
		},
		{
			name:    "unknown field -> hard error",
			filters: []contract.Filter{{Field: "bogus", Operator: "eq", Value: "x"}},
			wantErr: true,
		},
		{
			name:    "wrong operator -> hard error",
			filters: []contract.Filter{{Field: "gene", Operator: "contains", Value: "x"}},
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

// --- per-record framing ----------------------------------------------------

// The verbatim per-record <VariationArchive> slice extracted from a multi-record
// efetch body is byte-identical to the slice extracted from a single-record fetch
// — so the RawRecord (and the hash) is invariant to fetch batching.
func TestFirstVariationArchive_SplitIsByteStable(t *testing.T) {
	solo14, ok := firstVariationArchive(loadFixture(t, "efetch_14.xml"))
	if !ok {
		t.Fatal("expected a VariationArchive in efetch_14.xml")
	}
	batch := loadFixture(t, "efetch_batch_14_18180.xml")
	batch14, ok := firstVariationArchive(batch)
	if !ok {
		t.Fatal("expected a VariationArchive in the batch body")
	}
	if !strings.HasPrefix(string(batch14), "<VariationArchive ") {
		t.Fatal("split slice must start at the VariationArchive open tag")
	}
	if !strings.HasSuffix(string(batch14), "</VariationArchive>") {
		t.Fatal("split slice must end at the VariationArchive close tag")
	}
	// The batch's FIRST archive (VariationID 14) must equal the solo 14 archive.
	if string(solo14) != string(batch14) {
		t.Fatal("per-record split bytes must be identical solo vs batch (hash invariance)")
	}
}

func TestHasVariationArchive_MissingBody(t *testing.T) {
	if hasVariationArchive(loadFixture(t, "efetch_missing.xml")) {
		t.Fatal("the empty <ClinVarResult-Set><set/> body must NOT report a VariationArchive")
	}
	if !hasVariationArchive(loadFixture(t, "efetch_14.xml")) {
		t.Fatal("a real efetch body must report a VariationArchive")
	}
}

func TestAccessionFromArchive(t *testing.T) {
	a14, _ := firstVariationArchive(loadFixture(t, "efetch_14.xml"))
	if got := accessionFromArchive(a14, "14"); got != "VCV000000014" {
		t.Fatalf("accession = %q, want VCV000000014", got)
	}
	// Fallback: a record with no Accession attr synthesizes VCV + 9-digit pad.
	if got := accessionFromArchive([]byte(`<VariationArchive VariationID="14">x</VariationArchive>`), "14"); got != "VCV000000014" {
		t.Fatalf("fallback accession = %q, want VCV000000014", got)
	}
}

// --- Retrieve: Complete ----------------------------------------------------

func TestRetrieve_SearchComplete_SortsAscending(t *testing.T) {
	c := newConn(t, completeDoer(t, hfeTerm))
	p := planFor(t, c, hfeSearch())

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
	if rs.SourceID != "clinvar" {
		t.Fatalf("RecordSet must stamp the source id, got %q", rs.SourceID)
	}
	if rs.SourceVersion != releaseDate {
		t.Fatalf("SourceVersion must be the ClinVar ReleaseDate %q, got %q", releaseDate, rs.SourceVersion)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 raw records, got %d", len(rs.Records))
	}
	// The esearch idlist was DESCENDING (18180,14); the client-side ascending
	// numeric sort must put 14 (VCV000000014) before 18180 (VCV000018180).
	if rs.Records[0].SourceAccession != "VCV000000014" || rs.Records[1].SourceAccession != "VCV000018180" {
		t.Fatalf("records must be in client-sorted ASCENDING VariationID order, got %q,%q",
			rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
	// Each Raw is the verbatim <VariationArchive> slice (no <ClinVarResult-Set> root).
	if !strings.HasPrefix(string(rs.Records[0].Raw), "<VariationArchive ") {
		t.Fatalf("record 0 Raw must be the verbatim VariationArchive slice, got %.40q", rs.Records[0].Raw)
	}
	if strings.Contains(string(rs.Records[0].Raw), "<ClinVarResult-Set>") {
		t.Fatal("Raw must NOT carry the ClinVarResult-Set root wrapper")
	}
}

func TestRetrieve_GetComplete_NoEsearch(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "clinvar", Operation: "get", IDs: []string{"VCV000000014"}})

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
	for _, req := range f.requestList() {
		if strings.Contains(req, "esearch.fcgi") {
			t.Fatalf("get path must not call esearch, saw %q", req)
		}
	}
}

func TestRetrieve_GetDedupeBenign(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	c := newConn(t, f)
	// VCV form + bare integer form of the SAME variation: must dedupe to one.
	p := planFor(t, c, contract.NormalizedQuery{SourceID: "clinvar", Operation: "get", IDs: []string{"VCV000000014", "14"}})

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

// --- Retrieve: multi-page walk ---------------------------------------------

func TestRetrieve_MultiPageWalk(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	// page size 1 forces a two-page walk over the count=2 result set.
	f.set("GET", esearchURL(hfeTerm, 0, 1), 200, loadFixture(t, "esearch_page1.json"), nil)
	f.set("GET", esearchURL(hfeTerm, 1, 1), 200, loadFixture(t, "esearch_page2.json"), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	f.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"), nil)

	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := planFor(t, c, hfeSearch())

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
	// Still ascending after collecting page1=18180, page2=14.
	if rs.Records[0].SourceAccession != "VCV000000014" {
		t.Fatalf("multi-page walk must still sort ascending, got first %q", rs.Records[0].SourceAccession)
	}
}

// --- Retrieve: limit as a walk ceiling -------------------------------------

// TestRetrieve_LimitBoundsWalk: a Query.Limit below the authoritative esearch Count
// is honored as a walk ceiling. The result is BestEffort (NOT a false Complete)
// truncated to Limit records, but STILL reports the authoritative total (esearch's
// Count from the FIRST page) so a caller asking only for a count gets the real number
// from a cheap limited fetch — the --limit 1 count-query fast path for a large gene.
func TestRetrieve_LimitBoundsWalk(t *testing.T) {
	c := newConn(t, completeDoer(t, hfeTerm)) // single esearch page, count=2, both efetch bodies
	q := hfeSearch()
	q.Limit = 1
	p := planFor(t, c, q)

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
	if comp.AuthoritativeCount != 2 {
		t.Fatalf("the authoritative esearch Count (2) must be reported even on a limited fetch, got %d", comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records must be truncated to the limit (1), got %d", len(rs.Records))
	}
	// The truncation is over the imposed ASCENDING numeric sort, so the single kept id
	// is the smallest VariationID (14 -> VCV000000014), not the server's newest-first 18180.
	if rs.Records[0].SourceAccession != "VCV000000014" {
		t.Fatalf("the kept record must be the first in ascending sorted order (VCV000000014), got %q", rs.Records[0].SourceAccession)
	}
	if !strings.Contains(comp.Reason, "limit") {
		t.Fatalf("reason should explain the limit stop, got %q", comp.Reason)
	}
}

// TestRetrieve_LimitAtOrAboveTotalStillCompletes is the over-rejection guard: a Limit
// that does not constrain the result (>= the authoritative Count) must NOT downgrade a
// legitimately complete walk to BestEffort.
func TestRetrieve_LimitAtOrAboveTotalStillCompletes(t *testing.T) {
	c := newConn(t, completeDoer(t, hfeTerm)) // count=2
	q := hfeSearch()
	q.Limit = 5 // > total of 2
	p := planFor(t, c, q)

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("a non-constraining limit must still Complete(2,2), got %s %d/%d", comp.State, comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected all 2 records, got %d", len(rs.Records))
	}
}

// TestRetrieve_LimitStopsPaginationEarly proves the walk ceiling bounds the esearch
// idlist walk ITSELF: with a multi-page upstream (page size 1, count=2) and Limit=1,
// the connector stops after the FIRST esearch page and never requests esearch page 2
// nor the second efetch. This is the load-bearing behavior — without the ceiling a
// --limit 1 count query over a large gene pages + efetches the whole idlist and times
// out. The authoritative Count (2) from page 1 is still reported.
func TestRetrieve_LimitStopsPaginationEarly(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	// page1 lists 18180 (server newest-first order), count=2, retmax=1 (a full page).
	f.set("GET", esearchURL(hfeTerm, 0, 1), 200, loadFixture(t, "esearch_page1.json"), nil)
	// page2 IS registered but must NEVER be requested once the limit is reached on page 1.
	f.set("GET", esearchURL(hfeTerm, 1, 1), 200, loadFixture(t, "esearch_page2.json"), nil)
	// After collecting id 18180 (the only page-1 id) the walk ceiling fires (limit 1 <
	// authority 2); the single fetched id is 18180.
	f.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"), nil)
	// efetch_14 IS registered but must NEVER be requested (14 was never enumerated).
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)

	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	q := hfeSearch()
	q.Limit = 1
	p := planFor(t, c, q)

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState || comp.AuthoritativeCount != 2 || len(rs.Records) != 1 {
		t.Fatalf("want BestEffort with authoritative 2 and 1 record, got %s auth=%d n=%d", comp.State, comp.AuthoritativeCount, len(rs.Records))
	}
	// Prove esearch page 2 and the second efetch were NEVER requested: the walk ceiling
	// stopped pagination after page 1. Expected calls: release(start), esearch page1,
	// efetch 18180, release(end) = 4.
	for _, req := range f.requestList() {
		if strings.Contains(req, "retstart=1") {
			t.Fatalf("walk ceiling must NOT request esearch page 2 (retstart=1), saw %q", req)
		}
		if strings.Contains(req, efetchURL("14")) {
			t.Fatalf("walk ceiling must NOT efetch the un-enumerated id 14, saw %q", req)
		}
	}
	if f.callCount() != 4 {
		t.Fatalf("walk ceiling must stop after page 1 (want 4 calls: release+esearch+1 efetch+release), got %d", f.callCount())
	}
}

// TestRetrieve_LimitEqualUnderReportedTotalStillDowngrades: the esearch idlist returns
// MORE distinct ids (2) than its Count claims (1). A Limit equal to that under-reported
// Count must NOT let truncation drop the extra id and fake fetched == authority — the
// over-observation must still downgrade to BestEffort. Truncation only applies when
// limit < authority, so this stays a full, honest fetch that exposes the inconsistency.
func TestRetrieve_LimitEqualUnderReportedTotalStillDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	// 2 distinct ids on the page, but Count claims only 1 (an under-reported total).
	f.set("GET", esearchURL(hfeTerm, 0, 500), 200, []byte(`{"esearchresult":{"count":"1","idlist":["18180","14"]}}`), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	f.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"), nil)
	c := newConn(t, f)
	q := hfeSearch()
	q.Limit = 1 // == the under-reported count; truncation must NOT engage
	p := planFor(t, c, q)

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a limit equal to an under-reported total must not let truncation fake a Complete; want BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("every observed id must be kept (no truncation at limit==authority), got %d records", len(rs.Records))
	}
}

// --- Retrieve: downgrades --------------------------------------------------

func TestRetrieve_MissingID_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	f.set("GET", esearchURL(hfeTerm, 0, 500), 200, loadFixture(t, "esearch_2ids.json"), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	// 18180 comes back 200 with an EMPTY <ClinVarResult-Set><set/> (no archive).
	f.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_missing.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, hfeSearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing record (empty result set) must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.ReconciledCount != 1 || len(rs.Records) != 1 {
		t.Fatalf("expected 1 fetched / 1 record, got reconciled=%d records=%d", comp.ReconciledCount, len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "missing") {
		t.Fatalf("reason should explain the missing record, got %q", comp.Reason)
	}
}

func TestRetrieve_CountMutation_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	// page1 reports count=2; page2 reports count=3 (a mid-walk mutation); the third
	// page is empty so the walk terminates and downgrades to BestEffort.
	f.set("GET", esearchURL(hfeTerm, 0, 1), 200, loadFixture(t, "esearch_page1.json"), nil)
	f.set("GET", esearchURL(hfeTerm, 1, 1), 200, mutateCountTo3(t, "esearch_page2.json"), nil)
	f.set("GET", esearchURL(hfeTerm, 2, 1), 200, []byte(`{"esearchresult":{"count":"3","idlist":[]}}`), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	f.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"), nil)

	c, err := New(specWithPageSize(1), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := planFor(t, c, hfeSearch())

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

func TestRetrieve_ReleaseDrift_BestEffort(t *testing.T) {
	f := newFakeDoer()
	// release header returns one ReleaseDate at walk start, a DIFFERENT one at end.
	f.setSequence("GET", releaseURL(), []fakeResp{
		{status: 206, body: loadFixture(t, "release_header.xml.gz")},
		{status: 206, body: loadFixture(t, "release_header_drift.xml.gz")},
	})
	f.set("GET", esearchURL(hfeTerm, 0, 500), 200, loadFixture(t, "esearch_2ids.json"), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	f.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, hfeSearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a mid-walk ReleaseDate drift must downgrade to BestEffort, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "ReleaseDate") {
		t.Fatalf("reason should explain the release drift, got %q", comp.Reason)
	}
	// The stamped SourceVersion is the START ReleaseDate.
	if rs.SourceVersion != releaseDate {
		t.Fatalf("SourceVersion must be the START ReleaseDate %q, got %q", releaseDate, rs.SourceVersion)
	}
}

func TestRetrieve_UnknownRelease_NeverFalseComplete(t *testing.T) {
	f := newFakeDoer()
	// A release header with no ReleaseDate -> UNKNOWN source version.
	f.set("GET", releaseURL(), 206, gzipBytes(t, []byte(`<ClinVarVariationRelease>no date here</ClinVarVariationRelease>`)), nil)
	f.set("GET", esearchURL(hfeTerm, 0, 500), 200, loadFixture(t, "esearch_2ids.json"), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	f.set("GET", efetchURL("18180"), 200, loadFixture(t, "efetch_18180.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, hfeSearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unknown ReleaseDate must downgrade to BestEffort, got %s", comp.State)
	}
	if rs.SourceVersion != "" {
		t.Fatalf("expected empty SourceVersion when ReleaseDate unknown, got %q", rs.SourceVersion)
	}
	if !strings.Contains(comp.Reason, "version unknown") {
		t.Fatalf("reason should explain the unknown version, got %q", comp.Reason)
	}
}

func TestRetrieve_UnknownTotal_NeverFalseComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	// A count that is not a parseable integer -> UNKNOWN total, never Complete(0,0).
	f.set("GET", esearchURL(hfeTerm, 0, 500), 200, []byte(`{"esearchresult":{"count":"garbled","idlist":[]}}`), nil)
	c := newConn(t, f)
	p := planFor(t, c, hfeSearch())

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

func TestRetrieve_SearchDuplicate_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", releaseURL(), 206, loadFixture(t, "release_header.xml.gz"), nil)
	// count=2 but the idlist re-lists 14 (only one distinct id present).
	f.set("GET", esearchURL(hfeTerm, 0, 500), 200, []byte(`{"esearchresult":{"count":"2","idlist":["14","14"]}}`), nil)
	f.set("GET", efetchURL("14"), 200, loadFixture(t, "efetch_14.xml"), nil)
	c := newConn(t, f)
	p := planFor(t, c, hfeSearch())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a re-listed VariationID must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("the duplicate id must be fetched once, got %d records", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "re-listed") {
		t.Fatalf("reason should explain the re-list, got %q", comp.Reason)
	}
}

// --- Retrieve: Governor / throttle -----------------------------------------

func TestRetrieve_Throttle429_HonoredByGovernor(t *testing.T) {
	f := completeDoer(t, hfeTerm)
	// The first efetch returns one 429 (with Retry-After:1) before the real body.
	f.throttleThen("GET", efetchURL("14"), "1")
	c := newConn(t, f)
	p := planFor(t, c, hfeSearch())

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
	c := newConn(t, completeDoer(t, hfeTerm))
	p := planFor(t, c, hfeSearch())
	// Fail the very first acquire (the walk-start release-header read).
	rg := &recordingGovernor{failAfter: 1}
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a Governor acquire error must propagate from Retrieve")
	}
}

// --- Normalize -------------------------------------------------------------

func TestNormalize_ProjectsStablePaths(t *testing.T) {
	c := newConn(t, newFakeDoer())
	a14, _ := firstVariationArchive(loadFixture(t, "efetch_14.xml"))
	rs := contract.RecordSet{
		SourceID:      "clinvar",
		SourceVersion: releaseDate,
		Records: []contract.RawRecord{
			{SourceAccession: "VCV000000014", Raw: a14},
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
	if rec.LogicalID != "clinvar:VCV000000014" {
		t.Fatalf("LogicalID = %q, want clinvar:VCV000000014", rec.LogicalID)
	}
	if rec.SourceAccession != "VCV000000014" {
		t.Fatalf("SourceAccession = %q", rec.SourceAccession)
	}
	if got := rec.Fields["variation_id"]; got != "14" {
		t.Fatalf("variation_id = %v", got)
	}
	if got := rec.Fields["variation_type"]; got != "single nucleotide variant" {
		t.Fatalf("variation_type = %v", got)
	}
	if got, ok := rec.Fields["version"].(json.Number); !ok || got.String() != "8" {
		t.Fatalf("version = %v (%T), want json.Number 8", rec.Fields["version"], rec.Fields["version"])
	}
	if got := rec.Fields["canonical_spdi"]; got != "NC_000006.12:26093007:G:A" {
		t.Fatalf("canonical_spdi = %v", got)
	}
	// gene_symbols is a set-valued slice, sorted by a Raw-derived key.
	gs, ok := rec.Fields["gene_symbols"].([]any)
	if !ok || len(gs) != 1 || gs[0].(string) != "HFE" {
		t.Fatalf("gene_symbols = %v", rec.Fields["gene_symbols"])
	}
	// germline_classification carries description + review_status.
	gc, ok := rec.Fields["germline_classification"].(map[string]any)
	if !ok {
		t.Fatalf("germline_classification = %v", rec.Fields["germline_classification"])
	}
	if gc["description"] != "Benign" {
		t.Fatalf("germline description = %v", gc["description"])
	}
	// molecular_consequences deduped + sorted (intron variant appears many times).
	mc, ok := rec.Fields["molecular_consequences"].([]any)
	if !ok || len(mc) != 1 || mc[0].(string) != "intron variant" {
		t.Fatalf("molecular_consequences = %v", rec.Fields["molecular_consequences"])
	}
	// sequence_locations sorted by assembly (GRCh37 before GRCh38).
	locs, ok := rec.Fields["sequence_locations"].([]any)
	if !ok || len(locs) != 2 {
		t.Fatalf("sequence_locations = %v", rec.Fields["sequence_locations"])
	}
	l0 := locs[0].(map[string]any)
	if l0["assembly"] != "GRCh37" {
		t.Fatalf("sequence_locations must be sorted by assembly, first = %v", l0["assembly"])
	}
	if _, ok := l0["start"].(json.Number); !ok {
		t.Fatalf("sequence_location start must be json.Number, got %T", l0["start"])
	}
	// rcv + scv accessions sorted.
	rcv := rec.Fields["rcv_accessions"].([]any)
	if len(rcv) != 2 || rcv[0].(string) > rcv[1].(string) {
		t.Fatalf("rcv_accessions must be sorted, got %v", rcv)
	}
	scv := rec.Fields["scv_accessions"].([]any)
	if len(scv) != 2 || scv[0].(string) > scv[1].(string) {
		t.Fatalf("scv_accessions must be sorted, got %v", scv)
	}
	// SourceNative carries the verbatim Raw.
	if string(rec.SourceNative) != string(a14) {
		t.Fatal("SourceNative must be the verbatim Raw")
	}
	if nr.SchemaVersion != schemaVersion {
		t.Fatalf("schema version = %q, want %q", nr.SchemaVersion, schemaVersion)
	}
}

// Normalize must NOT project the churny per-record clock attrs (DateLastUpdated,
// DateCreated, MostRecentSubmission, NumberOfSubmissions, NumberOfSubmitters) into
// any field, so the hash is invariant to that churn.
func TestNormalize_ProjectsAwayVolatileAttrs(t *testing.T) {
	c := newConn(t, newFakeDoer())
	a14, _ := firstVariationArchive(loadFixture(t, "efetch_14.xml"))
	rs := contract.RecordSet{SourceID: "clinvar",
		Records: []contract.RawRecord{{SourceAccession: "VCV000000014", Raw: a14}}}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	b, err := json.Marshal(nr.Records[0].Fields)
	if err != nil {
		t.Fatalf("marshal fields: %v", err)
	}
	for _, banned := range []string{"DateLastUpdated", "DateCreated", "MostRecentSubmission", "NumberOfSubmissions", "NumberOfSubmitters"} {
		if strings.Contains(string(b), banned) {
			t.Fatalf("normalized fields must NOT carry volatile attr %q: %s", banned, b)
		}
	}
}

// The logical hash depends ONLY on the content-addressed RecordSet: two
// byte-identical efetch captures of the same VariationID normalize+hash
// identically; a different SourceVersion is off the per-record hash path.
func TestNormalize_HashStable_AcrossByteIdenticalRaw(t *testing.T) {
	c := newConn(t, newFakeDoer())
	mk := func(fixture, sourceVersion string) string {
		archive, _ := firstVariationArchive(loadFixture(t, fixture))
		rs := contract.RecordSet{SourceID: "clinvar", SourceVersion: sourceVersion,
			Records: []contract.RawRecord{{SourceAccession: "VCV000018180", Raw: archive}}}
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
	a := mk("efetch_18180.xml", releaseDate)
	// Same body captured on a second pull; a different SourceVersion must NOT move
	// the per-record logical hash (it is set-level provenance, not per-record).
	b := mk("efetch_18180_again.xml", "2099-12-31")
	if a != b {
		t.Fatalf("hash must depend only on the content-addressed RecordSet (Raw+accession): %q vs %q", a, b)
	}
}

func TestNormalize_RefusesMalformedCoordinate(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// A SequenceLocation with a non-integer start must be refused LOUDLY.
	raw := []byte(`<VariationArchive VariationID="1" Accession="VCV000000001"><ClassifiedRecord><SimpleAllele><Location><SequenceLocation Assembly="GRCh38" Chr="1" start="NOT_A_NUMBER" stop="100"/></Location></SimpleAllele></ClassifiedRecord></VariationArchive>`)
	rs := contract.RecordSet{SourceID: "clinvar", Records: []contract.RawRecord{{SourceAccession: "VCV000000001", Raw: raw}}}
	if _, err := c.Normalize(rs); err == nil {
		t.Fatal("a malformed coordinate must be refused, not silently dropped")
	}
}

func TestNormalize_FallsBackToSourceAccession(t *testing.T) {
	// A record whose Accession attr is empty must derive LogicalID from the
	// SourceAccession (itself a VCV string).
	raw := []byte(`<VariationArchive VariationID="14"><ClassifiedRecord></ClassifiedRecord></VariationArchive>`)
	c := newConn(t, newFakeDoer())
	rs := contract.RecordSet{SourceID: "clinvar", Records: []contract.RawRecord{{SourceAccession: "VCV000000014", Raw: raw}}}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if nr.Records[0].LogicalID != "clinvar:VCV000000014" {
		t.Fatalf("LogicalID must fall back to the source accession, got %q", nr.Records[0].LogicalID)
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
	s := clinvarSpec()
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
