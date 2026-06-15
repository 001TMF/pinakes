package ncbivirus

// Tests for the LOCAL-filter path: predicates the NCBI Datasets API cannot evaluate
// server-side (sequence_length, collection_date range, max_ambiguous_chars,
// exclude_lab_passaged), which Retrieve applies to the COMPLETE reconciled candidate
// set and reports as a FilteredState result with an exact match count. Fixtures are
// synthesized inline so each case is self-contained and readable.

import (
	"bytes"
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"pinakes.sh/pinakes/connectors"
	"pinakes.sh/pinakes/engine/contract"
)

// --- inline fixture builders -----------------------------------------------

// reportLine builds one per-accession dataset_report ndjson object. collDate "" omits
// the collection_date so the record is undated.
func reportLine(acc string, length int, name, collDate string) []byte {
	iso := map[string]any{"name": name}
	if collDate != "" {
		iso["collection_date"] = collDate
	}
	b, err := json.Marshal(map[string]any{
		"accession": acc,
		"length":    length,
		"isolate":   iso,
	})
	if err != nil {
		panic(err)
	}
	return b
}

// listPageNDJSON builds a list-page body: one {"accession":...} line per accession.
func listPageNDJSON(accs ...string) []byte {
	var b bytes.Buffer
	for _, a := range accs {
		b.WriteString(`{"accession":"`)
		b.WriteString(a)
		b.WriteString(`"}` + "\n")
	}
	return b.Bytes()
}

// efetchURL is the exact URL the connector forms for one accession's FASTA.
func efetchURL(acc string) string {
	v := url.Values{}
	v.Set("db", "nuccore")
	v.Set("id", acc)
	v.Set("rettype", "fasta")
	v.Set("retmode", "text")
	return "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?" + v.Encode()
}

// fastaBody builds a FASTA payload with `ambig` ambiguous (N) bases padded with A's.
func fastaBody(acc string, ambig int) []byte {
	seq := strings.Repeat("N", ambig) + strings.Repeat("A", 100)
	return []byte(">" + acc + " synthetic\n" + seq + "\n")
}

func specWithEfetch() connectors.Spec {
	s := ncbiVirusSpec()
	s.Endpoints["efetch"] = "https://eutils.ncbi.nlm.nih.gov"
	return s
}

func newConnEfetch(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(specWithEfetch(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func accsOf(rs contract.RecordSet) []string {
	out := make([]string, 0, len(rs.Records))
	for _, r := range rs.Records {
		out = append(out, r.SourceAccession)
	}
	return out
}

// --- Plan: server vs local separation --------------------------------------

func TestPlan_LocalFiltersSeparatedFromServerParams(t *testing.T) {
	c := newConnEfetch(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "3052462"},
			{Field: "host", Operator: "eq", Value: "human"},
			{Field: "sequence_length", Operator: "gte", Value: "15200"},
			{Field: "collection_date", Operator: "gte", Value: "2014-01-01"},
			{Field: "collection_date", Operator: "lte", Value: "2014-06-20"},
			{Field: "max_ambiguous_chars", Operator: "lte", Value: "1900"},
			{Field: "exclude_lab_passaged", Operator: "eq", Value: "true"},
		},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	// The taxon path + the server-side host filter belong in the URL; the four local
	// predicates must NOT leak into the upstream query string.
	if !strings.Contains(st.ListURL, "/taxon/3052462/") {
		t.Fatalf("taxon must scope the list URL, got %q", st.ListURL)
	}
	if !strings.Contains(st.ListURL, "filter.host=human") {
		t.Fatalf("host is server-side and must be in the list URL, got %q", st.ListURL)
	}
	for _, leaked := range []string{"sequence_length", "collection_date", "max_ambiguous", "exclude_lab"} {
		if strings.Contains(st.ListURL, leaked) {
			t.Fatalf("local predicate %q leaked into the upstream URL %q", leaked, st.ListURL)
		}
	}
	if len(st.LocalFilters) != 5 { // 2 length-range? no: 1 length + 2 date + 1 ambig + 1 lab = 5
		t.Fatalf("expected 5 local predicates carried in the plan, got %d: %+v", len(st.LocalFilters), st.LocalFilters)
	}
}

func TestPlan_MaxAmbiguousRequiresEfetchEndpoint(t *testing.T) {
	// A connector WITHOUT the efetch endpoint must reject max_ambiguous_chars as a
	// caller-fixable (unsatisfiable) query, not fail at retrieve time.
	c := newConn(t, newFakeDoer()) // ncbiVirusSpec has no efetch endpoint
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "3052462"},
			{Field: "max_ambiguous_chars", Operator: "lte", Value: "1900"},
		},
	})
	if err == nil {
		t.Fatal("max_ambiguous_chars without an efetch endpoint must be rejected")
	}
}

func TestPlan_RangeOperatorsOnOneFieldAccepted(t *testing.T) {
	// A two-sided range uses the same field under two operators; both must be accepted.
	c := newConnEfetch(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "3052462"},
			{Field: "sequence_length", Operator: "gte", Value: "15200"},
			{Field: "sequence_length", Operator: "lte", Value: "20000"},
		},
	})
	if err != nil {
		t.Fatalf("two-sided sequence_length range must be accepted: %v", err)
	}
}

func TestPlan_DuplicateFieldOperatorRejected(t *testing.T) {
	// Two bounds under the SAME (field, operator) would silently overwrite (last
	// wins) and could relax a constraint, corrupting the exact match count.
	c := newConnEfetch(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "3052462"},
			{Field: "sequence_length", Operator: "gte", Value: "15200"},
			{Field: "sequence_length", Operator: "gte", Value: "10000"}, // duplicate (field,op)
		},
	})
	if err == nil {
		t.Fatal("a repeated (field, operator) must be rejected, not silently overwritten")
	}
}

func TestPlan_BadCollectionDateRejected(t *testing.T) {
	c := newConnEfetch(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "3052462"},
			{Field: "collection_date", Operator: "gte", Value: "not-a-date"},
		},
	})
	if err == nil {
		t.Fatal("an unparseable collection_date must be rejected at plan time")
	}
}

// --- Retrieve: FilteredState with an exact match count ----------------------

// localQuery is a search over taxon 3052462 with the given local filters.
func localQuery(local ...contract.Filter) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "ncbi-virus",
		Operation: "search",
		Filters: append([]contract.Filter{
			{Field: "organism_taxon_id", Operator: "eq", Value: "3052462"},
		}, local...),
	}
}

func TestRetrieve_LocalFilter_FilteredStateExactCount(t *testing.T) {
	f := newFakeDoer()
	// 6 candidates; only A1 and A5 satisfy length>=15200 AND date in [2014-01-01,2014-06-20].
	f.set("GET", listURLForTaxon(t, "3052462", 1000), 200,
		listPageNDJSON("A1", "A2", "A3", "A4", "A5", "A6"), hdr("6", "", "18.30.1"))
	f.set("GET", reportURL("A1"), 200, reportLine("A1", 18000, "x", "2014-03-15"), hdr("", "", "18.30.1")) // match
	f.set("GET", reportURL("A2"), 200, reportLine("A2", 15000, "x", "2014-03-15"), hdr("", "", "18.30.1")) // too short
	f.set("GET", reportURL("A3"), 200, reportLine("A3", 16000, "x", "2013-12-01"), hdr("", "", "18.30.1")) // before window
	f.set("GET", reportURL("A4"), 200, reportLine("A4", 16000, "x", "2014-07-01"), hdr("", "", "18.30.1")) // after window
	f.set("GET", reportURL("A5"), 200, reportLine("A5", 16000, "x", "2014-02"), hdr("", "", "18.30.1"))    // partial date, in window
	f.set("GET", reportURL("A6"), 200, reportLine("A6", 16000, "x", ""), hdr("", "", "18.30.1"))           // undated -> excluded

	c := newConnEfetch(t, f)
	q := localQuery(
		contract.Filter{Field: "sequence_length", Operator: "gte", Value: "15200"},
		contract.Filter{Field: "collection_date", Operator: "gte", Value: "2014-01-01"},
		contract.Filter{Field: "collection_date", Operator: "lte", Value: "2014-06-20"},
	)
	p := retrievePlan(t, c, q)
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.FilteredState {
		t.Fatalf("want FilteredState, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.AuthoritativeCount != 2 {
		t.Fatalf("exact match count must be 2 (A1,A5), got %d — reason: %s", comp.AuthoritativeCount, comp.Reason)
	}
	if comp.ReconciledCount != 2 {
		t.Fatalf("returned count must be 2, got %d", comp.ReconciledCount)
	}
	if got := accsOf(rs); len(got) != 2 || got[0] != "A1" || got[1] != "A5" {
		t.Fatalf("matched records must be [A1 A5] (accession-sorted), got %v", got)
	}
	if !comp.IsExact() {
		t.Fatal("a FilteredState result must report IsExact()=true")
	}
	if comp.IsComplete() {
		t.Fatal("a FilteredState result must NOT report IsComplete()=true")
	}
}

// TestRetrieve_LocalFilter_FullScanIgnoresLimit is the load-bearing benchmark case: a
// `--limit 1` query still scans the WHOLE candidate set so the exact match count is
// reported (via AuthoritativeCount), with only the returned records truncated.
func TestRetrieve_LocalFilter_FullScanIgnoresLimit(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "3052462", 1000), 200,
		listPageNDJSON("A1", "A2", "A3"), hdr("3", "", "18.30.1"))
	f.set("GET", reportURL("A1"), 200, reportLine("A1", 18000, "x", "2014-03-15"), hdr("", "", "18.30.1")) // match
	f.set("GET", reportURL("A2"), 200, reportLine("A2", 18000, "x", "2014-03-16"), hdr("", "", "18.30.1")) // match
	f.set("GET", reportURL("A3"), 200, reportLine("A3", 10000, "x", "2014-03-17"), hdr("", "", "18.30.1")) // too short

	c := newConnEfetch(t, f)
	q := localQuery(contract.Filter{Field: "sequence_length", Operator: "gte", Value: "15200"})
	q.Limit = 1
	p := retrievePlan(t, c, q)
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.FilteredState {
		t.Fatalf("want FilteredState even under a limit, got %s", comp.State)
	}
	if comp.AuthoritativeCount != 2 {
		t.Fatalf("the FULL match count (2) must survive the limit, got %d", comp.AuthoritativeCount)
	}
	if comp.ReconciledCount != 1 || len(rs.Records) != 1 {
		t.Fatalf("the output (not the count) must be limited to 1, got reconciled=%d records=%d", comp.ReconciledCount, len(rs.Records))
	}
	if accsOf(rs)[0] != "A1" {
		t.Fatalf("the single returned record must be the first sorted match (A1), got %v", accsOf(rs))
	}
}

// TestRetrieve_LocalFilter_MaxAmbiguousFetchesOnlySurvivors proves the sequence is
// fetched ONLY for records that pass the cheap report-only predicates, and the
// ambiguous-base ceiling drops the noisy one.
func TestRetrieve_LocalFilter_MaxAmbiguousFetchesOnlySurvivors(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "3052462", 1000), 200,
		listPageNDJSON("B1", "B2", "B3"), hdr("3", "", "18.30.1"))
	f.set("GET", reportURL("B1"), 200, reportLine("B1", 18000, "x", "2014-03-15"), hdr("", "", "18.30.1")) // passes report-only
	f.set("GET", reportURL("B2"), 200, reportLine("B2", 18000, "x", "2014-03-15"), hdr("", "", "18.30.1")) // passes report-only
	f.set("GET", reportURL("B3"), 200, reportLine("B3", 10000, "x", "2014-03-15"), hdr("", "", "18.30.1")) // too short -> no efetch
	// B1 has 2 N's (<=5, kept), B2 has 10 N's (>5, dropped). B3's efetch is deliberately
	// NOT registered: if the connector fetched it, the unrouted 404 would fail the test.
	f.set("GET", efetchURL("B1"), 200, fastaBody("B1", 2), nil)
	f.set("GET", efetchURL("B2"), 200, fastaBody("B2", 10), nil)

	c := newConnEfetch(t, f)
	q := localQuery(
		contract.Filter{Field: "sequence_length", Operator: "gte", Value: "15200"},
		contract.Filter{Field: "max_ambiguous_chars", Operator: "lte", Value: "5"},
	)
	p := retrievePlan(t, c, q)
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.FilteredState || comp.AuthoritativeCount != 1 {
		t.Fatalf("want Filtered with 1 match (B1), got %s count=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if got := accsOf(rs); len(got) != 1 || got[0] != "B1" {
		t.Fatalf("only B1 should survive the ambiguous-base ceiling, got %v", got)
	}
	// Exactly two efetch calls (B1, B2). B3 was dropped by the cheap predicate first.
	var efetchCalls int
	for _, r := range f.requests {
		if strings.Contains(r, "efetch.fcgi") {
			efetchCalls++
		}
	}
	if efetchCalls != 2 {
		t.Fatalf("sequence must be fetched only for report-survivors (B1,B2) => 2 calls, got %d", efetchCalls)
	}
}

func TestRetrieve_LocalFilter_ExcludeLabPassaged(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "3052462", 1000), 200,
		listPageNDJSON("C1", "C2"), hdr("2", "", "18.30.1"))
	f.set("GET", reportURL("C1"), 200, reportLine("C1", 18000, "Ebola/field/2014", "2014-03-15"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("C2"), 200, reportLine("C2", 18000, "Ebola/Vero-passage/2014", "2014-03-15"), hdr("", "", "18.30.1"))

	c := newConnEfetch(t, f)
	q := localQuery(contract.Filter{Field: "exclude_lab_passaged", Operator: "eq", Value: "true"})
	p := retrievePlan(t, c, q)
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.AuthoritativeCount != 1 || accsOf(rs)[0] != "C1" {
		t.Fatalf("the lab-passaged isolate (C2) must be excluded; want [C1], got %v (count=%d)", accsOf(rs), comp.AuthoritativeCount)
	}
}

// TestRetrieve_LocalFilter_UnreconciledCandidateDowngrades: if the candidate scan
// itself does not reconcile (a report 404s), the filtered result cannot claim to be
// exhaustive, so it downgrades to BestEffort rather than Filtered.
func TestRetrieve_LocalFilter_UnreconciledCandidateDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "3052462", 1000), 200,
		listPageNDJSON("A1", "A2", "A3"), hdr("3", "", "18.30.1")) // claims 3
	f.set("GET", reportURL("A1"), 200, reportLine("A1", 18000, "x", "2014-03-15"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("A2"), 200, reportLine("A2", 18000, "x", "2014-03-15"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("A3"), 404, nil, hdr("", "", "18.30.1")) // missing -> candidate scan != authoritative

	c := newConnEfetch(t, f)
	q := localQuery(contract.Filter{Field: "sequence_length", Operator: "gte", Value: "15200"})
	p := retrievePlan(t, c, q)
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an unreconciled candidate scan must downgrade a filtered result to BestEffort, got %s", comp.State)
	}
}

// TestRetrieve_NoLocalFilters_UnchangedComplete confirms the legacy path is untouched
// when no local predicates are present (a plain reconciled Complete).
func TestRetrieve_NoLocalFilters_UnchangedComplete(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURLForTaxon(t, "3052462", 1000), 200,
		listPageNDJSON("A1", "A2"), hdr("2", "", "18.30.1"))
	f.set("GET", reportURL("A1"), 200, reportLine("A1", 18000, "x", "2014-03-15"), hdr("", "", "18.30.1"))
	f.set("GET", reportURL("A2"), 200, reportLine("A2", 15000, "x", "2014-03-15"), hdr("", "", "18.30.1"))

	c := newConnEfetch(t, f)
	p := retrievePlan(t, c, localQuery()) // taxon only, no local filters
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 2 || len(rs.Records) != 2 {
		t.Fatalf("no-local-filter path must stay a plain Complete(2), got %s reconciled=%d records=%d", comp.State, comp.ReconciledCount, len(rs.Records))
	}
}

// --- predicate unit tests --------------------------------------------------

func TestNormalizeDate(t *testing.T) {
	cases := []struct {
		in     string
		lo, hi int
		ok     bool
	}{
		{"2014-06-20", 20140620, 20140620, true},
		{"2014-02", 20140201, 20140228, true}, // non-leap Feb widens to the 28th
		{"2016-02", 20160201, 20160229, true}, // leap Feb widens to the 29th
		{"2014", 20140101, 20141231, true},
		{"2014-03-15T12:00:00Z", 20140315, 20140315, true},
		{"2016-02-29", 20160229, 20160229, true}, // valid leap day
		{"", 0, 0, false},
		{"not-a-date", 0, 0, false},
		{"2014-13", 0, 0, false},
		{"2014-00", 0, 0, false},
		{"2014-06-32", 0, 0, false},
		{"2014-02-31", 0, 0, false}, // impossible day rejected
		{"2014-04-31", 0, 0, false}, // April has 30 days
		{"2014-02-29", 0, 0, false}, // 2014 is not a leap year
		{"2014-06-", 0, 0, false},
	}
	for _, tc := range cases {
		lo, hi, ok := normalizeDate(tc.in)
		if ok != tc.ok || (ok && (lo != tc.lo || hi != tc.hi)) {
			t.Errorf("normalizeDate(%q) = (%d,%d,%v), want (%d,%d,%v)", tc.in, lo, hi, ok, tc.lo, tc.hi, tc.ok)
		}
	}
}

func TestDateMatches(t *testing.T) {
	gte := 20140101
	lte := 20140620
	cases := []struct {
		date string
		want bool
	}{
		{"2014-03-15", true},
		{"2014-01-01", true},  // inclusive lower
		{"2014-06-20", true},  // inclusive upper
		{"2013-12-31", false}, // before
		{"2014-06-21", false}, // after
		{"2014-02", true},     // partial overlaps
		{"2014", true},        // whole-year interval overlaps the window
		{"2015", false},       // whole-year after the window
		{"", false},           // undated excluded when a bound is present
	}
	for _, tc := range cases {
		if got := dateMatches(tc.date, &gte, &lte); got != tc.want {
			t.Errorf("dateMatches(%q) = %v, want %v", tc.date, got, tc.want)
		}
	}
	// No bounds => always matches, even undated.
	if !dateMatches("", nil, nil) {
		t.Error("dateMatches with no bounds must accept any value")
	}
}

func TestLengthMatches(t *testing.T) {
	min := int64(15200)
	if lengthMatches("", &min, nil) {
		t.Error("a missing length cannot satisfy a length bound")
	}
	if !lengthMatches("15200", &min, nil) {
		t.Error("length == min must satisfy gte")
	}
	if lengthMatches("15199", &min, nil) {
		t.Error("length < min must fail gte")
	}
	max := int64(20000)
	if !lengthMatches("18000", &min, &max) {
		t.Error("length within [min,max] must match")
	}
	if lengthMatches("21000", &min, &max) {
		t.Error("length > max must fail lte")
	}
	if !lengthMatches("", nil, nil) {
		t.Error("no bound => unconstrained, even for a missing length")
	}
}

func TestCountAmbiguous(t *testing.T) {
	if n := countAmbiguous("ACGTACGT"); n != 0 {
		t.Errorf("clean sequence => 0 ambiguous, got %d", n)
	}
	if n := countAmbiguous("ACGTNNRYacgtn"); n != 5 { // N,N,R,Y + lowercase n
		t.Errorf("expected 5 ambiguous (NNRY + n), got %d", n)
	}
}

func TestIsLabPassaged(t *testing.T) {
	for _, name := range []string{"Ebola/Vero/2014", "isolate passaged x", "tissue culture clone", "Cultured-2014"} {
		if !isLabPassaged(name) {
			t.Errorf("%q should be detected as lab-passaged", name)
		}
	}
	for _, name := range []string{"Ebola/H.sapiens/SLE/2014", "Makona-G3686"} {
		if isLabPassaged(name) {
			t.Errorf("%q should NOT be flagged as lab-passaged", name)
		}
	}
}
