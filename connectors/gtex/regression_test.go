package gtex

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// forgeAccessionDataset derives a 1-record body from a fixture with its datasetId
// rewritten (so it is a DISTINCT composite id keyed on a DIFFERENT GTEx release but the
// SAME requested gencodeId/tissue), used by the dataset-substitution regression to
// supply a wrong-release row without a new testdata file.
func forgeAccessionDataset(t *testing.T, file, newDataset string) []byte {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(loadFixture(t, file), &obj); err != nil {
		t.Fatalf("forgeAccessionDataset: unmarshal %q: %v", file, err)
	}
	obj["datasetId"] = newDataset
	return mustJSON(obj)
}

// liverSearchQuery is a search filtered on BOTH a gencodeId (wash7p) and a tissue
// (Liver) — the two-filter case the CLASS B fix verifies each returned row against.
func liverSearchQuery() contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:  "gtex",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "gencode_id", Operator: "eq", Value: wash7p},
			{Field: "tissue_site_detail_id", Operator: "eq", Value: "Liver"},
		},
	}
}

// TestRetrieve_TrailingEmptyPageTotalMutationDowngrades is the CLASS A regression: a
// count that mutates and is reported ONLY on the trailing empty page must still trip
// the whole-walk total-stability latch.
//
// Scenario (pageSize 2): page0 carries 2 records [adipose, blood] and reports
// totalNumberOfItems=2; because page0 is FULL (len==pageSize) the walk provokes one
// more GET. page1 is EMPTY but reports totalNumberOfItems=3 — a count that diverged
// from page 0's and is visible ONLY on this terminal empty page.
//
// Pre-fix the empty-page `break` fired BEFORE the terminal page's total was compared
// to page 0's, so totalMutated stayed false, fetched(2)==startTotal(2), and the walk
// falsely Complete(2,2) — silently masking that the upstream now believes 3 rows
// exist. Post-fix the terminal empty page is run through the SAME total-divergence
// check (known 3 != page-0's 2) so totalMutated latches and the result downgrades to
// BestEffort with a "mutated" reason.
func TestRetrieve_TrailingEmptyPageTotalMutationDowngrades(t *testing.T) {
	f := newFakeDoer()
	// page0: FULL page (2 of pageSize 2) total=2 -> provokes another GET.
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, 2), 200, envelope(t, [][]byte{
		loadFixture(t, "expr_wash7p_adipose.json"), loadFixture(t, "expr_wash7p_blood.json"),
	}, 2, 1))
	// page1: EMPTY but total mutated to 3 (only reported on the terminal empty page).
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2), 200, envelope(t, nil, 3, 1))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State == contract.CompleteState {
		t.Fatalf("a total that mutated ON the trailing empty page must NOT yield a false Complete(%d,%d); the terminal page's total must be latched", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a trailing-empty-page total mutation (2->3) must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mid-walk total mutation, got %q", comp.Reason)
	}
	// The 2 record-bearing rows are still fetched (the downgrade is about the count, not
	// the records); the terminal page contributed no rows.
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 record-bearing rows still fetched, got %d", len(rs.Records))
	}
	// Prove page1 was actually fetched (the full page0 provoked the terminal GET).
	urls := f.requestURLs()
	want := routeKey("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 1, 2))
	got := false
	for _, u := range urls {
		if u == want {
			got = true
			break
		}
	}
	if !got {
		t.Fatalf("the trailing empty page1 was never fetched; requests=%v", urls)
	}
}

// TestRetrieve_SearchWrongTissueIsExtraneous is the CLASS B regression: a search is
// reconciled against the upstream total WITHOUT (pre-fix) checking that each returned
// row actually satisfies the requested filters, so an extraneous wrong-tissue row
// backfills the missing matching row into a false Complete.
//
// Scenario: search gencode_id=wash7p AND tissue_site_detail_id=Liver. The upstream
// returns a single row for wash7p/Adipose_Subcutaneous (WRONG tissue) and reports
// totalNumberOfItems=1. Pre-fix that adipose row was stored and counted, fetched(1)
// ==total(1), and the walk falsely Complete(1,1) — reporting an Adipose row as the
// answer to a Liver query. Post-fix filterSearch verifies the row's tissue against the
// planned Liver filter, finds it does not match, drops it, latches `extraneous`, and
// the result downgrades to BestEffort (fetched 0 != total 1).
func TestRetrieve_SearchWrongTissueIsExtraneous(t *testing.T) {
	f := newFakeDoer()
	// The connector requests tissue=Liver, but the upstream answers with an Adipose row.
	page := envelope(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, 1, 1)
	f.set("GET", exprURL([]string{wash7p}, "Liver", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, liverSearchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State == contract.CompleteState {
		t.Fatalf("a wrong-tissue search row must NOT backfill into a false Complete(%d,%d)", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an extraneous (wrong-tissue) search row must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "filter") && !strings.Contains(comp.Reason, "extraneous") && !strings.Contains(comp.Reason, "tissue") {
		t.Fatalf("reason should name the extraneous/filter mismatch, got %q", comp.Reason)
	}
	// The wrong-tissue row was dropped, not stored.
	if len(rs.Records) != 0 {
		t.Fatalf("the wrong-tissue row must be dropped (not stored), got %d records: %v", len(rs.Records), rs.Records)
	}
}

// TestRetrieve_SearchMatchingTissueStaysComplete guards the CLASS B fix against
// over-rejection: a search whose returned rows DO satisfy the planned tissue filter
// must still Complete (the new check only drops genuinely extraneous rows).
func TestRetrieve_SearchMatchingTissueStaysComplete(t *testing.T) {
	f := newFakeDoer()
	page := envelope(t, [][]byte{loadFixture(t, "expr_wash7p_liver.json")}, 1, 1)
	f.set("GET", exprURL([]string{wash7p}, "Liver", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, liverSearchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a matching-tissue search row must Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 || tissueOfAccession(rs.Records[0].SourceAccession) != "Liver" {
		t.Fatalf("the matching Liver row must survive, got %v", rs.Records)
	}
}

// TestRetrieve_GetWrongDatasetSubstitutedDowngrades is the dataset-substitution
// regression (get/resolve). The plan pins datasetId=gtex_v10, but the upstream answers
// the wash7p get with a SINGLE row whose own datasetId is gtex_v8 (the right gene/tissue
// but the WRONG release) and reports totalNumberOfItems=1.
//
// Pre-fix filterAllowed verified only the gencodeId (which matches), so the gtex_v8 row
// was stored and counted, fetched(1)==total(1), and the walk falsely Complete(1,1) —
// returning a gtex_v8 row as the answer to a gtex_v10-pinned query. Post-fix
// filterAllowed verifies the row's datasetId against the pinned release, finds it does
// not match, drops it, latches `substituted`, and the result downgrades to BestEffort
// (fetched 0 != total 1).
func TestRetrieve_GetWrongDatasetSubstitutedDowngrades(t *testing.T) {
	f := newFakeDoer()
	v8 := forgeAccessionDataset(t, "expr_wash7p_adipose.json", "gtex_v8")
	// The connector requests datasetId=gtex_v10 (pinned), but the upstream answers with a
	// gtex_v8 row for the same gene/tissue.
	page := envelope(t, [][]byte{v8}, 1, 1)
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State == contract.CompleteState {
		t.Fatalf("a wrong-dataset (gtex_v8) row must NOT backfill into a false Complete(%d,%d)", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a wrong-dataset get row must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "substituted") && !strings.Contains(comp.Reason, "outside the requested set") {
		t.Fatalf("reason should name the substituted body, got %q", comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("the wrong-dataset row must be dropped (not stored), got %d records: %v", len(rs.Records), rs.Records)
	}
}

// TestRetrieve_SearchWrongDatasetIsExtraneous is the dataset-substitution regression
// (search). The plan pins datasetId=gtex_v10; the upstream answers the wash7p search
// with a SINGLE gtex_v8 row (right gene, wrong release) and reports total=1.
//
// Pre-fix filterSearch verified only gencodeId (and tissue when present), so the gtex_v8
// row backfilled a false Complete(1,1). Post-fix filterSearch verifies the pinned
// datasetId, drops the wrong-release row, latches `extraneous`, and downgrades.
func TestRetrieve_SearchWrongDatasetIsExtraneous(t *testing.T) {
	f := newFakeDoer()
	v8 := forgeAccessionDataset(t, "expr_wash7p_adipose.json", "gtex_v8")
	page := envelope(t, [][]byte{v8}, 1, 1)
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State == contract.CompleteState {
		t.Fatalf("a wrong-dataset search row must NOT backfill into a false Complete(%d,%d)", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a wrong-dataset search row must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "filter") && !strings.Contains(comp.Reason, "extraneous") {
		t.Fatalf("reason should name the extraneous/filter mismatch, got %q", comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("the wrong-dataset row must be dropped (not stored), got %d records: %v", len(rs.Records), rs.Records)
	}
}

// TestRetrieve_PinnedDatasetStaysComplete guards the dataset-substitution fix against
// over-rejection: a row WHOSE OWN datasetId IS the pinned release must still Complete
// (the new check only drops genuinely wrong-release rows). Covers both get and search.
func TestRetrieve_PinnedDatasetStaysComplete(t *testing.T) {
	t.Run("get", func(t *testing.T) {
		f := newFakeDoer()
		page := envelope(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, 1, 1)
		f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
		c := newConn(t, f)
		p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gtex", Operation: "get", IDs: []string{wash7p}})

		rs, comp, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("Retrieve: %v", err)
		}
		if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
			t.Fatalf("a pinned-dataset (gtex_v10) get row must Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
		}
		if len(rs.Records) != 1 || datasetOfAccession(rs.Records[0].SourceAccession) != defaultDatasetId {
			t.Fatalf("the pinned-dataset row must survive, got %v", rs.Records)
		}
	})
	t.Run("search", func(t *testing.T) {
		f := newFakeDoer()
		page := envelope(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, 1, 1)
		f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
		c := newConn(t, f)
		p := retrievePlan(t, c, searchQuery())

		rs, comp, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("Retrieve: %v", err)
		}
		if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
			t.Fatalf("a pinned-dataset (gtex_v10) search row must Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
		}
		if len(rs.Records) != 1 || datasetOfAccession(rs.Records[0].SourceAccession) != defaultDatasetId {
			t.Fatalf("the pinned-dataset row must survive, got %v", rs.Records)
		}
	})
}

// TestPlan_BlankTissueFilterRejected is the blank-tissue regression. A
// tissue_site_detail_id filter whose value is whitespace-only is NOT the same as an
// absent tissue filter: pre-fix it slipped past the f.Value=="" check, reached upstream
// as tissueSiteDetailId="   ", and a 200 {data:[],totalNumberOfItems:0} produced a false
// Complete(0,0) for an invalid filter. Post-fix Plan trims the tissue value and rejects a
// present-but-blank value as UnsatisfiableQuery (422), mirroring the gencode_id blank
// case.
func TestPlan_BlankTissueFilterRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, blank := range []string{"   ", "\t", " \n "} {
		_, err := c.Plan(contract.NormalizedQuery{
			SourceID: "gtex", Operation: "search",
			Filters: []contract.Filter{
				{Field: "gencode_id", Operator: "eq", Value: wash7p},
				{Field: "tissue_site_detail_id", Operator: "eq", Value: blank},
			},
		})
		if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("a present-but-blank tissue filter %q must wrap ErrUnsatisfiableQuery (=> 422), got %v", blank, err)
		}
	}
}

// TestPlan_AbsentTissueFilterStillAllowed guards the blank-tissue fix against
// over-rejection: a GENUINELY ABSENT (optional) tissue filter — a single-gencodeId
// search — must still Plan and Complete. The new rejection fires ONLY on a present
// blank value, never on an omitted one.
func TestPlan_AbsentTissueFilterStillAllowed(t *testing.T) {
	f := newFakeDoer()
	page := envelope(t, [][]byte{loadFixture(t, "expr_wash7p_adipose.json")}, 1, 1)
	f.set("GET", exprURL([]string{wash7p}, "", defaultDatasetId, 0, thePageSize), 200, page)
	c := newConn(t, f)

	p, err := c.Plan(searchQuery()) // no tissue filter at all
	if err != nil {
		t.Fatalf("an absent (optional) tissue filter must still Plan, got %v", err)
	}
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("an absent tissue filter must still Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(rs.Records))
	}
}
