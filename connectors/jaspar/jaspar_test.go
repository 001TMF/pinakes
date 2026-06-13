package jaspar

import (
	"errors"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// isUnsat reports whether err is the caller-fixable UnsatisfiableQuery (422) class.
func isUnsat(err error) bool { return errors.Is(err, contract.ErrUnsatisfiableQuery) }

// --- test scaffolding -------------------------------------------------------

// testSpec mirrors surface/provider/specs/jaspar.yaml closely enough for New;
// pageSize is parameterized so per-test walks are easy to construct.
func testSpec(pageSize int, reconcile bool) connectors.Spec {
	return connectors.Spec{
		ID:            sourceID,
		Domain:        "tfbs",
		Maturity:      "L2",
		Endpoints:     map[string]string{"rest": restBase},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"jaspar_matrix"},
		License: connectors.LicenseSpec{
			SPDX:         "CC-BY-4.0",
			Redistribute: false,
			Snapshot:     false,
			Copyleft:     false,
			Attribution:  "JASPAR",
		},
		Pagination: connectors.PaginationSpec{Style: "page", ReconcileCount: reconcile, PageSize: pageSize},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "data_digest", Hash: "sha256"},
		Plugin:     "connectors/jaspar/jaspar.go",
	}
}

func newConn(t *testing.T, f *fakeDoer, pageSize int, reconcile bool) *Connector {
	t.Helper()
	c, err := New(testSpec(pageSize, reconcile), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// gov is a permit-granting, no-feedback Governor (the unit-test path).
func gov() *contract.Governor { return contract.NewGovernor("t", nil) }

// planSearch plans a filter-driven search and fails the test on a plan error.
func planSearch(t *testing.T, c *Connector, filters ...contract.Filter) contract.Plan {
	t.Helper()
	p, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "search", Filters: filters})
	if err != nil {
		t.Fatalf("Plan(search): %v", err)
	}
	return p
}

// planGet plans a get over ids.
func planGet(t *testing.T, c *Connector, ids ...string) (contract.Plan, error) {
	t.Helper()
	return c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: ids})
}

// registerProfiles wires the standard MA0001.1/MA0002.1/MA0003.1 profile fixtures.
func registerProfiles(f *fakeDoer, t *testing.T) {
	for _, id := range []string{"MA0001.1", "MA0002.1", "MA0003.1"} {
		f.set("GET", profileURL(id), 200, loadFixture(t, "profile_"+id+".json"))
	}
}

// accessions extracts the SourceAccessions of a record set in order.
func accessions(rs contract.RecordSet) []string {
	out := make([]string, len(rs.Records))
	for i, r := range rs.Records {
		out[i] = r.SourceAccession
	}
	return out
}

// --- Plan: no network -------------------------------------------------------

func TestPlanDoesNotCallUpstream(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f, 2, true)
	if _, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "search"}); err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if _, err := planGet(t, c, "MA0001.1"); err != nil {
		t.Fatalf("Plan(get): %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan must not call upstream; got %d calls", f.callCount())
	}
}

func TestPlanPaginationStyleIsPage(t *testing.T) {
	c := newConn(t, newFakeDoer(), 2, true)
	p := planSearch(t, c)
	if p.Pagination.Style != contract.PaginatePage {
		t.Fatalf("pagination style = %v, want page", p.Pagination.Style)
	}
}

// --- Complete (single page, forced sort) ------------------------------------

func TestSearchCompleteSinglePageForcedSort(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_complete_p1.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	rs, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v (reason %q), want complete", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("counts = %d/%d, want 2/2", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	// The list returned MA0003.1 BEFORE MA0001.1; the forced sort must order them.
	got := accessions(rs)
	want := []string{"MA0001.1", "MA0003.1"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("accession order = %v, want %v (forced ascending matrix_id sort)", got, want)
	}
}

// --- Complete (multi page reconcile) ----------------------------------------

func TestSearchCompleteMultiPage(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_multi_p1.json"))
	f.set("GET", listURL("", 2, 2), 200, loadFixture(t, "list_multi_p2.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	rs, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v (reason %q), want complete", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 {
		t.Fatalf("reconciled = %d, want 3", comp.ReconciledCount)
	}
	got := accessions(rs)
	want := []string{"MA0001.1", "MA0002.1", "MA0003.1"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v, want %v", got, want)
	}
	// The walk hit page 1 and page 2 (and not page 3).
	if !f.sawRequest("page=1") || !f.sawRequest("page=2") {
		t.Fatalf("walk did not hit both pages: %v", f.requestURLs())
	}
	if f.sawRequest("page=3") {
		t.Fatalf("walk should have stopped at page 2: %v", f.requestURLs())
	}
}

// --- DRAIN past len>=count: a re-list on a later live page is caught ---------
//
// Regression for the false-Complete where the walk stopped the instant the distinct
// id set covered the page-1 count, BEFORE draining a still-live "next". Here page 1
// already covers count=2 (MA0001.1, MA0002.1) AND carries next=page2; only by
// draining page 2 (which RE-LISTS MA0002.1) does the connector observe the unstable
// enumeration. The early-stop walk would never fetch page 2 and would false-Complete.
func TestSearchDrainsPastCountCatchesLaterRelist(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_drain_relist_p1.json"))
	f.set("GET", listURL("", 2, 2), 200, loadFixture(t, "list_drain_relist_p2.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	rs, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v (reason %q), want best_effort (re-list on a later page)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "unstable enumeration") {
		t.Fatalf("reason = %q, want unstable-enumeration", comp.Reason)
	}
	// The fix is meaningless unless page 2 was actually requested (the early-stop bug
	// broke after page 1, since len(ids)=2 >= count=2 with next still live).
	if !f.sawRequest("page=2") {
		t.Fatalf("connector did not drain to page 2 (early-stopped at len>=count): %v", f.requestURLs())
	}
	// MA0002.1 re-listed on page 2 is stored exactly once: 2 distinct records.
	if n := len(rs.Records); n != 2 {
		t.Fatalf("records = %d, want 2 distinct (deduped)", n)
	}
}

// --- DRAIN past len>=count: a count mutation on a later live page is caught ---
//
// Companion to the re-list case: page 1 covers count=2 (MA0001.1, MA0002.1) with
// next=page2 still live; a release lands mid-walk so page 2 reports count=4 (a 2->4
// growth) and a third id, draining to an empty page 3 (next:null). Only by draining
// past the page-1 coverage point does the connector see the mutated count. The
// early-stop walk would break after page 1 and false-Complete(2,2).
func TestSearchDrainsPastCountCatchesLaterMutation(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_drain_grow_p1.json"))
	f.set("GET", listURL("", 2, 2), 200, loadFixture(t, "list_drain_grow_p2.json"))
	f.set("GET", listURL("", 3, 2), 200, loadFixture(t, "list_drain_grow_p3.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	_, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v (reason %q), want best_effort (count mutated on a later page)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated mid-walk") {
		t.Fatalf("reason = %q, want a mutated-mid-walk reason", comp.Reason)
	}
	// Both later pages must have been requested — proving the walk drained past the
	// page-1 count instead of breaking at len>=count with next still live.
	if !f.sawRequest("page=2") || !f.sawRequest("page=3") {
		t.Fatalf("connector did not drain past page 1 (pages 2 and 3 not both hit): %v", f.requestURLs())
	}
}

// --- BestEffort: A->B->A mutated count --------------------------------------

func TestSearchDowngradeMutatedCountABA(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 1), 200, loadFixture(t, "list_mutate_aba_p1.json"))
	f.set("GET", listURL("", 2, 1), 200, loadFixture(t, "list_mutate_aba_p2.json"))
	f.set("GET", listURL("", 3, 1), 200, loadFixture(t, "list_mutate_aba_p3.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 1, true)

	_, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want best_effort (A->B->A count mutation)", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutated mid-walk") {
		t.Fatalf("reason = %q, want a mutated-mid-walk reason", comp.Reason)
	}
	// All 3 distinct profiles were still fetched (the downgrade is about the count,
	// not the records).
	if comp.ReconciledCount != 3 {
		t.Fatalf("reconciled = %d, want 3", comp.ReconciledCount)
	}
}

// --- BestEffort: re-listed id -----------------------------------------------

func TestSearchDowngradeRelistedID(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_relist_p1.json"))
	f.set("GET", listURL("", 2, 2), 200, loadFixture(t, "list_relist_p2.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	rs, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want best_effort (re-listed id)", comp.State)
	}
	if !strings.Contains(comp.Reason, "unstable enumeration") {
		t.Fatalf("reason = %q, want unstable-enumeration", comp.Reason)
	}
	// MA0002.1 appeared on both pages but is stored exactly once.
	if n := len(rs.Records); n != 3 {
		t.Fatalf("records = %d, want 3 distinct (deduped)", n)
	}
}

// --- BestEffort: shortfall (count > fetched, walk drained) -------------------

func TestSearchDowngradeShortfall(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_shortfall_p1.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	_, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want best_effort (shortfall)", comp.State)
	}
	if !strings.Contains(comp.Reason, "stopped before the count") {
		t.Fatalf("reason = %q, want a stopped-before-the-count reason", comp.Reason)
	}
}

// --- BestEffort: unknown count never false-Completes ------------------------

func TestSearchDowngradeUnknownCount(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_unknown_count_p1.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	_, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want best_effort (unknown count)", comp.State)
	}
	if comp.AuthoritativeCount != 0 {
		t.Fatalf("authoritative = %d, want 0 (unknown total must never be a false Complete)", comp.AuthoritativeCount)
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason = %q, want an UNKNOWN-total reason", comp.Reason)
	}
}

// --- BestEffort: a referenced profile 404s ----------------------------------

func TestSearchDowngradeMissingProfile(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_missing_profile_p1.json"))
	f.set("GET", profileURL("MA0001.1"), 200, loadFixture(t, "profile_MA0001.1.json"))
	f.set("GET", profileURL("MA9999.9"), 404, nil)
	c := newConn(t, f, 2, true)

	rs, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want best_effort (a profile 404'd)", comp.State)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "MA0001.1" {
		t.Fatalf("records = %v, want just MA0001.1", accessions(rs))
	}
}

// --- a blank matrix_id in a list row is skipped -----------------------------

func TestSearchBlankListRowSkipped(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_blank_row_p1.json"))
	f.set("GET", profileURL("MA0001.1"), 200, loadFixture(t, "profile_MA0001.1.json"))
	c := newConn(t, f, 2, true)

	rs, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	// count=2 but the blank row is unkeyable; only 1 real profile -> shortfall.
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want best_effort (blank row dropped -> shortfall)", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records = %d, want 1 (blank row skipped)", len(rs.Records))
	}
	// No GET against a blank-id profile URL was issued.
	if f.sawRequest("/matrix//") {
		t.Fatalf("connector issued a GET for a blank matrix_id: %v", f.requestURLs())
	}
}

// --- reconcile disabled never Completes -------------------------------------

func TestSearchReconcileDisabled(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_complete_p1.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, false) // reconcile off

	_, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want best_effort (reconcile disabled)", comp.State)
	}
	if !strings.Contains(comp.Reason, "reconcile_count disabled") {
		t.Fatalf("reason = %q", comp.Reason)
	}
}

// --- get/resolve by id: Complete + dedup ------------------------------------

func TestGetCompleteWithDedup(t *testing.T) {
	f := newFakeDoer()
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	// MA0002.1 supplied TWICE and out of order; must dedupe + sort.
	p, err := planGet(t, c, "MA0003.1", "MA0001.1", "MA0002.1", "MA0002.1")
	if err != nil {
		t.Fatalf("Plan(get): %v", err)
	}
	rs, comp, err := c.Retrieve(p, gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v (reason %q), want complete", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 {
		t.Fatalf("reconciled = %d, want 3 (deduped)", comp.ReconciledCount)
	}
	got := accessions(rs)
	want := []string{"MA0001.1", "MA0002.1", "MA0003.1"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// --- get: a missing id downgrades -------------------------------------------

func TestGetMissingIDDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", profileURL("MA0001.1"), 200, loadFixture(t, "profile_MA0001.1.json"))
	f.set("GET", profileURL("MA9999.9"), 404, nil)
	c := newConn(t, f, 2, true)

	p, err := planGet(t, c, "MA0001.1", "MA9999.9")
	if err != nil {
		t.Fatalf("Plan(get): %v", err)
	}
	rs, comp, err := c.Retrieve(p, gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want best_effort (one id 404'd)", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records = %d, want 1", len(rs.Records))
	}
}

// --- get: blank id -> 422 ---------------------------------------------------

func TestGetBlankIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer(), 2, true)
	// A blank id can fail at Plan or Retrieve; either way it must be UnsatisfiableQuery.
	p, perr := planGet(t, c, "MA0001.1", "   ")
	if perr != nil {
		if !isUnsat(perr) {
			t.Fatalf("Plan err = %v, want UnsatisfiableQuery", perr)
		}
		return
	}
	_, _, err := c.Retrieve(p, gov())
	if err == nil || !isUnsat(err) {
		t.Fatalf("Retrieve err = %v, want UnsatisfiableQuery (422)", err)
	}
}

// --- get: malformed id -> 422 -----------------------------------------------

func TestGetMalformedIDIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer(), 2, true)
	p, perr := planGet(t, c, "not-a-matrix-id")
	if perr != nil {
		if !isUnsat(perr) {
			t.Fatalf("Plan err = %v, want UnsatisfiableQuery", perr)
		}
		return
	}
	_, _, err := c.Retrieve(p, gov())
	if err == nil || !isUnsat(err) {
		t.Fatalf("Retrieve err = %v, want UnsatisfiableQuery (422) for malformed id", err)
	}
}

// --- bad search filter -> 422 -----------------------------------------------

func TestSearchUnknownFilterIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer(), 2, true)
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  sourceID,
		Operation: "search",
		Filters:   []contract.Filter{{Field: "bogus", Operator: "eq", Value: "x"}},
	})
	if err == nil || !isUnsat(err) {
		t.Fatalf("Plan err = %v, want UnsatisfiableQuery for unknown filter field", err)
	}
}

func TestSearchBlankFilterValueIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer(), 2, true)
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  sourceID,
		Operation: "search",
		Filters:   []contract.Filter{{Field: "collection", Operator: "eq", Value: ""}},
	})
	if err == nil || !isUnsat(err) {
		t.Fatalf("Plan err = %v, want UnsatisfiableQuery for blank filter value", err)
	}
}

// --- filter query encoding is deterministic (rule-table order) --------------

func TestBuildListQueryDeterministicOrder(t *testing.T) {
	// Same filters supplied in two different orders must encode identically.
	fa := []contract.Filter{
		{Field: "collection", Operator: "eq", Value: "CORE"},
		{Field: "tax_group", Operator: "eq", Value: "vertebrates"},
	}
	fb := []contract.Filter{
		{Field: "tax_group", Operator: "eq", Value: "vertebrates"},
		{Field: "collection", Operator: "eq", Value: "CORE"},
	}
	qa, err := buildListQuery(fa)
	if err != nil {
		t.Fatalf("buildListQuery: %v", err)
	}
	qb, err := buildListQuery(fb)
	if err != nil {
		t.Fatalf("buildListQuery: %v", err)
	}
	if qa != qb {
		t.Fatalf("query order not deterministic: %q vs %q", qa, qb)
	}
	if !strings.Contains(qa, "collection=CORE") || !strings.Contains(qa, "tax_group=vertebrates") {
		t.Fatalf("query missing params: %q", qa)
	}
}

func TestSearchFilterReachesURL(t *testing.T) {
	f := newFakeDoer()
	lq, err := buildListQuery([]contract.Filter{{Field: "collection", Operator: "eq", Value: "CORE"}})
	if err != nil {
		t.Fatalf("buildListQuery: %v", err)
	}
	f.set("GET", listURL(lq, 1, 2), 200, loadFixture(t, "list_complete_p1.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	_, comp, err := c.Retrieve(planSearch(t, c, contract.Filter{Field: "collection", Operator: "eq", Value: "CORE"}), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want complete", comp.State)
	}
	if !f.sawRequest("collection=CORE") {
		t.Fatalf("filter did not reach the list URL: %v", f.requestURLs())
	}
}

// --- canonicalization: key order does not move the hash ---------------------

func TestCanonicalKeyOrderDeterminism(t *testing.T) {
	ordered, err := canonicalizeJSON(loadFixture(t, "profile_MA0001.1.json"))
	if err != nil {
		t.Fatalf("canonicalize ordered: %v", err)
	}
	scrambled, err := canonicalizeJSON(loadFixture(t, "profile_MA0001.1_scrambled.json"))
	if err != nil {
		t.Fatalf("canonicalize scrambled: %v", err)
	}
	if canon.HashBytes(ordered) != canon.HashBytes(scrambled) {
		t.Fatalf("key-order permutation changed the canonical Raw hash")
	}
}

// A scrambled profile fetched over the wire must produce the SAME stored Raw and
// the SAME normalized hash as the canonically-ordered one.
func TestScrambledProfileSameNormalizedHash(t *testing.T) {
	mk := func(fixture string) string {
		f := newFakeDoer()
		f.set("GET", profileURL("MA0001.1"), 200, loadFixture(t, fixture))
		c := newConn(t, f, 2, true)
		p, err := planGet(t, c, "MA0001.1")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		rs, _, err := c.Retrieve(p, gov())
		if err != nil {
			t.Fatalf("Retrieve: %v", err)
		}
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
	if mk("profile_MA0001.1.json") != mk("profile_MA0001.1_scrambled.json") {
		t.Fatalf("scrambled profile produced a different normalized hash")
	}
}

// --- out-of-order page is forced into ascending matrix_id order in Normalize ---

func TestNormalizeEmitsSortedByMatrixID(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_complete_p1.json"))
	registerProfiles(f, t)
	c := newConn(t, f, 2, true)

	rs, _, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	var last string
	for _, r := range nr.Records {
		if last != "" && r.SourceAccession < last {
			t.Fatalf("normalized records not sorted by matrix_id: %s before %s", last, r.SourceAccession)
		}
		last = r.SourceAccession
		if r.LogicalID != sourceID+":"+r.SourceAccession {
			t.Fatalf("LogicalID = %q, want %q", r.LogicalID, sourceID+":"+r.SourceAccession)
		}
	}
}

// Normalize is a pure function of Raw: feeding the records in a permuted order
// yields the SAME hash (the imposed sort makes the result order-independent).
func TestNormalizeIsOrderIndependent(t *testing.T) {
	f := newFakeDoer()
	registerProfiles(f, t)
	c := newConn(t, f, 3, true)

	hashFor := func(ids ...string) string {
		p, err := planGet(t, c, ids...)
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		rs, _, err := c.Retrieve(p, gov())
		if err != nil {
			t.Fatalf("Retrieve: %v", err)
		}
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
	if hashFor("MA0001.1", "MA0002.1", "MA0003.1") != hashFor("MA0003.1", "MA0001.1", "MA0002.1") {
		t.Fatalf("normalized hash depends on input order — imposed sort is not working")
	}
}

// --- SourceVersion is deterministic and order-stable ------------------------

func TestDeterministicSourceVersionStable(t *testing.T) {
	a := []contract.RawRecord{
		{SourceAccession: "MA0001.1", Raw: []byte(`{"matrix_id":"MA0001.1"}`)},
		{SourceAccession: "MA0002.1", Raw: []byte(`{"matrix_id":"MA0002.1"}`)},
	}
	b := []contract.RawRecord{
		{SourceAccession: "MA0002.1", Raw: []byte(`{"matrix_id":"MA0002.1"}`)},
		{SourceAccession: "MA0001.1", Raw: []byte(`{"matrix_id":"MA0001.1"}`)},
	}
	if deterministicSourceVersion(a) != deterministicSourceVersion(b) {
		t.Fatalf("SourceVersion depends on record order")
	}
	if deterministicSourceVersion(nil) != "" {
		t.Fatalf("empty set must yield empty SourceVersion")
	}
}

// --- throttle: a one-shot 429 is retried then succeeds ----------------------

func TestThrottleThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL("", 1, 2), 200, loadFixture(t, "list_complete_p1.json"))
	registerProfiles(f, t)
	// One 429 (with a tiny Retry-After) before the first list page.
	f.throttleThen("GET", listURL("", 1, 2), "0")
	c := newConn(t, f, 2, true)

	_, comp, err := c.Retrieve(planSearch(t, c), gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want complete after a transient 429", comp.State)
	}
}

// --- FilterSemantics hash is stable and map-order-free ----------------------

func TestFilterSemanticsStableHash(t *testing.T) {
	c1 := newConn(t, newFakeDoer(), 2, true)
	c2 := newConn(t, newFakeDoer(), 2, true)
	s1 := c1.FilterSemantics()
	s2 := c2.FilterSemantics()
	if s1.Hash != s2.Hash {
		t.Fatalf("semantics hash unstable: %q vs %q", s1.Hash, s2.Hash)
	}
	if !strings.HasPrefix(s1.Hash, "sha256:") {
		t.Fatalf("semantics hash = %q, want sha256: prefix", s1.Hash)
	}
	if len(s1.Fields) == 0 {
		t.Fatalf("semantics published no fields")
	}
}

// --- the shipped spec passes Validate ---------------------------------------

func TestShippedSpecValidates(t *testing.T) {
	s := testSpec(100, true)
	if err := s.Validate(); err != nil {
		t.Fatalf("test spec does not validate: %v", err)
	}
	// CC-BY without attribution must be rejected (sanity on the license posture).
	s2 := testSpec(100, true)
	s2.License.Attribution = ""
	if err := s2.Validate(); err == nil {
		t.Fatalf("CC-BY without attribution should be rejected")
	}
	// redistribute:false => IndexProxy posture (conservative).
	if got := s.Posture(); got != contract.IndexProxy {
		t.Fatalf("posture = %v, want IndexProxy (redistribute:false)", got)
	}
}
