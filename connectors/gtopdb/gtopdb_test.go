package gtopdb

import (
	"errors"
	"net/http"
	"testing"

	"pinakes.sh/pinakes/engine/canon"
	"pinakes.sh/pinakes/engine/contract"
)

// --- plan helpers (Plan never hits upstream) --------------------------------

func mustPlanSearch(t *testing.T, c *Connector, filters ...contract.Filter) contract.Plan {
	t.Helper()
	p, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "search", Filters: filters})
	if err != nil {
		t.Fatalf("Plan(search): %v", err)
	}
	return p
}

func mustPlanGet(t *testing.T, c *Connector, ids []string, filters ...contract.Filter) contract.Plan {
	t.Helper()
	p, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: ids, Filters: filters})
	if err != nil {
		t.Fatalf("Plan(get): %v", err)
	}
	return p
}

func kindFilter(kind string) contract.Filter {
	return contract.Filter{Field: "kind", Operator: "eq", Value: kind}
}

// --- Complete reconcile (search, default ligand kind) -----------------------

func TestRetrieve_SearchComplete(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, mustRead(t, "ligands_all.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want Complete (reason=%q)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 || comp.AuthoritativeCount != 3 {
		t.Fatalf("counts = %d/%d, want 3/3", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("records = %d, want 3", len(rs.Records))
	}
	// Imposed sort by composite accession "ligand:<id>".
	want := []string{"ligand:1", "ligand:2", "ligand:7"}
	for i, w := range want {
		if rs.Records[i].SourceAccession != w {
			t.Fatalf("record[%d] = %q, want %q (sort not imposed)", i, rs.Records[i].SourceAccession, w)
		}
	}
}

func TestRetrieve_SearchComplete_TargetKind(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("targets"), http.StatusOK, mustRead(t, "targets_all.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanSearch(t, c, kindFilter("target")), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 2 {
		t.Fatalf("state/count = %v/%d, want Complete/2", comp.State, comp.ReconciledCount)
	}
	want := []string{"target:1", "target:2"}
	for i, w := range want {
		if rs.Records[i].SourceAccession != w {
			t.Fatalf("record[%d] = %q, want %q", i, rs.Records[i].SourceAccession, w)
		}
	}
}

// --- get/resolve Complete + dedup -------------------------------------------

func TestRetrieve_GetComplete(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	f.set(http.MethodGet, objURL("ligands", "2"), http.StatusOK, mustRead(t, "ligand_2.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanGet(t, c, []string{"1", "2"}), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 2 {
		t.Fatalf("state/count = %v/%d, want Complete/2", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("records = %d, want 2", len(rs.Records))
	}
}

func TestRetrieve_GetDedup(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	c := newTestConnector(t, f)

	// Same id twice (and "1"/"01" normalize equal) -> deduped to one record, Complete(1,1).
	rs, comp, err := c.Retrieve(mustPlanGet(t, c, []string{"1", "1", "01"}), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 1 {
		t.Fatalf("state/count = %v/%d, want Complete/1", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records = %d, want 1 (dedup)", len(rs.Records))
	}
}

func TestRetrieve_GetTargetKind(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("targets", "1"), http.StatusOK, mustRead(t, "target_1.json"), nil)
	f.set(http.MethodGet, objURL("targets", "2"), http.StatusOK, mustRead(t, "target_2.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanGet(t, c, []string{"2", "1"}, kindFilter("target")), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 2 {
		t.Fatalf("state/count = %v/%d, want Complete/2", comp.State, comp.ReconciledCount)
	}
	// Sorted numerically by id within the kind.
	if rs.Records[0].SourceAccession != "target:1" || rs.Records[1].SourceAccession != "target:2" {
		t.Fatalf("accessions = %q,%q, want target:1,target:2", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

// --- guard d: missing 404 + non-200 skip => downgrade -----------------------

func TestRetrieve_GetMissing404Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	f.set(http.MethodGet, objURL("ligands", "999"), http.StatusNotFound, nil, nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanGet(t, c, []string{"1", "999"}), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (a missing id must downgrade)", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records = %d, want 1 (404 skipped)", len(rs.Records))
	}
}

// A by-id 400 is CALLER-fixable (the source rejected a planned id as malformed):
// it must surface as UnsatisfiableQuery (422), NOT a silent BestEffort shortfall.
// (The 400 body is still NEVER canonicalized into a RawRecord — guard d holds.)
func TestRetrieve_Get400_422(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	// A 400 with a JSON-ish body must NEVER be canonicalized into a RawRecord, and
	// must drive a 422 (not a downgrade).
	f.set(http.MethodGet, objURL("ligands", "2"), http.StatusBadRequest, []byte(`{"error":"bad"}`), nil)
	c := newTestConnector(t, f)

	_, _, err := c.Retrieve(mustPlanGet(t, c, []string{"1", "2"}), noopGovernor())
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("by-id 400 error = %v, want UnsatisfiableQuery (422)", err)
	}
}

// --- guard c: substituted body (id mismatch) => skip => downgrade -----------

func TestRetrieve_GetSubstitutedBody_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	// Requesting id 3 but the body's own ligandId is 99 (merged/substituted).
	f.set(http.MethodGet, objURL("ligands", "3"), http.StatusOK, mustRead(t, "ligand_3_substituted.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanGet(t, c, []string{"1", "3"}), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (substituted body must not backfill the count)", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records = %d, want 1 (substituted body skipped)", len(rs.Records))
	}
	if rs.Records[0].SourceAccession != "ligand:1" {
		t.Fatalf("kept accession = %q, want ligand:1", rs.Records[0].SourceAccession)
	}
}

// --- guard e: empty get ids => 422 at Plan AND replayed plan => 422 at Retrieve ---

func TestPlan_EmptyGetIDs_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: nil})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("empty get ids error = %v, want UnsatisfiableQuery (422)", err)
	}
}

func TestRetrieve_ReplayedEmptyIDsPlan_422(t *testing.T) {
	// A STORED plan that has neither ids nor a kind (e.g. a corrupted/empty replay)
	// must 422 at Retrieve, never fall through to a walk that Completes(0,0).
	c := newTestConnector(t, newFakeDoer())
	emptyPlan := contract.Plan{SourceID: sourceID, Steps: []byte(`{"reconcile":true}`)}
	_, _, err := c.Retrieve(emptyPlan, noopGovernor())
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("replayed empty plan error = %v, want UnsatisfiableQuery (422)", err)
	}
}

// REGRESSION (finding 1): a STORED/replayed by-id plan whose id list is NON-EMPTY
// but all-malformed dedups to ZERO ids. A replayed plan never re-runs Plan, so the
// pre-fix path computed authority=0, fetched 0, and returned Complete(0,0) — a false
// Complete for an unsatisfiable input. It must 422 instead. (Pre-fix: Complete(0,0).)
func TestRetrieve_ReplayedMalformedIDsPlan_422(t *testing.T) {
	f := newFakeDoer()
	c := newTestConnector(t, f)
	// ids=["abc"] is non-empty but dedupSortedInts drops it to zero.
	plan := contract.Plan{SourceID: sourceID, Steps: []byte(`{"kind":"ligand","ids":["abc"],"reconcile":true}`)}
	_, _, err := c.Retrieve(plan, noopGovernor())
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("replayed all-malformed-ids plan error = %v, want UnsatisfiableQuery (422)", err)
	}
	// And it must NOT have issued any upstream GET (nothing valid to fetch).
	if f.callCount() != 0 {
		t.Fatalf("all-malformed replay made %d upstream calls, want 0", f.callCount())
	}
}

// OVER-REJECTION GUARD (finding 1): a STORED by-id plan with a GENUINELY-VALID id
// list still Completes — the new all-malformed 422 must not reject a valid replay.
func TestRetrieve_ReplayedValidIDsPlan_Completes(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	c := newTestConnector(t, f)
	plan := contract.Plan{SourceID: sourceID, Steps: []byte(`{"kind":"ligand","ids":["1"],"reconcile":true}`)}
	rs, comp, err := c.Retrieve(plan, noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 1 {
		t.Fatalf("state/count = %v/%d, want Complete/1 (valid replay must not be 422'd)", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "ligand:1" {
		t.Fatalf("records = %v, want [ligand:1]", accessions(rs))
	}
}

// REGRESSION (finding 1, non-canonical single id): a STORED by-id plan {"ids":["1.0"]}
// is NON-EMPTY and dedupSortedInts SILENTLY canonicalizes "1.0"->"1" (so the old
// dedup-to-zero guard does NOT fire). Pre-fix it fetched /ligands/1 and Completed(1,1)
// — yet Plan's validateID REJECTS "1.0" (a non-integer literal). The replay layer must
// mirror Plan and 422 the non-canonical id rather than normalize it into a false
// Complete. (Pre-fix: Complete(1,1) after a wasted GET; with the fix: 422, no GET.)
func TestRetrieve_ReplayedNonCanonicalID_422(t *testing.T) {
	f := newFakeDoer()
	// A route IS registered so a (buggy) fetch would otherwise succeed and Complete.
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	c := newTestConnector(t, f)
	plan := contract.Plan{SourceID: sourceID, Steps: []byte(`{"kind":"ligand","ids":["1.0"],"reconcile":true}`)}
	_, _, err := c.Retrieve(plan, noopGovernor())
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("replayed non-canonical id error = %v, want UnsatisfiableQuery (422)", err)
	}
	// The malformed id must be rejected BEFORE any upstream GET (validateID precedes fetch).
	if f.callCount() != 0 {
		t.Fatalf("non-canonical replay made %d upstream calls, want 0", f.callCount())
	}
}

// REGRESSION (finding 1, mixed valid+malformed): a STORED by-id plan {"ids":["abc","1"]}
// is NON-EMPTY; dedupSortedInts DROPS "abc" and keeps {1}. Pre-fix this Completed(1,1) on
// the valid SUBSET — yet Plan would 422 the WHOLE list because one id is malformed. The
// replay layer must reject the whole list (any malformed id -> 422), never silently
// satisfy the valid remainder. (Pre-fix: Complete(1,1) over a wasted GET.)
func TestRetrieve_ReplayedMixedMalformedIDs_422(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	c := newTestConnector(t, f)
	plan := contract.Plan{SourceID: sourceID, Steps: []byte(`{"kind":"ligand","ids":["abc","1"],"reconcile":true}`)}
	_, _, err := c.Retrieve(plan, noopGovernor())
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("replayed mixed valid+malformed ids error = %v, want UnsatisfiableQuery (422)", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("mixed-malformed replay made %d upstream calls, want 0 (reject whole list before fetch)", f.callCount())
	}
}

// OVER-REJECTION GUARD (finding 1, legitimate redundancy): the strict replay re-validation
// must NOT reject benign canonical-redundant ids. "01" is a positive base-10 integer (==1),
// so {"ids":["1","01"]} validates and dedups to {1} and still Completes — the new guard
// only rejects genuinely non-canonical/malformed ids ("1.0"/"abc"), not redundant forms.
func TestRetrieve_ReplayedRedundantValidIDs_Completes(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	c := newTestConnector(t, f)
	plan := contract.Plan{SourceID: sourceID, Steps: []byte(`{"kind":"ligand","ids":["1","01"],"reconcile":true}`)}
	rs, comp, err := c.Retrieve(plan, noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 1 {
		t.Fatalf("state/count = %v/%d, want Complete/1 (canonical-redundant ids must not be over-rejected)", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "ligand:1" {
		t.Fatalf("records = %v, want [ligand:1]", accessions(rs))
	}
}

// --- guard e: blank / malformed id => 422 -----------------------------------

func TestPlan_BlankID_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{"  "}})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank id error = %v, want UnsatisfiableQuery (422)", err)
	}
}

func TestPlan_MalformedID_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	for _, bad := range []string{"abc", "1.5", "-3", "0", "1a", " 1"} {
		_, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{bad}})
		if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("malformed id %q error = %v, want UnsatisfiableQuery (422)", bad, err)
		}
	}
}

func TestPlan_UnknownFilter_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  sourceID,
		Operation: "search",
		Filters:   []contract.Filter{{Field: "color", Operator: "eq", Value: "blue"}},
	})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("unknown filter error = %v, want UnsatisfiableQuery (422)", err)
	}
}

func TestPlan_UnknownKind_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  sourceID,
		Operation: "search",
		Filters:   []contract.Filter{kindFilter("protein")},
	})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("unknown kind error = %v, want UnsatisfiableQuery (422)", err)
	}
}

func TestPlan_BadEnumValue_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  sourceID,
		Operation: "search",
		Filters:   []contract.Filter{{Field: "approved", Operator: "eq", Value: "maybe"}},
	})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("bad enum error = %v, want UnsatisfiableQuery (422)", err)
	}
}

func TestPlan_NoUpstreamCalls(t *testing.T) {
	f := newFakeDoer()
	c := newTestConnector(t, f)
	_ = mustPlanSearch(t, c, kindFilter("ligand"))
	_ = mustPlanGet(t, c, []string{"1"})
	if f.callCount() != 0 {
		t.Fatalf("Plan made %d upstream calls, want 0", f.callCount())
	}
}

// --- guard f: plan-snapshot reconcile honored -------------------------------

// The connector's LIVE config has reconcile ON, but a STORED plan was snapshotted
// with reconcile OFF. Retrieve must replay under the PLAN's policy (BestEffort),
// not the live config.
func TestRetrieve_PlanSnapshotReconcileOff_Honored(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, mustRead(t, "ligands_all.json"), nil)
	cLive := newTestConnector(t, f) // live reconcile = true

	// Build the plan with a reconcile-OFF connector, then run it through the live one.
	cPlan, err := New(testSpec(false), f)
	if err != nil {
		t.Fatalf("New(reconcile off): %v", err)
	}
	p := mustPlanSearch(t, cPlan)

	_, comp, err := cLive.Retrieve(p, noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (plan snapshot had reconcile off)", comp.State)
	}
}

// And the mirror: live reconcile OFF but the stored plan had it ON => Complete.
func TestRetrieve_PlanSnapshotReconcileOn_Honored(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, mustRead(t, "ligands_all.json"), nil)

	cPlan := newTestConnector(t, f) // reconcile ON -> plan snapshots true
	p := mustPlanSearch(t, cPlan)

	cLive, err := New(testSpec(false), f) // live reconcile OFF
	if err != nil {
		t.Fatalf("New(reconcile off): %v", err)
	}
	_, comp, err := cLive.Retrieve(p, noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want Complete (plan snapshot had reconcile on)", comp.State)
	}
}

// --- BestEffort: reconcile off ----------------------------------------------

func TestRetrieve_ReconcileOff_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, mustRead(t, "ligands_all.json"), nil)
	c, err := New(testSpec(false), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (reconcile disabled)", comp.State)
	}
}

// --- guard b: a search row violates a planned filter => extraneous => downgrade ---

func TestRetrieve_SearchExtraneousRow_Downgrades(t *testing.T) {
	f := newFakeDoer()
	// approved=true filter, but the collection includes ligand 2 (approved:false) ->
	// extraneous row must be skipped (not stored/counted) and the set downgraded.
	f.set(http.MethodGet, ligandsApprovedTrueURL(), http.StatusOK, mustRead(t, "ligands_approved_filter.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(
		mustPlanSearch(t, c, contract.Filter{Field: "approved", Operator: "eq", Value: "true"}),
		noopGovernor(),
	)
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (extraneous filter-violating row)", comp.State)
	}
	// Only the genuinely-approved ligand 7 is stored; ligand 2 is dropped.
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "ligand:7" {
		t.Fatalf("records = %+v, want [ligand:7]", accessions(rs))
	}
}

// over-rejection guard: a clean approved-only collection (only matching rows) still
// Completes — the filter verification must NOT reject a genuinely-matching row.
func TestRetrieve_SearchAllRowsMatch_Completes(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, ligandsApprovedTrueURL(), http.StatusOK, mustRead(t, "ligands_approved_clean.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(
		mustPlanSearch(t, c, contract.Filter{Field: "approved", Operator: "eq", Value: "true"}),
		noopGovernor(),
	)
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 1 {
		t.Fatalf("state/count = %v/%d, want Complete/1 (matching row must not be over-rejected)", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "ligand:7" {
		t.Fatalf("records = %v, want [ligand:7]", accessions(rs))
	}
}

// guard b (JSON-null): a row whose SOLE discrepancy is a NULL-valued filtered field
// must NOT spuriously satisfy a `=false` filter. encoding/json treats `null` as a
// no-op (Unmarshal-into-bool leaves false, nil error), so without the null guard a
// `"approved": null` row would match `approved=false` (false==false), backfill the
// count, and Complete. The discrepancy here is null-only (the other row genuinely
// matches), so a Complete proves the null leaked through — exactly the regression
// being pinned. With the fix the null row is extraneous -> not stored -> downgrade.
func TestRetrieve_SearchNullFilteredField_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, ligandsApprovedFalseURL(), http.StatusOK, mustRead(t, "ligands_approved_false_null.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(
		mustPlanSearch(t, c, contract.Filter{Field: "approved", Operator: "eq", Value: "false"}),
		noopGovernor(),
	)
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (a null-valued filtered field does not satisfy =false)", comp.State)
	}
	// Only the genuinely approved=false ligand 1 is stored; the null-valued ligand 2
	// is dropped as extraneous and must NOT be counted.
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "ligand:1" {
		t.Fatalf("records = %v, want [ligand:1] (null row must not be stored/counted)", accessions(rs))
	}
}

// --- BestEffort: re-listed id within one listing => downgrade ---------------

func TestRetrieve_SearchRelistedID_Downgrades(t *testing.T) {
	f := newFakeDoer()
	// ligand 1 appears twice in a SINGLE listing -> a re-listed id breaks set keying.
	dup := []byte(`[
	  {"ligandId":1,"name":"flesinoxan","type":"Synthetic organic","approved":false},
	  {"ligandId":2,"name":"metitepine","type":"Synthetic organic","approved":false},
	  {"ligandId":1,"name":"flesinoxan-dup","type":"Synthetic organic","approved":false}
	]`)
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, dup, nil)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (re-listed id in one listing)", comp.State)
	}
}

// --- BestEffort: shortfall (a get id 404s alongside others) -----------------

func TestRetrieve_GetShortfall_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	f.set(http.MethodGet, objURL("ligands", "2"), http.StatusOK, mustRead(t, "ligand_2.json"), nil)
	f.set(http.MethodGet, objURL("ligands", "999"), http.StatusNotFound, nil, nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanGet(t, c, []string{"1", "2", "999"}), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (shortfall)", comp.State)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("records = %d, want 2", len(rs.Records))
	}
}

// --- BestEffort: mutated total (A->B->A, count-stable but set-mutated) -------

func TestRetrieve_SearchMutatedSet_Downgrades(t *testing.T) {
	f := newFakeDoer()
	first := mustRead(t, "ligands_all.json") // {1,2,7}
	// Same cardinality (3) but 7 swapped for 9 -> A->B->A-style membership mutation
	// that count-equality alone would miss.
	second := []byte(`[
	  {"ligandId":1,"name":"flesinoxan","type":"Synthetic organic","approved":false},
	  {"ligandId":2,"name":"metitepine","type":"Synthetic organic","approved":false},
	  {"ligandId":9,"name":"newcomer","type":"Synthetic organic","approved":false}
	]`)
	f.setSequence(http.MethodGet, collURL("ligands"),
		fakeResp{status: http.StatusOK, body: first},
		fakeResp{status: http.StatusOK, body: second},
	)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (A->B->A set mutation)", comp.State)
	}
}

// --- BestEffort: total grew mid-walk ----------------------------------------

func TestRetrieve_SearchTotalGrew_Downgrades(t *testing.T) {
	f := newFakeDoer()
	first := []byte(`[
	  {"ligandId":1,"name":"flesinoxan","type":"Synthetic organic","approved":false},
	  {"ligandId":2,"name":"metitepine","type":"Synthetic organic","approved":false}
	]`)
	second := mustRead(t, "ligands_all.json") // 3 entries: grew under the walk
	f.setSequence(http.MethodGet, collURL("ligands"),
		fakeResp{status: http.StatusOK, body: first},
		fakeResp{status: http.StatusOK, body: second},
	)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (total grew mid-walk)", comp.State)
	}
}

// --- guard a: TRAILING-empty terminal listing total mutation ----------------

// The START listing reports {1,2,7}; the END re-list returns an EMPTY array. A
// terminal listing that mutates to fewer/empty rows MUST be observed by the
// stability latch and downgrade — not Complete on the start count.
func TestRetrieve_SearchTrailingEmptyListing_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.setSequence(http.MethodGet, collURL("ligands"),
		fakeResp{status: http.StatusOK, body: mustRead(t, "ligands_all.json")},
		fakeResp{status: http.StatusOK, body: []byte(`[]`)},
	)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (terminal empty listing mutated the total)", comp.State)
	}
}

// REGRESSION (finding 2): the END/terminal re-list must apply the SAME validation as
// the START. Here a `approved=true` search returns a CLEAN start ({7,approved:true}) but
// the terminal re-list returns the SAME id whose filtered field has FLIPPED to non-
// matching ({7,approved:null}). Pre-fix the END loop never re-checked the planned
// filters — it counted id 7 into the end set, the sets matched, and it Completed even
// though the terminal listing no longer verifies. With the fix the flipped end row is
// filter-violating -> extraneous/divergent -> downgrade.
func TestRetrieve_SearchTerminalFilterFlip_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.setSequence(http.MethodGet, ligandsApprovedTrueURL(),
		fakeResp{status: http.StatusOK, body: mustRead(t, "ligands_approved_clean.json")},
		fakeResp{status: http.StatusOK, body: mustRead(t, "ligands_approved_true_endflip.json")},
	)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(
		mustPlanSearch(t, c, contract.Filter{Field: "approved", Operator: "eq", Value: "true"}),
		noopGovernor(),
	)
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (terminal re-list row no longer satisfies the planned filter)", comp.State)
	}
}

// REGRESSION (finding 2, unkeyable end row): the START is clean and keyable, but the END
// re-list adds an UNKEYABLE row (no id field). Pre-fix the END loop silently dropped
// unkeyable rows (only `if row.id != ""` appended), so the start/end sets matched and it
// Completed despite an extraneous terminal row. With the fix an unkeyable end row is
// instability -> downgrade.
func TestRetrieve_SearchTerminalUnkeyableRow_Downgrades(t *testing.T) {
	f := newFakeDoer()
	start := mustRead(t, "ligands_all.json") // {1,2,7}
	// Same id set {1,2,7} PLUS an unkeyable row (no ligandId) -> the terminal listing is
	// not trustworthy even though the keyable subset is set-equal.
	end := []byte(`[
	  {"ligandId":1,"name":"flesinoxan","type":"Synthetic organic","approved":false},
	  {"ligandId":2,"name":"metitepine","type":"Synthetic organic","approved":false},
	  {"ligandId":7,"name":"ketanserin","type":"Synthetic organic","approved":true},
	  {"name":"mystery-no-id","type":"Synthetic organic","approved":false}
	]`)
	f.setSequence(http.MethodGet, collURL("ligands"),
		fakeResp{status: http.StatusOK, body: start},
		fakeResp{status: http.StatusOK, body: end},
	)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (unkeyable terminal row must not prove stability)", comp.State)
	}
}

// OVER-REJECTION GUARD (finding 2): a LEGITIMATE terminal re-list — same id set, filters
// still satisfied on every end row — must still Complete. The strengthened END validation
// must not downgrade a genuinely stable, still-verifying terminal listing.
func TestRetrieve_SearchTerminalStillVerifies_Completes(t *testing.T) {
	f := newFakeDoer()
	// Both the START and the END are the clean approved=true listing ({7,approved:true});
	// the END re-check finds the filter still holds -> stable -> Complete.
	f.setSequence(http.MethodGet, ligandsApprovedTrueURL(),
		fakeResp{status: http.StatusOK, body: mustRead(t, "ligands_approved_clean.json")},
		fakeResp{status: http.StatusOK, body: mustRead(t, "ligands_approved_clean.json")},
	)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(
		mustPlanSearch(t, c, contract.Filter{Field: "approved", Operator: "eq", Value: "true"}),
		noopGovernor(),
	)
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 1 {
		t.Fatalf("state/count = %v/%d, want Complete/1 (a still-verifying terminal listing must not be over-rejected)", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "ligand:7" {
		t.Fatalf("records = %v, want [ligand:7]", accessions(rs))
	}
}

// --- listing 404 (start) => UNKNOWN, never a false Complete(0,0) ------------

func TestRetrieve_SearchListing404_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusNotFound, nil, nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (404 listing is not an honest empty set)", comp.State)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("records = %d, want 0", len(rs.Records))
	}
}

// --- 204 / absent-count => UNKNOWN (NOT a confident Complete(0,0)) ----------

// A 204 on the END re-list means the terminal listing carries no authoritative
// total: the result must downgrade, never Complete(0,0). (The empty START listing
// IS an honest empty set and Completes; see TestRetrieve_EmptyListing_Complete0.)
func TestRetrieve_SearchTerminal204_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.setSequence(http.MethodGet, collURL("ligands"),
		fakeResp{status: http.StatusOK, body: mustRead(t, "ligands_all.json")},
		fakeResp{status: http.StatusNoContent},
	)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	// A 204 terminal listing is an honest empty listing (0 rows) while the start had
	// 3 -> set inequality -> downgrade (never a false Complete on the start count).
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (204 terminal listing shrank the set)", comp.State)
	}
}

// --- empty START listing -> honest Complete(0,0) ----------------------------

// OVER-REJECTION GUARD (finding 2): an EXPLICIT `[]` body (200) IS the source
// affirmatively saying "empty" — an authoritative empty listing that still
// Completes(0,0). The finding-2 downgrade applies to 204 / empty-BODY listings
// (no parseable array), NOT to a decoded empty array.
func TestRetrieve_EmptyListing_Complete0(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, []byte("[]"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 0 {
		t.Fatalf("state/count = %v/%d, want Complete/0", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("records = %d, want 0", len(rs.Records))
	}
}

// REGRESSION (finding 2): a 204 No Content on the START listing carries NO
// parseable listing => UNKNOWN count. Pre-fix this was treated as an authoritative
// empty set and returned Complete(0,0); it must downgrade to BestEffort instead.
func TestRetrieve_SearchStart204_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusNoContent, nil, nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (204 START listing has no authoritative count)", comp.State)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("records = %d, want 0", len(rs.Records))
	}
}

// REGRESSION (finding 2): a 200 with an EMPTY body (zero bytes, no JSON array) on
// the START listing is likewise UNKNOWN, not an authoritative empty set. Pre-fix it
// returned Complete(0,0); it must downgrade to BestEffort.
func TestRetrieve_SearchStartEmptyBody_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, []byte(""), nil)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (empty-body 200 START listing has no authoritative count)", comp.State)
	}
}

// REGRESSION (finding 1, null START): a 200 carrying a JSON `null` body is NOT an
// authoritative array — its count is UNKNOWN. Decoding `null` into []json.RawMessage
// yields a NIL slice with NO error, so pre-fix the START listing was treated as
// listed=true with 0 rows and returned Complete(0,0). A `null` body must be treated
// as listed=false / UNKNOWN and downgrade to BestEffort (never a false Complete(0,0)).
// (Contrast TestRetrieve_EmptyListing_Complete0: an explicit `[]` IS authoritative.)
func TestRetrieve_SearchStartNullBody_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, []byte("null"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (200 `null` START listing is not an authoritative array)", comp.State)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("records = %d, want 0", len(rs.Records))
	}
}

// REGRESSION (finding 1, null re-list both ends): BOTH the START and the END re-list
// return a 200 `null` body. Pre-fix each `null` decoded into []json.RawMessage as a
// NIL slice with NO error and was treated as an authoritative empty listing
// (listed=true, 0 rows): startSet=∅, endSet=∅, set-equal, startCount==endCount==0,
// fetched==0 -> Complete(0,0) — a false Complete over an entirely UNKNOWN response.
// A `null` body is not a parseable array; the START `null` must register listed=false
// / listingMissing -> downgrade. (Contrast TestRetrieve_EmptyListing_Complete0, where
// an explicit `[]` at both ends IS authoritative and Completes(0,0).)
func TestRetrieve_SearchNullRelistBothEnds_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.setSequence(http.MethodGet, collURL("ligands"),
		fakeResp{status: http.StatusOK, body: []byte("null")},
		fakeResp{status: http.StatusOK, body: []byte("null")},
	)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (a 200 `null` re-list is UNKNOWN, not an authoritative empty set -> no false Complete(0,0))", comp.State)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("records = %d, want 0", len(rs.Records))
	}
}

// REGRESSION (finding 2, listing trailing JSON): a listing body with a SECOND JSON
// value after the array (`[...]` followed by `[...]`) carries dropped bytes. Pre-fix
// json.Decoder.Decode read only the FIRST array and treated it as the whole listing,
// silently ignoring the trailing bytes — both a corrupted listing and a possible
// false Complete. The full body must be consumed: trailing JSON is a hard decode
// error that surfaces as a Retrieve error.
func TestRetrieve_SearchListingTrailingJSON_Errors(t *testing.T) {
	f := newFakeDoer()
	// A valid {1,2,7} array followed by a SECOND array: extra bytes after the listing.
	trailing := append(append([]byte(nil), mustRead(t, "ligands_all.json")...), []byte(`[{"ligandId":9}]`)...)
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, trailing, nil)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err == nil {
		t.Fatalf("expected a hard decode error on a listing body with trailing JSON; got comp=%v", comp.State)
	}
}

// REGRESSION (finding 2, by-id body trailing JSON): a by-id body with a SECOND JSON
// value after the object (`{...}{...}`) carries dropped bytes. Pre-fix canonicalizeJSON
// decoded only the FIRST object and stored it (could Complete), silently dropping the
// trailing bytes — hash impurity AND a false Complete. The full body must be consumed:
// trailing JSON is a hard decode error.
func TestRetrieve_GetBodyTrailingJSON_Errors(t *testing.T) {
	f := newFakeDoer()
	// ligand_1.json is a single object; append a SECOND object so the body has trailing JSON.
	trailing := append(append([]byte(nil), mustRead(t, "ligand_1.json")...), []byte(`{"error":"truncated"}`)...)
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, trailing, nil)
	c := newTestConnector(t, f)

	_, _, err := c.Retrieve(mustPlanGet(t, c, []string{"1"}), noopGovernor())
	if err == nil {
		t.Fatal("expected a hard decode error on a by-id body with trailing JSON")
	}
}

// OVER-REJECTION GUARD (finding 2, clean by-id body): a CLEAN single-object body with
// trailing WHITESPACE/newline (the common pretty-printed case) must still canonicalize
// and Complete — the EOF requirement tolerates trailing whitespace, only rejecting a
// second JSON VALUE. This guards the finding-2 fix from over-rejecting legitimate bodies.
func TestRetrieve_GetBodyTrailingWhitespace_Completes(t *testing.T) {
	f := newFakeDoer()
	clean := append(append([]byte(nil), mustRead(t, "ligand_1.json")...), []byte("\n  \t\n")...)
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, clean, nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanGet(t, c, []string{"1"}), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 1 {
		t.Fatalf("state/count = %v/%d, want Complete/1 (trailing whitespace must not be over-rejected)", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "ligand:1" {
		t.Fatalf("records = %v, want [ligand:1]", accessions(rs))
	}
}

// REGRESSION (finding 3): a search 400 (the source rejecting a planned filter Plan
// accepted) is CALLER-fixable => UnsatisfiableQuery (422). Pre-fix the 400 made the
// listing listed=false and silently downgraded to BestEffort.
func TestRetrieve_Search400_422(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, ligandsApprovedTrueURL(), http.StatusBadRequest, []byte(`{"error":"bad filter"}`), nil)
	c := newTestConnector(t, f)

	_, _, err := c.Retrieve(
		mustPlanSearch(t, c, contract.Filter{Field: "approved", Operator: "eq", Value: "true"}),
		noopGovernor(),
	)
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("search 400 error = %v, want UnsatisfiableQuery (422)", err)
	}
}

// --- empty get/resolve ids on a fresh Plan => 422 (already covered) ; the 204
// on a get id => non-200 skip => downgrade ----------------------------------

func TestRetrieve_Get204_NotStored_Downgrades(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, objURL("ligands", "1"), http.StatusOK, mustRead(t, "ligand_1.json"), nil)
	f.set(http.MethodGet, objURL("ligands", "2"), http.StatusNoContent, nil, nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanGet(t, c, []string{"1", "2"}), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (204 body absent, not stored)", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records = %d, want 1", len(rs.Records))
	}
}

// --- out-of-order listing forced-sort ---------------------------------------

func TestRetrieve_OutOfOrderListing_ForcedSort(t *testing.T) {
	f := newFakeDoer()
	// ligands_all.json is intentionally out of id order ({2,1,7}); the connector must
	// emit them sorted by composite accession.
	f.set(http.MethodGet, collURL("ligands"), http.StatusOK, mustRead(t, "ligands_all.json"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want Complete", comp.State)
	}
	want := []string{"ligand:1", "ligand:2", "ligand:7"}
	for i, w := range want {
		if rs.Records[i].SourceAccession != w {
			t.Fatalf("record[%d] = %q, want %q (forced sort failed)", i, rs.Records[i].SourceAccession, w)
		}
	}
}

// --- throttle (429) then success --------------------------------------------

func TestRetrieve_ThrottleThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	// The listing 429s once (Retry-After: 0 so the test is fast) then succeeds.
	f.setSequence(http.MethodGet, collURL("ligands"),
		fakeResp{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "0"}},
		fakeResp{status: http.StatusOK, body: mustRead(t, "ligands_all.json")},
	)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want Complete (throttle should retry, not fail)", comp.State)
	}
}

// --- upstream 500 is a hard error -------------------------------------------

func TestRetrieve_Upstream500_Errors(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, collURL("ligands"), http.StatusInternalServerError, nil, nil)
	c := newTestConnector(t, f)
	_, _, err := c.Retrieve(mustPlanSearch(t, c), noopGovernor())
	if err == nil {
		t.Fatal("expected hard error on upstream 500")
	}
}

// --- key-order determinism: shuffled body hashes identically ----------------

func TestNormalize_KeyOrderDeterministic(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())

	canonA, err := canonicalizeJSON(mustRead(t, "ligand_2.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	canonB, err := canonicalizeJSON(mustRead(t, "ligand_2_shuffled.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if string(canonA) != string(canonB) {
		t.Fatalf("canonicalized Raw differs by key order:\nA=%s\nB=%s", canonA, canonB)
	}

	rsA := contract.RecordSet{SourceID: sourceID, Records: []contract.RawRecord{{SourceAccession: "ligand:2", Raw: canonA}}}
	rsB := contract.RecordSet{SourceID: sourceID, Records: []contract.RawRecord{{SourceAccession: "ligand:2", Raw: canonB}}}
	nrA, err := c.Normalize(rsA)
	if err != nil {
		t.Fatalf("Normalize A: %v", err)
	}
	nrB, err := c.Normalize(rsB)
	if err != nil {
		t.Fatalf("Normalize B: %v", err)
	}
	hA := canon.HashBytes(nrA.Records[0].SourceNative)
	hB := canon.HashBytes(nrB.Records[0].SourceNative)
	if hA != hB {
		t.Fatalf("normalized hash differs by source key order: %s vs %s", hA, hB)
	}
}

// --- Normalize projects stable fields + imposes order -----------------------

func TestNormalize_ProjectsAndSorts(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	c7, _ := canonicalizeJSON(mustRead(t, "ligand_7.json"))
	c1, _ := canonicalizeJSON(mustRead(t, "ligand_1.json"))
	rs := contract.RecordSet{
		SourceID: sourceID,
		Records: []contract.RawRecord{
			{SourceAccession: "ligand:7", Raw: c7},
			{SourceAccession: "ligand:1", Raw: c1},
		},
	}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if nr.SchemaVersion != schemaVersion {
		t.Fatalf("schema version = %q, want %q", nr.SchemaVersion, schemaVersion)
	}
	// Sorted by SourceAccession regardless of input order.
	if nr.Records[0].SourceAccession != "ligand:1" || nr.Records[1].SourceAccession != "ligand:7" {
		t.Fatalf("Normalize did not impose sort: %q,%q", nr.Records[0].SourceAccession, nr.Records[1].SourceAccession)
	}
	if got := nr.Records[1].Fields["name"]; got != "ketanserin" {
		t.Fatalf("name = %v, want ketanserin", got)
	}
	if got := nr.Records[1].Fields["approved"]; got != true {
		t.Fatalf("approved = %v, want true", got)
	}
	if got := nr.Records[1].Fields["kind"]; got != "ligand" {
		t.Fatalf("kind = %v, want ligand", got)
	}
	if nr.Records[1].LogicalID != sourceID+":ligand:7" {
		t.Fatalf("logical id = %q", nr.Records[1].LogicalID)
	}
}

// --- end-to-end hash purity: throttled walk hashes identically to a clean one ---

func TestRetrieve_HashPurity_ThrottleVsClean(t *testing.T) {
	clean := newFakeDoer()
	clean.set(http.MethodGet, collURL("ligands"), http.StatusOK, mustRead(t, "ligands_all.json"), nil)
	cClean := newTestConnector(t, clean)
	rsClean, compClean, err := cClean.Retrieve(mustPlanSearch(t, cClean), noopGovernor())
	if err != nil {
		t.Fatalf("clean Retrieve: %v", err)
	}
	nrClean, err := cClean.Normalize(rsClean)
	if err != nil {
		t.Fatalf("clean Normalize: %v", err)
	}

	throttled := newFakeDoer()
	throttled.setSequence(http.MethodGet, collURL("ligands"),
		fakeResp{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "0"}},
		fakeResp{status: http.StatusOK, body: mustRead(t, "ligands_all.json")},
	)
	cThrottled := newTestConnector(t, throttled)
	rsThrottled, compThrottled, err := cThrottled.Retrieve(mustPlanSearch(t, cThrottled), noopGovernor())
	if err != nil {
		t.Fatalf("throttled Retrieve: %v", err)
	}
	nrThrottled, err := cThrottled.Normalize(rsThrottled)
	if err != nil {
		t.Fatalf("throttled Normalize: %v", err)
	}

	if compClean.State != contract.CompleteState || compThrottled.State != contract.CompleteState {
		t.Fatalf("states = %v/%v, want Complete/Complete", compClean.State, compThrottled.State)
	}
	if len(nrClean.Records) != len(nrThrottled.Records) {
		t.Fatalf("record counts differ: clean=%d throttled=%d", len(nrClean.Records), len(nrThrottled.Records))
	}
	for i := range nrClean.Records {
		acc := nrClean.Records[i].SourceAccession
		if nrThrottled.Records[i].SourceAccession != acc {
			t.Fatalf("record[%d] accession differs: clean=%q throttled=%q (sort not imposed)", i, acc, nrThrottled.Records[i].SourceAccession)
		}
		hClean := canon.HashBytes(nrClean.Records[i].SourceNative)
		hThrottled := canon.HashBytes(nrThrottled.Records[i].SourceNative)
		if hClean != hThrottled {
			t.Fatalf("hash purity broken for %q: clean=%s throttled=%s (a transient leaked into Raw)", acc, hClean, hThrottled)
		}
	}
}

// --- FilterSemantics hash is stable + over ordered slice --------------------

func TestFilterSemantics_Stable(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	s1 := c.FilterSemantics()
	s2 := c.FilterSemantics()
	if s1.Hash != s2.Hash {
		t.Fatalf("semantics hash not stable: %s vs %s", s1.Hash, s2.Hash)
	}
	if s1.Hash == "" {
		t.Fatal("semantics hash empty")
	}
	// kind selector + 4 rules.
	if len(s1.Fields) != 5 || s1.Fields[0].Name != "kind" {
		t.Fatalf("fields = %+v, want [kind type name approved immuno]", s1.Fields)
	}
}

// --- spec validates --------------------------------------------------------

func TestSpec_Validate(t *testing.T) {
	s := testSpec(true)
	s.Domain = "pharmacology"
	s.Maturity = "L2"
	s.Auth = "none"
	s.UpstreamLimit = upstreamLimit()
	s.License = copyleftLicense()
	s.Outputs = []string{"json"}
	s.Manifest = manifestSpec()
	s.Plugin = "connectors/gtopdb/gtopdb.go"
	if err := s.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got := s.Posture(); got != contract.CopyleftIsolated {
		t.Fatalf("posture = %v, want CopyleftIsolated", got)
	}
}

// --- small test helpers -----------------------------------------------------

func accessions(rs contract.RecordSet) []string {
	out := make([]string, 0, len(rs.Records))
	for _, r := range rs.Records {
		out = append(out, r.SourceAccession)
	}
	return out
}
