package monarch

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// These regression tests pin three codex-verified determinism findings. Each reproduces
// the EXACT failing scenario and asserts the CORRECTED behavior (BestEffort / 422 where
// the pre-fix code produced a false Complete). They are constructed to FAIL on the
// pre-fix connector and pass only after the fix.

// --- Finding 1 (CLASS A): trailing empty-page total mutation ----------------

// TestRegression_TrailingEmptyPageTotalMutationDowngrades reproduces the CLASS A bug:
// page0 (200) reports total=2 with 2 records; the drain page (200, offset=2) reports a
// MUTATED total=3 with an EMPTY items list. Pre-fix the empty-page break fired BEFORE the
// whole-walk total-stability latch observed the terminal page's total, so the walk falsely
// Completed(2,2). The fix latches totalMutated when the terminal empty page reports a
// KNOWN total that differs from page-0's total, so the result must downgrade to BestEffort
// naming the mutation.
func TestRegression_TrailingEmptyPageTotalMutationDowngrades(t *testing.T) {
	f := newFakeDoer()
	// page0: total=2 with 2 records [a,b] (a FULL page at pageSize=2, so the walk drains).
	f.set("GET", assocURL(subjectParams(), 0, 2), 200,
		envelope(2, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	// drain page: 200 with a MUTATED total=3 and NO items. The count that changed (2->3) is
	// reported ONLY on this trailing empty page.
	f.set("GET", assocURL(subjectParams(), 2, 2), 200, envelope(3))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a total that mutates ONLY on the trailing empty page must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected the 2 fetched records still present, got %d", len(rs.Records))
	}
}

// TestRegression_TrailingEmpty404PageStillCompletes is the GUARD that the CLASS A fix did
// NOT over-fire: a 404 (or any unknown-total) terminal page is the HONEST end-of-list
// signal and carries no authoritative total, so it must NOT trip the mutation latch. Here
// page0 (200) total=2 with [a,b] and the drain page (offset=2) 404s -> the walk must still
// Complete(2,2), not falsely downgrade.
func TestRegression_TrailingEmpty404PageStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, 2), 200,
		envelope(2, loadFixture(t, "assoc_a.json"), loadFixture(t, "assoc_b.json")))
	f.set("GET", assocURL(subjectParams(), 2, 2), 404, []byte(`{"detail":"no more"}`))
	c, err := New(specWithPageSize(2), f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := retrievePlan(t, c, searchQuery())

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("a 404 terminal page (unknown total) must not trip the mutation latch; expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
}

// --- Finding 2 (CLASS B): search rows not verified against planned filters ---

// TestRegression_ExtraneousSubjectRowDowngrades reproduces the CLASS B bug: the query
// anchors on subject=MONDO:0007739 and the body reports total=1, but the single returned
// association's subject is MONDO:OTHER (an extraneous row that does NOT satisfy the planned
// filter). Pre-fix the row was appended and counted, so fetched=1 == total=1 falsely
// Completed(1,1). The fix verifies each row against the planned filters, SKIPS the
// extraneous row (it must not backfill the missing matching row), and downgrades to
// BestEffort.
func TestRegression_ExtraneousSubjectRowDowngrades(t *testing.T) {
	f := newFakeDoer()
	// total=1, but the single row's subject is MONDO:OTHER (the query asked subject=MONDO:0007739).
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200,
		envelope(1, loadFixture(t, "assoc_wrong_subject.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an extraneous row not matching the planned subject filter must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.State == contract.CompleteState {
		t.Fatal("an extraneous (filter-violating) row must NEVER backfill a false Complete")
	}
	if len(rs.Records) != 0 {
		t.Fatalf("the extraneous row must be skipped (not stored), got %d records", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "extraneous") && !strings.Contains(comp.Reason, "matching the planned filters") {
		t.Fatalf("reason should name the extraneous/filter mismatch, got %q", comp.Reason)
	}
}

// TestRegression_ExtraneousPredicateRowDowngrades exercises a NON-anchor planned filter
// (predicate): the query is subject=MONDO:0007739 AND predicate=biolink:has_phenotype, and
// the body reports total=1 with a row whose subject matches but whose predicate is
// biolink:treats. The predicate filter the plan encoded must also be verified, so the row
// is extraneous -> BestEffort.
func TestRegression_ExtraneousPredicateRowDowngrades(t *testing.T) {
	wrongPred := withField(t, "assoc_a.json", "predicate", "biolink:treats")
	params := map[string]string{"subject": "MONDO:0007739", "predicate": "biolink:has_phenotype"}
	f := newFakeDoer()
	f.set("GET", assocURL(params, 0, thePageSize), 200, envelope(1, wrongPred))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "monarch", Operation: "search",
		Filters: []contract.Filter{
			{Field: "subject", Operator: "eq", Value: "MONDO:0007739"},
			{Field: "predicate", Operator: "eq", Value: "biolink:has_phenotype"},
		},
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a row violating the planned predicate filter must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("the predicate-mismatch row must be skipped, got %d records", len(rs.Records))
	}
}

// TestRegression_MatchingRowStillCompletes is the GUARD that the CLASS B verification does
// NOT reject a legitimately-matching row: subject=MONDO:0007739, total=1, the single row's
// subject IS MONDO:0007739 -> Complete(1,1).
func TestRegression_MatchingRowStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200,
		envelope(1, loadFixture(t, "assoc_a.json")))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a row matching the planned subject filter must Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected the matching record stored, got %d", len(rs.Records))
	}
}

// --- Finding 3 (EMPTY GET IDS): empty get/resolve id list -> 422 -------------

// TestRegression_EmptyGetIDListIsUnsatisfiable reproduces the EMPTY-GET-IDS bug:
// Plan({Operation:"get", IDs:nil}) must NOT yield a Plan with empty IDs that Retrieve then
// routes to an unfiltered /association search (where an unfiltered body total=1 could
// Complete(1,1) for a request that named NO ids). The fix rejects the empty id list as
// UnsatisfiableQuery (422) at Plan time.
func TestRegression_EmptyGetIDListIsUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, op := range []string{"get", "resolve"} {
		_, err := c.Plan(contract.NormalizedQuery{SourceID: "monarch", Operation: op, IDs: nil})
		if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("%s with an empty id list must wrap ErrUnsatisfiableQuery (=> 422), got %v", op, err)
		}
	}
	// An all-whitespace id list is likewise unsatisfiable (no real id named).
	if _, err := c.Plan(contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{"   ", "\t"}}); err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("get with an all-whitespace id list must wrap ErrUnsatisfiableQuery (=> 422), got %v", err)
	}
}

// TestRegression_EmptyGetNeverRoutesToSearch proves the consequence the 422 prevents: an
// empty-IDs get plan, if it had been allowed through, would have hit the unfiltered
// /association walk. We assert Plan rejects it so Retrieve is never reached and the fake
// /association route is never called.
func TestRegression_EmptyGetNeverRoutesToSearch(t *testing.T) {
	f := newFakeDoer()
	// Register an unfiltered association page so that, IF the buggy path were taken, it
	// would Complete(1,1). The 422 must short-circuit before any such call.
	f.set("GET", assocURL(map[string]string{}, 0, thePageSize), 200,
		envelope(1, loadFixture(t, "assoc_a.json")))
	c := newConn(t, f)

	if _, err := c.Plan(contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{}}); err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("empty get id list must be rejected at Plan as 422, got %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan must never call upstream; got %d calls", f.callCount())
	}
}

// --- Finding 1 (DEFENSE-IN-DEPTH): empty-ids/empty-params replayed plan -> 422 ---

// storedPlan hand-builds a contract.Plan carrying a connector-private planSteps payload,
// simulating a STORED/replayed plan that executes through Retrieve WITHOUT re-running Plan.
// This is the ONLY way to exercise the Retrieve-layer dispatch guard, because Plan itself
// rejects an empty-ids get before a plan is ever produced.
func storedPlan(t *testing.T, st planSteps) contract.Plan {
	t.Helper()
	steps, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("storedPlan: marshal steps: %v", err)
	}
	return contract.Plan{
		SourceID: "monarch",
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginateOffset,
			ReconcileCount: true,
			PageSize:       thePageSize,
		},
		Steps: steps,
	}
}

// TestRegression_ReplayedEmptyIDsEmptyParamsPlanIsUnsatisfiable reproduces the
// DEFENSE-IN-DEPTH gap: a stored/replayed get plan with empty IDs AND empty AssocParams
// ({"ids":[],"assoc_params":[],...}) replays through Retrieve WITHOUT re-running Plan. Pre-fix
// Retrieve dispatched solely on len(IDs)>0, so this plan fell through to retrieveSearch with
// empty params and an UNFILTERED /association walk could Complete(1,1) for a request that named
// NO ids. The fix makes Retrieve dispatch 3-way and return UnsatisfiableQuery (422) when the
// plan carries neither ids nor search params.
func TestRegression_ReplayedEmptyIDsEmptyParamsPlanIsUnsatisfiable(t *testing.T) {
	f := newFakeDoer()
	// Register an UNFILTERED association page so that, IF the buggy fall-through were taken,
	// retrieveSearch would Complete(1,1). The 422 must short-circuit before any such call.
	f.set("GET", assocURL(map[string]string{}, 0, thePageSize), 200,
		envelope(1, loadFixture(t, "assoc_a.json")))
	c := newConn(t, f)

	// A replayed get plan: empty ids, empty params, snapshotted page size/reconcile.
	p := storedPlan(t, planSteps{IDs: []string{}, AssocParams: []kv{}, PageSize: thePageSize, Reconcile: true})

	rs, comp, err := c.Retrieve(p, noGov())
	// On an error return the completeness is ignored by callers (the contract zero value of
	// Completeness is CompleteState=iota=0, so it is meaningless without err==nil). The
	// load-bearing assertions are: (a) the error wraps ErrUnsatisfiableQuery (=> 422), and
	// (b) NO upstream call fired — proving the unfiltered /association walk never ran.
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a replayed empty-ids/empty-params plan must surface UnsatisfiableQuery (=> 422), got err=%v comp=%+v records=%d", err, comp, len(rs.Records))
	}
	if f.callCount() != 0 {
		t.Fatalf("Retrieve must not call upstream for a no-target plan; got %d calls (the unfiltered /association walk must never fire)", f.callCount())
	}
}

// TestRegression_ReplayedNilIDsNilParamsPlanIsUnsatisfiable is the same gap with nil (rather
// than empty) slices — the form a JSON plan with the omitempty fields ENTIRELY ABSENT decodes
// to ({} -> IDs==nil, AssocParams==nil). It must also be rejected at the Retrieve layer.
func TestRegression_ReplayedNilIDsNilParamsPlanIsUnsatisfiable(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", assocURL(map[string]string{}, 0, thePageSize), 200,
		envelope(1, loadFixture(t, "assoc_a.json")))
	c := newConn(t, f)
	// {} decodes to a planSteps with nil IDs and nil AssocParams (both omitempty).
	p := contract.Plan{SourceID: "monarch", Steps: []byte(`{}`)}

	_, comp, err := c.Retrieve(p, noGov())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a replayed plan with absent ids+params must surface UnsatisfiableQuery (=> 422), got err=%v comp=%+v", err, comp)
	}
	if f.callCount() != 0 {
		t.Fatalf("Retrieve must not call upstream for a {} plan; got %d calls", f.callCount())
	}
}

// TestRegression_ReplayedSearchOnlyPlanStillCompletes is the OVER-REJECTION GUARD for the
// Finding-1 dispatch change: a stored plan carrying ONLY association params (no ids) — the
// normal search shape — must STILL route to retrieveSearch and Complete. This proves the new
// 3-way dispatch did not break the legitimate search-only replay path.
func TestRegression_ReplayedSearchOnlyPlanStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200,
		envelope(1, loadFixture(t, "assoc_a.json")))
	c := newConn(t, f)
	p := storedPlan(t, planSteps{
		AssocParams: []kv{{K: "subject", V: "MONDO:0007739"}},
		PageSize:    thePageSize, Reconcile: true,
	})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a search-only replayed plan must still Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected the matching record stored, got %d", len(rs.Records))
	}
}

// TestRegression_SearchHonorsPlanReconcileNotLiveConfig proves Retrieve gates Complete on the
// plan-snapshotted st.Reconcile, NOT the connector's live c.reconcile. monarchSpec() builds a
// connector with reconcile ON, so a plan snapshotted with Reconcile:false (a stored plan from a
// reconcile-disabled config) replayed through it must HONOR THE PLAN and downgrade to BestEffort.
// Pre-fix, retrieveSearch read live c.reconcile (true) and falsely Completed(1,1) — the bug.
func TestRegression_SearchHonorsPlanReconcileNotLiveConfig(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 200,
		envelope(1, loadFixture(t, "assoc_a.json")))
	c := newConn(t, f) // live reconcile ON
	p := storedPlan(t, planSteps{
		AssocParams: []kv{{K: "subject", V: "MONDO:0007739"}},
		PageSize:    thePageSize, Reconcile: false, // the PLAN disabled reconciliation
	})
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("search Retrieve must honor the plan's Reconcile:false (not live c.reconcile=true) and downgrade, got %s (%s)", comp.State, comp.Reason)
	}
}

// TestRegression_GetHonorsPlanReconcileNotLiveConfig is the same plan-snapshot-fidelity guard on
// the get/resolve path (retrieveByID).
func TestRegression_GetHonorsPlanReconcileNotLiveConfig(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", entityURL("MONDO:0007739"), 200, loadFixture(t, "entity_mondo.json"))
	c := newConn(t, f) // live reconcile ON
	p := storedPlan(t, planSteps{IDs: []string{"MONDO:0007739"}, PageSize: thePageSize, Reconcile: false})
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("get Retrieve must honor the plan's Reconcile:false (not live c.reconcile=true) and downgrade, got %s (%s)", comp.State, comp.Reason)
	}
}

// TestRegression_ReplayedIDsOnlyPlanStillCompletes is the second OVER-REJECTION GUARD: a stored
// plan carrying ONLY ids (a normal get) must STILL route to retrieveByID and Complete.
func TestRegression_ReplayedIDsOnlyPlanStillCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", entityURL("MONDO:0007739"), 200, loadFixture(t, "entity_mondo.json"))
	c := newConn(t, f)
	p := storedPlan(t, planSteps{IDs: []string{"MONDO:0007739"}, PageSize: thePageSize, Reconcile: true})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("an ids-only replayed plan must still Complete(1,1), got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected the entity record stored, got %d", len(rs.Records))
	}
}

// --- Finding 2 (400 -> 422 misrouting): a 400 is caller-fixable, not an outage ---

// TestRegression_Association400IsUnsatisfiable reproduces the CLASS B-ish misrouting on the
// ASSOCIATION path: Monarch returns HTTP 400 (an invalid filter value Plan accepted). Pre-fix
// the generic unexpected-status path mapped it to an OutcomeFailed hard error (500-class). The
// fix recognizes 400 and surfaces UnsatisfiableQuery (=> 422), reporting the Governor outcome
// as SUCCESS (a rejected request is not a breaker trip).
func TestRegression_Association400IsUnsatisfiable(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 400, []byte(`{"detail":"invalid filter value"}`))
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("an association 400 must surface UnsatisfiableQuery (=> 422), got %v", err)
	}
	if rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 400 is caller-fixable (not an outage); the Governor must NOT see OutcomeFailed (no breaker trip)")
	}
	if !rg.saw(contract.OutcomeSuccess) {
		t.Fatal("a 400 must report the Governor outcome as OutcomeSuccess (the request completed; it was just rejected as malformed)")
	}
}

// TestRegression_Entity400IsUnsatisfiable reproduces the misrouting on the ENTITY get path: a
// caller-supplied, malformed-but-nonblank entity id elicits HTTP 400. Pre-fix this was an
// OutcomeFailed hard error (or a silent skip); the fix surfaces UnsatisfiableQuery (=> 422)
// with the Governor outcome reported as SUCCESS.
func TestRegression_Entity400IsUnsatisfiable(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", entityURL("MONDO:not a valid id"), 400, []byte(`{"detail":"malformed id"}`))
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "monarch", Operation: "get", IDs: []string{"MONDO:not a valid id"}})

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil || !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("an entity-get 400 on a caller-supplied id must surface UnsatisfiableQuery (=> 422), got %v", err)
	}
	if rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 400 on a caller-supplied id is caller-fixable; the Governor must NOT see OutcomeFailed")
	}
	if !rg.saw(contract.OutcomeSuccess) {
		t.Fatal("a 400 must report the Governor outcome as OutcomeSuccess")
	}
}

// TestRegression_500StillFailsAsOutage is the OVER-REJECTION GUARD for the Finding-2 change:
// the 400 special-case must NOT swallow a genuine 5xx outage. A 500 must STILL surface as a
// hard error and the Governor must STILL see OutcomeFailed (a breaker trip), and it must NOT be
// reclassified as a 422.
func TestRegression_500StillFailsAsOutage(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", assocURL(subjectParams(), 0, thePageSize), 500, nil)
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	_, _, err := c.Retrieve(p, rg.governor())
	if err == nil {
		t.Fatal("a 5xx must still surface as a hard error")
	}
	if errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatal("a 5xx outage must NOT be reclassified as UnsatisfiableQuery (it is a transient outage, not caller-fixable)")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("a 5xx must still report OutcomeFailed (breaker trip)")
	}
}

// withField loads an association fixture and rewrites one top-level field, returning the
// re-serialized JSON. Used to synthesize a row that violates a single planned filter.
func withField(t *testing.T, file, key, value string) []byte {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(loadFixture(t, file), &obj); err != nil {
		t.Fatalf("withField: unmarshal %q: %v", file, err)
	}
	obj[key] = value
	return mustJSON(obj)
}
