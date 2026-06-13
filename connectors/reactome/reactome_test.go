package reactome

import (
	"errors"
	"net/http"
	"testing"

	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// registerEntities wires the three reference entity bodies + the version endpoint.
func registerEntities(f *fakeDoer) {
	f.set(http.MethodGet, versionURL(), http.StatusOK, []byte("96"), nil)
	f.set(http.MethodGet, queryURL("R-HSA-68886"), http.StatusOK, loadEntity68886(), nil)
	f.set(http.MethodGet, queryURL("R-HSA-1640170"), http.StatusOK, loadEntity1640170(), nil)
	f.set(http.MethodGet, queryURL("R-HSA-109581"), http.StatusOK, loadEntity109581(), nil)
}

var (
	cached68886, cached1640170, cached109581 []byte
)

func loadEntity68886() []byte   { return cached68886 }
func loadEntity1640170() []byte { return cached1640170 }
func loadEntity109581() []byte  { return cached109581 }

func TestMain(m *testing.M) {
	// Read fixtures once into package-level caches so helpers stay test-free.
	cached68886 = mustReadStatic("entity_R-HSA-68886.json")
	cached1640170 = mustReadStatic("entity_R-HSA-1640170.json")
	cached109581 = mustReadStatic("entity_R-HSA-109581.json")
	m.Run()
}

func mustReadStatic(name string) []byte {
	b, err := readFixture(name)
	if err != nil {
		panic(err)
	}
	return b
}

// planSearch / planGet build a plan via the public API (Plan never hits upstream).
func planSearch(t *testing.T, c *Connector, filters ...contract.Filter) contract.Plan {
	t.Helper()
	p, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "search", Filters: filters})
	if err != nil {
		t.Fatalf("Plan(search): %v", err)
	}
	return p
}

func planGet(t *testing.T, c *Connector, ids ...string) contract.Plan {
	t.Helper()
	p, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: ids})
	if err != nil {
		t.Fatalf("Plan(get): %v", err)
	}
	return p
}

// --- Complete reconcile -----------------------------------------------------

func TestRetrieve_SearchComplete(t *testing.T) {
	f := newFakeDoer()
	listing := mustRead(t, "top_9606.json")
	f.set(http.MethodGet, topURL("9606"), http.StatusOK, listing, nil)
	registerEntities(f)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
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
	if rs.SourceVersion != "96" {
		t.Fatalf("source version = %q, want 96", rs.SourceVersion)
	}
	// Imposed sort by stId.
	want := []string{"R-HSA-109581", "R-HSA-1640170", "R-HSA-68886"}
	for i, w := range want {
		if rs.Records[i].SourceAccession != w {
			t.Fatalf("record[%d] = %q, want %q (sort not imposed)", i, rs.Records[i].SourceAccession, w)
		}
	}
}

func TestRetrieve_GetComplete(t *testing.T) {
	f := newFakeDoer()
	registerEntities(f)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(planGet(t, c, "R-HSA-68886", "R-HSA-1640170"), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want Complete", comp.State)
	}
	if comp.ReconciledCount != 2 {
		t.Fatalf("count = %d, want 2", comp.ReconciledCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("records = %d, want 2", len(rs.Records))
	}
}

// --- get/resolve dedup + missing --------------------------------------------

func TestRetrieve_GetDedup(t *testing.T) {
	f := newFakeDoer()
	registerEntities(f)
	c := newTestConnector(t, f)

	// Same id twice -> deduped to one authoritative id, one record, Complete(1,1).
	rs, comp, err := c.Retrieve(planGet(t, c, "R-HSA-68886", "R-HSA-68886"), noopGovernor())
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

func TestRetrieve_GetMissing404Downgrades(t *testing.T) {
	f := newFakeDoer()
	registerEntities(f)
	f.set(http.MethodGet, queryURL("R-HSA-999999"), http.StatusNotFound, nil, nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(planGet(t, c, "R-HSA-68886", "R-HSA-999999"), noopGovernor())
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

// --- caller-fixable 422s (blank / malformed id) -----------------------------

func TestPlan_BlankID_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{"  "}})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank id error = %v, want UnsatisfiableQuery (422)", err)
	}
}

func TestPlan_MalformedID_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	for _, bad := range []string{"68886", "R-HSA", "HSA-68886", "r-hsa-68886", "R-HSA-abc"} {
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

func TestPlan_MalformedSpecies_422(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID:  sourceID,
		Operation: "search",
		Filters:   []contract.Filter{{Field: "species", Operator: "eq", Value: "human"}},
	})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("malformed species error = %v, want UnsatisfiableQuery (422)", err)
	}
}

func TestPlan_NoUpstreamCalls(t *testing.T) {
	f := newFakeDoer()
	c := newTestConnector(t, f)
	_ = planSearch(t, c)
	_ = planGet(t, c, "R-HSA-68886")
	if f.callCount() != 0 {
		t.Fatalf("Plan made %d upstream calls, want 0", f.callCount())
	}
}

// --- BestEffort downgrades: unknown total (reconcile off) -------------------

func TestRetrieve_ReconcileOff_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, topURL("9606"), http.StatusOK, mustRead(t, "top_9606.json"), nil)
	registerEntities(f)
	c, err := New(testSpec(false), f) // reconcile disabled
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (reconcile disabled)", comp.State)
	}
}

// --- BestEffort: shortfall (a listed entity 404s) ---------------------------

func TestRetrieve_SearchShortfall_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, topURL("9606"), http.StatusOK, mustRead(t, "top_9606.json"), nil)
	f.set(http.MethodGet, versionURL(), http.StatusOK, []byte("96"), nil)
	f.set(http.MethodGet, queryURL("R-HSA-68886"), http.StatusOK, loadEntity68886(), nil)
	f.set(http.MethodGet, queryURL("R-HSA-1640170"), http.StatusOK, loadEntity1640170(), nil)
	// R-HSA-109581 is in the listing but 404s on query -> shortfall.
	f.set(http.MethodGet, queryURL("R-HSA-109581"), http.StatusNotFound, nil, nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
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

func TestRetrieve_SearchMutatedSet_BestEffort(t *testing.T) {
	f := newFakeDoer()
	// First listing: {68886, 1640170, 109581}. Second listing: same cardinality (3)
	// but 109581 swapped for a different id -> A->B->A-style membership mutation
	// that count-equality alone would miss.
	first := mustRead(t, "top_9606.json")
	second := []byte(`[
	  {"stId": "R-HSA-68886"},
	  {"stId": "R-HSA-1640170"},
	  {"stId": "R-HSA-69620"}
	]`)
	f.setSequence(http.MethodGet, topURL("9606"),
		fakeResp{status: http.StatusOK, body: first},
		fakeResp{status: http.StatusOK, body: second},
	)
	registerEntities(f)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (A->B->A set mutation)", comp.State)
	}
}

// --- BestEffort: total mutated by cardinality -------------------------------

func TestRetrieve_SearchTotalGrew_BestEffort(t *testing.T) {
	f := newFakeDoer()
	first := []byte(`[{"stId":"R-HSA-68886"},{"stId":"R-HSA-1640170"}]`)
	second := mustRead(t, "top_9606.json") // 3 entries: grew under the walk
	f.setSequence(http.MethodGet, topURL("9606"),
		fakeResp{status: http.StatusOK, body: first},
		fakeResp{status: http.StatusOK, body: second},
	)
	registerEntities(f)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (total grew mid-walk)", comp.State)
	}
}

// --- empty listing -> honest Complete(0,0) ----------------------------------

func TestRetrieve_EmptyListing_Complete0(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, topURL("9606"), http.StatusOK, []byte("[]"), nil)
	f.set(http.MethodGet, versionURL(), http.StatusOK, []byte("96"), nil)
	c := newTestConnector(t, f)
	rs, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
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

// --- key-order determinism: shuffled body hashes identically ----------------

func TestNormalize_KeyOrderDeterministic(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())

	canonA, err := canonicalizeJSON(mustRead(t, "entity_R-HSA-68886.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	canonB, err := canonicalizeJSON(mustRead(t, "entity_R-HSA-68886_shuffled.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if string(canonA) != string(canonB) {
		t.Fatalf("canonicalized Raw differs by key order:\nA=%s\nB=%s", canonA, canonB)
	}

	rsA := contract.RecordSet{SourceID: sourceID, Records: []contract.RawRecord{{SourceAccession: "R-HSA-68886", Raw: canonA}}}
	rsB := contract.RecordSet{SourceID: sourceID, Records: []contract.RawRecord{{SourceAccession: "R-HSA-68886", Raw: canonB}}}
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

// --- out-of-order page forced-sort ------------------------------------------

func TestRetrieve_OutOfOrderListing_ForcedSort(t *testing.T) {
	f := newFakeDoer()
	// Listing intentionally out of stId order.
	scrambled := []byte(`[
	  {"stId": "R-HSA-1640170"},
	  {"stId": "R-HSA-68886"},
	  {"stId": "R-HSA-109581"}
	]`)
	f.set(http.MethodGet, topURL("9606"), http.StatusOK, scrambled, nil)
	registerEntities(f)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want Complete", comp.State)
	}
	want := []string{"R-HSA-109581", "R-HSA-1640170", "R-HSA-68886"}
	for i, w := range want {
		if rs.Records[i].SourceAccession != w {
			t.Fatalf("record[%d] = %q, want %q (forced sort failed)", i, rs.Records[i].SourceAccession, w)
		}
	}
}

// --- throttle (429) then success --------------------------------------------

func TestRetrieve_ThrottleThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, topURL("9606"), http.StatusOK, mustRead(t, "top_9606.json"), nil)
	registerEntities(f)
	// One entity 429s once (with Retry-After: 0 so the test is fast) then succeeds.
	f.setSequence(http.MethodGet, queryURL("R-HSA-68886"),
		fakeResp{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "0"}},
		fakeResp{status: http.StatusOK, body: loadEntity68886()},
	)
	c := newTestConnector(t, f)
	_, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want Complete (throttle should retry, not fail)", comp.State)
	}
}

// --- end-to-end hash purity: a throttled walk hashes identically to a clean one ---

// TestRetrieve_HashPurity_ThrottleVsClean pins HASH PURITY (shared rule invariant 1)
// across the FULL Retrieve->Normalize path: the per-record canon.HashBytes(SourceNative)
// must be byte-identical between a clean run and a run where one entity 429s (with a
// Retry-After header) before succeeding. If any transient — retry count, Retry-After
// duration, or a response header — ever leaked into the stored Raw, the two hashes
// would diverge and this test would fail. TestRetrieve_ThrottleThenSucceeds only
// asserts CompleteState; this is the determinism-regression guard it was missing.
func TestRetrieve_HashPurity_ThrottleVsClean(t *testing.T) {
	// Clean run: every entity returns 200 on the first call.
	clean := newFakeDoer()
	clean.set(http.MethodGet, topURL("9606"), http.StatusOK, mustRead(t, "top_9606.json"), nil)
	registerEntities(clean)
	cClean := newTestConnector(t, clean)
	rsClean, compClean, err := cClean.Retrieve(planSearch(t, cClean), noopGovernor())
	if err != nil {
		t.Fatalf("clean Retrieve: %v", err)
	}
	nrClean, err := cClean.Normalize(rsClean)
	if err != nil {
		t.Fatalf("clean Normalize: %v", err)
	}

	// Throttled run: one entity 429s once (Retry-After: 0 keeps the test fast) then
	// succeeds with the SAME body; the listing serves the same fixture.
	throttled := newFakeDoer()
	throttled.set(http.MethodGet, topURL("9606"), http.StatusOK, mustRead(t, "top_9606.json"), nil)
	throttled.set(http.MethodGet, versionURL(), http.StatusOK, []byte("96"), nil)
	throttled.set(http.MethodGet, queryURL("R-HSA-1640170"), http.StatusOK, loadEntity1640170(), nil)
	throttled.set(http.MethodGet, queryURL("R-HSA-109581"), http.StatusOK, loadEntity109581(), nil)
	throttled.setSequence(http.MethodGet, queryURL("R-HSA-68886"),
		fakeResp{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "0"}},
		fakeResp{status: http.StatusOK, body: loadEntity68886()},
	)
	cThrottled := newTestConnector(t, throttled)
	rsThrottled, compThrottled, err := cThrottled.Retrieve(planSearch(t, cThrottled), noopGovernor())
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

	// Golden per-record hashes: the imposed sort means index i is the same stId in
	// both runs. Hashing SourceNative (the stored, canonicalized Raw) proves nothing
	// transient leaked into the bytes the logical-record hash is taken over.
	want := map[string]string{
		"R-HSA-109581":  canon.HashBytes(mustCanon(t, loadEntity109581())),
		"R-HSA-1640170": canon.HashBytes(mustCanon(t, loadEntity1640170())),
		"R-HSA-68886":   canon.HashBytes(mustCanon(t, loadEntity68886())),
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
		if g := want[acc]; hClean != g {
			t.Fatalf("hash for %q = %s, want golden %s (Raw canonicalization drifted)", acc, hClean, g)
		}
	}
}

// mustCanon canonicalizes a fixture body the same way Retrieve does, for golden hashing.
func mustCanon(t *testing.T, body []byte) []byte {
	t.Helper()
	c, err := canonicalizeJSON(body)
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	return c
}

// --- upstream 500 is a hard error -------------------------------------------

func TestRetrieve_Upstream500_Errors(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, topURL("9606"), http.StatusInternalServerError, nil, nil)
	c := newTestConnector(t, f)
	_, _, err := c.Retrieve(planSearch(t, c), noopGovernor())
	if err == nil {
		t.Fatal("expected hard error on upstream 500")
	}
}

// --- Normalize projects stable fields + imposes order -----------------------

func TestNormalize_ProjectsAndSorts(t *testing.T) {
	c := newTestConnector(t, newFakeDoer())
	c1, _ := canonicalizeJSON(loadEntity1640170())
	c2, _ := canonicalizeJSON(loadEntity68886())
	rs := contract.RecordSet{
		SourceID: sourceID,
		Records: []contract.RawRecord{
			{SourceAccession: "R-HSA-1640170", Raw: c1},
			{SourceAccession: "R-HSA-68886", Raw: c2},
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
	if nr.Records[0].SourceAccession != "R-HSA-1640170" || nr.Records[1].SourceAccession != "R-HSA-68886" {
		t.Fatalf("Normalize did not impose sort: %q,%q", nr.Records[0].SourceAccession, nr.Records[1].SourceAccession)
	}
	if got := nr.Records[1].Fields["display_name"]; got != "M Phase" {
		t.Fatalf("display_name = %v, want M Phase", got)
	}
	if nr.Records[1].LogicalID != sourceID+":R-HSA-68886" {
		t.Fatalf("logical id = %q", nr.Records[1].LogicalID)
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
	if len(s1.Fields) != 1 || s1.Fields[0].Name != "species" {
		t.Fatalf("fields = %+v, want [species]", s1.Fields)
	}
}

var _ contract.Connector = (*Connector)(nil)
