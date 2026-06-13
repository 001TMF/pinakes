package reactome

import (
	"net/http"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// TestRetrieve_SearchEndListBracketsFetch proves the END re-list happens AFTER the
// per-entity fetch loop (the whole-walk bracket), so a listing mutation that lands
// while the entity bodies are being fetched is caught. The start listing is
// {68886,1640170,109581}; the end listing swaps 109581 for a different id. The walk
// must (a) downgrade to BestEffort and (b) issue the SECOND top-listing request only
// AFTER it has issued entity-query requests (with the old two-lists-before-fetch
// ordering, both listings preceded every query, so this ordering assertion fails).
func TestRetrieve_SearchEndListBracketsFetch(t *testing.T) {
	f := newFakeDoer()
	startList := []byte(`[{"stId":"R-HSA-68886"},{"stId":"R-HSA-1640170"},{"stId":"R-HSA-109581"}]`)
	endList := []byte(`[{"stId":"R-HSA-68886"},{"stId":"R-HSA-1640170"},{"stId":"R-HSA-5683057"}]`)
	f.setSequence(http.MethodGet, topURL("9606"),
		fakeResp{status: http.StatusOK, body: startList},
		fakeResp{status: http.StatusOK, body: endList},
	)
	registerEntities(f)
	c := newTestConnector(t, f)

	_, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (listing mutated across the walk)", comp.State)
	}

	// Structural proof of the bracket: the LAST top-listing call must come AFTER the
	// FIRST entity-query call.
	topKey := routeKey(http.MethodGet, topURL("9606"))
	queryKey := routeKey(http.MethodGet, queryURL("R-HSA-68886"))
	firstQuery, lastTop := -1, -1
	for i, r := range f.requests {
		if r == topKey {
			lastTop = i
		}
		if firstQuery == -1 && r == queryKey {
			firstQuery = i
		}
	}
	if firstQuery == -1 || lastTop == -1 {
		t.Fatalf("expected both top-listing and entity-query requests; got %v", f.requests)
	}
	if lastTop < firstQuery {
		t.Fatalf("end re-list (idx %d) did not happen after the entity fetch (first query idx %d) — fetch is not bracketed", lastTop, firstQuery)
	}
}

// TestRetrieve_GetMergedStId_BestEffort proves a fetched body whose own stId differs
// from the requested id (a merged/redirected entity) is NOT counted under the
// requested id: it is skipped, so the result downgrades instead of constructing a
// false Complete over the wrong record.
func TestRetrieve_GetMergedStId_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, versionURL(), http.StatusOK, []byte("96"), nil)
	// The requested entity 200s, but the body carries a DIFFERENT stId (a merge target).
	f.set(http.MethodGet, queryURL("R-HSA-68886"), http.StatusOK,
		[]byte(`{"stId":"R-HSA-5683057","displayName":"A different (merged) entity"}`), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(planGet(t, c, "R-HSA-68886"), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (merged/substituted stId)", comp.State)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("records = %d, want 0 (a substituted body must not be stored)", len(rs.Records))
	}
}

// TestRetrieve_GetMatchingStId_Complete is the positive control for the stId check:
// a body whose stId matches the requested id (here a VERSIONED request against an
// unversioned body stId) still reconciles to Complete, proving the version-stripped
// comparison does not over-reject.
func TestRetrieve_GetMatchingStId_Complete(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, versionURL(), http.StatusOK, []byte("96"), nil)
	// Requested with a version suffix; the body carries the unversioned canonical stId.
	f.set(http.MethodGet, queryURL("R-HSA-68886.5"), http.StatusOK,
		[]byte(`{"stId":"R-HSA-68886","displayName":"Apoptosis"}`), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(planGet(t, c, "R-HSA-68886.5"), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("state = %v, want Complete (versioned request, unversioned body stId must match)", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records = %d, want 1", len(rs.Records))
	}
}

// TestRetrieve_SearchListing404_BestEffort proves a 404 on the top-pathway listing is
// not treated as an honest empty set: with no trustworthy authoritative total the
// result must downgrade, never a confident Complete(0,0).
func TestRetrieve_SearchListing404_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, topURL("9606"), http.StatusNotFound, nil, nil)
	f.set(http.MethodGet, versionURL(), http.StatusOK, []byte("96"), nil)
	c := newTestConnector(t, f)

	rs, comp, err := c.Retrieve(planSearch(t, c), noopGovernor())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (listing 404 => no trustworthy total)", comp.State)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("records = %d, want 0", len(rs.Records))
	}
}
