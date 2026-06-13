package hpo

import (
	"net/http"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// TestRetrieve_GetSubstitutedID_BestEffort proves a get/resolve body whose own id is
// NOT the requested id (a merged/redirected term, or an echoed wrong accession) does
// not backfill the count into a false Complete: the substituted id is skipped and the
// requested id becomes a shortfall, so the result downgrades. With the old count-only
// reconciliation, /HP:0001250 returning a body with id HP:0000118 would have yielded
// fetched==authority==2 and a (wrong) Complete over a duplicated record.
func TestRetrieve_GetSubstitutedID_BestEffort(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, termURL("HP:0000118"), http.StatusOK, []byte(`{"id":"HP:0000118","name":"Phenotypic abnormality"}`))
	// The server returns the WRONG term for HP:0001250 (its body id is HP:0000118).
	f.set(http.MethodGet, termURL("HP:0001250"), http.StatusOK, []byte(`{"id":"HP:0000118","name":"Phenotypic abnormality"}`))
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{"HP:0000118", "HP:0001250"}})
	if err != nil {
		t.Fatalf("Plan(get): %v", err)
	}
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (a requested id resolved to a different accession)", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("records = %d, want 1 (the substituted body must not be double-counted)", len(rs.Records))
	}
}
