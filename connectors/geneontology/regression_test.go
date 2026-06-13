package geneontology

import (
	"errors"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// TestPlan_EmptyGetIDs_422 proves a get/resolve with no ids is rejected as
// caller-fixable (422) at plan time rather than falling through to the full-ontology
// list walk — which could otherwise return a Complete for a request that named no
// satisfiable id set.
func TestPlan_EmptyGetIDs_422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, op := range []string{"get", "resolve"} {
		_, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: op, IDs: nil})
		if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("%s with empty ids: err = %v, want UnsatisfiableQuery (422)", op, err)
		}
	}
}
