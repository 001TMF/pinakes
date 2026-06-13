package jaspar

import (
	"net/http"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// TestRetrieve_GetProfile400_NotStored proves a profile-level HTTP 400 (the upstream
// rejecting a well-formed-but-unknown matrix_id) is NOT canonicalized and stored as a
// record: its error body must never become a RawRecord or backfill the fetched count
// into a false Complete. With the old 404-only skip, the 400 error JSON was stored and
// fetched==authority==1 produced a (wrong) Complete over a non-record.
func TestRetrieve_GetProfile400_NotStored(t *testing.T) {
	f := newFakeDoer()
	f.set(http.MethodGet, profileURL("MA0001.1"), http.StatusBadRequest, []byte(`{"detail":"bad matrix id"}`))
	c := newConn(t, f, 0, true)

	p, err := planGet(t, c, "MA0001.1")
	if err != nil {
		t.Fatalf("planGet: %v", err)
	}
	rs, comp, err := c.Retrieve(p, gov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("state = %v, want BestEffort (a 400 profile is missing, not a record)", comp.State)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("records = %d, want 0 (the 400 error body must not be stored)", len(rs.Records))
	}
}
