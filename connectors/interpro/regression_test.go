package interpro

import (
	"strings"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// TestRetrieve_ListPage204IsUnknownNotComplete is the regression for the
// "204 / ABSENT COUNT => UNKNOWN" determinism rule on the LIST path.
//
// InterPro's authoritative total lives ONLY in the body `count` field. A 204 No
// Content list response carries no body — and therefore no authoritative count — so
// the total is UNKNOWN, never a fabricated 0.
//
// Pre-fix bug: listPage mapped a 204 to pageResult{total:0, totalKnown:true}. In
// retrieveSearch that anchored startTotal=0, startKnown=true, stableTotal=true, and
// fetched==startTotal (0==0), so a first-page 204 falsely reported Complete(0,0) — a
// "verified zero matches" claim for a response that never authoritatively said zero.
//
// Corrected behavior: a 204 list page is UNKNOWN (totalKnown=false), which forces the
// !startKnown downgrade to BestEffort with an "UNKNOWN" reason. (A genuine empty list
// is a 200 with {"count":0,...}, which still Completes(0,0) — see
// TestRetrieve_ZeroResultIsComplete — so this fix does not weaken that path.)
//
// This test fails on the pre-fix code (it would observe CompleteState).
func TestRetrieve_ListPage204IsUnknownNotComplete(t *testing.T) {
	f := newFakeDoer()
	withRoot(f)
	// First (and only) list page returns 204 No Content with InterPro's detail body —
	// no `count`, no `results`, no `next`.
	f.set("GET", listURL(nil, 200), 204, []byte(`{"detail":"There is no data associated with the requested URL."}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, searchQuery())

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("a 204 list page must not be an error: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a 204 list page (no authoritative count) must downgrade to BestEffort (UNKNOWN total), never Complete(0,0); got %s (reconciled=%d auth=%d, reason=%q)",
			comp.State, comp.ReconciledCount, comp.AuthoritativeCount, comp.Reason)
	}
	if !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("BestEffort reason should name the UNKNOWN total, got %q", comp.Reason)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("a 204 list page carries no records; the detail body must never be canonicalized, got %d records", len(rs.Records))
	}
	// The 204 detail body must NEVER have leaked into a RawRecord.
	for _, r := range rs.Records {
		if strings.Contains(string(r.Raw), "no data associated") {
			t.Fatal("the 204 detail body must not be canonicalized into a RawRecord")
		}
	}
	// An UNKNOWN total must NOT be reported as an authoritative zero.
	if comp.AuthoritativeCount == 0 && comp.State == contract.CompleteState {
		t.Fatal("an UNKNOWN total must never be reported as a reconciled authoritative 0")
	}
}
