package opentargets

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// --- Finding 1 (CLASS A): terminal empty-page count mutation must downgrade ---
//
// page0 count=2 (2 rows, a FULL page at pageSize=2 so the drain continues), page1
// count=3 (0 rows, the terminal empty page). The empty-page `break` used to fire
// BEFORE the count-divergence check, so totalMutated stayed false: fetched(2) ==
// startTotal(2) and start==end bookends, yielding a FALSE Complete(2,2) even though
// the terminal page reported a DIFFERENT (mutated) count of 3. The fix latches the
// terminal page's count against startTotal before breaking, so the walk downgrades
// to BestEffort.
func TestRetrieve_TerminalEmptyPageCountMutationDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.setAssocPage(targetAssocQuery, brafID, 0, 200, loadFixture(t, "tassoc_BRAF_p0_count2.json"))
	f.setAssocPage(targetAssocQuery, brafID, 1, 200, loadFixture(t, "tassoc_BRAF_p1_count3_empty.json"))
	c := newConn(t, f)
	_, comp, err := c.Retrieve(targetSearchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a count that mutates ONLY on the terminal empty page (2 -> 3) must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.State == contract.CompleteState {
		t.Fatal("must NOT Complete: the terminal empty page reported a different count")
	}
	if !strings.Contains(comp.Reason, "mutated") {
		t.Fatalf("reason must surface the count mutation, got %q", comp.Reason)
	}
}

// --- Finding 2 (ANCHOR-ID): a folded/redirected search anchor must downgrade ---
//
// The caller searches the associations of the obsolete anchor ENSG00000999999, but
// Open Targets folds it: the response body's OWN id is the CURRENT entity
// ENSG00000157764, carrying that entity's 4 associations. The walk used to build the
// association ids from the body's substituted id and reconcile fetched(4) ==
// count(4), falsely Complete-ing 4 associations under the WRONG entity. The fix
// verifies the body's own anchor id == the requested anchor (exact match: Open
// Targets ids are not versioned) and downgrades to BestEffort on mismatch.
func TestRetrieve_SearchSubstitutedAnchorDowngrades(t *testing.T) {
	obsolete := "ENSG00000999999"
	f := newFakeDoer()
	// page0 body carries id=ENSG00000157764 (the substitution) with count=4 + 2 rows.
	f.setAssocPage(targetAssocQuery, obsolete, 0, 200, loadFixture(t, "tassoc_substituted_anchor_p0.json"))
	// page1 is the empty drain page; its body id is also ENSG00000157764, count=4.
	f.setAssocPage(targetAssocQuery, obsolete, 1, 200, loadFixture(t, "tassoc_BRAF_p2_empty.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{
		SourceID: "opentargets", Operation: "search",
		Filters: []contract.Filter{{Field: "target_id", Operator: "eq", Value: obsolete}},
	})
	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a substituted/folded anchor must downgrade to BestEffort, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.State == contract.CompleteState {
		t.Fatal("must NOT Complete: the associations are for a substituted (wrong) entity")
	}
	if comp.AuthoritativeCount != 0 {
		t.Fatalf("a substituted anchor must NOT assert an authoritative count, got %d", comp.AuthoritativeCount)
	}
	if !strings.Contains(comp.Reason, "substituted") {
		t.Fatalf("reason must surface the anchor substitution, got %q", comp.Reason)
	}
}

// --- Finding 3 (TRIM-BEFORE-STORE): a spaced get id must resolve, not 400 ------
//
// classifyID trims the id when validating, so a spaced id " ENSG00000157764" passes
// Plan. The plan used to store q.IDs UNtrimmed, so Retrieve sent the spaced id
// upstream verbatim (the fake routes by the spaced discriminator -> unrouted -> 404
// -> a generic error). The fix stores the TRIMMED id so the normalized id is sent
// and resolves to Complete(1,1).
func TestPlan_TrimsGetIDBeforeStore(t *testing.T) {
	spaced := "  " + brafID + "  "
	f := newFakeDoer()
	// The fixture is registered under the TRIMMED id: the corrected connector must
	// send the trimmed id, so this route is hit only when the trim happened.
	f.setDetail(targetDetailQuery, brafID, 200, loadFixture(t, "target_BRAF.json"))
	c := newConn(t, f)

	// Plan must store the trimmed id (assert at the plan level — non-vacuous: the raw
	// q.IDs contained leading/trailing spaces).
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "opentargets", Operation: "get", IDs: []string{spaced}})
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if len(st.IDs) != 1 || st.IDs[0] != brafID {
		t.Fatalf("plan must STORE the trimmed id %q, got %v", brafID, st.IDs)
	}

	// End-to-end: the trimmed id is what reaches upstream, so the get resolves.
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v (a spaced-but-trimmed id must resolve, not 400 generically)", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a spaced get id must resolve to Complete(1,1) after trimming, got %s auth=%d (%s)", comp.State, comp.AuthoritativeCount, comp.Reason)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != brafID {
		t.Fatalf("expected 1 record keyed by the trimmed id %q, got %+v", brafID, rs.Records)
	}
}
